//! Product fields derived solely from canonical VCS item events.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use synck_vcs::metadata::MetadataRef;
use synck_vcs::types::{ContentRef, EventProposal, ItemId, ItemRevision, LifecycleState};

use crate::metadata::{
    ITEM_SUBTYPE_STANDARD, ITEM_TREE_HIDDEN_METADATA_KEY, item_color_metadata_from_json,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReplicaItemProjection {
    pub item_id: ItemId,
    pub item_type: String,
    /// Created in record form, not as a tree item.
    pub record: bool,
    pub item_subtype: String,
    pub name: String,
    pub parent_folder_id: Option<ItemId>,
    pub lifecycle_state: LifecycleState,
    pub metadata_json: serde_json::Value,
    pub color_metadata: Option<String>,
    pub content_blob_id: Option<String>,
    pub content_roles: std::collections::BTreeMap<String, ContentRef>,
    pub content_item_seq: Option<i64>,
    pub size: Option<i64>,
    pub latest_item_seq: i64,
    pub last_updated_at: DateTime<Utc>,
    pub last_updated_by: String,
    pub item_date_at: DateTime<Utc>,
    pub item_date_kind: String,
    /// The revision this item began as.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub derived_from: Option<ItemRevision>,
    /// The last merged revision of each source, oldest merge first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub merged_from: Vec<ItemRevision>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ReplicaProjectionError {
    #[error("event for unknown item {0}")]
    MissingItem(String),
    #[error("create event for existing item {0}")]
    DuplicateItem(String),
    #[error("invalid item projection: {0}")]
    Invalid(String),
}

pub fn apply_replica_item_event(
    current: Option<ReplicaItemProjection>,
    item_id: ItemId,
    item_seq: i64,
    proposal: &EventProposal,
    updated_at: DateTime<Utc>,
    updated_by: &str,
) -> Result<ReplicaItemProjection, ReplicaProjectionError> {
    if item_seq < 1 {
        return Err(ReplicaProjectionError::Invalid(
            "item sequence must be positive".to_string(),
        ));
    }

    let is_create = current.is_none();
    let mut item = match (current, proposal.create_item.as_ref()) {
        (Some(_), Some(_)) => {
            return Err(ReplicaProjectionError::DuplicateItem(item_id.to_string()));
        }
        (None, None) => {
            return Err(ReplicaProjectionError::MissingItem(item_id.to_string()));
        }
        (Some(item), None) => item,
        (None, Some(create)) => ReplicaItemProjection {
            item_id: item_id.clone(),
            item_type: create.item_type.clone(),
            record: create.name.is_none(),
            item_subtype: ITEM_SUBTYPE_STANDARD.to_string(),
            name: create.name.clone().unwrap_or_default(),
            // Records are filed through their link; this is the display
            // folder, not a rewrite of their canonical non-tree parent.
            parent_folder_id: create
                .parent_folder_id
                .clone()
                .or_else(|| create.link.clone()),
            lifecycle_state: LifecycleState::Live,
            metadata_json: serde_json::json!({}),
            color_metadata: None,
            content_blob_id: None,
            content_roles: Default::default(),
            content_item_seq: None,
            size: None,
            latest_item_seq: item_seq,
            last_updated_at: updated_at,
            last_updated_by: updated_by.to_string(),
            item_date_at: updated_at,
            item_date_kind: "LAST_UPDATED".to_string(),
            derived_from: create.derived_from.clone(),
            merged_from: Vec::new(),
        },
    };

    if item.item_id != item_id || (!is_create && item_seq != item.latest_item_seq + 1) {
        return Err(ReplicaProjectionError::Invalid(format!(
            "non-contiguous item sequence for {item_id}"
        )));
    }
    if let Some(parent) = proposal.set_parent.as_ref().or(proposal.set_link.as_ref()) {
        item.parent_folder_id.clone_from(parent);
    }
    if let Some(name) = proposal.set_name.as_ref() {
        item.name.clone_from(name);
    }
    if let Some(source) = proposal.merged_from.as_ref() {
        item.merged_from
            .retain(|merged| merged.item_id != source.item_id);
        item.merged_from.push(source.clone());
    }
    if let Some(tombstoned) = proposal.set_tombstoned {
        item.lifecycle_state = if tombstoned {
            LifecycleState::Tombstoned
        } else {
            LifecycleState::Live
        };
    }
    if let Some(in_trash) = proposal.set_in_trash {
        if in_trash && item.lifecycle_state != LifecycleState::Tombstoned {
            item.lifecycle_state = LifecycleState::Trash;
        } else if !in_trash && item.lifecycle_state == LifecycleState::Trash {
            item.lifecycle_state = LifecycleState::Live;
        }
    }
    // A longer event type carries its subitem's metadata. Every two-segment
    // payload is the item's complete map, except EMAIL's `mailcal`, which only
    // its CREATE holds, and `revision`, which describes its own event only. An
    // erased payload makes every other key unavailable.
    if proposal.event_type.matches("::").count() == 1
        && let Some(reference) = &proposal.set_metadata
    {
        let mailcal = (item.item_type == "EMAIL")
            .then(|| item.metadata_json.get("mailcal").cloned())
            .flatten();
        item.metadata_json = reference
            .value()
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        let keys = item.metadata_json.as_object_mut().ok_or_else(|| {
            ReplicaProjectionError::Invalid("item metadata must be an object".to_string())
        })?;
        keys.remove("revision");
        if let Some(mailcal) = mailcal {
            keys.insert("mailcal".to_string(), mailcal);
        }
        if item.item_type == "CHAT"
            && keys
                .get("chat_kind")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|kind| kind.eq_ignore_ascii_case("DIRECT"))
        {
            keys.insert(
                ITEM_TREE_HIDDEN_METADATA_KEY.to_string(),
                serde_json::Value::Bool(true),
            );
        }
        item.item_subtype = item_subtype(&item.metadata_json)?;
        item.color_metadata = item_color_metadata_from_json(&item.metadata_json);
    }
    // The source date belongs to the bytes: new content without metadata has
    // none, where any other event without metadata leaves the map current.
    if item.item_type == crate::file::ITEM_TYPE
        && proposal.replaces_content()
        && proposal.set_metadata.is_none()
        && let Some(keys) = item.metadata_json.as_object_mut()
    {
        keys.remove(crate::file::SOURCE_MODIFIED_AT_KEY);
    }
    set_record_title(&mut item, proposal)?;
    if proposal.replaces_content()
        && let Some(content) = &proposal.set_content
    {
        item.content_roles = content.roles().clone();
    }
    if item.item_type == "FILE"
        && proposal.replaces_content()
        && let Some(content) = &proposal.set_content
        && let (Some(blob_id), Some(size)) = (content.only("bytes"), content.size("bytes"))
    {
        item.size = Some(i64::try_from(size).map_err(|_| {
            ReplicaProjectionError::Invalid("FILE size exceeds 2^63 - 1".to_string())
        })?);
        item.content_blob_id = Some(blob_id.to_string());
        item.content_item_seq = Some(item_seq);
    }
    item.latest_item_seq = item_seq;
    item.last_updated_at = updated_at;
    item.last_updated_by = updated_by.to_string();
    (item.item_date_at, item.item_date_kind) =
        resolve_item_date(&item.item_type, &item.metadata_json, item.last_updated_at);
    Ok(item)
}

pub fn resolve_item_date(
    item_type: &str,
    metadata: &serde_json::Value,
    last_updated_at: DateTime<Utc>,
) -> (DateTime<Utc>, String) {
    if item_type == "EMAIL" {
        for (field, kind) in [("received_at", "EMAIL_RECEIVED"), ("sent_at", "EMAIL_SENT")] {
            if let Some(timestamp) = metadata
                .get("mailcal")
                .and_then(|mailcal| mailcal.get(field))
                .and_then(serde_json::Value::as_str)
                .and_then(|raw| DateTime::parse_from_rfc3339(raw.trim()).ok())
            {
                return (timestamp.with_timezone(&Utc), kind.to_string());
            }
        }
        return (last_updated_at, "LAST_UPDATED_FALLBACK".to_string());
    }
    if item_type == crate::file::ITEM_TYPE
        && let Some(timestamp) = metadata
            .get(crate::file::SOURCE_MODIFIED_AT_KEY)
            .and_then(serde_json::Value::as_str)
            .and_then(|raw| DateTime::parse_from_rfc3339(raw.trim()).ok())
    {
        return (timestamp.with_timezone(&Utc), "SOURCE_MODIFIED".to_string());
    }
    (last_updated_at, "LAST_UPDATED".to_string())
}

const UNAVAILABLE_TITLE: &str = "(unavailable)";

fn item_subtype(metadata: &serde_json::Value) -> Result<String, ReplicaProjectionError> {
    let Some(value) = metadata.get("subtype") else {
        return Ok(ITEM_SUBTYPE_STANDARD.to_string());
    };
    if value.is_null() {
        return Ok(ITEM_SUBTYPE_STANDARD.to_string());
    }
    let subtype = value.as_str().ok_or_else(|| {
        ReplicaProjectionError::Invalid("metadata.subtype must be a string".to_string())
    })?;
    let mut chars = subtype.chars();
    if !chars.next().is_some_and(|ch| ch.is_ascii_uppercase())
        || !chars.all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_')
    {
        return Err(ReplicaProjectionError::Invalid(format!(
            "metadata.subtype {subtype:?} is invalid"
        )));
    }
    Ok(subtype.to_string())
}

/// A record has no name, so `name` carries its title. An email without one shows
/// its subject. That text stays here: it is display, never stored in history.
/// Erased metadata ends the search: an older title must not come back.
fn set_record_title(
    item: &mut ReplicaItemProjection,
    proposal: &EventProposal,
) -> Result<(), ReplicaProjectionError> {
    if !item.record {
        return Ok(());
    }
    let set_title = proposal.event_type == format!("{}::SET_TITLE", item.item_type);
    if !set_title && proposal.event_type != format!("{}::CREATE", item.item_type) {
        return Ok(());
    }
    if proposal
        .set_metadata
        .as_ref()
        .is_some_and(|metadata| metadata.value().is_none())
    {
        item.name = UNAVAILABLE_TITLE.to_string();
        if let serde_json::Value::Object(current) = &mut item.metadata_json {
            current.remove("title");
        }
        return Ok(());
    }
    let metadata = proposal.set_metadata.as_ref().and_then(MetadataRef::value);
    let title = metadata
        .and_then(|metadata| metadata.get("title"))
        .and_then(serde_json::Value::as_str);
    match title {
        Some(title) if !title.is_empty() => {
            item.name = title.to_string();
            if let serde_json::Value::Object(current) = &mut item.metadata_json {
                current.insert("title".to_string(), title.into());
            }
        }
        Some(_) => {
            return Err(ReplicaProjectionError::Invalid(
                "a title is nonempty".to_string(),
            ));
        }
        None if set_title => {
            return Err(ReplicaProjectionError::Invalid(
                "SET_TITLE has no title".to_string(),
            ));
        }
        None if item.item_type == crate::email::ITEM_TYPE => {
            let subject = metadata
                .and_then(|metadata| metadata.get("mailcal"))
                .and_then(|mailcal| mailcal.get("subject"))
                .and_then(serde_json::Value::as_str)
                .filter(|subject| !subject.is_empty());
            item.name = subject.unwrap_or("(no subject)").to_string();
        }
        None => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use synck_vcs::types::CreateItem;
    use synck_vcs::types::{EventContent, ObjectId};

    #[test]
    fn create_and_content_project_exact_navigation_fields() {
        let item_id = ItemId::new();
        let now = Utc::now();
        let create = EventProposal {
            set_link: None,
            merged_from: None,
            item_id: Some(item_id.clone()),
            event_type: "FILE::CREATE".to_string(),
            set_metadata: Some(
                synck_vcs::metadata::MetadataRef::new(
                    serde_json::json!({"subtype":"STANDARD","color_metadata":"blue"}),
                )
                .unwrap(),
            ),
            set_content: None,
            create_item: Some(CreateItem {
                key: None,
                link: None,
                derived_from: None,
                item_type: "FILE".to_string(),
                parent_folder_id: None,
                name: Some("Report.PDF".to_string()),
            }),
            set_parent: None,
            set_name: None,
            set_tombstoned: None,
            set_in_trash: None,
            set_is_federated: None,
            set_federation_stream_id: None,
            base_seq: None,
        };
        let created = apply_replica_item_event(None, item_id.clone(), 1, &create, now, "actor")
            .expect("project create");
        assert_eq!(created.color_metadata.as_deref(), Some("blue"));

        let mut content = create.clone();
        content.create_item = None;
        content.event_type = "FILE::SET_CONTENT".to_string();
        content.set_metadata = None;
        content.set_content = Some(EventContent::bytes(ObjectId::from_digest([0xab; 32]), 42));
        content.base_seq = Some(1);
        let projected = apply_replica_item_event(Some(created), item_id, 2, &content, now, "actor")
            .expect("project content");
        assert_eq!(projected.size, Some(42));
        assert_eq!(projected.color_metadata.as_deref(), Some("blue"));
        assert_eq!(projected.content_item_seq, Some(2));
    }

    #[test]
    fn file_source_date_belongs_to_its_content_revision() {
        let item_id = ItemId::new();
        let now: DateTime<Utc> = "2026-11-29T10:00:00Z".parse().unwrap();
        let event = |event_type: &str, metadata: Option<serde_json::Value>, byte: u8| {
            let create = event_type == "FILE::CREATE";
            EventProposal {
                set_link: None,
                merged_from: None,
                item_id: Some(item_id.clone()),
                event_type: event_type.to_string(),
                set_metadata: metadata
                    .map(|metadata| synck_vcs::metadata::MetadataRef::new(metadata).unwrap()),
                set_content: Some(EventContent::bytes(ObjectId::from_digest([byte; 32]), 1)),
                create_item: create.then(|| CreateItem {
                    key: None,
                    link: None,
                    derived_from: None,
                    item_type: "FILE".to_string(),
                    parent_folder_id: None,
                    name: Some("Report.pdf".to_string()),
                }),
                set_parent: None,
                set_name: None,
                set_tombstoned: None,
                set_in_trash: None,
                set_is_federated: None,
                set_federation_stream_id: None,
                base_seq: (!create).then_some(1),
            }
        };
        let dated = serde_json::json!({"color_metadata": "blue",
            "source_modified_at": "2020-05-06T07:08:09Z"});
        let created = apply_replica_item_event(
            None,
            item_id.clone(),
            1,
            &event("FILE::CREATE", Some(dated), 1),
            now,
            "actor",
        )
        .unwrap();
        assert_eq!(created.item_date_kind, "SOURCE_MODIFIED");
        assert_eq!(
            created.item_date_at.to_rfc3339(),
            "2020-05-06T07:08:09+00:00"
        );

        // New bytes without a date: the older file's date is gone, the
        // color stays.
        let edited = apply_replica_item_event(
            Some(created.clone()),
            item_id.clone(),
            2,
            &event("FILE::SET_CONTENT", None, 2),
            now,
            "actor",
        )
        .unwrap();
        assert_eq!(edited.item_date_kind, "LAST_UPDATED");
        assert_eq!(edited.item_date_at, now);
        assert_eq!(edited.color_metadata.as_deref(), Some("blue"));

        let redated = apply_replica_item_event(
            Some(created),
            item_id.clone(),
            2,
            &event(
                "FILE::SET_CONTENT",
                Some(serde_json::json!({"source_modified_at": "2021-01-01T00:00:00+01:00"})),
                3,
            ),
            now,
            "actor",
        )
        .unwrap();
        assert_eq!(redated.item_date_kind, "SOURCE_MODIFIED");
        assert_eq!(
            redated.item_date_at.to_rfc3339(),
            "2020-12-31T23:00:00+00:00"
        );
    }

    #[test]
    fn an_erased_revision_or_title_hides_the_older_value() {
        let now = Utc::now();
        let event = |value: serde_json::Value| EventProposal::from_fields(value).unwrap();
        let blob = |byte: char| format!("sha256:{}", byte.to_string().repeat(64));

        let file = ItemId::new();
        let created = apply_replica_item_event(
            None,
            file.clone(),
            1,
            &event(serde_json::json!({
                "item_id": file, "event_type": "FILE::CREATE",
                "create_item": {"item_type": "FILE", "name": "a.txt"},
                "set_content": {"bytes": {"id": blob('a'), "size": 7}},
                "set_metadata": {"note": "first"}
            })),
            now,
            "actor",
        )
        .unwrap();
        let mut revision = event(serde_json::json!({
            "item_id": file, "event_type": "FILE::SET_CONTENT", "base_seq": 1,
            "set_content": {"bytes": {"id": blob('b'), "size": 8}},
            "set_metadata": {"note": "second"}
        }));
        revision.set_metadata = Some(MetadataRef::Absent(ObjectId::from_digest([1; 32])));
        let erased =
            apply_replica_item_event(Some(created), file.clone(), 2, &revision, now, "actor")
                .unwrap();
        assert_eq!(erased.content_blob_id, Some(blob('b')));
        // The size is the content entry's, which erasing metadata keeps.
        assert_eq!(erased.size, Some(8));
        assert_eq!(erased.metadata_json.get("note"), None);

        // Replay follows fields, so the head moves with the roles on any verb.
        let later = event(serde_json::json!({
            "item_id": file, "event_type": "FILE::SET_METADATA", "base_seq": 2,
            "set_content": {"bytes": {"id": blob('c'), "size": 9}}
        }));
        let moved = apply_replica_item_event(Some(erased), file, 3, &later, now, "actor").unwrap();
        assert_eq!(moved.content_blob_id, Some(blob('c')));
        assert_eq!(moved.content_item_seq, Some(3));

        let task = ItemId::new();
        let created = apply_replica_item_event(
            None,
            task.clone(),
            1,
            &event(serde_json::json!({
                "item_id": task, "event_type": "EMAIL::CREATE",
                "create_item": {"item_type": "EMAIL"},
                "set_metadata": {"title": "first"}
            })),
            now,
            "actor",
        )
        .unwrap();
        let mut title = event(serde_json::json!({
            "item_id": task, "event_type": "EMAIL::SET_TITLE", "base_seq": 1,
            "set_metadata": {"title": "second"}
        }));
        let renamed =
            apply_replica_item_event(Some(created), task.clone(), 2, &title, now, "actor").unwrap();
        assert_eq!(renamed.metadata_json["title"], "second");
        title.set_metadata = Some(MetadataRef::Absent(ObjectId::from_digest([1; 32])));
        let erased =
            apply_replica_item_event(Some(renamed), task, 3, &title, now, "actor").unwrap();
        assert_eq!(erased.metadata_json.get("title"), None);
    }

    #[test]
    fn an_erased_map_leaves_only_the_email_mailcal() {
        let item_id = ItemId::new();
        let now = Utc::now();
        let event = |value: serde_json::Value| EventProposal::from_fields(value).unwrap();
        let created = apply_replica_item_event(
            None,
            item_id.clone(),
            1,
            &event(serde_json::json!({
                "item_id": item_id, "event_type": "EMAIL::CREATE",
                "create_item": {"item_type": "EMAIL"},
                "set_metadata": {"title": "first", "mailcal": {"format": "eml"}}
            })),
            now,
            "actor",
        )
        .unwrap();
        let mut later = event(serde_json::json!({
            "item_id": item_id, "event_type": "EMAIL::SET_METADATA", "base_seq": 1,
            "set_metadata": {"note": 1}
        }));
        let merged =
            apply_replica_item_event(Some(created), item_id.clone(), 2, &later, now, "actor")
                .unwrap();
        assert_eq!(
            merged.metadata_json,
            serde_json::json!({"note": 1, "mailcal": {"format": "eml"}})
        );

        later.set_metadata = Some(MetadataRef::Absent(ObjectId::from_digest([1; 32])));
        let erased =
            apply_replica_item_event(Some(merged), item_id, 3, &later, now, "actor").unwrap();
        assert_eq!(
            erased.metadata_json,
            serde_json::json!({"mailcal": {"format": "eml"}})
        );
    }

    #[test]
    fn complete_maps_fold_from_every_two_segment_event() {
        let item_id = ItemId::new();
        let now = Utc::now();
        let event = |value: serde_json::Value| EventProposal::from_fields(value).unwrap();
        let created = apply_replica_item_event(
            None,
            item_id.clone(),
            1,
            &event(serde_json::json!({
                "item_id": item_id, "event_type": "EMAIL::CREATE",
                "create_item": {"item_type": "EMAIL"},
                "set_metadata": {"mailcal": {"format": "eml"}, "note": 1}
            })),
            now,
            "actor",
        )
        .unwrap();
        // A subitem's metadata is not the item's.
        let attachment = apply_replica_item_event(
            Some(created),
            item_id.clone(),
            2,
            &event(serde_json::json!({
                "item_id": item_id, "event_type": "EMAIL::ATTACHMENT::SET_METADATA",
                "base_seq": 1, "set_metadata": {"note": 2, "filename": "a.pdf"}
            })),
            now,
            "actor",
        )
        .unwrap();
        assert_eq!(attachment.metadata_json["note"], 1);
        assert_eq!(attachment.metadata_json.get("filename"), None);
        // A complete map beside a structural change folds as any patch.
        let moved = apply_replica_item_event(
            Some(attachment),
            item_id.clone(),
            3,
            &event(serde_json::json!({
                "item_id": item_id, "event_type": "EMAIL::SET_PARENT", "base_seq": 2,
                "set_parent": null,
                "set_metadata": {"mailcal": {"format": "eml"}, "note": 3}
            })),
            now,
            "actor",
        )
        .unwrap();
        assert_eq!(moved.metadata_json["note"], 3);
        assert_eq!(moved.metadata_json["mailcal"]["format"], "eml");

        let file = ItemId::new();
        let created = apply_replica_item_event(
            None,
            file.clone(),
            1,
            &event(serde_json::json!({
                "item_id": file, "event_type": "FILE::CREATE",
                "create_item": {"item_type": "FILE", "name": "a.md"},
                "set_content": {"bytes": {"id": ObjectId::from_digest([2; 32]), "size": 1}},
                "set_metadata": {"color": "RED"}
            })),
            now,
            "actor",
        )
        .unwrap();
        let renamed = apply_replica_item_event(
            Some(created),
            file.clone(),
            2,
            &event(serde_json::json!({
                "item_id": file, "event_type": "FILE::SET_NAME", "base_seq": 1,
                "set_name": "b.md",
                "set_metadata": {"color": "BLUE"}
            })),
            now,
            "actor",
        )
        .unwrap();
        assert_eq!(renamed.metadata_json["color"], "BLUE");
        let written = apply_replica_item_event(
            Some(renamed),
            file.clone(),
            3,
            &event(serde_json::json!({
                "item_id": file, "event_type": "FILE::SET_CONTENT", "base_seq": 2,
                "set_content": {"bytes": {"id": ObjectId::from_digest([3; 32]), "size": 2}},
                "set_metadata": {"color": "GREEN", "revision": {"origin": "LOCAL"}}
            })),
            now,
            "actor",
        )
        .unwrap();
        assert_eq!(written.metadata_json["color"], "GREEN");
        assert_eq!(written.size, Some(2));
        // A revision's facts are not item state.
        assert_eq!(written.metadata_json.get("revision"), None);
    }

    #[test]
    fn erased_title_never_shows_an_older_one() {
        let item_id = ItemId::new();
        let now = Utc::now();
        let create = EventProposal::from_fields(serde_json::json!({
            "item_id": item_id, "event_type": "EMAIL::CREATE",
            "create_item": {"item_type": "EMAIL"}, "set_metadata": {"title": "first"}
        }))
        .unwrap();
        let created =
            apply_replica_item_event(None, item_id.clone(), 1, &create, now, "actor").unwrap();
        assert_eq!(created.name, "first");
        let mut erased: EventProposal = EventProposal::from_fields(serde_json::json!({
            "item_id": item_id, "event_type": "EMAIL::SET_TITLE", "base_seq": 1,
            "set_metadata": {"title": "second"}
        }))
        .unwrap();
        erased.set_metadata = Some(MetadataRef::Absent(ObjectId::from_digest([1; 32])));
        let projected =
            apply_replica_item_event(Some(created), item_id, 2, &erased, now, "actor").unwrap();
        assert_eq!(projected.name, UNAVAILABLE_TITLE);
    }

    #[test]
    fn direct_chat_profile_is_tree_hidden_without_create_metadata() {
        let item_id = ItemId::new();
        let now = Utc::now();
        let create = EventProposal {
            set_link: None,
            merged_from: None,
            item_id: None,
            event_type: "CHAT::CREATE".to_string(),
            set_metadata: None,
            set_content: None,
            create_item: Some(CreateItem {
                key: None,
                link: None,
                derived_from: None,
                item_type: "CHAT".to_string(),
                parent_folder_id: None,
                name: Some("direct-chat-opaque".to_string()),
            }),
            set_parent: None,
            set_name: None,
            set_tombstoned: None,
            set_in_trash: None,
            set_is_federated: None,
            set_federation_stream_id: None,
            base_seq: None,
        };
        let created = apply_replica_item_event(None, item_id.clone(), 1, &create, now, "actor")
            .expect("project CHAT create");
        assert_eq!(created.metadata_json, serde_json::json!({}));

        let profile = EventProposal {
            set_link: None,
            merged_from: None,
            item_id: None,
            event_type: "CHAT::SET_PROFILE".to_string(),
            set_metadata: Some(
                synck_vcs::metadata::MetadataRef::new(serde_json::json!({"chat_kind": "DIRECT"}))
                    .unwrap(),
            ),
            set_content: None,
            create_item: None,
            set_parent: None,
            set_name: None,
            set_tombstoned: None,
            set_in_trash: None,
            set_is_federated: None,
            set_federation_stream_id: None,
            base_seq: None,
        };
        let projected = apply_replica_item_event(Some(created), item_id, 2, &profile, now, "actor")
            .expect("project DIRECT profile");
        assert_eq!(
            projected.metadata_json[ITEM_TREE_HIDDEN_METADATA_KEY],
            serde_json::Value::Bool(true)
        );
    }

    #[test]
    fn item_date_matches_email_then_last_updated_precedence() {
        let updated: DateTime<Utc> = "2026-08-24T10:11:12Z".parse().unwrap();
        let metadata = serde_json::json!({
            "mailcal": {
                "received_at": "2020-01-02T03:04:05+02:00",
                "sent_at": "2019-01-02T03:04:05Z"
            }
        });
        let (date, kind) = resolve_item_date("EMAIL", &metadata, updated);
        assert_eq!(date.to_rfc3339(), "2020-01-02T01:04:05+00:00");
        assert_eq!(kind, "EMAIL_RECEIVED");

        let (date, kind) = resolve_item_date("FILE", &metadata, updated);
        assert_eq!(date, updated);
        assert_eq!(kind, "LAST_UPDATED");
    }
}
