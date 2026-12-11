//! Incremental, storage-free reading of one item's accepted history.
//!
//! Callers supply contiguous item positions and hydrate referenced bodies in a
//! separate event view. Canonical history is never rewritten. Raw text, including
//! NUL bytes, remains intact; PostgreSQL sanitation is not a repository format.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
mod cache;
use serde_json::Value;
use synck_vcs::types::{EventContent, EventProposal, ItemId, ObjectId, RefEventProposal, RepoId};
use uuid::Uuid;

use crate::{replica_projection, subitems};
use subitems::{SubitemEventVerb as Verb, SubitemKind as Kind};

#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    #[error("invalid readable history: {0}")]
    Invalid(String),
    #[error("unsupported readable state for {item_type}: {event_type}")]
    Unsupported {
        item_type: String,
        event_type: String,
    },
    #[error("body {0} must be hydrated before reading")]
    NeedsContent(ObjectId),
}

impl From<subitems::SubitemError> for ReadError {
    fn from(error: subitems::SubitemError) -> Self {
        Self::Invalid(error.to_string())
    }
}

pub struct ReadContext<'a> {
    pub item_seq: i64,
    pub created_at: DateTime<Utc>,
    pub occurred_at: Option<DateTime<Utc>>,
    pub author: &'a str,
    pub committer: &'a str,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SubitemLifecycle {
    Live,
    Trash,
    Tombstoned,
    Draft,
    Archived,
    Merged,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SubitemIdentity {
    Sequence(i64),
    Uuid(Uuid),
}

pub struct RefReadContext<'a> {
    pub ref_seq: i64,
    pub created_at: DateTime<Utc>,
    pub author: &'a str,
    pub committer: &'a str,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum HistoryLedger {
    Item,
    Ref,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReadablePosition {
    pub item_id: ItemId,
    pub ledger: HistoryLedger,
    pub seq: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReadableSubitem {
    pub family: String,
    pub identity: SubitemIdentity,
    pub created_position: ReadablePosition,
    pub latest_position: ReadablePosition,
    /// Last event carrying content; metadata/lifecycle changes preserve this head.
    pub content_position: Option<ReadablePosition>,
    pub lifecycle: SubitemLifecycle,
    pub parent_item_seq: Option<i64>,
    pub stable_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub created_by: String,
    pub sender_id: Option<String>,
    pub sender_label: Option<String>,
    pub body: Option<String>,
    pub reply_to_item_seq: Option<i64>,
    pub emoji: Option<String>,
    pub name: Option<String>,
    pub attachment_kind: Option<String>,
    pub blob_id: Option<String>,
    pub file_item_id: Option<Uuid>,
    pub parent_folder_id: Option<Uuid>,
    pub size: Option<i64>,
    pub version_label: Option<String>,
    pub metadata: Value,
    pub content: Value,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ChatDetails {
    pub title: Option<String>,
    pub profile: Option<subitems::ChatProfileEvent>,
    pub assistants: BTreeSet<String>,
    /// A ROOM's or an AGENT chat's people: principal key
    /// `user:<tenant_id>:<user_id>` to role.
    pub participants: BTreeMap<String, String>,
}

/// A chat's details from its current map (format.md, CHAT): every
/// two-segment payload is the complete map, so nothing is replayed.
fn chat_details(map: &Value) -> Result<ChatDetails, String> {
    let profile = map
        .get("chat_kind")
        .map(|_| subitems::parse_chat_profile_event(map))
        .transpose()?;
    crate::chat::check_settings(map)?;
    let assistants = match map.get("assistants") {
        None => BTreeSet::new(),
        Some(Value::Array(ids)) => ids
            .iter()
            .map(|id| {
                id.as_str()
                    .filter(|id| !id.is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| "assistants must be nonempty strings".to_string())
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err("assistants must be an array".into()),
    };
    let participants = match map.get("participants") {
        None => BTreeMap::new(),
        Some(Value::Object(entries)) => entries
            .iter()
            .map(|(key, role)| {
                let principal = key
                    .strip_prefix("user:")
                    .and_then(|rest| rest.split_once(':'))
                    .is_some_and(|(tenant, user)| !tenant.is_empty() && !user.is_empty());
                match role.as_str() {
                    Some(role @ ("OWNER" | "MEMBER" | "VIEWER")) if principal => {
                        Ok((key.clone(), role.to_string()))
                    }
                    _ => Err(format!(
                        "participant {key} is not a principal key with a role"
                    )),
                }
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err("participants must be an object".into()),
    };
    if participants.len() > crate::chat::MAX_PARTICIPANTS {
        return Err("a chat has more than 1000 participants".into());
    }
    if !participants.is_empty()
        && profile
            .as_ref()
            .is_some_and(|profile| !matches!(profile.chat_kind.as_str(), "ROOM" | "AGENT"))
    {
        return Err("only a ROOM or an AGENT chat has participants".into());
    }
    Ok(ChatDetails {
        title: None,
        profile,
        assistants,
        participants,
    })
}

/// Preserved supplemental application data; it is not executed by public replay.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AncillaryEvent {
    pub item_seq: i64,
    pub event_type: String,
    pub metadata: Option<Value>,
    pub content: Option<EventContent>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ReadableItem {
    pub projection: replica_projection::ReplicaItemProjection,
    pub chat: Option<ChatDetails>,
    pub subitems: Vec<ReadableSubitem>,
    pub latest_ref_seq: i64,
    pub data_links: Vec<subitems::ItemDataLink>,
    pub ancillary_events: Vec<AncillaryEvent>,
    pub presentation_warnings: Vec<String>,
}

pub struct ItemReader {
    item_id: ItemId,
    file_revisions: BTreeMap<i64, (String, Option<i64>)>,
    ref_seq: i64,
    data_links: BTreeMap<String, subitems::ItemDataLink>,
    ancillary_events: Vec<AncillaryEvent>,
    poisoned: bool,
    /// A subitem's creation can be erased, leaving later events nothing to act on.
    erased_subitem_creations: BTreeSet<(String, i64)>,
    erased_version_creation: bool,
    body_erased: bool,
    projection: Option<replica_projection::ReplicaItemProjection>,
    chat: Option<ChatDetails>,
    subitems: BTreeMap<(String, SubitemIdentity), ReadableSubitem>,
}

fn invalid(error: impl std::fmt::Display) -> ReadError {
    ReadError::Invalid(error.to_string())
}
fn unsupported(kind: &str, event: &str) -> ReadError {
    ReadError::Unsupported {
        item_type: kind.into(),
        event_type: event.into(),
    }
}
fn uuid(value: &Value, field: &str) -> Result<Uuid, ReadError> {
    let raw = value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("missing {field}")))?;
    Uuid::parse_str(raw).map_err(invalid)
}

impl ItemReader {
    pub fn new(item_id: ItemId) -> Self {
        Self {
            item_id,
            file_revisions: BTreeMap::new(),
            ref_seq: 0,
            data_links: BTreeMap::new(),
            ancillary_events: Vec::new(),
            poisoned: false,
            erased_subitem_creations: BTreeSet::new(),
            erased_version_creation: false,
            body_erased: false,
            projection: None,
            chat: None,
            subitems: BTreeMap::new(),
        }
    }

    pub fn for_repository(_repo_id: RepoId, item_id: ItemId) -> Self {
        Self::new(item_id)
    }

    pub fn latest_item_seq(&self) -> i64 {
        self.projection
            .as_ref()
            .map_or(0, |item| item.latest_item_seq)
    }

    /// Borrow the current projection without cloning the item's subitems.
    pub fn projection(
        &self,
    ) -> Result<Option<&replica_projection::ReplicaItemProjection>, ReadError> {
        self.ensure_readable()?;
        Ok(self.projection.as_ref())
    }

    /// Borrow CHAT configuration without cloning its transcript.
    pub fn chat_details(&self) -> Result<Option<&ChatDetails>, ReadError> {
        self.ensure_readable()?;
        Ok(self.chat.as_ref())
    }

    /// Look up a sequence-identified subitem in O(log n), without a full snapshot.
    /// UUID-identified owner refs use the separate ref ledger and are not returned.
    pub fn subitem(
        &self,
        family: &str,
        item_seq: i64,
    ) -> Result<Option<&ReadableSubitem>, ReadError> {
        self.ensure_readable()?;
        Ok(self
            .subitems
            .get(&(family.to_owned(), SubitemIdentity::Sequence(item_seq))))
    }

    /// Borrow one sequence-subitem family without cloning the full transcript.
    pub fn subitems_in_family<'a>(
        &'a self,
        family: &'a str,
    ) -> Result<impl Iterator<Item = &'a ReadableSubitem>, ReadError> {
        self.ensure_readable()?;
        Ok(self
            .subitems
            .range((family.to_owned(), SubitemIdentity::Sequence(i64::MIN))..)
            .take_while(move |((name, _), _)| name == family)
            .map(|(_, row)| row))
    }

    fn ensure_readable(&self) -> Result<(), ReadError> {
        if self.poisoned {
            return Err(invalid("reader must be discarded after an error"));
        }
        Ok(())
    }

    pub fn snapshot(&self) -> Result<ReadableItem, ReadError> {
        if self.poisoned {
            return Err(invalid("reader must be discarded after an error"));
        }
        Ok(ReadableItem {
            projection: self
                .projection
                .clone()
                .ok_or_else(|| invalid("item has no creation"))?,
            chat: self.chat.clone(),
            subitems: self.subitems.values().cloned().collect(),
            latest_ref_seq: self.ref_seq,
            data_links: self.data_links.values().cloned().collect(),
            ancillary_events: self.ancillary_events.clone(),
            presentation_warnings: if self.ancillary_events.is_empty() {
                Vec::new()
            } else {
                vec!["Supplemental workflow/revision annotations are retained without application presentation or execution.".into()]
            },
        })
    }

    pub fn apply_ref(
        &mut self,
        event: &RefEventProposal,
        ctx: RefReadContext<'_>,
    ) -> Result<(), ReadError> {
        if self.poisoned {
            return Err(invalid("reader must be discarded after an error"));
        }
        let result = self.apply_ref_inner(event, &ctx);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }
    fn apply_ref_inner(
        &mut self,
        event: &RefEventProposal,
        ctx: &RefReadContext<'_>,
    ) -> Result<(), ReadError> {
        if event.owner_item_id != self.item_id {
            return Err(invalid("ref owner mismatch"));
        }
        let kind = self
            .projection
            .as_ref()
            .map(|item| item.item_type.as_str())
            .ok_or_else(|| invalid("ref before owner creation"))?;
        if kind != "FILE" {
            return Err(unsupported(kind, &event.event_type));
        }
        let expected = self
            .ref_seq
            .checked_add(1)
            .ok_or_else(|| invalid("ref sequence overflow"))?;
        if ctx.ref_seq != expected {
            return Err(invalid("noncontiguous ref sequence"));
        }
        if let Some(verb) = event.event_type.strip_prefix("FILE_VERSION::") {
            if is_erased(&event.set_metadata) {
                self.erased_version_creation |= verb == "CREATE";
                self.ref_seq = ctx.ref_seq;
                return Ok(());
            }
            let meta = event
                .set_metadata
                .as_ref()
                .and_then(synck_vcs::metadata::MetadataRef::value)
                .ok_or_else(|| invalid("version ref metadata missing"))?;
            let id = uuid(meta, "version_id")?;
            match verb {
                "CREATE" => {
                    subitems::file_version_ref_required_kind(meta, &event.event_type)?;
                    subitems::file_version_ref_required_label_source(meta, &event.event_type)?;
                    subitems::validate_file_version_ref_description(
                        meta,
                        &event.event_type,
                        false,
                    )?;
                }
                "SET_DESCRIPTION" => {
                    subitems::validate_file_version_ref_description(meta, &event.event_type, true)?
                }
                "SET_KIND" => {
                    subitems::file_version_ref_required_kind(meta, &event.event_type)?;
                }
                "SET_LABEL_SOURCE" => {
                    subitems::file_version_ref_required_label_source(meta, &event.event_type)?;
                }
                _ => {}
            }
            if event.set_content.is_some() {
                return Err(invalid("named-version refs cannot hold content objects"));
            }
            let key = ("FILE_VERSION".into(), SubitemIdentity::Uuid(id));
            self.apply_version_descriptor(
                "FILE_VERSION",
                event,
                &ReadContext {
                    item_seq: ctx.ref_seq,
                    created_at: ctx.created_at,
                    occurred_at: None,
                    author: ctx.author,
                    committer: ctx.committer,
                },
            )?;
            if let Some(row) = self.subitems.get_mut(&key) {
                row.latest_position = ReadablePosition {
                    item_id: self.item_id.clone(),
                    ledger: HistoryLedger::Ref,
                    seq: ctx.ref_seq,
                };
                if verb == "CREATE" {
                    row.created_position = row.latest_position.clone();
                }
            }
        } else {
            return Err(unsupported("FILE", &event.event_type));
        }
        self.ref_seq = ctx.ref_seq;
        Ok(())
    }

    /// Any error poisons this reader; discard it and replay a fresh reader.
    /// This prevents observing a partial mutation without copying all accumulated state.
    pub fn apply(
        &mut self,
        event: &EventProposal,
        context: ReadContext<'_>,
    ) -> Result<(), ReadError> {
        if self.poisoned {
            return Err(invalid("reader must be discarded after an error"));
        }
        let result = self.apply_inner(event, context);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    /// Apply an event whose body object was erased. The body reads as missing,
    /// so the body an edit replaced stays hidden.
    pub fn apply_with_erased_body(
        &mut self,
        event: &EventProposal,
        context: ReadContext<'_>,
    ) -> Result<(), ReadError> {
        self.body_erased = true;
        let result = self.apply(event, context);
        self.body_erased = false;
        result
    }

    fn apply_inner(
        &mut self,
        event: &EventProposal,
        context: ReadContext<'_>,
    ) -> Result<(), ReadError> {
        if event.item_id.as_ref() != Some(&self.item_id)
            || context.item_seq != self.latest_item_seq() + 1
        {
            return Err(invalid("item identity or contiguous position mismatch"));
        }
        let kind = match &self.projection {
            Some(item) => item.item_type.as_str(),
            None => event
                .create_item
                .as_ref()
                .map(|item| item.item_type.as_str())
                .ok_or_else(|| invalid("first event must create the item"))?,
        }
        .to_string();
        if let Some(content) = &event.set_content
            && let Some(id) = content.get("body")
            && content.object("body").is_none()
            && !self.body_erased
        {
            return Err(ReadError::NeedsContent(id.clone()));
        }
        let mut projection = replica_projection::apply_replica_item_event(
            self.projection.clone(),
            self.item_id.clone(),
            context.item_seq,
            event,
            context.occurred_at.unwrap_or(context.created_at),
            context.author,
        )
        .map_err(invalid)?;
        match kind.as_str() {
            "FILE" | "FOLDER" | "CHAT" | "EMAIL" => {
                if let Some((subkind, verb)) = subitems::classify_subitem_event(&event.event_type) {
                    if subkind.owning_item_type() != kind {
                        return Err(invalid("subitem family does not match owner"));
                    }
                    self.apply_subitem(subkind, verb, event, &context)?;
                } else {
                    self.apply_owner(&kind, event, &context, &mut projection)?;
                }
            }
            _ => return Err(unsupported(&kind, &event.event_type)),
        }
        if kind == "FILE" && event.replaces_content() {
            let blob = projection
                .content_blob_id
                .clone()
                .ok_or_else(|| invalid("FILE revision has no bytes"))?;
            self.file_revisions
                .insert(context.item_seq, (blob, projection.size));
        }
        self.projection = Some(projection);
        Ok(())
    }

    fn apply_owner(
        &mut self,
        kind: &str,
        event: &EventProposal,
        _ctx: &ReadContext<'_>,
        projection: &mut replica_projection::ReplicaItemProjection,
    ) -> Result<(), ReadError> {
        let meta = event
            .set_metadata
            .as_ref()
            .and_then(synck_vcs::metadata::MetadataRef::value)
            .unwrap_or(&Value::Null);
        let erased = is_erased(&event.set_metadata);
        if matches!(
            event.event_type.as_str(),
            "ITEM::DATA_LINK::PUT" | "ITEM::DATA_LINK::DELETE"
        ) {
            if erased {
                return Ok(());
            }
            let link =
                subitems::parse_structured_data_item_link_projection(meta, &event.event_type)?;
            if event.event_type == "ITEM::DATA_LINK::PUT" {
                self.data_links.insert(link.link_key.clone(), link);
            } else {
                self.data_links.remove(&link.link_key);
            }
            return Ok(());
        }
        if matches!(
            event.event_type.as_str(),
            "FILE::REVISION_SUPPRESS" | "FILE::REVISION_UNSUPPRESS"
        ) {
            self.ancillary_events.push(AncillaryEvent {
                item_seq: _ctx.item_seq,
                event_type: event.event_type.clone(),
                metadata: event
                    .set_metadata
                    .as_ref()
                    .and_then(synck_vcs::metadata::MetadataRef::value)
                    .cloned(),
                content: event.set_content.clone(),
            });
            return Ok(());
        }
        if kind == "CHAT" {
            if !matches!(
                event.event_type.as_str(),
                "CHAT::SET_PROFILE"
                    | "CHAT::ADD_ASSISTANT"
                    | "CHAT::REMOVE_ASSISTANT"
                    | "CHAT::UPSERT_USER_PARTICIPANT"
                    | "CHAT::REMOVE_USER_PARTICIPANT"
            ) {
                require_generic_owner_event(kind, event)?;
            }
            // An erased payload leaves an empty map: no profile, assistants
            // or participants are known.
            let mut chat = chat_details(&projection.metadata_json).map_err(invalid)?;
            chat.title = (!projection.name.is_empty()).then(|| projection.name.clone());
            self.chat = Some(chat);
            return Ok(());
        }
        if kind == "FOLDER" {
            crate::chat::check_access(&projection.metadata_json).map_err(invalid)?;
        }

        require_generic_owner_event(kind, event)
    }

    fn blank(
        &self,
        family: &str,
        identity: SubitemIdentity,
        meta: Value,
        content: Value,
        ctx: &ReadContext<'_>,
    ) -> ReadableSubitem {
        ReadableSubitem {
            family: family.into(),
            identity,
            created_position: ReadablePosition {
                item_id: self.item_id.clone(),
                ledger: HistoryLedger::Item,
                seq: ctx.item_seq,
            },
            latest_position: ReadablePosition {
                item_id: self.item_id.clone(),
                ledger: HistoryLedger::Item,
                seq: ctx.item_seq,
            },
            content_position: None,
            lifecycle: SubitemLifecycle::Live,
            parent_item_seq: None,
            stable_id: None,
            created_at: ctx.created_at,
            created_by: ctx.author.into(),
            sender_id: None,
            sender_label: None,
            body: None,
            reply_to_item_seq: None,
            emoji: None,
            name: None,
            attachment_kind: None,
            blob_id: None,
            file_item_id: None,
            parent_folder_id: None,
            size: None,
            version_label: None,
            metadata: meta,
            content,
        }
    }

    fn apply_subitem(
        &mut self,
        kind: Kind,
        verb: Verb,
        event: &EventProposal,
        ctx: &ReadContext<'_>,
    ) -> Result<(), ReadError> {
        let family = kind.event_type_create().strip_suffix("::CREATE").unwrap();
        if is_erased(&event.set_metadata) {
            if verb == Verb::Create {
                self.erased_subitem_creations
                    .insert((family.into(), ctx.item_seq));
            }
            return Ok(());
        }
        let creating = verb == Verb::Create;
        if kind == Kind::ChatToolCall {
            self.check_tool_call_event(verb, event)?;
        }
        let target = if creating {
            ctx.item_seq
        } else {
            subitems::meta_get_i64(
                event
                    .set_metadata
                    .as_ref()
                    .and_then(synck_vcs::metadata::MetadataRef::value),
                "item_seq",
            )
            .ok_or_else(|| invalid("subitem mutation missing stable item_seq"))?
        };
        let key = (family.into(), SubitemIdentity::Sequence(target));
        let meta = subitems::reconstruct_subitem_meta(
            event
                .set_metadata
                .as_ref()
                .and_then(synck_vcs::metadata::MetadataRef::value),
        );
        let content = if self.body_erased {
            Value::Null
        } else {
            subitems::reconstruct_subitem_content(
                event
                    .set_metadata
                    .as_ref()
                    .and_then(synck_vcs::metadata::MetadataRef::value),
                event.set_content.as_ref(),
            )
        };
        let parent = subitems::meta_get_i64(
            event
                .set_metadata
                .as_ref()
                .and_then(synck_vcs::metadata::MetadataRef::value),
            "parent_item_seq",
        );
        let previous = self.subitems.get(&key);
        let mut row = if creating {
            if previous.is_some() {
                return Err(invalid("duplicate subitem creation"));
            }
            let mut row = self.blank(family, key.1.clone(), meta, content, ctx);
            row.parent_item_seq = parent;
            initialize_subitem(kind, &mut row, ctx)?;
            row
        } else {
            let Some(mut row) = previous.cloned() else {
                return if self
                    .erased_subitem_creations
                    .contains(&(family.to_string(), target))
                {
                    Ok(())
                } else {
                    Err(invalid("subitem mutation before creation"))
                };
            };
            update_subitem(kind, verb, &mut row, event, &meta, &content, ctx)?;
            row
        };
        if self.body_erased {
            row.body = None;
            if let Some(fields) = row.content.as_object_mut() {
                fields.remove("body");
            }
        }
        row.latest_position.seq = ctx.item_seq;
        if event.set_content.is_some()
            && matches!(verb, Verb::Create | Verb::SetContent | Verb::SetMetadata)
        {
            row.content_position = Some(row.latest_position.clone());
        }
        let removed_folder = (kind == Kind::ChatFileFolder
            && matches!(verb, Verb::Trash | Verb::Tombstone))
        .then_some(row.stable_id)
        .flatten();
        self.subitems.insert(key, row);
        if let Some(folder) = removed_folder {
            self.detach_chat_folder(folder);
        }
        Ok(())
    }

    /// A tool call is created only in an AGENT chat, which a reader checks
    /// when it knows the chat's kind. Its arguments come with its creation and
    /// its result with `SET_CONTENT`, each as the only content role.
    fn check_tool_call_event(&self, verb: Verb, event: &EventProposal) -> Result<(), ReadError> {
        if verb == Verb::Create
            && self
                .chat
                .as_ref()
                .and_then(|chat| chat.profile.as_ref())
                .is_some_and(|profile| profile.chat_kind != "AGENT")
        {
            return Err(invalid("a tool call belongs to an AGENT chat"));
        }
        let role = match verb {
            Verb::Create => Some("arguments"),
            Verb::SetContent => Some("result"),
            _ => None,
        };
        let roles = event.set_content.as_ref().map(EventContent::roles);
        let matches = match (role, roles) {
            (None, None) => true,
            (Some(role), Some(roles)) => roles.len() == 1 && roles.contains_key(role),
            _ => false,
        };
        if !matches {
            return Err(invalid(format!(
                "{} content must be {}",
                event.event_type,
                role.unwrap_or("absent")
            )));
        }
        Ok(())
    }

    fn detach_chat_folder(&mut self, folder: Uuid) {
        for row in self
            .subitems
            .values_mut()
            .filter(|row| row.parent_folder_id == Some(folder))
        {
            if row.family == "CHAT::MESSAGE.ATTACHMENT" {
                row.parent_folder_id = None;
                if let Some(meta) = row.metadata.as_object_mut() {
                    meta.remove("chat_file_folder_id");
                }
            } else if matches!(row.family.as_str(), "CHAT::FILE" | "CHAT::FILE_FOLDER")
                && row.lifecycle == SubitemLifecycle::Live
            {
                row.parent_folder_id = None;
                if let Some(name) = row.name.as_mut() {
                    let suffix = format!(" (moved-{})", row.created_position.seq);
                    if let Some((stem, extension)) = name
                        .rsplit_once('.')
                        .filter(|(stem, extension)| !stem.is_empty() && !extension.is_empty())
                    {
                        *name = format!("{stem}{suffix}.{extension}");
                    } else {
                        name.push_str(&suffix);
                    }
                }
                if let Some(meta) = row.metadata.as_object_mut() {
                    meta.insert(
                        "v2_projection_moved_from_folder_id".into(),
                        Value::String(folder.to_string()),
                    );
                }
            }
        }
    }

    fn apply_version_descriptor(
        &mut self,
        family: &str,
        event: &RefEventProposal,
        ctx: &ReadContext<'_>,
    ) -> Result<(), ReadError> {
        use synck_file_folder::file_versions as versions;
        let meta = event
            .set_metadata
            .as_ref()
            .and_then(synck_vcs::metadata::MetadataRef::value)
            .ok_or_else(|| invalid("named-version metadata missing"))?;
        let id = uuid(meta, "version_id")?;
        let owner = Uuid::parse_str(self.item_id.as_str()).expect("typed item ID");
        let key = (family.into(), SubitemIdentity::Uuid(id));
        let source = if matches!(
            event.event_type.as_str(),
            versions::VERSION_CREATE_EVENT | versions::VERSION_SET_REVISION_EVENT
        ) {
            let seq = meta
                .get("source_item_seq")
                .and_then(Value::as_i64)
                .filter(|seq| *seq > 0)
                .ok_or_else(|| invalid("named version requires source_item_seq"))?;
            Some(
                self.file_revisions
                    .get(&seq)
                    .cloned()
                    .ok_or_else(|| invalid("named version refers to missing FILE revision"))?,
            )
        } else {
            None
        };
        let mut row = if event.event_type == versions::VERSION_CREATE_EVENT {
            if self.subitems.contains_key(&key) {
                return Err(invalid("duplicate named version"));
            }
            let mut row = self.blank(family, key.1.clone(), meta.clone(), Value::Null, ctx);
            row.stable_id = Some(id);
            row.file_item_id = Some(owner);
            let (blob, size) = source.expect("CREATE resolved source");
            row.blob_id = Some(blob);
            row.size = size;
            row.body = subitems::file_version_description_from_meta(meta);
            if subitems::file_version_order_key_from_meta(meta).is_none() {
                return Err(invalid("named-version order_key missing"));
            }
            row
        } else {
            let Some(mut row) = self.subitems.get(&key).cloned() else {
                return if self.erased_version_creation {
                    Ok(())
                } else {
                    Err(invalid("named-version version before creation"))
                };
            };
            if row.file_item_id != Some(owner) {
                return Err(invalid("named-version file identity changed"));
            }
            if row.lifecycle != SubitemLifecycle::Live {
                return Err(invalid("named-version version must be live"));
            }
            match event.event_type.as_str() {
                versions::VERSION_SET_DESCRIPTION_EVENT => {
                    row.body = subitems::file_version_description_from_meta(meta)
                }
                versions::VERSION_SET_KIND_EVENT => {
                    row.metadata["kind"] =
                        Value::String(subitems::file_version_kind_from_meta(meta))
                }
                versions::VERSION_SET_LABEL_SOURCE_EVENT => {
                    row.metadata["label_source"] = Value::String(
                        versions::normalize_label_source(
                            meta.get("label_source").and_then(Value::as_str),
                        )
                        .map_err(invalid)?
                        .into(),
                    )
                }
                versions::VERSION_SET_ORDER_EVENT => {
                    row.metadata["order_key"] = Value::from(
                        subitems::file_version_order_key_from_meta(meta)
                            .ok_or_else(|| invalid("named-version order_key missing"))?,
                    )
                }
                versions::VERSION_SET_REVISION_EVENT => {
                    let (blob, size) = source.expect("replacement resolved source");
                    row.blob_id = Some(blob);
                    row.size = size;
                    if meta.get("description").is_some() {
                        row.body = subitems::file_version_description_from_meta(meta);
                    }
                    for field in [
                        "source_item_seq",
                        "source_commit_id",
                        "source_commit_event_idx",
                    ] {
                        if let Some(value) = meta.get(field).filter(|value| !value.is_null()) {
                            row.metadata[field] = value.clone();
                        } else {
                            row.metadata
                                .as_object_mut()
                                .expect("version metadata object")
                                .remove(field);
                        }
                    }
                }
                versions::VERSION_TOMBSTONE_EVENT => row.lifecycle = SubitemLifecycle::Tombstoned,
                _ => return Err(unsupported("FILE", &event.event_type)),
            }
            row
        };
        row.latest_position.seq = ctx.item_seq;
        self.subitems.insert(key, row);
        self.relabel_versions(family)
    }

    fn relabel_versions(&mut self, family: &str) -> Result<(), ReadError> {
        let mut keys = self
            .subitems
            .iter()
            .filter(|(_, row)| row.family == family && row.lifecycle == SubitemLifecycle::Live)
            .map(|(key, row)| {
                (
                    key.clone(),
                    subitems::file_version_order_key_from_meta(&row.metadata).unwrap_or(0),
                    row.created_position.seq,
                    row.stable_id,
                )
            })
            .collect::<Vec<_>>();
        keys.sort_by(|a, b| (a.1, a.2, a.3).cmp(&(b.1, b.2, b.3)));
        let (mut major, mut minor) = (0, 0);
        for (key, _, _, _) in keys {
            let row = self.subitems.get_mut(&key).expect("collected key");
            synck_file_folder::file_versions::advance_label(
                &subitems::file_version_kind_from_meta(&row.metadata),
                &mut major,
                &mut minor,
            )
            .map_err(invalid)?;
            row.version_label = Some(format!("{major}.{minor}"));
        }
        Ok(())
    }
}

fn require_generic_owner_event(kind: &str, event: &EventProposal) -> Result<(), ReadError> {
    let Some((prefix, verb)) = event.event_type.split_once("::") else {
        return Err(unsupported(kind, &event.event_type));
    };
    let tree_item = matches!(kind, "FILE" | "FOLDER");
    if prefix == kind
        && (matches!(
            verb,
            "CREATE"
                | "SET_NAME"
                | "SET_PARENT"
                | "SET_METADATA"
                | "TRASH"
                | "RESTORE"
                | "TOMBSTONE"
                | "FEDERATE"
        ) || (!tree_item && matches!(verb, "SET_LINK" | "SET_TITLE")))
    {
        return Ok(());
    }
    if kind == "FILE" && verb == "SET_CONTENT" {
        return Ok(());
    }
    Err(unsupported(kind, &event.event_type))
}
fn parse_lifecycle(value: &str) -> Result<SubitemLifecycle, ReadError> {
    match value {
        "LIVE" => Ok(SubitemLifecycle::Live),
        "TRASH" => Ok(SubitemLifecycle::Trash),
        "TOMBSTONED" => Ok(SubitemLifecycle::Tombstoned),
        "DRAFT" => Ok(SubitemLifecycle::Draft),
        "ARCHIVED" => Ok(SubitemLifecycle::Archived),
        "MERGED" => Ok(SubitemLifecycle::Merged),
        _ => Err(invalid(format!("invalid lifecycle {value}"))),
    }
}
fn lifecycle_for_event(event: &str) -> Result<SubitemLifecycle, ReadError> {
    parse_lifecycle(match event.rsplit("::").next() {
        Some("TRASH") => "TRASH",
        Some("RESTORE") => "LIVE",
        Some("TOMBSTONE") => "TOMBSTONED",
        _ => return Err(invalid("not a lifecycle event")),
    })
}

fn is_erased(metadata: &Option<synck_vcs::metadata::MetadataRef>) -> bool {
    matches!(metadata, Some(synck_vcs::metadata::MetadataRef::Absent(_)))
}

fn initialize_subitem(
    kind: Kind,
    row: &mut ReadableSubitem,
    ctx: &ReadContext<'_>,
) -> Result<(), ReadError> {
    match kind {
        Kind::ChatMessage => {
            let (sender, label, body, reply) = subitems::extract_chat_message_fields(
                ctx.author,
                ctx.committer,
                &row.metadata,
                &row.content,
            )?;
            row.sender_id = Some(sender);
            row.sender_label = label;
            row.body = Some(body);
            row.reply_to_item_seq = reply;
            crate::chat::check_message_revision(&row.metadata).map_err(invalid)?;
            row.metadata = subitems::extract_chat_message_metadata(&row.metadata);
        }
        Kind::ChatToolCall => {
            let state = crate::chat::tool_call_state(&row.metadata).map_err(invalid)?;
            if !matches!(state, "RUNNING" | "WAITING") {
                return Err(invalid("a tool call starts RUNNING or WAITING"));
            }
        }
        Kind::ChatMessageReaction => {
            row.sender_id = Some(ctx.author.into());
            row.emoji = Some(subitems::extract_chat_message_reaction_emoji(&row.content)?);
        }
        Kind::ChatAttachment => {
            let fields = subitems::extract_chat_attachment_fields(&row.metadata, &row.content)?;
            row.attachment_kind = Some(fields.kind);
            row.blob_id = fields.blob_id;
            row.file_item_id = fields.file_item_id;
            row.parent_folder_id = fields.chat_file_folder_id;
            row.size = fields.size;
        }
        Kind::EmailAttachment => {
            let (blob, meta) =
                subitems::extract_email_attachment_fields(&row.metadata, &row.content)?;
            row.blob_id = Some(blob);
            row.metadata = meta;
        }
        Kind::ChatFile => {
            let fields = subitems::extract_chat_file_fields(&row.metadata)?;
            row.stable_id = Some(fields.file_id);
            row.name = Some(fields.name);
            row.parent_folder_id = fields.parent_folder_id;
            row.file_item_id = fields.linked_file_item_id;
            row.attachment_kind = Some(fields.kind);
            row.metadata = fields.meta;
            if !row.content.is_null() {
                let content =
                    subitems::extract_chat_file_content_fields(&row.metadata, &row.content)?;
                row.blob_id = Some(content.blob_id);
                row.size = Some(content.size);
            }
        }
        Kind::ChatFileFolder => {
            let fields = subitems::extract_chat_file_folder_fields(&row.metadata)?;
            row.stable_id = Some(fields.folder_id);
            row.name = Some(fields.name);
            row.parent_folder_id = fields.parent_folder_id;
            row.metadata = fields.meta;
        }
        Kind::ChatMessageFileRef => {
            let fields =
                subitems::extract_chat_message_file_ref_fields(&row.metadata, row.parent_item_seq)?;
            row.parent_item_seq = Some(fields.parent_message_item_seq);
            row.stable_id = Some(fields.file_id);
            row.name = Some(fields.snapshot_name);
            row.metadata = fields.meta;
        }
    }
    Ok(())
}

fn update_subitem(
    kind: Kind,
    verb: Verb,
    row: &mut ReadableSubitem,
    event: &EventProposal,
    meta: &Value,
    content: &Value,
    ctx: &ReadContext<'_>,
) -> Result<(), ReadError> {
    let replacement = subitems::meta_get_json(
        event
            .set_metadata
            .as_ref()
            .and_then(synck_vcs::metadata::MetadataRef::value),
        "meta",
    );
    if matches!(verb, Verb::Trash | Verb::Restore | Verb::Tombstone) {
        row.lifecycle = lifecycle_for_event(&event.event_type)?;
        // A file restore can select a new live parent or resolve a name collision.
        // Lifecycle-only histories retain their existing metadata.
        if verb != Verb::Restore
            || !matches!(kind, Kind::ChatFile | Kind::ChatFileFolder)
            || replacement.is_none()
        {
            return Ok(());
        }
    }
    match kind {
        Kind::ChatMessage => {
            if let Some(body) = content.get("body").and_then(Value::as_str) {
                row.body = Some(body.into());
            }
            if let Some(meta) = replacement {
                crate::chat::check_message_revision(&meta).map_err(invalid)?;
                row.metadata = subitems::extract_chat_message_metadata(&meta);
            }
        }
        Kind::ChatToolCall => {
            // SET_METADATA records a decision or an end; SET_CONTENT may too.
            match replacement {
                Some(meta) => {
                    let state = crate::chat::tool_call_state(&meta).map_err(invalid)?;
                    if matches!(state, "RUNNING" | "WAITING") {
                        return Err(invalid("a tool call cannot return to RUNNING or WAITING"));
                    }
                    if ["ai_run_id", "tool", "where", "kind"]
                        .iter()
                        .any(|key| meta.get(key) != row.metadata.get(key))
                    {
                        return Err(invalid("tool call identity changed"));
                    }
                    row.metadata = meta;
                }
                None if verb == Verb::SetMetadata => {
                    return Err(invalid("tool call SET_METADATA requires its map"));
                }
                None => {}
            }
        }
        Kind::ChatMessageReaction => {
            if let Some(emoji) = content
                .get("emoji")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                row.emoji = Some(emoji.into());
            }
        }
        Kind::ChatAttachment => {
            if let Some(meta) = replacement {
                if meta
                    .get("kind")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| Some(kind) != row.attachment_kind.as_deref())
                {
                    return Err(invalid("chat attachment kind is immutable"));
                }
                row.parent_folder_id = subitems::chat_file_folder_id_from_meta(&meta)?;
                row.metadata = meta;
            }
            if !content.is_null() {
                if row.attachment_kind.as_deref() != Some("EMBEDDED")
                    || content.get("file_item_id").is_some()
                {
                    return Err(invalid(
                        "chat attachment content edit requires EMBEDDED blob",
                    ));
                }
                let blob = content
                    .get("blob_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| invalid("chat attachment blob missing"))?;
                row.blob_id = Some(blob.into());
                if let Some(size) = content.get("size").and_then(Value::as_i64) {
                    row.size = Some(size);
                }
            }
        }
        Kind::EmailAttachment => {
            if let Some(meta) = replacement {
                row.metadata = meta;
            }
        }
        Kind::ChatMessageFileRef => {
            let fields = subitems::extract_chat_message_file_ref_fields(meta, None)?;
            row.parent_item_seq = Some(fields.parent_message_item_seq);
            row.stable_id = Some(fields.file_id);
            row.name = Some(fields.snapshot_name);
            row.metadata = fields.meta;
            row.lifecycle = SubitemLifecycle::Live;
        }
        Kind::ChatFile => {
            if verb == Verb::SetContent {
                let fields = subitems::extract_chat_file_content_fields(meta, content)?;
                if row.stable_id != Some(fields.file_id) {
                    return Err(invalid("chat file identity changed"));
                }
                row.blob_id = Some(fields.blob_id);
                row.size = Some(fields.size);
            } else {
                let fields = subitems::extract_chat_file_fields(meta)?;
                if row.stable_id != Some(fields.file_id) {
                    return Err(invalid("chat file identity changed"));
                }
                row.name = Some(fields.name);
                row.parent_folder_id = fields.parent_folder_id;
                row.metadata = fields.meta;
            }
        }
        Kind::ChatFileFolder => {
            let fields = subitems::extract_chat_file_folder_fields(meta)?;
            if row.stable_id != Some(fields.folder_id) {
                return Err(invalid("chat folder identity changed"));
            }
            row.name = Some(fields.name);
            row.parent_folder_id = fields.parent_folder_id;
            row.metadata = fields.meta;
        }
    }
    if !content.is_null() && !matches!(kind, Kind::EmailAttachment) {
        if matches!(
            kind,
            Kind::ChatMessage
                | Kind::ChatMessageReaction
                | Kind::ChatAttachment
                | Kind::ChatToolCall
        ) {
            if let Some(patch) = content.as_object() {
                if !row.content.is_object() {
                    row.content = Value::Object(Default::default());
                }
                for (key, value) in patch {
                    row.content[key] = value.clone();
                }
            }
        } else {
            row.content = content.clone();
        }
    }
    row.latest_position.seq = ctx.item_seq;
    Ok(())
}

#[cfg(test)]
mod tests;
