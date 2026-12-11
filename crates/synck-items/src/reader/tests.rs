use super::*;
use serde_json::json;
use synck_vcs::types::CreateItem;

const A: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
fn now() -> DateTime<Utc> {
    "2026-10-25T12:00:00Z".parse().unwrap()
}
fn event(id: &ItemId, ty: &str, metadata: Value, content: Option<EventContent>) -> EventProposal {
    let mut event =
        EventProposal::from_fields(json!({"item_id":id,"event_type":ty,"set_metadata":metadata}))
            .unwrap();
    event.set_content = content;
    event
}

fn apply(reader: &mut ItemReader, event: &EventProposal, author: &str) {
    reader
        .apply(
            event,
            ReadContext {
                item_seq: reader.latest_item_seq() + 1,
                created_at: now(),
                occurred_at: None,
                author,
                committer: author,
            },
        )
        .unwrap();
}
fn create(kind: &str) -> (ItemReader, ItemId) {
    let id = ItemId::new();
    let mut reader = ItemReader::new(id.clone());
    let mut first = event(&id, &format!("{kind}::CREATE"), json!({}), None);
    first.create_item = Some(CreateItem {
        key: None,
        link: None,
        derived_from: None,
        item_type: kind.into(),
        name: Some("Example".into()),
        parent_folder_id: None,
    });
    apply(&mut reader, &first, "alice");
    (reader, id)
}
fn json_body(body: &str) -> Option<EventContent> {
    let object = synck_vcs::object::Object::new(body.as_bytes()).unwrap();
    let mut roles = EventContent::body(object.id(), object.payload().len() as u64);
    roles.resolve(object).unwrap();
    Some(roles)
}

fn rejected(reader: &mut ItemReader, event: &EventProposal) -> bool {
    let item_seq = reader.latest_item_seq() + 1;
    reader
        .apply(
            event,
            ReadContext {
                item_seq,
                created_at: now(),
                occurred_at: None,
                author: "alice",
                committer: "alice",
            },
        )
        .is_err()
}
fn role(name: &str, id: &str) -> Option<EventContent> {
    let entry = synck_vcs::types::ContentRef {
        id: ObjectId::parse(id).unwrap(),
        size: 9,
    };
    Some(EventContent::new(BTreeMap::from([(name.to_string(), entry)])).unwrap())
}

fn row<'a>(snapshot: &'a ReadableItem, family: &str, seq: i64) -> &'a ReadableSubitem {
    snapshot
        .subitems
        .iter()
        .find(|row| row.family == family && row.created_position.seq == seq)
        .unwrap()
}

#[test]
fn messages_keep_creation_attribution_replies_raw_text_and_replacement_metadata() {
    let (mut reader, id) = create("CHAT");
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE::CREATE",
            json!({"meta":{"sender_label":"Alice","reply_to_item_seq":17,"keep":true}}),
            json_body(" original\0🦀 "),
        ),
        "alice",
    );
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE::SET_CONTENT",
            json!({"item_seq":2,"meta":{"changed":true}}),
            json_body("edited\0body"),
        ),
        "editor",
    );
    let snapshot = reader.snapshot().unwrap();
    let message = row(&snapshot, "CHAT::MESSAGE", 2);
    assert_eq!(message.sender_id.as_deref(), Some("alice"));
    assert_eq!(message.sender_label.as_deref(), Some("Alice"));
    assert_eq!(message.reply_to_item_seq, Some(17));
    assert_eq!(message.body.as_deref(), Some("edited\0body"));
    assert_eq!(message.metadata, json!({"changed":true}));
    assert_eq!(message.content, json!({"body":"edited\0body"}));
    assert_eq!(message.created_position.seq, 2);
    assert_eq!(message.latest_position.seq, 3);
    for (verb, state) in [
        ("TRASH", SubitemLifecycle::Trash),
        ("RESTORE", SubitemLifecycle::Live),
        ("TOMBSTONE", SubitemLifecycle::Tombstoned),
    ] {
        apply(
            &mut reader,
            &event(
                &id,
                &format!("CHAT::MESSAGE::{verb}"),
                json!({"item_seq":2}),
                None,
            ),
            "editor",
        );
        assert_eq!(
            row(&reader.snapshot().unwrap(), "CHAT::MESSAGE", 2).lifecycle,
            state
        );
    }
}

#[test]
fn reactions_keep_reactor_and_attachment_kind_survives_nonobject_metadata_replacement() {
    let (mut reader, id) = create("CHAT");
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE::CREATE",
            Value::Null,
            json_body("message"),
        ),
        "alice",
    );
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE.REACTION::CREATE",
            json!({"parent_item_seq":2,"content":{"emoji":" 👍 "}}),
            None,
        ),
        "bob",
    );
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE.REACTION::SET_CONTENT",
            json!({"item_seq":3,"content":{"emoji":" ✅ "}}),
            None,
        ),
        "editor",
    );
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE.ATTACHMENT::CREATE",
            json!({"parent_item_seq":2,"meta":{"kind":"EMBEDDED","snapshot_name":"photo.png"}}),
            Some(EventContent::bytes(
                synck_vcs::types::ObjectId::parse(A).unwrap(),
                12,
            )),
        ),
        "alice",
    );
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE.ATTACHMENT::SET_METADATA",
            json!({"item_seq":5,"meta":["retained"]}),
            None,
        ),
        "editor",
    );
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE.ATTACHMENT::SET_CONTENT",
            json!({"item_seq":5}),
            Some(EventContent::bytes(
                synck_vcs::types::ObjectId::parse(B).unwrap(),
                14,
            )),
        ),
        "editor",
    );
    let snapshot = reader.snapshot().unwrap();
    let reaction = row(&snapshot, "CHAT::MESSAGE.REACTION", 3);
    assert_eq!(reaction.sender_id.as_deref(), Some("bob"));
    assert_eq!(reaction.emoji.as_deref(), Some("✅"));
    let attachment = row(&snapshot, "CHAT::MESSAGE.ATTACHMENT", 5);
    assert_eq!(attachment.attachment_kind.as_deref(), Some("EMBEDDED"));
    assert_eq!(attachment.metadata, json!(["retained"]));
    assert_eq!(attachment.blob_id.as_deref(), Some(B));
    // The size follows the content entry that replaced the bytes.
    assert_eq!(attachment.size, Some(14));
}

#[test]
fn folder_removal_detaches_attachments_and_rehomes_native_file_names() {
    let (mut reader, id) = create("CHAT");
    let folder = Uuid::now_v7();
    let file = Uuid::now_v7();
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::FILE_FOLDER::CREATE",
            json!({"meta":{"folder_id":folder,"name":"Documents"}}),
            None,
        ),
        "alice",
    );
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::FILE::CREATE",
            json!({"meta":{"file_id":file,"name":"contract.pdf","parent_folder_id":folder}}),
            None,
        ),
        "alice",
    );
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE.ATTACHMENT::CREATE",
            json!({"parent_item_seq":10,"meta":{"kind":"EMBEDDED","chat_file_folder_id":folder}}),
            Some(EventContent::bytes(
                synck_vcs::types::ObjectId::parse(A).unwrap(),
                20,
            )),
        ),
        "alice",
    );
    apply(
        &mut reader,
        &event(&id, "CHAT::FILE_FOLDER::TRASH", json!({"item_seq":2}), None),
        "alice",
    );
    let snapshot = reader.snapshot().unwrap();
    let file = row(&snapshot, "CHAT::FILE", 3);
    assert_eq!(file.name.as_deref(), Some("contract (moved-3).pdf"));
    assert_eq!(file.parent_folder_id, None);
    assert_eq!(
        file.metadata["v2_projection_moved_from_folder_id"],
        json!(folder)
    );
    let attachment = row(&snapshot, "CHAT::MESSAGE.ATTACHMENT", 4);
    assert_eq!(attachment.parent_folder_id, None);
    assert!(attachment.metadata.get("chat_file_folder_id").is_none());
}

#[test]
fn email_readers_expose_attachments_and_metadata_replacement() {
    let (mut reader, id) = create("EMAIL");
    apply(
        &mut reader,
        &event(
            &id,
            "EMAIL::ATTACHMENT::CREATE",
            json!({"meta":{"filename":"document.pdf"}}),
            Some(EventContent::bytes(
                synck_vcs::types::ObjectId::parse(A).unwrap(),
                20,
            )),
        ),
        "alice",
    );
    apply(
        &mut reader,
        &event(
            &id,
            "EMAIL::ATTACHMENT::SET_METADATA",
            json!({"item_seq":2,"meta":{"name":"renamed"}}),
            None,
        ),
        "bob",
    );
    assert_eq!(
        row(&reader.snapshot().unwrap(), "EMAIL::ATTACHMENT", 2).metadata,
        json!({"name":"renamed"})
    );
}

#[test]
fn hosted_only_native_domains_are_explicitly_unsupported() {
    for kind in [
        "TASK",
        "TASK_LIST",
        "POST",
        "TABLE",
        "DATABASE",
        "CALENDAR",
        "CALENDAR_EVENT",
        "TIME_SETTINGS",
        "TIME_BOOK",
        "TIME_ENTRY",
        "CALL",
        "CHAT_ORGANIZATION",
        "FEDERATED_MOUNT",
    ] {
        let id = ItemId::new();
        let mut reader = ItemReader::new(id.clone());
        let mut first = event(&id, &format!("{kind}::CREATE"), json!({}), None);
        first.create_item = Some(CreateItem {
            key: None,
            link: None,
            derived_from: None,
            item_type: kind.into(),
            name: Some("unsupported".into()),
            parent_folder_id: None,
        });
        let result = reader.apply(
            &first,
            ReadContext {
                item_seq: 1,
                created_at: now(),
                occurred_at: None,
                author: "author",
                committer: "author",
            },
        );
        assert!(
            matches!(result, Err(ReadError::Unsupported { .. })),
            "{kind}: {result:?}"
        );
    }
}

#[test]
fn errors_poison_only_the_typed_reader_and_do_not_modify_source_events() {
    let (mut reader, id) = create("CHAT");
    let unknown = event(
        &id,
        "CHAT::FUTURE_DOMAIN_CHANGE",
        json!({"retained":"opaque"}),
        None,
    );
    let before = synck_vcs::types::canonical_event_proposal_bytes(&unknown).unwrap();
    assert!(matches!(
        reader.apply(
            &unknown,
            ReadContext {
                item_seq: 2,
                created_at: now(),
                occurred_at: None,
                author: "alice",
                committer: "alice"
            }
        ),
        Err(ReadError::Unsupported { .. })
    ));
    assert!(reader.snapshot().is_err());
    assert_eq!(
        synck_vcs::types::canonical_event_proposal_bytes(&unknown).unwrap(),
        before
    );
    assert!(
        crate::references::event_references(&unknown)
            .unwrap()
            .objects
            .is_empty()
    );
}

#[test]
fn an_erased_payload_reads_as_missing_in_a_chat_and_its_subitems() {
    let erased = || synck_vcs::metadata::MetadataRef::Absent(ObjectId::from_digest([1; 32]));
    let (mut reader, id) = create("CHAT");
    apply(
        &mut reader,
        &event(&id, "CHAT::MESSAGE::CREATE", json!({}), json_body("first")),
        "alice",
    );
    for (event_type, metadata) in [
        ("CHAT::SET_PROFILE", json!({})),
        ("CHAT::ADD_ASSISTANT", json!({})),
        ("CHAT::UPSERT_USER_PARTICIPANT", json!({})),
        ("CHAT::MESSAGE::CREATE", json!({})),
        ("CHAT::MESSAGE::SET_CONTENT", json!({})),
    ] {
        let mut erased_event = event(&id, event_type, metadata, None);
        erased_event.set_metadata = Some(erased());
        apply(&mut reader, &erased_event, "alice");
    }
    // A later event can name what the erased payload created.
    let erased_message = reader.latest_item_seq() - 1;
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE::SET_CONTENT",
            json!({"item_seq": erased_message}),
            json_body("edited"),
        ),
        "alice",
    );
    let snapshot = reader.snapshot().unwrap();
    assert_eq!(snapshot.subitems.len(), 1);
    assert!(snapshot.chat.unwrap().profile.is_none());
}

#[test]
fn a_chat_reads_its_profile_assistants_participants_and_tool_calls() {
    let (mut reader, id) = create("CHAT");
    let alice = "user:t1:alice";
    let bob = "user:t1:bob";
    for (event_type, map) in [
        (
            "CHAT::SET_PROFILE",
            json!({"chat_kind": "ROOM", "room_key": "R"}),
        ),
        (
            "CHAT::ADD_ASSISTANT",
            json!({"chat_kind": "ROOM", "room_key": "R", "assistants": ["bot"],
                   "revision": {"assistant_id": "bot"}}),
        ),
        (
            "CHAT::UPSERT_USER_PARTICIPANT",
            json!({"chat_kind": "ROOM", "room_key": "R", "assistants": ["bot"],
                   "participants": {alice: "OWNER", bob: "MEMBER"}}),
        ),
        (
            "CHAT::REMOVE_USER_PARTICIPANT",
            json!({"chat_kind": "ROOM", "room_key": "R", "assistants": ["bot"],
                   "participants": {alice: "OWNER"},
                   "revision": {"tenant_id": "t1", "user_id": "bob"}}),
        ),
    ] {
        apply(&mut reader, &event(&id, event_type, map, None), "alice");
    }
    let chat = reader.chat_details().unwrap().unwrap();
    assert_eq!(chat.profile.as_ref().unwrap().chat_kind, "ROOM");
    assert_eq!(chat.assistants, BTreeSet::from(["bot".to_string()]));
    assert_eq!(
        chat.participants,
        BTreeMap::from([(alice.to_string(), "OWNER".to_string())])
    );
    // An event without metadata leaves the details as they are.
    let mut trash = event(&id, "CHAT::TRASH", json!({}), None);
    trash.set_metadata = None;
    trash.set_in_trash = Some(true);
    apply(&mut reader, &trash, "alice");
    assert_eq!(
        reader.chat_details().unwrap().unwrap().participants.len(),
        1
    );

    let refused = |map: Value| {
        let (mut reader, id) = create("CHAT");
        reader
            .apply(
                &event(&id, "CHAT::UPSERT_USER_PARTICIPANT", map, None),
                ReadContext {
                    item_seq: 2,
                    created_at: now(),
                    occurred_at: None,
                    author: "alice",
                    committer: "alice",
                },
            )
            .is_err()
    };
    let direct = json!({"chat_kind": "DIRECT", "human_a_principal_key": "a",
                        "human_b_principal_key": "b", "participants": {alice: "MEMBER"}});
    assert!(refused(direct), "only a ROOM has participants");
    assert!(refused(json!({"participants": {"alice": "MEMBER"}})));
    assert!(refused(json!({"participants": {alice: "ADMIN"}})));
    let crowd: serde_json::Map<String, Value> = (0..=1000)
        .map(|n| (format!("user:t1:u{n}"), json!("MEMBER")))
        .collect();
    assert!(refused(json!({"participants": crowd})));
    // A tool call belongs to an AGENT chat.
    let call = json!({"meta": {"ai_run_id": "run-1", "tool": "shell", "where": "box",
                               "kind": "READ", "state": "RUNNING"}});
    let call = event(&id, "CHAT::TOOL_CALL::CREATE", call, role("arguments", A));
    assert!(rejected(&mut reader, &call));

    // An AGENT chat: its people, a tool call decided by one of them, and the
    // AI's answer with what its turn used.
    let (mut reader, id) = create("CHAT");
    let (alice, bob) = ("user:t1:alice", "user:t1:bob");
    let profile = json!({"chat_kind": "AGENT", "assistant_id": "a1",
                         "approval_mode": "ASK_FIRST", "model": "m", "skills": ["s"],
                         "access": {}});
    let mut people = profile.clone();
    people["participants"] = json!({alice: "OWNER", bob: "MEMBER"});
    let call = json!({"ai_run_id": "run-1", "tool": "shell", "where": "box", "kind": "WRITE"});
    let with_state = |state: &str| {
        let mut meta = call.clone();
        meta["state"] = json!(state);
        meta
    };
    let mut completed = with_state("COMPLETED");
    completed["duration_ms"] = json!(120);
    let ai = json!({"meta": {"assistant_id": "a1", "ai_run_id": "run-1",
                             "revision": {"model": "m", "approval_mode": "ASK_FIRST",
                                          "input_tokens": 10, "output_tokens": 5}}});
    for (event_type, metadata, content, author) in [
        ("CHAT::SET_PROFILE", profile, None, "alice"),
        ("CHAT::UPSERT_USER_PARTICIPANT", people, None, "alice"),
        (
            "CHAT::MESSAGE::CREATE",
            json!({}),
            json_body("Tidy up"),
            "alice",
        ),
        (
            "CHAT::TOOL_CALL::CREATE",
            json!({"meta": with_state("WAITING")}),
            role("arguments", A),
            "assistant:a1",
        ),
        (
            "CHAT::TOOL_CALL::SET_METADATA",
            json!({"item_seq": 5, "meta": with_state("APPROVED")}),
            None,
            "bob",
        ),
        (
            "CHAT::TOOL_CALL::SET_CONTENT",
            json!({"item_seq": 5, "meta": completed}),
            role("result", B),
            "assistant:a1",
        ),
        (
            "CHAT::MESSAGE::CREATE",
            ai,
            json_body("Done."),
            "assistant:a1",
        ),
    ] {
        apply(
            &mut reader,
            &event(&id, event_type, metadata, content),
            author,
        );
    }
    let snapshot = reader.snapshot().unwrap();
    let chat = snapshot.chat.as_ref().unwrap();
    assert_eq!(chat.profile.as_ref().unwrap().chat_kind, "AGENT");
    assert_eq!(chat.participants.len(), 2);
    let tool = row(&snapshot, "CHAT::TOOL_CALL", 5);
    assert_eq!(tool.created_by, "assistant:a1");
    assert_eq!(tool.metadata["state"], "COMPLETED");
    assert_eq!(tool.latest_position.seq, 7);
    assert_eq!(tool.content["arguments"]["id"], A);
    assert_eq!(tool.content["result"]["id"], B);
    let answer = row(&snapshot, "CHAT::MESSAGE", 8);
    assert_eq!(answer.sender_id.as_deref(), Some("assistant:a1"));
    assert_eq!(answer.metadata["revision"]["output_tokens"], 5);

    let mut wrong = with_state("RUNNING");
    wrong["kind"] = json!("EXECUTE");
    let wrong = event(
        &id,
        "CHAT::TOOL_CALL::CREATE",
        json!({"meta": wrong}),
        role("arguments", A),
    );
    assert!(rejected(&mut reader, &wrong));
    let (mut fresh, fresh_id) = create("CHAT");
    let mode = json!({"chat_kind": "AGENT", "assistant_id": "a1", "approval_mode": "SOMETIMES"});
    assert!(rejected(
        &mut fresh,
        &event(&fresh_id, "CHAT::SET_PROFILE", mode, None)
    ));
}

#[test]
fn only_an_erased_creation_excuses_a_mutation_of_nothing() {
    let (mut reader, id) = create("CHAT");
    let mut erased = event(&id, "CHAT::MESSAGE::SET_CONTENT", json!({}), None);
    erased.set_metadata = Some(synck_vcs::metadata::MetadataRef::Absent(
        ObjectId::from_digest([1; 32]),
    ));
    apply(&mut reader, &erased, "alice");
    let result = reader.apply(
        &event(
            &id,
            "CHAT::MESSAGE::SET_CONTENT",
            json!({"item_seq": 9999}),
            json_body("x"),
        ),
        ReadContext {
            item_seq: reader.latest_item_seq() + 1,
            created_at: now(),
            occurred_at: None,
            author: "alice",
            committer: "alice",
        },
    );
    assert!(result.is_err());
}

#[test]
fn an_erased_edit_hides_the_body_it_replaced() {
    let (mut reader, id) = create("CHAT");
    apply(
        &mut reader,
        &event(&id, "CHAT::MESSAGE::CREATE", json!({}), json_body("first")),
        "alice",
    );
    let message = reader.latest_item_seq();
    let edit = event(
        &id,
        "CHAT::MESSAGE::SET_CONTENT",
        json!({"item_seq": message}),
        Some(EventContent::body(ObjectId::from_digest([2; 32]), 60)),
    );
    reader
        .apply_with_erased_body(
            &edit,
            ReadContext {
                item_seq: message + 1,
                created_at: now(),
                occurred_at: None,
                author: "alice",
                committer: "alice",
            },
        )
        .unwrap();
    let subitem = reader.snapshot().unwrap().subitems.remove(0);
    assert_eq!(subitem.body, None);
    assert!(subitem.content.get("body").is_none());
    assert_eq!(subitem.content_position.unwrap().seq, message + 1);
}

#[test]
fn an_erased_creation_excuses_only_its_own_family() {
    let (mut reader, id) = create("CHAT");
    let mut erased = event(&id, "CHAT::MESSAGE::CREATE", json!({}), None);
    erased.set_metadata = Some(synck_vcs::metadata::MetadataRef::Absent(
        ObjectId::from_digest([1; 32]),
    ));
    apply(&mut reader, &erased, "alice");
    let target = reader.latest_item_seq();
    let result = reader.apply(
        &event(
            &id,
            "CHAT::MESSAGE.REACTION::SET_CONTENT",
            json!({"item_seq": target}),
            None,
        ),
        ReadContext {
            item_seq: target + 1,
            created_at: now(),
            occurred_at: None,
            author: "alice",
            committer: "alice",
        },
    );
    assert!(result.is_err());
}

#[test]
fn a_restored_reader_still_knows_what_was_erased() {
    let (mut reader, id) = create("CHAT");
    let mut erased = event(&id, "CHAT::MESSAGE::CREATE", json!({}), None);
    erased.set_metadata = Some(synck_vcs::metadata::MetadataRef::Absent(
        ObjectId::from_digest([1; 32]),
    ));
    apply(&mut reader, &erased, "alice");
    let target = reader.latest_item_seq();
    let mut restored = ItemReader::from_cache(id.clone(), &reader.export_cache().unwrap()).unwrap();
    apply(
        &mut restored,
        &event(
            &id,
            "CHAT::MESSAGE::SET_CONTENT",
            json!({"item_seq": target}),
            json_body("edited"),
        ),
        "alice",
    );
}

#[test]
fn tree_items_have_no_title_or_link_events() {
    for (kind, event_type) in [
        ("FILE", "FILE::SET_TITLE"),
        ("FILE", "FILE::SET_LINK"),
        ("FOLDER", "FOLDER::SET_TITLE"),
    ] {
        let (mut reader, id) = create(kind);
        let result = reader.apply(
            &event(&id, event_type, json!({}), None),
            ReadContext {
                item_seq: reader.latest_item_seq() + 1,
                created_at: now(),
                occurred_at: None,
                author: "alice",
                committer: "alice",
            },
        );
        assert!(
            matches!(result, Err(ReadError::Unsupported { .. })),
            "{event_type}"
        );
    }
}

#[test]
fn supplemental_links_do_not_hide_primary_content() {
    let (mut reader, id) = create("FILE");
    apply(
        &mut reader,
        &event(
            &id,
            "FILE::SET_CONTENT",
            Value::Null,
            Some(EventContent::bytes(
                synck_vcs::types::ObjectId::parse(A).unwrap(),
                5,
            )),
        ),
        "alice",
    );
    let link = json!({"link_key":"RELATED","database_key":"DB","table_key":"PEOPLE","record_id":Uuid::now_v7(),"display_value":"Ada"});
    apply(
        &mut reader,
        &event(&id, "ITEM::DATA_LINK::PUT", link.clone(), None),
        "alice",
    );
    assert_eq!(
        reader.snapshot().unwrap().data_links[0].display_value,
        "Ada"
    );
    apply(
        &mut reader,
        &event(
            &id,
            "FILE::REVISION_SUPPRESS",
            json!({"content_item_seq":2,"reason":"retained"}),
            None,
        ),
        "alice",
    );
    let snapshot = reader.snapshot().unwrap();
    assert_eq!(snapshot.projection.content_blob_id.as_deref(), Some(A));
    assert_eq!(snapshot.ancillary_events.len(), 1);
    assert_eq!(snapshot.presentation_warnings.len(), 1);
    apply(
        &mut reader,
        &event(&id, "ITEM::DATA_LINK::DELETE", link, None),
        "alice",
    );
    assert!(reader.snapshot().unwrap().data_links.is_empty());
}

#[test]
fn owner_refs_keep_uuid_identity_and_independent_positions() {
    let (mut reader, owner) = create("FILE");
    apply(
        &mut reader,
        &event(
            &owner,
            "FILE::SET_CONTENT",
            Value::Null,
            Some(EventContent::bytes(
                synck_vcs::types::ObjectId::parse(A).unwrap(),
                7,
            )),
        ),
        "alice",
    );
    let version_id = Uuid::now_v7();
    let reference = synck_file_folder::file_versions::automatic_initial_ref_event(
        &owner,
        &version_id.to_string(),
        0,
        2,
    )
    .unwrap();
    assert!(reference.set_content.is_none());
    reader
        .apply_ref(
            &reference,
            RefReadContext {
                ref_seq: 1,
                created_at: now(),
                author: "author",
                committer: "committer",
            },
        )
        .unwrap();
    let update: synck_vcs::types::RefEventProposal =
        synck_vcs::types::RefEventProposal::from_fields(json!({
            "owner_item_id":owner,"event_type":"FILE_VERSION::SET_DESCRIPTION","base_ref_seq":1,
            "set_metadata":{"version_id":version_id,"description":"Reviewed"}
        }))
        .unwrap();
    reader
        .apply_ref(
            &update,
            RefReadContext {
                ref_seq: 2,
                created_at: now(),
                author: "editor",
                committer: "committer",
            },
        )
        .unwrap();
    apply(
        &mut reader,
        &event(
            &owner,
            "FILE::SET_CONTENT",
            Value::Null,
            Some(EventContent::bytes(
                synck_vcs::types::ObjectId::parse(B).unwrap(),
                9,
            )),
        ),
        "alice",
    );
    let retarget = synck_vcs::types::RefEventProposal::from_fields(json!({
        "owner_item_id":owner,"event_type":"FILE_VERSION::SET_REVISION","base_ref_seq":2,
        "set_metadata":{"version_id":version_id,"source_item_seq":3}
    }))
    .unwrap();
    reader
        .apply_ref(
            &retarget,
            RefReadContext {
                ref_seq: 3,
                created_at: now(),
                author: "editor",
                committer: "committer",
            },
        )
        .unwrap();
    let snapshot = reader.snapshot().unwrap();
    assert_eq!(snapshot.projection.latest_item_seq, 3);
    assert_eq!(snapshot.latest_ref_seq, 3);
    assert_eq!(snapshot.subitems.len(), 1);
    let version = &snapshot.subitems[0];
    assert_eq!(version.identity, SubitemIdentity::Uuid(version_id));
    assert_eq!(version.created_position.seq, 1);
    assert_eq!(version.latest_position.seq, 3);
    assert_eq!(version.body.as_deref(), Some("Reviewed"));
    assert_eq!(version.blob_id.as_deref(), Some(B));
    assert_eq!(version.size, Some(9));
    assert_eq!(version.metadata["source_item_seq"], json!(3));
    assert!(version.metadata.get("source_commit_event_idx").is_none());
    assert!(version.metadata.get("source_commit_id").is_none());
}

#[test]
fn reader_cache_restores_private_maps_and_continues_both_ledgers() {
    let (mut chat, chat_id) = create("CHAT");
    apply(
        &mut chat,
        &event(
            &chat_id,
            "CHAT::MESSAGE::CREATE",
            json!({}),
            json_body("before\0restart"),
        ),
        "alice",
    );
    let cache = chat.export_cache().unwrap();
    let mut restored = ItemReader::from_cache(chat_id.clone(), &cache).unwrap();
    assert_eq!(
        serde_json::to_value(chat.snapshot().unwrap()).unwrap(),
        serde_json::to_value(restored.snapshot().unwrap()).unwrap()
    );
    let edit = event(
        &chat_id,
        "CHAT::MESSAGE::SET_CONTENT",
        json!({"item_seq":2}),
        json_body("after restart"),
    );
    apply(&mut chat, &edit, "alice");
    apply(&mut restored, &edit, "alice");
    assert_eq!(
        chat.export_cache().unwrap(),
        restored.export_cache().unwrap()
    );
    let (mut file, id) = create("FILE");
    apply(
        &mut file,
        &event(
            &id,
            "FILE::SET_CONTENT",
            Value::Null,
            Some(EventContent::bytes(ObjectId::parse(A).unwrap(), 7)),
        ),
        "alice",
    );
    let mut restored = ItemReader::from_cache(id.clone(), &file.export_cache().unwrap()).unwrap();
    let reference = synck_file_folder::file_versions::automatic_initial_ref_event(
        &id,
        &Uuid::now_v7().to_string(),
        0,
        2,
    )
    .unwrap();
    for reader in [&mut file, &mut restored] {
        reader
            .apply_ref(
                &reference,
                RefReadContext {
                    ref_seq: 1,
                    created_at: now(),
                    author: "alice",
                    committer: "alice",
                },
            )
            .unwrap();
    }
    assert_eq!(
        file.export_cache().unwrap(),
        restored.export_cache().unwrap()
    );
    assert_eq!(
        restored.snapshot().unwrap().subitems[0].blob_id.as_deref(),
        Some(A)
    );
    let empty = ItemReader::new(ItemId::new());
    assert_eq!(
        ItemReader::from_cache(empty.item_id.clone(), &empty.export_cache().unwrap())
            .unwrap()
            .latest_item_seq(),
        0
    );
}
#[test]
fn a_cache_without_families_keeps_the_rest_and_ignores_absent_events_on_them() {
    const MESSAGES: [&str; 2] = ["CHAT::MESSAGE", "CHAT::MESSAGE.REACTION"];
    let absent = || synck_vcs::metadata::MetadataRef::Absent(ObjectId::from_digest([1; 32]));
    let (mut chat, id) = create("CHAT");
    let file = Uuid::now_v7();
    let mut erased = event(&id, "CHAT::MESSAGE::CREATE", json!({}), None);
    erased.set_metadata = Some(absent());
    for (event, author) in [
        (
            event(&id, "CHAT::MESSAGE::CREATE", json!({}), json_body("old")),
            "alice",
        ),
        (
            event(
                &id,
                "CHAT::MESSAGE.REACTION::CREATE",
                json!({"parent_item_seq":2,"content":{"emoji":"+1"}}),
                None,
            ),
            "bob",
        ),
        (erased, "alice"),
        (
            event(
                &id,
                "CHAT::FILE::CREATE",
                json!({"meta":{"file_id":file,"name":"a.txt"}}),
                None,
            ),
            "alice",
        ),
    ] {
        apply(&mut chat, &event, author);
    }
    let base = chat.export_cache_without(&MESSAGES).unwrap();
    let mut restored = ItemReader::from_cache(id.clone(), &base).unwrap();
    assert_eq!(restored.latest_item_seq(), 5);
    assert_eq!(
        restored
            .subitems_in_family("CHAT::MESSAGE")
            .unwrap()
            .count(),
        0
    );
    assert_eq!(
        restored.subitems_in_family("CHAT::FILE").unwrap().count(),
        1
    );

    let title = event(&id, "CHAT::SET_TITLE", json!({"title":"Renamed"}), None);
    let rename = event(
        &id,
        "CHAT::FILE::SET_METADATA",
        json!({"item_seq":5,"meta":{"file_id":file,"name":"b.txt"}}),
        None,
    );
    let edit = event(
        &id,
        "CHAT::MESSAGE::SET_CONTENT",
        json!({"item_seq":2}),
        json_body("new"),
    );
    let mut absent_edit = edit.clone();
    absent_edit.set_metadata = Some(absent());
    absent_edit.set_content = None;
    let fresh = event(&id, "CHAT::MESSAGE::CREATE", json!({}), json_body("fresh"));
    for event in [&title, &rename, &edit, &fresh] {
        apply(&mut chat, event, "alice");
    }
    for event in [&title, &rename, &absent_edit, &fresh] {
        apply(&mut restored, event, "alice");
    }
    assert_eq!(
        serde_json::to_value(chat.chat_details().unwrap()).unwrap(),
        serde_json::to_value(restored.chat_details().unwrap()).unwrap()
    );
    assert_eq!(
        serde_json::to_value(chat.subitem("CHAT::FILE", 5).unwrap()).unwrap(),
        serde_json::to_value(restored.subitem("CHAT::FILE", 5).unwrap()).unwrap()
    );
    assert_eq!(
        serde_json::to_value(chat.subitem("CHAT::MESSAGE", 9).unwrap()).unwrap(),
        serde_json::to_value(restored.subitem("CHAT::MESSAGE", 9).unwrap()).unwrap()
    );
    assert!(restored.subitem("CHAT::MESSAGE", 2).unwrap().is_none());
    // Only an absent event may name a dropped row.
    assert!(
        restored
            .apply(
                &edit,
                ReadContext {
                    item_seq: 10,
                    created_at: now(),
                    occurred_at: None,
                    author: "alice",
                    committer: "alice",
                },
            )
            .is_err()
    );
}

#[test]
fn reader_cache_rejects_damage_wrong_identity_version_and_poison() {
    let (mut reader, id) = create("CHAT");
    let cache = reader.export_cache().unwrap();
    assert!(ItemReader::from_cache(ItemId::new(), &cache).is_err());
    let mut parsed: Value = serde_json::from_slice(&cache).unwrap();
    parsed["state"]["ref_seq"] = 1.into();
    assert!(ItemReader::from_cache(id.clone(), &serde_json::to_vec(&parsed).unwrap()).is_err());
    let mut parsed: Value = serde_json::from_slice(&cache).unwrap();
    assert_eq!(parsed["version"], 7);
    parsed["version"] = 6.into();
    assert!(ItemReader::from_cache(id.clone(), &serde_json::to_vec(&parsed).unwrap()).is_err());
    assert!(ItemReader::from_cache(id.clone(), &cache[..cache.len() / 2]).is_err());
    let bad = event(
        &id,
        "CHAT::MESSAGE::SET_CONTENT",
        json!({"item_seq":999}),
        json_body("missing"),
    );
    assert!(
        reader
            .apply(
                &bad,
                ReadContext {
                    item_seq: 2,
                    created_at: now(),
                    occurred_at: None,
                    author: "alice",
                    committer: "alice"
                }
            )
            .is_err()
    );
    assert!(reader.export_cache().is_err());
}

#[test]
fn borrowed_reader_queries_match_snapshot_without_transcript_clones() {
    let (mut reader, id) = create("CHAT");
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::MESSAGE::CREATE",
            json!({}),
            json_body("message"),
        ),
        "alice",
    );
    let snapshot = reader.snapshot().unwrap();
    assert_eq!(
        serde_json::to_value(reader.projection().unwrap()).unwrap(),
        serde_json::to_value(&snapshot.projection).unwrap()
    );
    assert_eq!(
        serde_json::to_value(reader.chat_details().unwrap()).unwrap(),
        serde_json::to_value(&snapshot.chat).unwrap()
    );
    assert_eq!(
        serde_json::to_value(reader.subitem("CHAT::MESSAGE", 2).unwrap()).unwrap(),
        serde_json::to_value(&snapshot.subitems[0]).unwrap()
    );
    assert!(reader.subitem("CHAT::REACTION", 2).unwrap().is_none());
    assert!(reader.subitem("CHAT::MESSAGE", 99).unwrap().is_none());
    let bad = event(
        &id,
        "CHAT::MESSAGE::SET_CONTENT",
        json!({"item_seq":999}),
        json_body("missing"),
    );
    assert!(
        reader
            .apply(
                &bad,
                ReadContext {
                    item_seq: 3,
                    created_at: now(),
                    occurred_at: None,
                    author: "alice",
                    committer: "alice"
                }
            )
            .is_err()
    );
    assert!(reader.projection().is_err());
    assert!(reader.chat_details().is_err());
    assert!(reader.subitem("CHAT::MESSAGE", 2).is_err());
}

#[test]
fn chat_file_content_head_survives_rename_lifecycle_and_cache() {
    let (mut reader, id) = create("CHAT");
    let file = Uuid::now_v7();
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::FILE::CREATE",
            json!({"meta":{"file_id":file,"name":"Draft.docx"}}),
            None,
        ),
        "alice",
    );
    assert!(
        reader
            .subitem("CHAT::FILE", 2)
            .unwrap()
            .unwrap()
            .content_position
            .is_none()
    );
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::FILE::SET_CONTENT",
            json!({"item_seq":2,"meta":{"file_id":file}}),
            Some(EventContent::bytes(ObjectId::parse(A).unwrap(), 12)),
        ),
        "alice",
    );
    apply(
        &mut reader,
        &event(
            &id,
            "CHAT::FILE::SET_METADATA",
            json!({"item_seq":2,"meta":{"file_id":file,"name":"Reviewed.docx"}}),
            None,
        ),
        "alice",
    );
    apply(
        &mut reader,
        &event(&id, "CHAT::FILE::TRASH", json!({"item_seq":2}), None),
        "alice",
    );
    let row = reader.subitem("CHAT::FILE", 2).unwrap().unwrap();
    assert_eq!(row.latest_position.seq, 5);
    assert_eq!(row.content_position.as_ref().unwrap().seq, 3);
    let restored = ItemReader::from_cache(id, &reader.export_cache().unwrap()).unwrap();
    assert_eq!(
        restored.subitems_in_family("CHAT::FILE").unwrap().count(),
        1
    );
    assert_eq!(
        restored
            .subitems_in_family("CHAT::MESSAGE")
            .unwrap()
            .count(),
        0
    );
    assert_eq!(
        restored
            .subitem("CHAT::FILE", 2)
            .unwrap()
            .unwrap()
            .content_position
            .as_ref()
            .unwrap()
            .seq,
        3
    );
}

#[test]
fn chat_file_restore_applies_destination_metadata() {
    for (family, key) in [
        ("CHAT::FILE", "file_id"),
        ("CHAT::FILE_FOLDER", "folder_id"),
    ] {
        let (mut reader, id) = create("CHAT");
        let item = Uuid::now_v7();
        let parent = Uuid::now_v7();
        let mut original = json!({"name":"Original"});
        original[key] = json!(item);
        apply(
            &mut reader,
            &event(
                &id,
                &format!("{family}::CREATE"),
                json!({"meta":original}),
                None,
            ),
            "alice",
        );
        apply(
            &mut reader,
            &event(
                &id,
                &format!("{family}::TRASH"),
                json!({"item_seq":2}),
                None,
            ),
            "alice",
        );
        let mut replacement = json!({"name":"Restored", "parent_folder_id":parent});
        replacement[key] = json!(item);
        apply(
            &mut reader,
            &event(
                &id,
                &format!("{family}::RESTORE"),
                json!({"item_seq":2,"meta":replacement}),
                None,
            ),
            "alice",
        );
        let row = reader.subitem(family, 2).unwrap().unwrap();
        assert_eq!(row.lifecycle, SubitemLifecycle::Live);
        assert_eq!(row.name.as_deref(), Some("Restored"));
        assert_eq!(row.parent_folder_id, Some(parent));
        assert!(row.content_position.is_none());
        apply(
            &mut reader,
            &event(
                &id,
                &format!("{family}::TRASH"),
                json!({"item_seq":2}),
                None,
            ),
            "alice",
        );
        apply(
            &mut reader,
            &event(
                &id,
                &format!("{family}::RESTORE"),
                json!({"item_seq":2}),
                None,
            ),
            "alice",
        );
        let row = reader.subitem(family, 2).unwrap().unwrap();
        assert_eq!(row.name.as_deref(), Some("Restored"));
        assert_eq!(row.parent_folder_id, Some(parent));
    }
}

#[test]
fn exported_subitem_redaction_keeps_the_source_reader_unchanged() {
    let (mut chat, id) = create("CHAT");
    let file = Uuid::now_v7();
    apply(
        &mut chat,
        &event(
            &id,
            "CHAT::FILE::CREATE",
            json!({"meta":{"file_id":file,"name":"photo.jpg"},"content":{"blob_id":"sha256:1111111111111111111111111111111111111111111111111111111111111111","size":1,"photo":{"latitude_e7":12},"preview_content_id":"opaque"}}),
            None,
        ),
        "alice",
    );
    let bytes = chat
        .export_cache_map_subitems(&[], |row| {
            if row.family == "CHAT::FILE" {
                if let Some(content) = row.content.as_object_mut() {
                    content.remove("photo");
                    content.remove("preview_content_id");
                }
            }
        })
        .unwrap();
    let restored = ItemReader::from_cache(id, &bytes).unwrap();
    let source = chat
        .subitems_in_family("CHAT::FILE")
        .unwrap()
        .next()
        .unwrap();
    let redacted = restored
        .subitems_in_family("CHAT::FILE")
        .unwrap()
        .next()
        .unwrap();
    assert_eq!(source.content["photo"]["latitude_e7"], 12);
    assert!(redacted.content.get("photo").is_none());
    assert!(redacted.content.get("preview_content_id").is_none());
    assert_eq!(
        redacted.content_position.as_ref().map(|v| v.seq),
        source.content_position.as_ref().map(|v| v.seq)
    );
}
