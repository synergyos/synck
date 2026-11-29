use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Router;
use axum::http::{Method, StatusCode};
use synck_local::server::Server;
use synck_local::server::tokens::{self, Access};
use synck_sync::{
    Capabilities, ItemHead, ObjectRequest, PageAck, ProposalPage, ProposalRecord, Receipt, Refusal,
    SubmitRequest, SubmitResult, decode,
};
use synck_vcs::content::EventContent;
use synck_vcs::types::{EventProposal, ItemId, ObjectId, RefEventProposal};

use super::common::{
    create_file, object_id, pack, refusal, send, submit_result, upload, wire, with_metadata,
};

#[tokio::test]
async fn proposals_stage_check_objects_and_return_one_receipt() {
    let parent = tempfile::tempdir().unwrap();
    let state = parent.path().join("state");
    synck_local::server::init(&state).unwrap();
    let root = parent.path().join("personal");
    let repo_id = synck_local::init(&root, "owner").await.unwrap();
    let writer = tokens::add(&state, "laptop", Access::Write, &[repo_id.clone()]).unwrap();
    let reader = tokens::add(&state, "phone", Access::Read, &[repo_id.clone()]).unwrap();
    let router =
        synck_local::server::router(Arc::new(Server::open(&state, &[root.clone()]).unwrap()));
    let sync = format!("/v2/repositories/{}/sync", repo_id.as_str());

    let (_, body) = send(
        &router,
        Method::GET,
        &format!("{sync}/capabilities"),
        &reader,
        vec![],
    )
    .await;
    let repository = decode::<Capabilities>(&body).unwrap().latest.repository;
    let (a, mut event) = create_file(&repo_id, "a.txt", b"hello");
    let (metadata_id, metadata) = with_metadata(&mut event);
    let objects = format!("{sync}/objects");
    let (pages, request) = upload(&repository, "op-1", vec![ProposalRecord::Item(event)]);
    let page_uri = format!("{sync}/uploads/op-1/pages/0");
    let page = wire(&pages[0]);
    let submission = wire(&request);

    let (status, body) = send(
        &router,
        Method::POST,
        &format!("{sync}/proposals"),
        &writer,
        submission.clone(),
    )
    .await;
    assert_eq!(
        (status, refusal(&body)),
        (StatusCode::GONE, Refusal::UploadExpired)
    );
    assert_eq!(
        send(&router, Method::PUT, &page_uri, &reader, page.clone())
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    let (status, body) = send(&router, Method::PUT, &page_uri, &writer, page.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let ack: PageAck = decode(&body).unwrap();
    assert_eq!(ack.next_offset, 1);
    // A retry gets the same acknowledgement; other contents at that offset do not.
    let (status, body) = send(&router, Method::PUT, &page_uri, &writer, page).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decode::<PageAck>(&body).unwrap().expires_at, ack.expires_at);
    let (_, other) = create_file(&repo_id, "other.txt", b"hello");
    let mut changed = pages[0].clone();
    changed.records = vec![ProposalRecord::Item(other)];
    let changed = wire(&changed);
    assert_eq!(
        send(&router, Method::PUT, &page_uri, &writer, changed)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );

    let (status, body) = send(
        &router,
        Method::POST,
        &format!("{sync}/proposals"),
        &writer,
        submission.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let Refusal::ObjectsMissing(missing) = refusal(&body) else {
        panic!("not OBJECTS_MISSING");
    };
    assert_eq!(missing.len(), 2);
    assert!(missing.contains(&metadata_id));
    // Metadata arrives as an object and is installed when the commit is.
    assert_eq!(
        send(
            &router,
            Method::PUT,
            &objects,
            &writer,
            pack(&[(metadata_id.clone(), &metadata)])
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );

    let hello = object_id(b"hello");
    for refused in [pack(&[(hello.clone(), b"other")]), Vec::new()] {
        let (status, body) = send(&router, Method::PUT, &objects, &writer, refused).await;
        assert_eq!(
            (status, refusal(&body)),
            (StatusCode::BAD_REQUEST, Refusal::Invalid)
        );
    }
    assert_eq!(
        send(
            &router,
            Method::PUT,
            &objects,
            &reader,
            pack(&[(hello.clone(), b"hello")])
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(
            &router,
            Method::PUT,
            &objects,
            &writer,
            pack(&[(hello.clone(), b"hello")])
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    let fetch = |ids: Vec<synck_vcs::types::ObjectId>| {
        send(
            &router,
            Method::POST,
            &objects,
            &reader,
            wire(&ObjectRequest { objects: ids }),
        )
    };
    let (status, body) = fetch(vec![hello.clone()]).await;
    assert_eq!(
        (status, body),
        (StatusCode::OK, pack(&[(hello.clone(), b"hello")]))
    );
    let (status, body) = fetch(vec![hello.clone(), object_id(b"absent")]).await;
    assert_eq!(
        (status, refusal(&body)),
        (StatusCode::NOT_FOUND, Refusal::ObjectMissing)
    );
    // A trailing byte is refused like any malformed message.
    let mut trailing = submission.clone();
    trailing.push(0);
    let (status, body) = send(
        &router,
        Method::POST,
        &format!("{sync}/proposals"),
        &writer,
        trailing,
    )
    .await;
    assert_eq!(
        (status, refusal(&body)),
        (StatusCode::BAD_REQUEST, Refusal::Invalid)
    );

    let (status, body) = send(
        &router,
        Method::POST,
        &format!("{sync}/proposals"),
        &writer,
        submission.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let SubmitResult::Accepted { receipt } = submit_result(&body) else {
        panic!("not accepted");
    };
    receipt.validate_for(&request).unwrap();
    assert_eq!(receipt.published.as_ref().unwrap().repo_seq, 2);
    // Its metadata is served from history now.
    let (status, body) = fetch(vec![metadata_id.clone()]).await;
    assert_eq!(
        (status, body),
        (StatusCode::OK, pack(&[(metadata_id, &metadata)]))
    );
    // Retried after its pages are gone, the submission gets the same receipt.
    let (_, body) = send(
        &router,
        Method::POST,
        &format!("{sync}/proposals"),
        &writer,
        submission,
    )
    .await;
    let SubmitResult::Accepted { receipt: again } = submit_result(&body) else {
        panic!("retry not accepted");
    };
    assert_eq!(again.commit_id, receipt.commit_id);
    let (status, body) = send(
        &router,
        Method::GET,
        &format!("{sync}/receipts/op-1"),
        &writer,
        vec![],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let stored: Receipt = decode(&body).unwrap();
    stored.validate_for(&request).unwrap();
    assert_eq!(stored.accepted_at, receipt.accepted_at);
    // Operations belong to their writer.
    for (token, operation) in [(&reader, "op-1"), (&writer, "op-2")] {
        let uri = format!("{sync}/receipts/{operation}");
        let (status, _) = send(&router, Method::GET, &uri, token, vec![]).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    let (_, body) = send(
        &router,
        Method::GET,
        &format!("{sync}/capabilities"),
        &reader,
        vec![],
    )
    .await;
    assert_eq!(decode::<Capabilities>(&body).unwrap().latest.repo_seq, 2);

    // A head guard that no longer holds is a conflict, never a merge.
    let (b, event) = create_file(&repo_id, "b.txt", b"hello");
    let guard = ItemHead {
        item_id: a.clone(),
        head_seq: 5,
    };
    let (pages, request) = upload(
        &repository,
        "op-2",
        vec![ProposalRecord::Item(event), ProposalRecord::Guard(guard)],
    );
    for page in &pages {
        let uri = format!("{sync}/uploads/op-2/pages/{}", page.offset);
        assert_eq!(
            send(&router, Method::PUT, &uri, &writer, wire(page))
                .await
                .0,
            StatusCode::OK
        );
    }
    let (_, body) = send(
        &router,
        Method::POST,
        &format!("{sync}/proposals"),
        &writer,
        wire(&request),
    )
    .await;
    let SubmitResult::Conflict { items } = submit_result(&body) else {
        panic!("not a conflict");
    };
    let heads: BTreeMap<ItemId, i64> = items
        .into_iter()
        .map(|head| (head.item_id, head.head_seq))
        .collect();
    assert_eq!(heads, BTreeMap::from([(a, 1), (b, 0)]));
}

#[tokio::test]
async fn an_upload_continues_after_a_restart() {
    let parent = tempfile::tempdir().unwrap();
    let state = parent.path().join("state");
    synck_local::server::init(&state).unwrap();
    let root = parent.path().join("personal");
    let repo_id = synck_local::init(&root, "owner").await.unwrap();
    let writer = tokens::add(&state, "laptop", Access::Write, &[repo_id.clone()]).unwrap();
    let sync = format!("/v2/repositories/{}/sync", repo_id.as_str());
    let open =
        || synck_local::server::router(Arc::new(Server::open(&state, &[root.clone()]).unwrap()));

    let router = open();
    let (_, body) = send(
        &router,
        Method::GET,
        &format!("{sync}/capabilities"),
        &writer,
        vec![],
    )
    .await;
    let repository = decode::<Capabilities>(&body).unwrap().latest.repository;
    let events = ["c.txt", "d.txt"].map(|name| create_file(&repo_id, name, b"two files").1);
    let objects = [(object_id(b"two files"), b"two files".as_slice())];
    assert_eq!(
        send(
            &router,
            Method::PUT,
            &format!("{sync}/objects"),
            &writer,
            pack(&objects)
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    let records = events.map(ProposalRecord::Item).to_vec();
    let (pages, request) = upload(&repository, "op-1", records);
    let put = |router: Router, page: ProposalPage| {
        let uri = format!("{sync}/uploads/op-1/pages/{}", page.offset);
        let writer = writer.clone();
        async move {
            send(&router, Method::PUT, &uri, &writer, wire(&page))
                .await
                .0
        }
    };
    assert_eq!(put(router.clone(), pages[0].clone()).await, StatusCode::OK);
    drop(router);

    let router = open();
    assert_eq!(put(router.clone(), pages[1].clone()).await, StatusCode::OK);
    let (status, body) = send(
        &router,
        Method::POST,
        &format!("{sync}/proposals"),
        &writer,
        wire(&request),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(matches!(
        submit_result(&body),
        SubmitResult::Accepted { .. }
    ));
}

#[tokio::test]
async fn repository_head_fences_new_child_phantoms_and_replays_accepted_requests() {
    use synck_sync::{RepositoryIdentity, SubmitRequest};
    async fn stage(
        router: &Router,
        sync: &str,
        writer: &str,
        repository: &RepositoryIdentity,
        operation: &str,
        name: &str,
        head: Option<u64>,
    ) -> SubmitRequest {
        let (_, event) = create_file(&repository.repo_id, name, b"body");
        let (pages, mut request) = upload(repository, operation, vec![ProposalRecord::Item(event)]);
        request.repository_head = head;
        let objects = pack(&[(object_id(b"body"), b"body")]);
        assert_eq!(
            send(
                router,
                Method::PUT,
                &format!("{sync}/objects"),
                writer,
                objects
            )
            .await
            .0,
            StatusCode::NO_CONTENT
        );
        for page in pages {
            assert_eq!(
                send(
                    router,
                    Method::PUT,
                    &format!("{sync}/uploads/{operation}/pages/{}", page.offset),
                    writer,
                    wire(&page)
                )
                .await
                .0,
                StatusCode::OK
            );
        }
        request
    }
    async fn submit(
        router: &Router,
        sync: &str,
        writer: &str,
        request: &SubmitRequest,
    ) -> SubmitResult {
        let (status, body) = send(
            router,
            Method::POST,
            &format!("{sync}/proposals"),
            writer,
            wire(request),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        submit_result(&body)
    }
    let parent = tempfile::tempdir().unwrap();
    let state = parent.path().join("state");
    synck_local::server::init(&state).unwrap();
    let root = parent.path().join("repository");
    let repo_id = synck_local::init(&root, "owner").await.unwrap();
    let writer = tokens::add(&state, "writer", Access::Write, &[repo_id.clone()]).unwrap();
    let router = synck_local::server::router(Arc::new(Server::open(&state, &[root]).unwrap()));
    let sync = format!("/v2/repositories/{repo_id}/sync");
    let (_, raw) = send(
        &router,
        Method::GET,
        &format!("{sync}/capabilities"),
        &writer,
        vec![],
    )
    .await;
    let caps: Capabilities = decode(&raw).unwrap();
    let repository = caps.latest.repository.clone();
    let stale = stage(
        &router,
        &sync,
        &writer,
        &repository,
        "stale-absence",
        "parent-change",
        Some(caps.latest.repo_seq),
    )
    .await;
    let child = stage(
        &router,
        &sync,
        &writer,
        &repository,
        "new-child",
        "child",
        None,
    )
    .await;
    let SubmitResult::Accepted {
        receipt: child_receipt,
    } = submit(&router, &sync, &writer, &child).await
    else {
        panic!("child rejected")
    };
    assert!(matches!(
        submit(&router, &sync, &writer, &stale).await,
        SubmitResult::Conflict { .. }
    ));
    let mut rebound = stale.clone();
    rebound.repository_head = Some(child_receipt.published.as_ref().unwrap().repo_seq);
    let SubmitResult::Accepted {
        receipt: rebound_receipt,
    } = submit(&router, &sync, &writer, &rebound).await
    else {
        panic!("an unaccepted request reserved its operation")
    };
    let guarded = stage(
        &router,
        &sync,
        &writer,
        &repository,
        "guarded",
        "guarded",
        Some(rebound_receipt.published.unwrap().repo_seq),
    )
    .await;
    let SubmitResult::Accepted { receipt } = submit(&router, &sync, &writer, &guarded).await else {
        panic!("guarded request rejected")
    };
    let mut different = guarded.clone();
    different.repository_head = None;
    let (status, body) = send(
        &router,
        Method::POST,
        &format!("{sync}/proposals"),
        &writer,
        wire(&different),
    )
    .await;
    assert_eq!(
        (status, refusal(&body)),
        (StatusCode::CONFLICT, Refusal::OperationReused)
    );
    let next = stage(&router, &sync, &writer, &repository, "later", "later", None).await;
    assert!(matches!(
        submit(&router, &sync, &writer, &next).await,
        SubmitResult::Accepted { .. }
    ));
    let SubmitResult::Accepted { receipt: replay } =
        submit(&router, &sync, &writer, &guarded).await
    else {
        panic!("accepted retry hit stale head fence")
    };
    assert_eq!(replay.commit_id, receipt.commit_id);
    assert_eq!(replay.accepted_at, receipt.accepted_at);
}

struct WriteFixture {
    _parent: tempfile::TempDir,
    state: std::path::PathBuf,
    root: std::path::PathBuf,
    router: Router,
    sync: String,
    writer: String,
    repository: synck_sync::RepositoryIdentity,
}

impl WriteFixture {
    async fn new() -> Self {
        let parent = tempfile::tempdir().unwrap();
        let state = parent.path().join("state");
        synck_local::server::init(&state).unwrap();
        let root = parent.path().join("repository");
        let repo_id = synck_local::init(&root, "owner").await.unwrap();
        let writer = tokens::add(&state, "writer", Access::Write, &[repo_id.clone()]).unwrap();
        let server = Server::open(&state, &[root.clone()]).unwrap();
        let repository = server.repositories().next().unwrap().identity().unwrap();
        Self {
            _parent: parent,
            state,
            root,
            router: synck_local::server::router(Arc::new(server)),
            sync: format!("/v2/repositories/{repo_id}/sync"),
            writer,
            repository,
        }
    }

    async fn send(&self, method: Method, suffix: &str, body: Vec<u8>) -> (StatusCode, Vec<u8>) {
        send(
            &self.router,
            method,
            &format!("{}{suffix}", self.sync),
            &self.writer,
            body,
        )
        .await
    }

    async fn put_objects(&self, objects: &[(ObjectId, &[u8])]) {
        assert_eq!(
            self.send(Method::PUT, "/objects", pack(objects)).await.0,
            StatusCode::NO_CONTENT
        );
    }

    async fn stage(&self, operation: &str, records: Vec<ProposalRecord>) -> SubmitRequest {
        let (pages, request) = upload(&self.repository, operation, records);
        for page in pages {
            let path = format!("/uploads/{operation}/pages/{}", page.offset);
            assert_eq!(
                self.send(Method::PUT, &path, wire(&page)).await.0,
                StatusCode::OK
            );
        }
        request
    }

    async fn submit(&self, request: &SubmitRequest) -> (StatusCode, Vec<u8>) {
        self.send(Method::POST, "/proposals", wire(request)).await
    }

    async fn commit(&self, operation: &str, events: Vec<EventProposal>) -> SubmitResult {
        let request = self
            .stage(
                operation,
                events.into_iter().map(ProposalRecord::Item).collect(),
            )
            .await;
        let (status, body) = self.submit(&request).await;
        assert_eq!(status, StatusCode::OK, "{operation}: {:?}", refusal(&body));
        submit_result(&body)
    }
}

/// An event from its JSON fields.
fn event(fields: serde_json::Value) -> EventProposal {
    serde_json::from_value(fields).unwrap()
}

#[tokio::test]
async fn content_objects_are_checked_in_every_form_they_are_named() {
    let fixture = WriteFixture::new().await;
    // Plain bytes, not a salted frame: valid only where a role selects PLAIN.
    let bytes = b"plain file contents";
    let id = object_id(bytes);
    fixture.put_objects(&[(id.clone(), bytes)]).await;
    let (file, create) = create_file(&fixture.repository.repo_id, "file", bytes);
    let (_, other) = create_file(&fixture.repository.repo_id, "other", bytes);
    let body = EventContent::body(id, bytes.len() as u64);
    let reference = RefEventProposal {
        owner_item_id: file,
        event_type: "FILE_VERSION::CREATE".into(),
        set_metadata: None,
        set_content: Some(body.clone()),
        base_ref_seq: 0,
    };
    let note = event(serde_json::json!({
        "item_id": ItemId::new(),
        "event_type": "NOTE::CREATE",
        "create_item": {"item_type": "NOTE"},
        "set_content": body,
    }));
    let mut statuses = Vec::new();
    for (operation, records) in [
        (
            "ref-form",
            vec![ProposalRecord::Item(create), ProposalRecord::Ref(reference)],
        ),
        (
            "item-forms",
            vec![ProposalRecord::Item(note), ProposalRecord::Item(other)],
        ),
    ] {
        let request = fixture.stage(operation, records).await;
        statuses.push(fixture.submit(&request).await.0);
    }
    assert_eq!(statuses, [StatusCode::BAD_REQUEST; 2]);
    synck_local::portable::PortableRepository::open_for_read(&fixture.root)
        .unwrap()
        .verify()
        .await
        .unwrap();
}

#[tokio::test]
async fn folder_trash_conflicts_with_a_child_added_since() {
    let fixture = WriteFixture::new().await;
    let folder = ItemId::new();
    let created = fixture
        .commit(
            "folder",
            vec![event(serde_json::json!({
                "item_id": folder,
                "event_type": "FOLDER::CREATE",
                "create_item": {"item_type": "FOLDER", "name": "folder"},
            }))],
        )
        .await;
    assert!(matches!(created, SubmitResult::Accepted { .. }));
    let trash = event(serde_json::json!({
        "item_id": folder,
        "event_type": "FOLDER::TRASH",
        "set_in_trash": true,
        "base_seq": 1,
    }));
    // The trash was planned before another writer added a file to the folder.
    fixture.put_objects(&[(object_id(b""), b"")]).await;
    let (child, mut create) = create_file(&fixture.repository.repo_id, "child", b"");
    create.create_item.as_mut().unwrap().parent_folder_id = Some(folder.clone());
    let added = fixture.commit("child", vec![create]).await;
    assert!(matches!(added, SubmitResult::Accepted { .. }));
    let SubmitResult::Conflict { items } = fixture.commit("trash", vec![trash.clone()]).await
    else {
        panic!("a trash left a live file in a trashed folder")
    };
    let heads: Vec<_> = items
        .into_iter()
        .map(|head| (head.item_id, head.head_seq))
        .collect();
    assert_eq!(heads, [(folder.clone(), 1)]);
    // A file moved out leaves with the trash.
    let moved = event(serde_json::json!({
        "item_id": child,
        "event_type": "FILE::SET_PARENT",
        "set_parent": null,
        "base_seq": 1,
    }));
    assert!(moved.set_parent == Some(None));
    let together = fixture.commit("move-and-trash", vec![moved, trash]).await;
    assert!(matches!(together, SubmitResult::Accepted { .. }));
}

#[tokio::test]
async fn folder_trash_admission_checks_the_final_tree() {
    let fixture = WriteFixture::new().await;
    let folder = |name: &str| {
        let item_id = ItemId::new();
        let create = event(serde_json::json!({
            "item_id": item_id,
            "event_type": "FOLDER::CREATE",
            "create_item": {"item_type": "FOLDER", "name": name},
        }));
        (item_id, create)
    };
    let (kept, create_kept) = folder("kept");
    let (empty, create_empty) = folder("empty");
    fixture.put_objects(&[(object_id(b""), b"")]).await;
    let (_, mut child) = create_file(&fixture.repository.repo_id, "child", b"");
    child.create_item.as_mut().unwrap().parent_folder_id = Some(kept.clone());
    let created = fixture
        .commit("folders", vec![create_kept, create_empty, child])
        .await;
    assert!(matches!(created, SubmitResult::Accepted { .. }));

    // Trashed and restored in one commit, the folder ends live with its child.
    let trash = |item_id: &ItemId| {
        event(serde_json::json!({
            "item_id": item_id,
            "event_type": "FOLDER::TRASH",
            "set_in_trash": true,
            "base_seq": 1,
        }))
    };
    let restore = event(serde_json::json!({
        "item_id": kept,
        "event_type": "FOLDER::RESTORE",
        "set_in_trash": false,
        "base_seq": 1,
    }));
    let round_trip = fixture
        .commit("trash-and-restore", vec![trash(&kept), restore])
        .await;
    assert!(
        matches!(round_trip, SubmitResult::Accepted { .. }),
        "{round_trip:?}"
    );

    // A note created in the folder the same commit trashes stays live there.
    let note = event(serde_json::json!({
        "item_id": ItemId::new(),
        "event_type": "NOTE::CREATE",
        "create_item": {"item_type": "NOTE", "name": "note", "parent_folder_id": empty},
    }));
    let left = fixture
        .commit("trash-with-note", vec![trash(&empty), note])
        .await;
    assert!(matches!(left, SubmitResult::Conflict { .. }), "{left:?}");
}

#[tokio::test]
async fn proposal_operations_are_scoped_to_the_writer() {
    let fixture = WriteFixture::new().await;
    let second = tokens::add(
        &fixture.state,
        "second",
        Access::Write,
        &[fixture.repository.repo_id.clone()],
    )
    .unwrap();
    fixture.put_objects(&[(object_id(b""), b"")]).await;
    let page = format!("{}/uploads/same/pages/0", fixture.sync);
    let proposals = format!("{}/proposals", fixture.sync);
    let receipts = format!("{}/receipts/same", fixture.sync);
    let mut requests = Vec::new();
    for (writer, name) in [(&fixture.writer, "first"), (&second, "second")] {
        let (_, create) = create_file(&fixture.repository.repo_id, name, b"");
        let (pages, request) = upload(
            &fixture.repository,
            "same",
            vec![ProposalRecord::Item(create)],
        );
        let (status, _) = send(&fixture.router, Method::PUT, &page, writer, wire(&pages[0])).await;
        assert_eq!(status, StatusCode::OK);
        requests.push((writer, request));
    }
    for (writer, request) in &requests {
        let (status, body) = send(
            &fixture.router,
            Method::POST,
            &proposals,
            writer,
            wire(request),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let SubmitResult::Accepted { receipt } = submit_result(&body) else {
            panic!("proposal refused")
        };
        receipt.validate_for(request).unwrap();
    }
    for (writer, request) in &requests {
        let (status, body) = send(&fixture.router, Method::GET, &receipts, writer, vec![]).await;
        assert_eq!(status, StatusCode::OK);
        decode::<Receipt>(&body)
            .unwrap()
            .validate_for(request)
            .unwrap();
    }
}

#[tokio::test]
async fn proposal_operations_are_scoped_to_the_history_generation() {
    let mut fixture = WriteFixture::new().await;
    fixture.put_objects(&[(object_id(b""), b"")]).await;
    let (_, create) = create_file(&fixture.repository.repo_id, "old", b"");
    let accepted = fixture.commit("accepted", vec![create.clone()]).await;
    assert!(matches!(accepted, SubmitResult::Accepted { .. }));
    fixture
        .stage("pending", vec![ProposalRecord::Item(create)])
        .await;

    // Replace the history's generation in place; the old commits stay.
    fixture.repository.generation = uuid::Uuid::now_v7();
    synck_vcs_sqlite::SqliteStorage::new(fixture.root.join(".synck/repository.sqlite3"))
        .open_writable()
        .unwrap()
        .execute(
            "UPDATE vcs_history_generations SET generation = ?1 WHERE repo_id = ?2",
            rusqlite::params![
                fixture.repository.generation.to_string(),
                fixture.repository.repo_id.as_str()
            ],
        )
        .unwrap();
    assert_eq!(
        fixture
            .send(Method::GET, "/receipts/accepted", vec![])
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    for operation in ["pending", "accepted"] {
        let (_, create) = create_file(&fixture.repository.repo_id, operation, b"");
        let request = fixture
            .stage(operation, vec![ProposalRecord::Item(create)])
            .await;
        let (status, body) = fixture.submit(&request).await;
        assert_eq!(status, StatusCode::OK);
        let SubmitResult::Accepted { receipt } = submit_result(&body) else {
            panic!("proposal refused")
        };
        receipt.validate_for(&request).unwrap();
    }
}

#[tokio::test]
async fn object_upload_requires_its_declared_length() {
    let fixture = WriteFixture::new().await;
    let bytes = b"file";
    let mut short = pack(&[(object_id(bytes), bytes)]);
    // Declare five bytes and send four that hash to the ID.
    short[39] += 1;
    assert_eq!(
        fixture.send(Method::PUT, "/objects", short).await.0,
        StatusCode::BAD_REQUEST
    );
    let (status, body) = fixture
        .send(
            Method::POST,
            "/objects",
            wire(&ObjectRequest {
                objects: vec![object_id(bytes)],
            }),
        )
        .await;
    assert_eq!(
        (status, refusal(&body)),
        (StatusCode::NOT_FOUND, Refusal::ObjectMissing)
    );
}
