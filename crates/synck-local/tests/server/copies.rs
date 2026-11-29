//! `synck repository import URL`: a follower copy over protocol 2, exactly as
//! the server published its history.

use std::path::Path;
use std::sync::Arc;

use serde_json::json;
use synck_local::server::tokens::{self, Access};
use synck_sync::{Cursor, RepositoryIdentity};
use synck_vcs::config::CoreConfig;
use synck_vcs::repo::Repo;
use synck_vcs::storage::{Storage, StorageBackend as _};
use synck_vcs::types::{CommitProposal, EventProposal, ItemId, ObjectId, RepoId};
use synck_vcs_sqlite::SqliteStorage;

use super::clients::{fixture, ok, start, synck};
use super::common::object_id;

/// Stored bytes of an encrypted frame: scheme 2, then one segment holding
/// `size` plain bytes. A frame checks without its key, so any bytes of this
/// shape serve.
fn frame(fill: u8, size: usize) -> Vec<u8> {
    let mut bytes = synck_vcs::object::ENCRYPTED_PREFIX.to_vec();
    bytes.extend_from_slice(&2u16.to_be_bytes());
    bytes.extend_from_slice(&1u64.to_be_bytes());
    bytes.resize(bytes.len() + 19 + size + 16, fill);
    bytes
}

fn storage(root: &Path, encrypted: bool) -> SqliteStorage {
    SqliteStorage::new(root.join(".synck/repository.sqlite3")).with_encrypted(encrypted)
}

/// The identity and head the repository at `root` holds.
fn head(root: &Path, repo_id: &RepoId, encrypted: bool) -> (RepositoryIdentity, Cursor) {
    let storage = storage(root, encrypted);
    let identity = storage.history_identity(repo_id).unwrap().unwrap();
    let head = storage.history_head(&identity).unwrap();
    (identity, head)
}

/// An encrypted repository as a product profile with keys writes one: a
/// folder holding a file, named by tags, with encrypted metadata and content.
async fn encrypted_origin(root: &Path) -> (RepoId, Vec<(ObjectId, Vec<u8>)>) {
    let metadata = root.join(".synck");
    std::fs::create_dir_all(metadata.join("objects")).unwrap();
    std::fs::write(metadata.join("lock"), b"").unwrap();
    let repo_id = RepoId::new();
    std::fs::write(
        metadata.join("config.json"),
        serde_json::to_vec(&json!({
            "format_version": 8,
            "repo_id": repo_id,
            "author": "owner",
            "authority": "LOCAL",
            "encrypted": true,
        }))
        .unwrap(),
    )
    .unwrap();
    let storage = storage(root, true);
    storage.init_schema().await.unwrap();
    storage
        .create_history(&RepositoryIdentity {
            repo_id: repo_id.clone(),
            generation: uuid::Uuid::now_v7(),
        })
        .unwrap();
    let content = frame(1, 5);
    let content_id = object_id(&content);
    std::fs::write(
        metadata.join("objects").join(&content_id.as_str()[7..]),
        &content,
    )
    .unwrap();
    let objects: Vec<(ObjectId, Vec<u8>)> = [frame(2, 40), frame(3, 40)]
        .into_iter()
        .map(|bytes| (object_id(&bytes), bytes))
        .collect();
    storage.put_metadata_objects(&repo_id, &objects).unwrap();
    let core = Repo::new(
        Storage::new(Arc::new(storage)),
        CoreConfig {
            encrypted: true,
            follows_domains: false,
        },
    );
    // Events name encrypted metadata by ID, as on the wire.
    let tag = |fill: u8| format!("tag:{}", hex::encode([fill; 32]));
    let folder = ItemId::new();
    let events = [
        json!({
            "item_id": folder,
            "event_type": "FOLDER::CREATE",
            "create_item": {"item_type": "FOLDER", "name": tag(1)},
            "metadata_id": objects[0].0,
        }),
        json!({
            "item_id": ItemId::new(),
            "event_type": "FILE::CREATE",
            "create_item": {"item_type": "FILE", "parent_folder_id": folder, "name": tag(2)},
            "metadata_id": objects[1].0,
            "set_content": {"bytes": {"id": content_id, "size": content.len()}},
        }),
    ];
    core.append(
        repo_id.clone(),
        CommitProposal {
            author_id: "owner".into(),
            committer_id: "owner".into(),
            message: None,
            occurred_at: None,
            operation_id: Some("first".into()),
            events: events
                .into_iter()
                .map(|event| serde_json::from_value::<EventProposal>(event).unwrap())
                .collect(),
        },
    )
    .await
    .unwrap();
    let mut objects = objects;
    objects.push((content_id, content));
    (repo_id, objects)
}

#[tokio::test]
async fn an_encrypted_repository_is_copied_as_stored() {
    let parent = tempfile::tempdir().unwrap();
    let state = parent.path().join("state");
    synck_local::server::init(&state).unwrap();
    let origin = parent.path().join("origin");
    let (repo_id, objects) = encrypted_origin(&origin).await;
    let reader = tokens::add(&state, "backup", Access::Read, &[repo_id.clone()]).unwrap();
    let (_running, address) = start(&state, &[origin.clone()], "127.0.0.1:0".parse().unwrap());
    let url = format!("http://{address}/v2/repositories/{}", repo_id.as_str());

    // A working tree needs keys this client does not hold.
    let refused = synck(
        parent.path(),
        &reader,
        &["clone", &url, "tree", "--author", "laptop"],
    );
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("synck repository import"));

    let copy = parent.path().join("copy");
    ok(
        parent.path(),
        &reader,
        &["repository", "import", &url, copy.to_str().unwrap()],
    );
    let config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(copy.join(".synck/config.json")).unwrap()).unwrap();
    assert_eq!(config["authority"], "FOLLOWER");
    assert_eq!(config["encrypted"], true);
    // The server's generation and checkpoint chain, so its head.
    assert_eq!(head(&copy, &repo_id, true), head(&origin, &repo_id, true));
    let copied = storage(&copy, true);
    for (id, bytes) in &objects[..2] {
        assert_eq!(
            copied.metadata_object(&repo_id, id).unwrap().as_ref(),
            Some(bytes)
        );
    }
    let (content_id, content) = &objects[2];
    assert_eq!(
        &std::fs::read(copy.join(".synck/objects").join(&content_id.as_str()[7..])).unwrap(),
        content
    );
    ok(
        parent.path(),
        &reader,
        &["repository", "verify", copy.to_str().unwrap()],
    );
    ok(
        parent.path(),
        &reader,
        &["repository", "log", copy.to_str().unwrap()],
    );
}

#[tokio::test]
async fn a_repository_is_copied_from_its_server_as_a_follower() {
    let fixture = fixture().await;
    let copy = fixture.parent.path().join("copy");
    ok(
        fixture.parent.path(),
        &fixture.writer,
        &[
            "repository",
            "import",
            &fixture.url,
            copy.to_str().unwrap(),
            "--storage-mode",
            "CHUNKED",
        ],
    );
    let config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(copy.join(".synck/config.json")).unwrap()).unwrap();
    let repo_id = RepoId::parse(config["repo_id"].as_str().unwrap()).unwrap();
    assert_eq!(config["authority"], "FOLLOWER");
    assert_eq!(config["storage_mode"], "CHUNKED");
    assert_eq!(
        head(&copy, &repo_id, false),
        head(&fixture.origin, &repo_id, false)
    );
    ok(
        fixture.parent.path(),
        &fixture.writer,
        &["repository", "verify", copy.to_str().unwrap()],
    );
    let listed = ok(
        fixture.parent.path(),
        &fixture.writer,
        &["item", "list", "--path", copy.to_str().unwrap()],
    );
    assert!(listed.contains("brief.txt"), "{listed}");
    // A destination that exists is never written.
    assert!(
        !synck(
            fixture.parent.path(),
            &fixture.writer,
            &["repository", "import", &fixture.url, copy.to_str().unwrap()],
        )
        .status
        .success()
    );
}

/// One commit with one deeply nested chain. Each row has a parent to replay,
/// and the same commit crosses both read and protocol page boundaries.
pub(super) async fn append_folder_chain(
    origin: &Path,
    count: usize,
) -> (RepoId, synck_vcs::types::CommitId, ItemId) {
    let storage = storage(origin, false);
    let repo_id: String = storage
        .open_readonly()
        .unwrap()
        .query_row("SELECT repo_id FROM vcs_history_generations", [], |row| {
            row.get(0)
        })
        .unwrap();
    let repo_id = RepoId::parse(repo_id).unwrap();
    let mut parent = None;
    let mut events = Vec::with_capacity(count);
    for _ in 0..count {
        let id = ItemId::new();
        events.push(serde_json::from_value::<EventProposal>(json!({
            "item_id": id,
            "event_type": "FOLDER::CREATE",
            "create_item": {"item_type": "FOLDER", "name": "nested", "parent_folder_id": parent},
        })).unwrap());
        parent = Some(id);
    }
    let core = Repo::new(Storage::new(Arc::new(storage)), CoreConfig::default());
    let commit = core
        .append(
            repo_id.clone(),
            CommitProposal {
                author_id: "owner".into(),
                committer_id: "owner".into(),
                message: Some("Create folder chain".into()),
                occurred_at: None,
                operation_id: Some("folder-chain".into()),
                events,
            },
        )
        .await
        .unwrap();
    (repo_id, commit.commit_id, parent.unwrap())
}

#[tokio::test]
async fn a_copy_installs_a_commit_spanning_several_history_pages() {
    use super::end_to_end::{Proxy, kill, spawn};
    use std::sync::atomic::Ordering;

    let fixture = fixture().await;
    let count = 2 * synck_sync::MAX_PAGE_RECORDS + 1;
    let (repo_id, commit, leaf) = append_folder_chain(&fixture.origin, count).await;
    let proxy = Proxy::start(fixture.address());
    let url = fixture
        .url
        .replace(&fixture.address().to_string(), &proxy.address.to_string());
    let copy = fixture.parent.path().join("copy");
    let args = ["repository", "import", &url, copy.to_str().unwrap()];

    // First request installs the ordinary prefix and stages the start of
    // the large commit. Interrupt before the next response arrives.
    proxy.arm(b"/history HTTP/1.1", 1);
    let importing = spawn(fixture.parent.path(), &fixture.writer, &args);
    proxy.wait_swallowed();
    kill(importing);
    assert!(!copy.exists());

    let requests = proxy.history_requests.load(Ordering::SeqCst);
    ok(fixture.parent.path(), &fixture.writer, &args);
    assert_eq!(proxy.history_requests.load(Ordering::SeqCst) - requests, 2);
    assert_eq!(
        head(&copy, &repo_id, false),
        head(&fixture.origin, &repo_id, false)
    );
    let copied = storage(&copy, false);
    let header = copied
        .get_commit_readonly(&repo_id, &commit)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(header.event_count as usize, count);
    assert!(
        copied
            .get_item_readonly(&repo_id, &leaf)
            .await
            .unwrap()
            .unwrap()
            .parent_folder_id
            .is_some()
    );
}

#[tokio::test]
async fn full_verification_streams_a_large_commit_on_one_item() {
    let fixture = fixture().await;
    let (repo_id, _, item_id) = append_folder_chain(&fixture.origin, 1).await;
    let count = 100_000;
    let rename: EventProposal = serde_json::from_value(json!({
        "item_id": item_id,
        "event_type": "FOLDER::SET_NAME",
        "base_seq": 1,
        "set_name": "renamed",
    }))
    .unwrap();
    let core = Repo::new(
        Storage::new(Arc::new(storage(&fixture.origin, false))),
        CoreConfig::default(),
    );
    let commit = core
        .append(
            repo_id.clone(),
            CommitProposal {
                author_id: "owner".into(),
                committer_id: "owner".into(),
                message: Some("Large commit".into()),
                occurred_at: None,
                operation_id: Some("large-commit".into()),
                events: vec![rename; count],
            },
        )
        .await
        .unwrap();

    let report = super::clients::json(&fixture.origin, "", &["repository", "verify"]);
    let storage = storage(&fixture.origin, false);
    let header = storage
        .get_commit_readonly(&repo_id, &commit.commit_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report["terminal_repo_seq"], header.repo_seq.unwrap());
    let item = storage
        .get_item_readonly(&repo_id, &item_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.head_seq, count as i64 + 1);
    assert_eq!(item.name.as_deref(), Some("renamed"));
}

// The authority publishes a bad size for a historical object, then replaces it.
async fn wrong_historical_size() -> super::clients::Fixture {
    let fixture = fixture().await;
    publish_wrong_historical_size(&fixture).await;
    fixture
}

async fn publish_wrong_historical_size(fixture: &super::clients::Fixture) {
    let repo_id = RepoId::parse(fixture.url.rsplit('/').next().unwrap()).unwrap();
    let storage = storage(&fixture.origin, false);
    let item_id: String = rusqlite::Connection::open(storage.path())
        .unwrap()
        .query_row(
            "SELECT item_id FROM vcs_items WHERE name = 'brief.txt'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let core = Repo::new(Storage::new(Arc::new(storage)), CoreConfig::default());
    let bytes = b"first draft\n";
    let updated = b"correct head";
    let updated_id = object_id(updated);
    std::fs::write(fixture.origin.join("carrier"), updated).unwrap();
    ok(
        &fixture.origin,
        "",
        &["commit", "-m", "Store the later bytes"],
    );
    for (base_seq, id, size) in [
        (1, object_id(bytes), bytes.len() + 1),
        (2, updated_id, updated.len()),
    ] {
        core.append(
            repo_id.clone(),
            CommitProposal {
                author_id: "owner".into(),
                committer_id: "owner".into(),
                message: None,
                occurred_at: None,
                operation_id: Some(format!("revision-{base_seq}")),
                events: vec![
                    EventProposal::from_fields(json!({
                        "item_id": item_id, "event_type": "FILE::SET_CONTENT", "base_seq": base_seq,
                        "set_content": {"bytes": {"id": id, "size": size}},
                    }))
                    .unwrap(),
                ],
            },
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn full_clone_rejects_wrong_sizes_in_historical_content() {
    let fixture = wrong_historical_size().await;
    let clone = synck(
        fixture.parent.path(),
        &fixture.writer,
        &["clone", &fixture.url, "laptop", "--author", "laptop"],
    );
    let error = String::from_utf8_lossy(&clone.stderr);
    assert!(
        !clone.status.success() && error.contains("declared size"),
        "clone status {}, stderr {error}",
        clone.status
    );
    assert!(
        !fixture
            .parent
            .path()
            .join("laptop/.synck/config.json")
            .exists()
    );
}

#[tokio::test]
async fn on_demand_clone_checks_size_before_caching_historical_content() {
    let fixture = wrong_historical_size().await;
    ok(
        fixture.parent.path(),
        &fixture.writer,
        &[
            "clone",
            &fixture.url,
            "laptop",
            "--author",
            "laptop",
            "--on-demand",
        ],
    );
    let clone = fixture.parent.path().join("laptop");
    let restored = synck(
        &clone,
        &fixture.writer,
        &["restore", "brief.txt", "--item-seq", "2"],
    );
    assert!(!restored.status.success());
    let id = object_id(b"first draft\n");
    let cached = clone.join(".synck/objects").join(&id.as_str()[7..]);
    assert!(
        !cached.exists(),
        "wrong-size object was cached at {}",
        cached.display()
    );
    assert_eq!(
        std::fs::read_to_string(clone.join("brief.txt")).unwrap(),
        "correct head"
    );
}

#[tokio::test]
async fn on_demand_pull_checks_the_size_of_cached_historical_content() {
    let fixture = fixture().await;
    ok(
        fixture.parent.path(),
        &fixture.writer,
        &[
            "clone",
            &fixture.url,
            "laptop",
            "--author",
            "laptop",
            "--on-demand",
        ],
    );
    let clone = fixture.parent.path().join("laptop");
    let cached = clone
        .join(".synck/objects")
        .join(&object_id(b"first draft\n").as_str()[7..]);
    assert!(cached.is_file());
    publish_wrong_historical_size(&fixture).await;

    let pull = synck(&clone, &fixture.writer, &["pull"]);
    let error = String::from_utf8_lossy(&pull.stderr);
    assert!(
        !pull.status.success() && error.contains("declared size"),
        "pull status {}, stderr {error}",
        pull.status
    );
}

#[tokio::test]
async fn full_clone_rejects_plain_bytes_in_a_framed_content_role() {
    let fixture = fixture().await;
    let repo_id = RepoId::parse(fixture.url.rsplit('/').next().unwrap()).unwrap();
    let storage = storage(&fixture.origin, false);
    let core = Repo::new(Storage::new(Arc::new(storage)), CoreConfig::default());
    let bytes = b"first draft\n";
    core.append(
        repo_id,
        CommitProposal {
            author_id: "owner".into(),
            committer_id: "owner".into(),
            message: None,
            occurred_at: None,
            operation_id: Some("invalid-frame".into()),
            events: vec![
                EventProposal::from_fields(json!({
                    "item_id": ItemId::new(), "event_type": "CHAT::CREATE",
                    "create_item": {"item_type": "CHAT", "key": "chat"},
                    "set_content": {"body": {"id": object_id(bytes), "size": bytes.len()}},
                }))
                .unwrap(),
            ],
        },
    )
    .await
    .unwrap();

    let cloned = synck(
        fixture.parent.path(),
        &fixture.writer,
        &["clone", &fixture.url, "laptop", "--author", "laptop"],
    );
    let error = String::from_utf8_lossy(&cloned.stderr);
    assert!(
        !cloned.status.success() && error.contains("invalid object framing"),
        "clone status {}, stderr {error}",
        cloned.status
    );
}
