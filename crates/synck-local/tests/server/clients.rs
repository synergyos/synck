//! HTTPS clones against a real server on loopback, through the `synck` binary.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;

use serde_json::Value;
use synck_local::server::tokens::{self, Access};
use synck_local::server::{Server, router};
use tokio::sync::oneshot;

pub(super) struct Running {
    stop: Option<oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.stop.take().map(|stop| stop.send(()));
        let _ = self.thread.take().map(std::thread::JoinHandle::join);
    }
}

/// Serve on `address` from a thread of its own, since the client blocks.
pub(super) fn start(state: &Path, roots: &[PathBuf], address: SocketAddr) -> (Running, SocketAddr) {
    let server = Server::open(state, roots).unwrap();
    start_router(router(Arc::new(server)), address)
}

fn start_router(router: axum::Router, address: SocketAddr) -> (Running, SocketAddr) {
    let listener = std::net::TcpListener::bind(address).unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
    });
    (
        Running {
            stop: Some(stop),
            thread: Some(thread),
        },
        address,
    )
}

pub(super) fn synck(directory: &Path, token: &str, arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_synck"))
        .current_dir(directory)
        .env("SYNCK_TOKEN", token)
        .args(arguments)
        .output()
        .unwrap()
}

pub(super) fn ok(directory: &Path, token: &str, arguments: &[&str]) -> String {
    let output = synck(directory, token, arguments);
    assert!(
        output.status.success(),
        "{arguments:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

pub(super) fn json(directory: &Path, token: &str, arguments: &[&str]) -> Value {
    let mut arguments = arguments.to_vec();
    arguments.insert(0, "--json");
    serde_json::from_str(&ok(directory, token, &arguments)).unwrap()
}

pub(super) struct Fixture {
    pub(super) parent: tempfile::TempDir,
    pub(super) state: PathBuf,
    pub(super) origin: PathBuf,
    pub(super) url: String,
    pub(super) writer: String,
    pub(super) running: Running,
}

pub(super) async fn fixture() -> Fixture {
    let parent = tempfile::tempdir().unwrap();
    let state = parent.path().join("state");
    synck_local::server::init(&state).unwrap();
    let origin = parent.path().join("origin");
    let repo_id = synck_local::init(&origin, "owner").await.unwrap();
    std::fs::write(origin.join("brief.txt"), "first draft\n").unwrap();
    ok(&origin, "", &["commit", "-m", "Add the brief"]);
    let writer = tokens::add(&state, "laptop", Access::Write, &[repo_id.clone()]).unwrap();
    let (running, address) = start(&state, &[origin.clone()], "127.0.0.1:0".parse().unwrap());
    let url = format!("http://{address}/v2/repositories/{}", repo_id.as_str());
    Fixture {
        parent,
        state,
        origin,
        url,
        writer,
        running,
    }
}

impl Fixture {
    /// The server's own address, before any proxy.
    pub(super) fn address(&self) -> SocketAddr {
        self.url["http://".len()..]
            .split('/')
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }

    /// Stop the server once its connections finish.
    pub(super) fn stop(&mut self) {
        drop(std::mem::replace(
            &mut self.running,
            Running {
                stop: None,
                thread: None,
            },
        ));
    }

    pub(super) fn restart(&mut self, address: SocketAddr) {
        self.running = start(&self.state, &[self.origin.clone()], address).0;
    }

    pub(super) fn clone(&self, name: &str, hold: bool) -> PathBuf {
        let destination = self.parent.path().join(name);
        let mut arguments = vec![
            "clone",
            &self.url,
            destination.to_str().unwrap(),
            "--author",
            name,
        ];
        if hold {
            arguments.push("--hold");
        }
        ok(self.parent.path(), &self.writer, &arguments);
        destination
    }
}

#[tokio::test]
async fn https_clones_send_hold_push_and_lease() {
    let fixture = fixture().await;
    let token = &fixture.writer;
    let laptop = fixture.clone("laptop", false);
    assert_eq!(
        std::fs::read_to_string(laptop.join("brief.txt")).unwrap(),
        "first draft\n"
    );
    let phone = fixture.clone("phone", true);

    // Sent at once, with its commit ID.
    std::fs::write(laptop.join("notes.txt"), "from the laptop\n").unwrap();
    let commit_id = json(&laptop, token, &["commit", "-m", "Add notes"])["commit_id"].clone();
    ok(&fixture.origin, "", &["pull"]);
    assert_eq!(
        std::fs::read_to_string(fixture.origin.join("notes.txt")).unwrap(),
        "from the laptop\n"
    );
    let head = json(&fixture.origin, "", &["info"])["head"]["commit_id"].clone();
    assert_eq!(head, commit_id);

    // Held until pushed.
    ok(&phone, token, &["pull"]);
    std::fs::write(phone.join("brief.txt"), "second draft\n").unwrap();
    ok(&phone, token, &["commit", "-m", "Revise the brief"]);
    assert_eq!(
        json(&phone, token, &["status"])["held_commits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    ok(&laptop, token, &["pull"]);
    assert_eq!(
        std::fs::read_to_string(laptop.join("brief.txt")).unwrap(),
        "first draft\n"
    );
    ok(&phone, token, &["push"]);
    assert!(
        json(&phone, token, &["status"])["held_commits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    ok(&laptop, token, &["pull"]);
    assert_eq!(
        std::fs::read_to_string(laptop.join("brief.txt")).unwrap(),
        "second draft\n"
    );
    ok(&laptop, token, &["fsck"]);

    // A server lease fences every clone and the served repository's own tree.
    let lease = json(
        &laptop,
        token,
        &["lock", "acquire", "notes.txt", "--owner", "agent-a"],
    );
    let lease_token = lease["result"]["token"].as_str().unwrap().to_string();
    let listed = json(&phone, token, &["lock", "list"]);
    assert_eq!(listed["result"]["locks"][0]["owner"], "agent-a");
    ok(&phone, token, &["pull"]);
    std::fs::write(phone.join("notes.txt"), "edited without the lease\n").unwrap();
    ok(&phone, token, &["commit", "-m", "Edit notes"]);
    let refused = synck(&phone, token, &["--json", "push"]);
    assert!(!refused.status.success());
    let error: Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(error["error"]["kind"], "LOCKED");
    ok(&phone, token, &["--lock-token", &lease_token, "push"]);
    assert_eq!(
        json(&laptop, token, &["lock", "release", &lease_token])["result"]["released"],
        1
    );

    // Read tokens read.
    let repo_id = fixture.url.rsplit('/').next().unwrap();
    let reader = tokens::add(
        &fixture.state,
        "viewer",
        Access::Read,
        &[synck_vcs::types::RepoId::parse(repo_id).unwrap()],
    )
    .unwrap();
    let viewer = fixture.parent.path().join("viewer");
    ok(
        fixture.parent.path(),
        &reader,
        &[
            "clone",
            &fixture.url,
            viewer.to_str().unwrap(),
            "--author",
            "viewer",
        ],
    );
    assert_eq!(
        std::fs::read_to_string(viewer.join("notes.txt")).unwrap(),
        "edited without the lease\n"
    );
}

#[tokio::test]
async fn commits_wait_while_the_server_is_unreachable() {
    let mut fixture = fixture().await;
    let token = fixture.writer.clone();
    let laptop = fixture.clone("laptop", false);
    let address = fixture.address();
    fixture.stop();

    std::fs::write(laptop.join("offline.txt"), "written on a train\n").unwrap();
    let output = synck(&laptop, &token, &["commit", "-m", "Offline"]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("held here, not sent"));
    assert_eq!(
        json(&laptop, &token, &["status"])["held_commits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let failed = synck(&laptop, &token, &["--json", "push"]);
    let error: Value = serde_json::from_slice(&failed.stderr).unwrap();
    assert_eq!(error["error"]["kind"], "UNREACHABLE");

    fixture.restart(address);
    ok(&laptop, &token, &["push"]);
    ok(&fixture.origin, "", &["pull"]);
    assert_eq!(
        std::fs::read_to_string(fixture.origin.join("offline.txt")).unwrap(),
        "written on a train\n"
    );
}

#[tokio::test]
async fn an_offline_commit_the_server_overtook_is_withdrawn_and_kept() {
    let mut fixture = fixture().await;
    let token = fixture.writer.clone();
    let laptop = fixture.clone("laptop", false);
    let address = fixture.address();
    fixture.stop();

    std::fs::write(laptop.join("notes.txt"), "notes on a train\n").unwrap();
    let clean = json(&laptop, &token, &["commit", "-m", "Notes"])["commit_id"].clone();
    std::fs::write(laptop.join("brief.txt"), "brief on a train\n").unwrap();
    let mine = json(&laptop, &token, &["commit", "-m", "Brief"])["commit_id"].clone();
    // Index the held commits' history; the withdrawal must not leave it stale.
    ok(&laptop, &token, &["log"]);
    std::fs::write(fixture.origin.join("brief.txt"), "brief in the office\n").unwrap();
    ok(&fixture.origin, "", &["commit", "-m", "Office brief"]);
    fixture.restart(address);

    // The commit before the conflicting one stays held and is sent with its ID.
    let pulled = json(&laptop, &token, &["pull"]);
    assert_eq!(pulled["withdrawn"], serde_json::json!(["w1"]));
    assert_eq!(
        json(&laptop, &token, &["status"])["held_commits"],
        serde_json::json!([clean])
    );
    assert_eq!(
        json(&laptop, &token, &["withdrawn"])["withdrawn"][0]["commit_id"],
        mine
    );
    ok(&laptop, &token, &["log"]);
    ok(&laptop, &token, &["show", "HEAD"]);

    // Kept with the office's version, the train's bytes survive this clone's gc.
    std::fs::write(laptop.join("brief.txt"), "brief in the office\n").unwrap();
    ok(&laptop, &token, &["resolve", "brief.txt"]);
    assert_eq!(
        json(&laptop, &token, &["push"])["pushed"],
        serde_json::json!([clean])
    );
    ok(&laptop, &token, &["gc"]);
    ok(
        &laptop,
        &token,
        &["withdrawn", "export", "w1", "brief.txt", "../train.txt"],
    );
    assert_eq!(
        std::fs::read_to_string(fixture.parent.path().join("train.txt")).unwrap(),
        "brief on a train\n"
    );
    ok(&laptop, &token, &["fsck"]);
}

#[tokio::test]
async fn editable_clone_and_pull_preserve_imported_noop_positions() {
    use synck_vcs::storage::{SealedCommitInsert, StorageBackend};
    use synck_vcs::types::{
        CommitPk, EventsDigest, RepoId, canonical_commit_bytes_for_hash, compute_commit_id,
    };
    use synck_vcs_sqlite::SqliteStorage;

    let fixture = fixture().await;
    let repo = RepoId::parse(fixture.url.rsplit('/').next().unwrap()).unwrap();
    let origin = SqliteStorage::new(fixture.origin.join(".synck/repository.sqlite3"));
    let accepted_at = "2026-10-28T00:00:00.123456789Z".parse().unwrap();
    let noop = |position| {
        let author = "owner".to_string();
        let message = "Imported no-op";
        let digest = EventsDigest::default().finish(Some(position));
        let header =
            canonical_commit_bytes_for_hash(&author, &author, None, Some(message), 0, &digest)
                .unwrap();
        SealedCommitInsert {
            commit_pk: CommitPk::new(),
            repo_seq: Some(position),
            operation_id: None,
            author_id: author.clone(),
            committer_id: author,
            message: Some(message.into()),
            occurred_at: None,
            created_at: accepted_at,
            commit_id: compute_commit_id(&header),
            event_count: 0,
        }
    };

    let mut clone = None;
    for (index, filename) in ["second.txt", "third.txt"].into_iter().enumerate() {
        let position: i64 = origin
            .open_readonly()
            .unwrap()
            .query_row(
                "SELECT max(repo_seq) + 1 FROM vcs_commits WHERE repo_id = ?1",
                [repo.as_str()],
                |row| row.get(0),
            )
            .unwrap();
        let commit = noop(position);
        origin
            .install_sealed_history_commit(&repo, &commit, &[], &[])
            .await
            .unwrap();
        std::fs::write(fixture.origin.join(filename), filename).unwrap();
        ok(&fixture.origin, "", &["commit", "-m", "Add a file"]);
        let path = clone.get_or_insert_with(|| fixture.clone("laptop", true));
        let pulled = json(path, &fixture.writer, &["pull"]);
        assert_eq!(pulled["withdrawn"].as_array().unwrap().len(), index);
        assert_eq!(
            std::fs::read_to_string(path.join(filename)).unwrap(),
            filename
        );
        let storage = SqliteStorage::new(path.join(".synck/repository.sqlite3"));
        let imported = storage
            .get_commit_readonly(&repo, &commit.commit_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (imported.repo_seq, imported.event_count, imported.created_at),
            (Some(position), 0, accepted_at)
        );
        if index == 0 {
            std::fs::write(path.join("held.txt"), "held change").unwrap();
            ok(path, &fixture.writer, &["commit", "-m", "Held change"]);
        }
    }
    assert_eq!(
        std::fs::read_to_string(clone.unwrap().join("held.txt")).unwrap(),
        "held change"
    );
}

fn on_demand_clone(fixture: &Fixture, name: &str, selection: &str) -> PathBuf {
    let destination = fixture.parent.path().join(name);
    ok(
        fixture.parent.path(),
        &fixture.writer,
        &[
            "clone",
            &fixture.url,
            destination.to_str().unwrap(),
            "--author",
            name,
            "--on-demand",
            "--include",
            selection,
            "--hold",
        ],
    );
    destination
}

fn object_id(bytes: &str) -> synck_vcs::types::ObjectId {
    synck_vcs::object::plain_id(bytes.as_bytes())
}

fn object_file(repository: &Path, id: &synck_vcs::types::ObjectId) -> PathBuf {
    repository.join(".synck/objects").join(&id.as_str()[7..])
}

#[tokio::test]
async fn repository_verify_accepts_a_full_server_clone() {
    let mut fixture = fixture().await;
    let clone = fixture.clone("laptop", false);
    fixture.stop();

    let path = clone.to_str().unwrap();
    let report = json(fixture.parent.path(), "", &["repository", "verify", path]);
    assert_eq!(report, json(&clone, "", &["fsck"]));
    assert_eq!(report["commits"], 2);
    assert_eq!(report["missing_objects"], serde_json::json!([]));
    assert_eq!(report["missing_metadata"], serde_json::json!([]));
    assert!(report.get("remote_backed_objects").is_none());

    let write = synck(fixture.parent.path(), "", &["repository", "finalize", path]);
    assert!(!write.status.success());
    assert!(String::from_utf8_lossy(&write.stderr).contains("use working-tree commands"));
}

#[tokio::test]
async fn on_demand_clone_materializes_only_selected_content() {
    let fixture = fixture().await;
    let token = &fixture.writer;
    std::fs::create_dir(fixture.origin.join("empty")).unwrap();
    std::fs::write(fixture.origin.join("brief.txt"), "second draft\n").unwrap();
    std::fs::write(fixture.origin.join("excluded.txt"), "outside selection\n").unwrap();
    ok(&fixture.origin, "", &["commit", "-m", "Revise checkout"]);

    let empty = on_demand_clone(&fixture, "empty-checkout", "empty");
    assert!(empty.join("empty").is_dir());
    assert_eq!(
        std::fs::read_dir(empty.join(".synck/objects"))
            .unwrap()
            .count(),
        0
    );
    let brief = on_demand_clone(&fixture, "brief-checkout", "brief.txt");
    assert_eq!(
        std::fs::read_to_string(brief.join("brief.txt")).unwrap(),
        "second draft\n"
    );
    assert!(!brief.join("excluded.txt").exists());
    assert_eq!(
        std::fs::read_dir(brief.join(".synck/objects"))
            .unwrap()
            .count(),
        1
    );
    assert!(object_file(&brief, &object_id("second draft\n")).is_file());

    for (directory, remote_count) in [(&empty, 4), (&brief, 3)] {
        let verify = json(directory, token, &["repository", "verify"]);
        let fsck = json(directory, token, &["fsck"]);
        assert_eq!(verify["commits"], 3);
        assert_eq!(fsck["state_digest"], verify["state_digest"]);
        assert_eq!(verify["missing_objects"], serde_json::json!([]));
        assert_eq!(verify["missing_metadata"], serde_json::json!([]));
        assert_eq!(
            verify["remote_backed_objects"].as_array().unwrap().len(),
            remote_count
        );
        assert_eq!(
            verify["remote_backed_objects"],
            fsck["remote_backed_objects"]
        );
    }
    let archive = fixture.parent.path().join("archive");
    for command in [vec!["archive"], vec!["repository", "archive"]] {
        let mut arguments = command;
        arguments.push(archive.to_str().unwrap());
        let refused = synck(&brief, token, &arguments);
        assert!(!refused.status.success());
        let error = String::from_utf8_lossy(&refused.stderr);
        assert!(
            error.contains("on-demand clone") && error.contains("complete archive"),
            "{error}"
        );
        assert!(!archive.exists());
    }
}

#[tokio::test]
async fn on_demand_clone_fetches_historical_content_and_preserves_files_offline() {
    let mut fixture = fixture().await;
    std::fs::write(fixture.origin.join("brief.txt"), "second draft\n").unwrap();
    ok(&fixture.origin, "", &["commit", "-m", "Revise the brief"]);
    let laptop = on_demand_clone(&fixture, "laptop", "brief.txt");
    let first = object_id("first draft\n");
    let token_file = laptop.join(".synck/remote-token");
    std::fs::write(&token_file, "invalid token").unwrap();
    let refused = synck(
        &laptop,
        &fixture.writer,
        &["--json", "restore", "brief.txt", "--item-seq", "1"],
    );
    std::fs::write(token_file, &fixture.writer).unwrap();
    assert!(!refused.status.success());
    let error: Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(error["error"]["kind"], "SERVER");
    assert_eq!(error["error"]["status"], "UNAUTHENTICATED");
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("brief.txt")
    );
    let address = fixture.address();
    fixture.stop();

    let token = &fixture.writer;
    assert!(!object_file(&laptop, &first).exists());
    let restored = synck(
        &laptop,
        token,
        &["--json", "restore", "brief.txt", "--item-seq", "1"],
    );
    assert!(!restored.status.success());
    let error: Value = serde_json::from_slice(&restored.stderr).unwrap();
    assert_eq!(error["error"]["kind"], "UNREACHABLE");
    let message = error["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("brief.txt") && message.contains("on-demand clone"),
        "{message}"
    );
    assert_eq!(
        std::fs::read_to_string(laptop.join("brief.txt")).unwrap(),
        "second draft\n"
    );
    let exported = fixture.parent.path().join("exported");
    let output = synck(
        &laptop,
        token,
        &["export-tree", "HEAD~1", exported.to_str().unwrap()],
    );
    assert!(!output.status.success());
    assert!(!exported.exists());
    let remote = json(&laptop, token, &["repository", "verify"]);
    assert!(
        remote["remote_backed_objects"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!(first))
    );

    fixture.restart(address);
    let token = &fixture.writer;
    let diff = ok(&laptop, token, &["diff", "HEAD~1", "HEAD"]);
    assert!(
        diff.contains("-first draft") && diff.contains("+second draft"),
        "{diff}"
    );
    assert!(object_file(&laptop, &first).is_file());
    ok(
        &laptop,
        token,
        &["export-tree", "HEAD~1", exported.to_str().unwrap()],
    );
    assert_eq!(
        std::fs::read_to_string(exported.join("brief.txt")).unwrap(),
        "first draft\n"
    );

    fixture.stop();
    let token = &fixture.writer;
    ok(&laptop, token, &["restore", "brief.txt", "--item-seq", "1"]);
    assert_eq!(
        std::fs::read_to_string(laptop.join("brief.txt")).unwrap(),
        "first draft\n"
    );
    let archive = fixture.parent.path().join("hydrated-archive");
    ok(&laptop, token, &["archive", archive.to_str().unwrap()]);
    assert_eq!(
        json(&archive, "", &["repository", "verify"])["missing_objects"],
        serde_json::json!([])
    );
}

#[tokio::test]
async fn on_demand_clone_pulls_pushes_and_reads_typed_content() {
    let fixture = fixture().await;
    let token = &fixture.writer;
    let laptop = on_demand_clone(&fixture, "laptop", "brief.txt");
    std::fs::write(fixture.origin.join("brief.txt"), "second draft\n").unwrap();
    std::fs::write(fixture.origin.join("excluded.txt"), "outside selection\n").unwrap();
    ok(&fixture.origin, "", &["commit", "-m", "Edit files"]);
    let chat = json(&fixture.origin, "", &["repository", "create-chat", "Notes"]);
    let chat = chat["item_id"].as_str().unwrap();
    let body = fixture.parent.path().join("body");
    std::fs::write(&body, "A deferred message").unwrap();
    ok(
        &fixture.origin,
        "",
        &["repository", "append-chat", chat, body.to_str().unwrap()],
    );

    // The mode survives changing how objects are stored.
    ok(&laptop, token, &["storage", "optimize"]);
    ok(&laptop, token, &["pull"]);
    assert_eq!(
        std::fs::read_to_string(laptop.join("brief.txt")).unwrap(),
        "second draft\n"
    );
    assert!(!laptop.join("excluded.txt").exists());
    let before = json(&laptop, token, &["fsck"]);
    assert_eq!(before["remote_backed_objects"].as_array().unwrap().len(), 3);
    assert!(before["metadata"].as_u64().unwrap() > 0);
    assert_eq!(before["missing_metadata"], serde_json::json!([]));
    let item = ok(&laptop, token, &["item", "show", chat]);
    assert!(item.contains("A deferred message"), "{item}");
    let unselected_ignore =
        synck_vcs::object::plain_id(&std::fs::read(fixture.origin.join(".synckignore")).unwrap());
    let mut remote = [object_id("outside selection\n"), unselected_ignore.clone()];
    remote.sort();
    assert_eq!(
        json(&laptop, token, &["fsck"])["remote_backed_objects"],
        serde_json::json!(remote)
    );

    std::fs::write(laptop.join("brief.txt"), "laptop draft\n").unwrap();
    ok(&laptop, token, &["commit", "-m", "Edit the brief"]);
    ok(&laptop, token, &["push"]);
    ok(&fixture.origin, "", &["pull"]);
    assert_eq!(
        std::fs::read_to_string(fixture.origin.join("brief.txt")).unwrap(),
        "laptop draft\n"
    );
    ok(&laptop, token, &["gc"]);
    assert_eq!(
        json(&laptop, token, &["repository", "verify"])["remote_backed_objects"],
        serde_json::json!(remote)
    );

    ok(
        &laptop,
        token,
        &[
            "pull",
            "--include",
            "brief.txt",
            "--include",
            "excluded.txt",
        ],
    );
    assert_eq!(
        std::fs::read_to_string(laptop.join("excluded.txt")).unwrap(),
        "outside selection\n"
    );
    assert_eq!(
        json(&laptop, token, &["fsck"])["remote_backed_objects"],
        serde_json::json!([unselected_ignore])
    );
}

#[tokio::test]
async fn clone_replays_a_move_out_and_folder_trash_in_one_commit() {
    let fixture = fixture().await;
    std::fs::create_dir(fixture.origin.join("folder")).unwrap();
    std::fs::write(fixture.origin.join("folder/child"), "child").unwrap();
    ok(
        &fixture.origin,
        "",
        &["commit", "-m", "Add folder and child"],
    );
    std::fs::rename(
        fixture.origin.join("folder/child"),
        fixture.origin.join("child"),
    )
    .unwrap();
    std::fs::remove_dir(fixture.origin.join("folder")).unwrap();
    ok(
        &fixture.origin,
        "",
        &["commit", "-m", "Move child and trash folder"],
    );

    let clone = fixture.clone("laptop", true);
    assert_eq!(
        std::fs::read_to_string(clone.join("child")).unwrap(),
        "child"
    );
    assert!(!clone.join("folder").exists());
}

#[tokio::test]
async fn pull_withdraws_the_held_move_that_would_create_a_cycle() {
    let fixture = fixture().await;
    for folder in ["a", "b"] {
        std::fs::create_dir(fixture.origin.join(folder)).unwrap();
        std::fs::write(fixture.origin.join(folder).join(folder), folder).unwrap();
    }
    ok(&fixture.origin, "", &["commit", "-m", "Add two folders"]);
    let clone = fixture.clone("laptop", true);
    let held =
        json(&clone, &fixture.writer, &["mv", "a", "b/a", "-m", "Move a"])["commit_id"].clone();
    ok(&fixture.origin, "", &["mv", "b", "a/b", "-m", "Move b"]);

    // The moves cannot be merged in the working tree, but the held move
    // must be withdrawn so the user can align the tree and retry.
    let pull = synck(&clone, &fixture.writer, &["--json", "pull"]);
    assert!(!pull.status.success());
    let error: Value = serde_json::from_slice(&pull.stderr).unwrap();
    assert_eq!(error["error"]["kind"], "CONFLICT", "{error}");
    assert_eq!(
        json(&clone, &fixture.writer, &["withdrawn"])["withdrawn"][0]["commit_id"],
        held
    );
    assert_eq!(
        json(&clone, &fixture.writer, &["status"])["held_commits"],
        serde_json::json!([])
    );
    std::fs::rename(clone.join("b/a"), clone.join("a")).unwrap();
    std::fs::rename(clone.join("b"), clone.join("a/b")).unwrap();
    ok(&clone, &fixture.writer, &["pull"]);
    assert!(clone.join("a/b/b").is_file());
    assert!(!clone.join("b").exists());
}

#[tokio::test]
async fn pull_withdraws_the_held_folder_trash_an_incoming_file_needs() {
    let fixture = fixture().await;
    std::fs::create_dir(fixture.origin.join("projects")).unwrap();
    std::fs::write(fixture.origin.join("projects/plan.txt"), "plan\n").unwrap();
    ok(&fixture.origin, "", &["commit", "-m", "Add projects"]);
    let clone = fixture.clone("laptop", true);
    std::fs::remove_dir_all(clone.join("projects")).unwrap();
    let held = json(&clone, &fixture.writer, &["commit", "-m", "Delete projects"])["commit_id"]
        .clone();
    std::fs::write(fixture.origin.join("projects/new.txt"), "new\n").unwrap();
    ok(&fixture.origin, "", &["commit", "-m", "Add new.txt"]);

    // Replaying the incoming file under the held trash must withdraw the
    // trash, not stop every pull with a core error.
    let pull = synck(&clone, &fixture.writer, &["--json", "pull"]);
    assert!(!pull.status.success());
    let error: Value = serde_json::from_slice(&pull.stderr).unwrap();
    assert_eq!(error["error"]["kind"], "CONFLICT", "{error}");
    assert_eq!(
        json(&clone, &fixture.writer, &["withdrawn"])["withdrawn"][0]["commit_id"],
        held
    );
    // Recreating the folder lets the file in; the local deletion of plan.txt stays.
    std::fs::create_dir(clone.join("projects")).unwrap();
    ok(&clone, &fixture.writer, &["pull"]);
    assert_eq!(
        std::fs::read_to_string(clone.join("projects/new.txt")).unwrap(),
        "new\n"
    );
    assert!(!clone.join("projects/plan.txt").exists());
    ok(&clone, &fixture.writer, &["log"]);
}

/// Intercept the write side of a push after cloning and holding a change.
async fn push_fixture(layer: impl FnOnce(axum::Router) -> axum::Router) -> Fixture {
    let mut fixture = fixture().await;
    fixture.stop();
    let server = Server::open(&fixture.state, &[fixture.origin.clone()]).unwrap();
    let (running, address) = start_router(
        layer(router(Arc::new(server))),
        "127.0.0.1:0".parse().unwrap(),
    );
    fixture.url = fixture
        .url
        .replace(&fixture.address().to_string(), &address.to_string());
    fixture.running = running;
    fixture
}

#[tokio::test]
async fn pull_replays_the_server_history_before_an_accepted_create() {
    accepted_create_after_name_reuse(AcceptedCreateTail::None).await;
}

#[tokio::test]
async fn pull_preserves_an_accepted_create_when_its_receipt_is_lost() {
    accepted_create_after_name_reuse(AcceptedCreateTail::Guarded).await;
}

#[tokio::test]
async fn pull_withdraws_only_the_conflicting_suffix_after_an_accepted_create() {
    accepted_create_after_name_reuse(AcceptedCreateTail::Conflicting).await;
}

enum AcceptedCreateTail {
    None,
    Guarded,
    Conflicting,
}

async fn accepted_create_after_name_reuse(tail: AcceptedCreateTail) {
    use axum::http::StatusCode;
    use axum::middleware::{Next, from_fn};
    use axum::response::IntoResponse;
    use std::sync::Mutex;

    let lose_receipt = !matches!(tail, AcceptedCreateTail::None);
    let conflicting = matches!(tail, AcceptedCreateTail::Conflicting);
    let origin = Arc::new(Mutex::new(None::<PathBuf>));
    let fixture = push_fixture({
        let origin = origin.clone();
        move |router| {
            router.layer(from_fn(
                move |request: axum::extract::Request, next: Next| {
                    let origin = origin.clone();
                    async move {
                        if !request.uri().path().ends_with("/proposals") {
                            return next.run(request).await;
                        }
                        let pending = origin.lock().unwrap().take();
                        if let Some(origin) = pending {
                            std::fs::write(origin.join("x"), "theirs").unwrap();
                            std::fs::create_dir(origin.join("incoming")).unwrap();
                            std::fs::write(origin.join("incoming/report"), "from the server")
                                .unwrap();
                            if conflicting {
                                std::fs::write(origin.join("guarded/old"), "server edit").unwrap();
                            }
                            ok(&origin, "", &["commit", "-m", "Create their x and report"]);
                            std::fs::remove_file(origin.join("x")).unwrap();
                            ok(&origin, "", &["commit", "-m", "Delete their x"]);
                        }
                        let response = next.run(request).await;
                        if lose_receipt && response.status().is_success() {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        response
                    }
                },
            ))
        }
    })
    .await;
    std::fs::create_dir(fixture.origin.join("guarded")).unwrap();
    std::fs::write(fixture.origin.join("guarded/old"), "old").unwrap();
    ok(&fixture.origin, "", &["commit", "-m", "Add guarded folder"]);
    let clone = fixture.clone("laptop", true);
    let held_state = || {
        serde_json::from_slice::<Value>(&std::fs::read(clone.join(".synck/held.json")).unwrap())
            .unwrap()
    };
    std::fs::write(clone.join("x"), "mine").unwrap();
    let held = json(&clone, &fixture.writer, &["commit", "-m", "Create my x"])["commit_id"].clone();
    let pending = match tail {
        AcceptedCreateTail::None => None,
        AcceptedCreateTail::Guarded => {
            std::fs::remove_dir_all(clone.join("guarded")).unwrap();
            Some(
                json(
                    &clone,
                    &fixture.writer,
                    &["commit", "-m", "Delete guarded folder"],
                )["commit_id"]
                    .clone(),
            )
        }
        AcceptedCreateTail::Conflicting => {
            std::fs::write(clone.join("guarded/old"), "held edit").unwrap();
            Some(
                json(
                    &clone,
                    &fixture.writer,
                    &["commit", "-m", "Edit guarded file"],
                )["commit_id"]
                    .clone(),
            )
        }
    };
    let guards = held_state()["subtree_guards"].clone();
    if matches!(tail, AcceptedCreateTail::Guarded) {
        assert_eq!(guards.as_object().unwrap().len(), 1);
    }

    *origin.lock().unwrap() = Some(fixture.origin.clone());
    let push = synck(&clone, &fixture.writer, &["push"]);
    assert_eq!(push.status.success(), !lose_receipt, "{push:?}");
    ok(&fixture.origin, "", &["pull"]);
    assert_eq!(
        std::fs::read_to_string(fixture.origin.join("x")).unwrap(),
        "mine"
    );

    std::fs::write(clone.join("x"), "uncommitted edit").unwrap();
    if !lose_receipt {
        // The replacement is installed, but a blocked checkout must retain
        // its original base for the next process.
        let metadata = clone.join(".synck");
        let checkout = metadata.join("checkout.json");
        let old_checkout = std::fs::read(&checkout).unwrap();
        let old_held = std::fs::read(metadata.join("held.json")).unwrap();
        std::fs::write(clone.join("incoming"), "blocking file").unwrap();
        let pull = synck(&clone, &fixture.writer, &["--json", "pull"]);
        assert!(!pull.status.success(), "{pull:?}");
        let error: Value = serde_json::from_slice(&pull.stderr).unwrap();
        assert_eq!(error["error"]["kind"], "CONFLICT", "{error}");
        // Recreate the on-disk state just after SQLite replaced the copy,
        // before the unwind recorded the cursor and the checkout base.
        std::fs::write(&checkout, old_checkout).unwrap();
        std::fs::write(metadata.join("held.json"), old_held).unwrap();
        std::fs::rename(
            metadata.join("reordered-checkout-base.json"),
            metadata.join("unwind.json"),
        )
        .unwrap();
        std::fs::remove_file(clone.join("incoming")).unwrap();
    }
    let pulled = json(&clone, &fixture.writer, &["pull"]);
    let saved = json(&clone, &fixture.writer, &["withdrawn"]);
    let withdrawn = saved["withdrawn"].as_array().unwrap();
    let status = json(&clone, &fixture.writer, &["status"]);
    if conflicting {
        assert_eq!(pulled["withdrawn"], serde_json::json!(["w1"]));
        assert_eq!(pulled["conflicts"], serde_json::json!(["guarded/old"]));
        assert_eq!(withdrawn.len(), 1);
        assert_eq!(withdrawn[0]["commit_id"], pending.unwrap());
        assert_eq!(status["held_commits"], serde_json::json!([]));
    } else {
        assert_eq!(pulled["conflicts"], serde_json::json!([]));
        assert!(withdrawn.is_empty());
        assert_eq!(
            status["held_commits"],
            serde_json::json!(pending.into_iter().collect::<Vec<_>>())
        );
    }
    assert_eq!(held_state()["subtree_guards"], guards);
    let accepted = held.as_str().unwrap();
    let theirs = json(&fixture.origin, "", &["show", accepted]);
    let ours = json(&clone, &fixture.writer, &["show", accepted]);
    assert_eq!(ours["commit"]["repo_seq"], theirs["commit"]["repo_seq"]);
    assert_eq!(ours["commit"]["created_at"], theirs["commit"]["created_at"]);
    assert_eq!(
        std::fs::read_to_string(clone.join("x")).unwrap(),
        "uncommitted edit"
    );
    assert_eq!(
        std::fs::read_to_string(clone.join("incoming/report")).unwrap(),
        "from the server"
    );
    ok(&clone, &fixture.writer, &["fsck"]);
}

#[tokio::test]
async fn push_withdraws_the_commit_with_a_stale_subtree_guard_and_its_suffix() {
    let fixture = fixture().await;
    std::fs::create_dir_all(fixture.origin.join("parent/child")).unwrap();
    std::fs::write(fixture.origin.join("parent/child/old.txt"), "old").unwrap();
    ok(
        &fixture.origin,
        "",
        &["commit", "-m", "Add the parent and child"],
    );
    let clone = fixture.clone("laptop", true);
    std::fs::write(clone.join("first.txt"), "first").unwrap();
    let first =
        json(&clone, &fixture.writer, &["commit", "-m", "Add first.txt"])["commit_id"].clone();
    std::fs::rename(clone.join("parent/child"), clone.join("child")).unwrap();
    std::fs::remove_dir(clone.join("parent")).unwrap();
    let moved = json(
        &clone,
        &fixture.writer,
        &["commit", "-m", "Move child and delete parent"],
    )["commit_id"]
        .clone();
    std::fs::write(clone.join("later.txt"), "later").unwrap();
    let later =
        json(&clone, &fixture.writer, &["commit", "-m", "Add later.txt"])["commit_id"].clone();
    std::fs::write(fixture.origin.join("parent/child/new.txt"), "new").unwrap();
    ok(
        &fixture.origin,
        "",
        &["commit", "-m", "Add a new descendant"],
    );
    ok(&clone, &fixture.writer, &["pull"]);
    assert!(clone.join("child/new.txt").is_file());
    assert_eq!(
        json(&clone, &fixture.writer, &["status"])["held_commits"],
        serde_json::json!([first, moved, later])
    );

    let push = synck(&clone, &fixture.writer, &["--json", "push"]);
    assert!(!push.status.success());
    let error: Value = serde_json::from_slice(&push.stderr).unwrap();
    assert_eq!(error["error"]["withdrawn"], serde_json::json!(["w1", "w2"]));
    let withdrawn = json(&clone, &fixture.writer, &["withdrawn"]);
    assert_eq!(withdrawn["withdrawn"][0]["commit_id"], later);
    assert_eq!(withdrawn["withdrawn"][1]["commit_id"], moved);
    assert_eq!(
        json(&clone, &fixture.writer, &["status"])["held_commits"],
        serde_json::json!([])
    );
    assert!(clone.join("child/new.txt").is_file());
    assert!(clone.join("later.txt").is_file());
    ok(&fixture.origin, "", &["show", first.as_str().unwrap()]);
    ok(&clone, &fixture.writer, &["push"]);
}

#[tokio::test]
async fn pull_withdraws_a_held_create_under_an_incoming_tombstone() {
    use synck_vcs::config::CoreConfig;
    use synck_vcs::repo::Repo;
    use synck_vcs::storage::Storage;
    use synck_vcs::types::{CommitProposal, ItemId, RepoId};
    use synck_vcs_sqlite::SqliteStorage;

    let fixture = fixture().await;
    let repo_id = RepoId::parse(fixture.url.rsplit('/').next().unwrap()).unwrap();
    let core = Repo::new(
        Storage::new(Arc::new(SqliteStorage::new(
            fixture.origin.join(".synck/repository.sqlite3"),
        ))),
        CoreConfig::default(),
    );
    let folder = ItemId::new();
    let append = |event| {
        core.append(
            repo_id.clone(),
            CommitProposal {
                author_id: "owner".into(),
                committer_id: "owner".into(),
                message: None,
                occurred_at: None,
                operation_id: Some(uuid::Uuid::new_v4().to_string()),
                events: vec![serde_json::from_value(event).unwrap()],
            },
        )
    };
    append(serde_json::json!({
        "item_id": folder, "event_type": "FOLDER::CREATE",
        "create_item": {"item_type": "FOLDER", "name": "projects"},
    }))
    .await
    .unwrap();
    core.sequence_repo_activity(repo_id.clone(), 1)
        .await
        .unwrap();
    let clone = fixture.clone("laptop", true);
    std::fs::write(clone.join("projects/new.txt"), "held").unwrap();
    let held = json(&clone, &fixture.writer, &["commit", "-m", "Add new.txt"])["commit_id"].clone();
    append(serde_json::json!({
        "item_id": folder, "event_type": "FOLDER::TOMBSTONE", "base_seq": 1,
        "set_tombstoned": true,
    }))
    .await
    .unwrap();
    core.sequence_repo_activity(repo_id.clone(), 1)
        .await
        .unwrap();

    let pull = synck(&clone, &fixture.writer, &["--json", "pull"]);
    assert_eq!(
        json(&clone, &fixture.writer, &["withdrawn"])["withdrawn"][0]["commit_id"],
        held,
        "{pull:?}"
    );
    assert_eq!(
        std::fs::read_to_string(clone.join("projects/new.txt")).unwrap(),
        "held"
    );
}

#[tokio::test]
async fn pull_withdraws_the_folder_trash_but_keeps_its_earlier_rename() {
    let fixture = fixture().await;
    std::fs::create_dir(fixture.origin.join("projects")).unwrap();
    ok(&fixture.origin, "", &["commit", "-m", "Add projects"]);
    let clone = fixture.clone("laptop", true);
    let renamed = json(
        &clone,
        &fixture.writer,
        &["mv", "projects", "renamed", "-m", "Rename projects"],
    )["commit_id"]
        .clone();
    std::fs::remove_dir(clone.join("renamed")).unwrap();
    let trashed =
        json(&clone, &fixture.writer, &["commit", "-m", "Delete renamed"])["commit_id"].clone();
    std::fs::write(fixture.origin.join("projects/new.txt"), "new").unwrap();
    ok(&fixture.origin, "", &["commit", "-m", "Add new.txt"]);

    let pull = synck(&clone, &fixture.writer, &["--json", "pull"]);
    let withdrawn = json(&clone, &fixture.writer, &["withdrawn"]);
    assert_eq!(
        withdrawn["withdrawn"][0]["commit_id"], trashed,
        "{withdrawn}, {pull:?}"
    );
    assert_eq!(withdrawn["withdrawn"].as_array().unwrap().len(), 1);
    std::fs::create_dir_all(clone.join("renamed")).unwrap();
    ok(&clone, &fixture.writer, &["pull"]);
    assert_eq!(
        json(&clone, &fixture.writer, &["status"])["held_commits"],
        serde_json::json!([renamed])
    );
    assert!(clone.join("renamed/new.txt").is_file());
}

#[tokio::test]
async fn push_uses_the_generation_of_the_history_it_pulled() {
    use axum::body::{Body, to_bytes};
    use axum::http::{Method, StatusCode};
    use axum::middleware::{Next, from_fn};
    use std::sync::atomic::{AtomicU8, Ordering};
    use synck_sync::{Capabilities, ProposalPage, Refusal};

    let generation = Arc::new(AtomicU8::new(0));
    let replacement = uuid::Uuid::now_v7();
    let fixture = push_fixture(|router| {
        let generation = generation.clone();
        router.layer(from_fn(
            move |request: axum::extract::Request, next: Next| {
                let generation = generation.clone();
                async move {
                    let path = request.uri().path();
                    let phase = generation.load(Ordering::Acquire);
                    if phase == 1 && path.ends_with("/history") {
                        let response = next.run(request).await;
                        generation.store(2, Ordering::Release);
                        return response;
                    }
                    if phase == 2 {
                        if path.ends_with("/capabilities") {
                            let response = next.run(request).await;
                            let bytes = to_bytes(response.into_body(), 8192).await.unwrap();
                            let mut caps: Capabilities = synck_sync::decode(&bytes).unwrap();
                            caps.latest.repository.generation = replacement;
                            return axum::response::Response::new(Body::from(super::common::wire(
                                &caps,
                            )));
                        }
                        if request.method() == Method::PUT && path.contains("/uploads/") {
                            let bytes = to_bytes(request.into_body(), synck_sync::MAX_PAGE_BYTES)
                                .await
                                .unwrap();
                            let page: ProposalPage = synck_sync::decode(&bytes).unwrap();
                            let refusal = if page.repository.generation == replacement {
                                Refusal::Invalid // The client crossed generations.
                            } else {
                                Refusal::Generation
                            };
                            return axum::response::Response::builder()
                                .status(StatusCode::CONFLICT)
                                .body(Body::from(super::common::wire(&refusal)))
                                .unwrap();
                        }
                    }
                    next.run(request).await
                }
            },
        ))
    })
    .await;
    let clone = fixture.clone("laptop", true);
    std::fs::write(clone.join("brief.txt"), "held").unwrap();
    ok(&clone, &fixture.writer, &["commit", "-m", "Hold a change"]);
    generation.store(1, Ordering::Release);

    let push = synck(&clone, &fixture.writer, &["push"]);
    let error = String::from_utf8_lossy(&push.stderr);
    assert!(
        !push.status.success() && error.contains("GENERATION"),
        "{error}"
    );
    assert_eq!(
        json(&clone, &fixture.writer, &["status"])["held_commits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn push_checks_the_recovered_receipt_request_digest() {
    use axum::body::Body;
    use axum::middleware::{Next, from_fn};
    use synck_sync::Receipt;
    use synck_vcs::types::{CommitId, sha256_digest_from_digest_bytes};

    let fixture = push_fixture(|router| {
        router.layer(from_fn(
            |request: axum::extract::Request, next: Next| async move {
                if let Some((_, operation_id)) = request.uri().path().rsplit_once("/receipts/") {
                    let receipt = Receipt {
                        operation_id: operation_id.into(),
                        request_digest: sha256_digest_from_digest_bytes(&[7; 32]).unwrap(),
                        commit_id: CommitId::parse(operation_id).unwrap(),
                        accepted_at: chrono::Utc::now(),
                        published: None,
                    };
                    return axum::response::Response::new(Body::from(super::common::wire(
                        &receipt,
                    )));
                }
                next.run(request).await
            },
        ))
    })
    .await;
    let clone = fixture.clone("laptop", true);
    std::fs::write(clone.join("brief.txt"), "held").unwrap();
    ok(&clone, &fixture.writer, &["commit", "-m", "Hold a change"]);

    let push = synck(&clone, &fixture.writer, &["push"]);
    let error = String::from_utf8_lossy(&push.stderr);
    assert!(
        !push.status.success() && error.contains("receipt does not match pending request"),
        "push status {}, stderr {error}",
        push.status
    );
    assert_eq!(
        json(&clone, &fixture.writer, &["status"])["held_commits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn push_preserves_the_folder_trash_subtree_guard() {
    use axum::body::{Body, to_bytes};
    use axum::middleware::{Next, from_fn};
    use synck_sync::{ProposalPage, ProposalRecord};

    let records = Arc::new(std::sync::Mutex::new(Vec::new()));
    let fixture = push_fixture(|router| {
        let records = records.clone();
        router.layer(from_fn(
            move |request: axum::extract::Request, next: Next| {
                let records = records.clone();
                async move {
                    if request.uri().path().contains("/uploads/") {
                        let (parts, body) = request.into_parts();
                        let bytes = to_bytes(body, synck_sync::MAX_PAGE_BYTES).await.unwrap();
                        let page: ProposalPage = synck_sync::decode(&bytes).unwrap();
                        records.lock().unwrap().extend(page.records);
                        return next
                            .run(axum::extract::Request::from_parts(parts, Body::from(bytes)))
                            .await;
                    }
                    next.run(request).await
                }
            },
        ))
    })
    .await;
    std::fs::create_dir(fixture.origin.join("folder")).unwrap();
    std::fs::write(fixture.origin.join("folder/child"), "child").unwrap();
    ok(
        &fixture.origin,
        "",
        &["commit", "-m", "Add folder and child"],
    );
    let clone = fixture.clone("laptop", true);
    let ids: Vec<String> = rusqlite::Connection::open(clone.join(".synck/repository.sqlite3"))
        .unwrap()
        .prepare("SELECT item_id FROM vcs_items WHERE name IN ('folder', 'child') ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    std::fs::remove_dir_all(clone.join("folder")).unwrap();
    ok(
        &clone,
        &fixture.writer,
        &["commit", "-m", "Trash the folder"],
    );
    ok(&clone, &fixture.writer, &["push"]);

    let records = records.lock().unwrap();
    assert!(
        matches!(records.as_slice(), [..,
        ProposalRecord::SubtreeGuardStart { root_item_id, require_empty_live_descendants: false, descendant_count: 1 },
        ProposalRecord::SubtreeGuardDescendant(synck_sync::ItemHead { item_id, head_seq: 1 }),
    ] if root_item_id.as_str() == ids[1] && item_id.as_str() == ids[0]),
        "{records:?}"
    );
}

#[tokio::test]
async fn clone_removes_only_an_abandoned_staging_directory() {
    let fixture = fixture().await;
    let destination = fixture.parent.path().join("laptop");
    let staging = destination.join(".synck-clone");
    let clone = || {
        synck(
            fixture.parent.path(),
            &fixture.writer,
            &[
                "clone",
                &fixture.url,
                destination.to_str().unwrap(),
                "--author",
                "laptop",
            ],
        )
    };
    let refused = |output: Output| {
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && error.contains("clone destination is not empty"),
            "{error}"
        );
    };

    // A directory of the user's that has the staging name.
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::write(staging.join("notes.txt"), "mine").unwrap();
    refused(clone());
    assert_eq!(std::fs::read(staging.join("notes.txt")).unwrap(), b"mine");

    // The staging of a clone still running.
    std::fs::remove_file(staging.join("notes.txt")).unwrap();
    std::fs::write(staging.join("lock"), "").unwrap();
    let lock = std::fs::File::options()
        .read(true)
        .write(true)
        .open(staging.join("lock"))
        .unwrap();
    lock.try_lock().unwrap();
    refused(clone());
    assert!(staging.join("lock").is_file());

    // Abandoned, it goes.
    drop(lock);
    let output = clone();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!staging.exists());
}

#[tokio::test]
async fn push_carries_the_subtree_guard_of_a_held_folder_recovery() {
    use axum::body::{Body, to_bytes};
    use axum::middleware::{Next, from_fn};
    use synck_sync::{ProposalPage, ProposalRecord};

    let records = Arc::new(std::sync::Mutex::new(Vec::new()));
    let fixture = push_fixture(|router| {
        let records = records.clone();
        router.layer(from_fn(
            move |request: axum::extract::Request, next: Next| {
                let records = records.clone();
                async move {
                    if request.uri().path().contains("/uploads/") {
                        let (parts, body) = request.into_parts();
                        let bytes = to_bytes(body, synck_sync::MAX_PAGE_BYTES).await.unwrap();
                        let page: ProposalPage = synck_sync::decode(&bytes).unwrap();
                        records.lock().unwrap().extend(page.records);
                        return next
                            .run(axum::extract::Request::from_parts(parts, Body::from(bytes)))
                            .await;
                    }
                    next.run(request).await
                }
            },
        ))
    })
    .await;
    std::fs::create_dir(fixture.origin.join("folder")).unwrap();
    std::fs::write(fixture.origin.join("folder/child"), "child").unwrap();
    ok(
        &fixture.origin,
        "",
        &["commit", "-m", "Add folder and child"],
    );
    std::fs::remove_dir_all(fixture.origin.join("folder")).unwrap();
    ok(&fixture.origin, "", &["commit", "-m", "Trash the folder"]);
    let clone = fixture.clone("laptop", true);
    ok(
        &clone,
        &fixture.writer,
        &["recover", "folder", "-m", "Recover the folder"],
    );
    let folder: String = rusqlite::Connection::open(clone.join(".synck/repository.sqlite3"))
        .unwrap()
        .query_row(
            "SELECT item_id FROM vcs_items WHERE name = 'folder'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    ok(&clone, &fixture.writer, &["push"]);

    let records = records.lock().unwrap();
    assert!(
        records.iter().any(|record| matches!(record,
            ProposalRecord::SubtreeGuardStart { root_item_id, .. }
                if root_item_id.as_str() == folder)),
        "{records:?}"
    );
}
