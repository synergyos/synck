//! The state reads: `/state`, `/items/histories`, `/commits`, and the
//! protocol 3 `/paths` and `/children`.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use axum::Router;
use axum::http::{Method, StatusCode};
use synck_local::Repository;
use synck_server::Server;
use synck_server::tokens::{self, Access};
use synck_sync::{
    Capabilities, ChildrenPage, ChildrenRequest, CommitLogPage, CommitLogRequest,
    ItemHistoriesPage, ItemHistoriesRequest, ItemHistoryPosition, PathsPage, PathsRequest,
    Protocol2, Refusal, RepositoryIdentity, StateEntry, StatePage, StatePosition, StateRequest,
    Wire, decode,
};
use synck_vcs::types::ItemId;

use super::common::{refusal, send_with, wire};

const V3: &[(&str, &str)] = &[("synck-protocol", "3")];

struct Fixture {
    _parent: tempfile::TempDir,
    root: std::path::PathBuf,
    router: Router,
    sync: String,
    reader: String,
    repository: RepositoryIdentity,
}

/// A served repository holding `a/x.txt`, an empty folder `b` and the
/// `.synckignore` init writes.
async fn fixture() -> Fixture {
    let parent = tempfile::tempdir().unwrap();
    let state = parent.path().join("state");
    synck_server::init(&state).unwrap();
    let root = parent.path().join("personal");
    let repo_id = synck_local::init(&root, "owner").await.unwrap();
    fs::create_dir_all(root.join("a")).unwrap();
    fs::create_dir_all(root.join("b")).unwrap();
    fs::write(root.join("a/x.txt"), b"x").unwrap();
    Repository::discover(&root)
        .await
        .unwrap()
        .commit("initial")
        .await
        .unwrap();
    let reader = tokens::add(&state, "phone", Access::Read, &[repo_id.clone()]).unwrap();
    let router = synck_server::router(Arc::new(
        Server::open(&state, std::slice::from_ref(&root)).unwrap(),
    ));
    let sync = format!("/v2/repositories/{}/sync", repo_id.as_str());
    let (_, body) = send_with(
        &router,
        Method::GET,
        &format!("{sync}/capabilities"),
        &reader,
        V3,
        vec![],
    )
    .await;
    let capabilities: Capabilities = decode(&body).unwrap();
    assert_eq!(capabilities.protocol_version, 3);
    Fixture {
        _parent: parent,
        root,
        router,
        sync,
        reader,
        repository: capabilities.latest.repository,
    }
}

impl Fixture {
    async fn post<T: Wire, R: Wire>(&self, suffix: &str, value: &T) -> R {
        let (status, body) = self.raw(suffix, V3, wire(value)).await;
        assert_eq!(status, StatusCode::OK, "{suffix}: {:?}", refusal(&body));
        decode(&body).unwrap()
    }

    async fn raw(
        &self,
        suffix: &str,
        headers: &[(&str, &str)],
        body: Vec<u8>,
    ) -> (StatusCode, Vec<u8>) {
        let uri = format!("{}/{suffix}", self.sync);
        send_with(
            &self.router,
            Method::POST,
            &uri,
            &self.reader,
            headers,
            body,
        )
        .await
    }

    async fn path(&self, path: &str) -> StateEntry {
        let page: PathsPage = self
            .post(
                "paths",
                &PathsRequest {
                    repository: self.repository.clone(),
                    paths: vec![path.into()],
                },
            )
            .await;
        page.entries.into_iter().next().unwrap().unwrap()
    }

    async fn state(&self, after: StatePosition, roots: &[&ItemId]) -> StatePage {
        self.post(
            "state",
            &StateRequest {
                after,
                limit: 100,
                roots: roots.iter().map(|id| (*id).clone()).collect(),
                view: Vec::new(),
            },
        )
        .await
    }

    fn start(&self) -> StatePosition {
        StatePosition {
            repository: self.repository.clone(),
            changed_seq: 0,
            item_id: None,
        }
    }
}

fn last(page: &StatePage) -> StatePosition {
    let entry = page.entries.last().unwrap();
    StatePosition {
        repository: page.after.repository.clone(),
        changed_seq: entry.changed_seq,
        item_id: Some(entry.item_id.clone()),
    }
}

fn ids(entries: &[StateEntry]) -> Vec<ItemId> {
    entries.iter().map(|entry| entry.item_id.clone()).collect()
}

#[tokio::test]
async fn rooted_state_follows_moves_and_paths_resolve_by_name_key() {
    let fixture = fixture().await;
    let a = fixture.path("a").await;
    let b = fixture.path("B").await;
    let x = fixture.path("A/X.TXT").await;
    assert_eq!(x.name.as_deref(), Some("x.txt"));
    assert_eq!(x.parent_folder_id.as_ref(), Some(&a.item_id));
    assert!(x.content.contains_key("bytes"));

    // A rooted read serves the root and what lies under it.
    let under_a = fixture.state(fixture.start(), &[&a.item_id]).await;
    assert_eq!(ids(&under_a.entries), {
        let mut expected = vec![a.item_id.clone(), x.item_id.clone()];
        expected.sort_by_key(|id| id.as_str().to_string());
        expected
    });
    assert!(under_a.departed.is_empty() && !under_a.has_more);
    let unrooted = fixture.state(fixture.start(), &[]).await;
    assert_eq!(unrooted.entries.len(), 4);

    // Moving x from a to b departs it from a and serves it under b.
    let at_a = last(&under_a);
    let at_b = last(&fixture.state(fixture.start(), &[&b.item_id]).await);
    let repo = Repository::discover(&fixture.root).await.unwrap();
    repo.move_path(
        &fixture.root,
        Path::new("a/x.txt"),
        Path::new("b/x.txt"),
        "move",
    )
    .await
    .unwrap();
    let after = fixture.state(at_a, &[&a.item_id]).await;
    assert!(after.entries.is_empty());
    assert_eq!(after.departed.len(), 1);
    assert_eq!(after.departed[0].item_id, x.item_id);
    let after = fixture.state(at_b, &[&b.item_id]).await;
    assert_eq!(ids(&after.entries), [x.item_id.clone()]);
    assert_eq!(after.entries[0].parent_folder_id.as_ref(), Some(&b.item_id));

    // Children list by name key; a missing path is no entry.
    let children: ChildrenPage = fixture
        .post(
            "children",
            &ChildrenRequest {
                repository: fixture.repository.clone(),
                parent: None,
                records: false,
                after: None,
                limit: 2,
            },
        )
        .await;
    let names: Vec<_> = children.entries.iter().map(|e| e.name.as_deref()).collect();
    assert_eq!(names, [Some(".synckignore"), Some("a")]);
    assert!(children.has_more);
    let missing: PathsPage = fixture
        .post(
            "paths",
            &PathsRequest {
                repository: fixture.repository.clone(),
                paths: vec!["a/x.txt".into(), "b/x.txt".into()],
            },
        )
        .await;
    assert!(missing.entries[0].is_none());
    assert_eq!(missing.entries[1].as_ref().unwrap().item_id, x.item_id);

    // Protocol 2 has no paths, and its state request carries no roots.
    let request = PathsRequest {
        repository: fixture.repository.clone(),
        paths: vec!["a".into()],
    };
    let (status, body) = fixture.raw("paths", &[], wire(&request)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(matches!(refusal(&body), Refusal::NotFound));
    let v2 = Protocol2(StateRequest {
        after: fixture.start(),
        limit: 100,
        roots: Vec::new(),
        view: Vec::new(),
    });
    let (status, body) = fixture.raw("state", &[], wire(&v2)).await;
    assert_eq!(status, StatusCode::OK);
    let Protocol2(page) = decode::<Protocol2<StatePage>>(&body).unwrap();
    assert_eq!(page.entries.len(), 4);
}

#[tokio::test]
async fn item_histories_name_committers_and_commits_page_newest_first() {
    let fixture = fixture().await;
    let x = fixture.path("a/x.txt").await;
    let request = ItemHistoriesRequest {
        repository: fixture.repository.clone(),
        items: vec![ItemHistoryPosition {
            item_id: x.item_id.clone(),
            after_seq: 0,
            after_ref_seq: 0,
        }],
        limit: 100,
    };
    let page: ItemHistoriesPage = fixture.post("items/histories", &request).await;
    let [history] = page.pages.as_slice() else {
        panic!("one item asked, one history")
    };
    assert_eq!(history.events.len(), 1);
    assert_eq!(history.commits[0].committer_id.as_deref(), Some("owner"));

    // A protocol 2 client reads the same history without committers.
    let (status, body) = fixture.raw("items/histories", &[], wire(&request)).await;
    assert_eq!(status, StatusCode::OK);
    let Protocol2(old) = decode::<Protocol2<ItemHistoriesPage>>(&body).unwrap();
    assert_eq!(old.pages[0].commits[0].committer_id, None);
    assert_eq!(old.pages[0].events.len(), history.events.len());

    let log: CommitLogPage = fixture
        .post(
            "commits",
            &CommitLogRequest {
                repository: fixture.repository.clone(),
                before_seq: None,
                limit: 100,
            },
        )
        .await;
    assert_eq!(log.commits.len(), 2);
    assert!(log.commits[0].repo_seq > log.commits[1].repo_seq);
    assert!(!log.has_more);
}
