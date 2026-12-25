//! Server checkouts: the working files of a repository a sync server holds,
//! without its history (`synck checkout https://HOST/v2/repositories/REPO_ID`).
//!
//! A clone keeps a complete, verified copy. A server checkout keeps only its
//! base: each followed file and folder as the server's state feed last served
//! it (protocol 3, "State read"), the subtrees it follows (its roots, with the
//! folders above them as they were when added) and its feed position. It
//! trusts the server's state and keeps no history, so it cannot verify,
//! archive or commit offline. `status`, `diff`, `restore` and `resolve` work
//! from the base; `pull` reads the feed from its position and merges as a
//! clone's pull does; `add` follows more subtrees; `fetch` reads what changed
//! under one path since the base, without changing it or the working files;
//! `commit` sends one proposal at once with the base's heads and changes the
//! base only when the server accepts it. A command that needs the whole
//! history refuses and points to `synck clone`.
//!
//! `.synck` holds `config.json` (kind, URL, repository identity, author),
//! `lock`, `repository.local.sqlite3` (the base in
//! `local_checkout_items`, `local_checkout_roots` and `local_checkout_position`,
//! and the scan cache; not disposable here), `objects/` (verified content by
//! object ID: the base's files and what a commit sends), `conflicts.json`,
//! `fetched.json` (what `fetch` found, until a pull takes it in), and
//! while an operation is unfinished `pull.json` or `commit.json`. The next
//! command finishes a pull from `pull.json` without the server; `commit`,
//! `pull` and `push` first send the commit in `commit.json` again under its
//! operation ID, so a commit the server took is found by its receipt.
//!
//! The bearer token comes from the caller ([`ServerCheckout::with_token`]),
//! or from `.synck/remote-token`, which the `synck` CLI keeps
//! ([`ServerCheckout::remember_token`]).
//!
//! A server may answer a state read `STATE_RESET` when what the credential
//! may read changed (protocol 3, "State read"). `pull` then reads its roots
//! again from the start: an item no longer served leaves the base and its
//! working file, unless the file has local changes; then the file stays, as
//! a local addition, and `pull` names it in `kept`. A root the server no
//! longer serves gives way to the folders under it the server still serves
//! (`settle`); `pull` names it in `lost`. Only when nothing is left does it
//! stay, as no roots would follow every path.
//!
//! The state page checks, departures and per-item history paging are ported
//! from the Personal desktop engine (`synck-desktop-engine`: `state_map.rs`,
//! `item_history.rs`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cap_fs_ext::{FollowSymlinks, OpenOptionsFollowExt};
use cap_std::ambient_authority;
use cap_std::fs::{Dir, OpenOptions};
use rusqlite::params;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use synck_file_folder::{CurrentItem, Intent, ItemBase, ProfileLifecycleState};
use synck_sync::{
    CommitMetadata, Cursor, ItemHistoriesRequest, ItemHistoryPosition, MAX_PACK_OBJECTS,
    MAX_PAGE_RECORDS, PACK_BYTES, PathsRequest, ProposalPage, ProposalRecord, Receipt,
    RepositoryIdentity, StateEntry, StatePage, StatePosition, StateRequest, SubmitRequest,
    SubmitResult,
};
use synck_vcs::naming::compute_name_key;
use synck_vcs::object::VerifyingWriter;
use synck_vcs::types::{CommitEventRow, ItemId, LifecycleState, ObjectId};
use uuid::Uuid;

use crate::checkout::normalize_paths;
use crate::commands::{
    Conflict, HistoryCommit, InverseTarget, Merged, PullOutcome, RevertIntentItem, VersionEntry,
    build_intents, conflict_base, content_from_event, display_to_path, materialize_events,
    merge_base, normalize_input_path, plan_pull, pulled_paths, read_conflicts,
    reject_ignored_restore_descendants, resolve_export_destination, select_changes,
    validate_commit_message, write_conflicts,
};
use crate::comparison::{
    FileBytes, TEXT_DIFF_MAX_BYTES, TextDiffEntry, historical_file_for_change, text_diff_entry,
};
use crate::error::{IoContext, LocalError, Result};
use crate::local_database::LocalDatabase;
use crate::remote::{Remote, Submitted, parse_url, proposal_pages, remote_client, write_token};
use crate::repository::{
    RepositoryLock, acquire_lock, initialize_checkout_schema, open_regular_file_nofollow,
    rename_noreplace, replace_file, sync_directory, sync_file,
};
use crate::worktree::{
    Change, ChangeKind, CommittedNode, NodeKind, WorkingNode, observe_server_checkout,
};

/// `config.json`'s `kind`, and what `status --json` says.
pub const KIND: &str = "server_checkout";
const LOCAL_DATABASE: &str = "repository.local.sqlite3";
const OBJECTS: &str = "objects";
const PULL_INTENT: &str = "pull.json";
const PULL_STAGE: &str = "pull-stage";
const COMMIT_INTENT: &str = "commit.json";
const FETCHED: &str = "fetched.json";
const LIVE: u8 = 1;
const TRASH: u8 = 2;

fn integrity(error: impl std::fmt::Display) -> LocalError {
    LocalError::Integrity(format!("sync server: {error}"))
}

/// The error of a command a server checkout cannot run because it needs the
/// repository's whole history.
pub fn needs_history(command: &str, url: &str) -> LocalError {
    LocalError::Invalid(format!(
        "synck {command} needs the repository's whole history, which a server checkout \
         does not keep; use synck clone {url} for a complete copy"
    ))
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Config {
    kind: String,
    url: String,
    repository: RepositoryIdentity,
    author: String,
}

/// One followed file or folder: its state entry's fields, as last read.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Row {
    item_id: ItemId,
    kind: NodeKind,
    parent_id: Option<ItemId>,
    name: String,
    head_seq: i64,
    /// 1 LIVE or 2 TRASH; a tombstoned item leaves the base.
    lifecycle: u8,
    content: Option<(ObjectId, u64)>,
    changed_seq: u64,
    /// A folder above a root, as it was when the root was added. The feed
    /// does not follow it.
    ancestor: bool,
}

impl Row {
    /// The entry's row, or None when the base does not keep it: a record, or
    /// an item tombstoned.
    fn from_entry(entry: &StateEntry, ancestor: bool) -> Result<Option<Self>> {
        let kind = match entry.item_type.as_str() {
            "FILE" => NodeKind::File,
            "FOLDER" => NodeKind::Folder,
            _ => return Ok(None),
        };
        let lifecycle = match entry.lifecycle_state {
            LifecycleState::Live => LIVE,
            LifecycleState::Trash => TRASH,
            LifecycleState::Tombstoned => return Ok(None),
        };
        let item = &entry.item_id;
        let name = entry
            .name
            .clone()
            .ok_or_else(|| integrity(format!("{item} has no name")))?;
        let content = match kind {
            NodeKind::File => {
                let bytes = entry
                    .content
                    .get("bytes")
                    .ok_or_else(|| integrity(format!("FILE {item} has no content")))?;
                Some((bytes.id.clone(), bytes.size))
            }
            NodeKind::Folder => None,
        };
        if entry.head_seq <= 0 {
            return Err(integrity(format!("{item} has no head")));
        }
        Ok(Some(Self {
            item_id: item.clone(),
            kind,
            parent_id: entry.parent_folder_id.clone(),
            name,
            head_seq: entry.head_seq,
            lifecycle,
            content,
            changed_seq: entry.changed_seq,
            ancestor,
        }))
    }

    fn live(&self) -> bool {
        self.lifecycle == LIVE
    }
}

type Rows = BTreeMap<ItemId, Row>;

/// Where the base was read to.
#[derive(Clone)]
struct Feed {
    /// After the last entry or departure applied.
    position: StatePosition,
    /// The cursor the base is complete at.
    through: Cursor,
    /// The view of the last page read, sent with the position.
    view: Vec<u8>,
}

/// The base as the local database holds it.
struct Base {
    rows: Rows,
    /// Root item IDs and the paths they were added at; empty follows all.
    roots: BTreeMap<ItemId, String>,
    /// None until the first checkout completes.
    position: Option<Feed>,
}

impl Base {
    /// The roots the base holds: not those the server stopped serving,
    /// which a pull keeps only when they are all the roots.
    fn held_roots(&self) -> BTreeMap<ItemId, String> {
        self.roots
            .iter()
            .filter(|(id, _)| self.rows.contains_key(*id))
            .map(|(id, path)| (id.clone(), path.clone()))
            .collect()
    }

}

/// A pull or selection change whose working files are being written. The
/// base is installed after them.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PullIntent {
    items: Vec<RevertIntentItem>,
    upserts: Vec<Row>,
    removed: Vec<ItemId>,
    roots: BTreeMap<ItemId, String>,
    position: StatePosition,
    through: Cursor,
    #[serde(default)]
    view: Vec<u8>,
}

/// A commit being sent: its exact pages and request, the objects it may
/// need to upload, and the rows the base takes when it is accepted.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CommitIntent {
    operation_id: String,
    commit_id: String,
    pages: Vec<String>,
    request: String,
    rows: Vec<Row>,
    paths: BTreeMap<ItemId, String>,
}

/// What `status` shows of a server checkout.
pub struct ServerStatus {
    pub changes: Vec<Change>,
    pub conflicts: Vec<Conflict>,
    /// A commit sent but not yet confirmed; `push` finishes it.
    pub pending_commit: Option<String>,
    /// The repository sequence the base is complete at.
    pub through: u64,
    /// What `fetch` found and no pull has taken in yet.
    pub fetched: Vec<Fetched>,
}

/// The server's changes under one path since the base, as `fetch` read them.
/// A path is where the item is here, or for an addition where the server
/// put it.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Fetched {
    /// The repository path read; empty for the whole checkout.
    pub path: String,
    /// The sequence the base is complete at.
    pub base: u64,
    /// The server's sequence the read was complete at.
    pub through: u64,
    /// When, in RFC 3339.
    pub fetched_at: String,
    /// Changed on the server only: a pull applies them.
    pub server: Vec<String>,
    /// Changed here and on the server: a pull merges them or stops.
    pub both: Vec<String>,
    /// Added on the server.
    pub added: Vec<String>,
    /// Removed from the server, or moved out of the path.
    pub removed: Vec<String>,
}

impl Fetched {
    pub fn changes(&self) -> usize {
        self.server.len() + self.both.len() + self.added.len() + self.removed.len()
    }
}

/// What `commit` did or, with `dry_run`, would send.
pub enum ServerCommit {
    Clean,
    /// `events` counts the commit's low-level events: one per thing it sets
    /// on an item (creation, content, name, place, trash) and per version
    /// record, so usually more than the changes.
    DryRun {
        changes: Vec<Change>,
        events: usize,
    },
    Committed(String),
}

/// A server checkout, locked for one command.
pub struct ServerCheckout {
    root_path: PathBuf,
    metadata_path: PathBuf,
    root: Dir,
    config: Config,
    local: LocalDatabase,
    /// The bearer token; None reads `.synck/remote-token`.
    token: Option<String>,
    _lock: Arc<RepositoryLock>,
}

/// The root of the server checkout `start` is in, or None when it is not in
/// one.
pub fn discover(start: &Path) -> Result<Option<PathBuf>> {
    let Ok(root) = crate::repository::discover_root(start) else {
        return Ok(None);
    };
    let Ok(file) = open_regular_file_nofollow(&root.join(".synck").join("config.json")) else {
        return Ok(None);
    };
    let config: serde_json::Value = serde_json::from_reader(file)?;
    Ok((config.get("kind").and_then(serde_json::Value::as_str) == Some(KIND)).then_some(root))
}

/// `remote`'s repository over protocol 3, unencrypted, as `repository` when
/// given.
fn connect(remote: &Remote, repository: Option<&RepositoryIdentity>) -> Result<RepositoryIdentity> {
    let capabilities = remote.capabilities()?;
    if capabilities.protocol_version < 3 {
        return Err(LocalError::Invalid(
            "the server does not serve protocol 3, which a server checkout needs".into(),
        ));
    }
    if capabilities.encrypted {
        return Err(LocalError::Invalid(
            "an encrypted repository has no server checkout: this client holds no key".into(),
        ));
    }
    let served = capabilities.latest.repository;
    if let Some(repository) = repository
        && *repository != served
    {
        return Err(LocalError::Invalid(
            "the server's history of this repository was replaced; make a new checkout".into(),
        ));
    }
    Ok(served)
}

/// Make `destination` a server checkout of the repository at `url`, with
/// only `include` (every path when empty), or finish one an interrupted run
/// of the same command began. The checkout uses `token` and does not keep
/// it.
pub fn checkout(
    url: &str,
    token: &str,
    destination: &Path,
    author: &str,
    include: &[String],
) -> Result<ServerCheckout> {
    let include = normalize_paths(include)?;
    let (url, repo_id) = parse_url(url)?;
    let remote = Remote::new(&url, token)?.speaking_3();
    let repository = connect(&remote, None)?;
    if repository.repo_id != repo_id {
        return Err(integrity("the server answered for another repository"));
    }
    let metadata = destination.join(".synck");
    if !metadata.join("config.json").exists() {
        create(destination, &metadata, &url, &repository, author)?;
    }
    let checkout = ServerCheckout::open(destination)?.with_token(token);
    if checkout.config.url != url || checkout.config.repository != repository {
        return Err(LocalError::Invalid(format!(
            "{} is a checkout of another repository",
            destination.display()
        )));
    }
    if checkout.load()?.position.is_none() {
        checkout.reselect(&remote, &include)?;
    }
    Ok(checkout)
}

fn create(
    destination: &Path,
    metadata: &Path,
    url: &str,
    repository: &RepositoryIdentity,
    author: &str,
) -> Result<()> {
    if author.trim().is_empty() {
        return Err(LocalError::Invalid("--author must not be empty".into()));
    }
    std::fs::create_dir_all(destination).at("create", destination)?;
    // Metadata a run left without its config holds nothing yet.
    if metadata.exists() {
        crate::repository::remove_tree_nofollow(metadata)?;
    }
    if std::fs::read_dir(destination)
        .at("read", destination)?
        .next()
        .is_some()
    {
        return Err(LocalError::Invalid(format!(
            "checkout destination is not empty: {}",
            destination.display()
        )));
    }
    std::fs::create_dir(metadata).at("create", metadata)?;
    for directory in ["tmp", OBJECTS] {
        let path = metadata.join(directory);
        std::fs::create_dir(&path).at("create", &path)?;
    }
    let lock = metadata.join("lock");
    std::fs::File::create(&lock).at("create", &lock)?;
    let config = Config {
        kind: KIND.into(),
        url: url.into(),
        repository: repository.clone(),
        author: author.into(),
    };
    write_json(metadata, "config.json", &config)
}

fn write_json(metadata: &Path, name: &str, value: &impl Serialize) -> Result<()> {
    let path = metadata
        .join("tmp")
        .join(format!("{name}-{}.tmp", Uuid::new_v4()));
    std::fs::write(&path, serde_json::to_vec(value)?).at("write", &path)?;
    sync_file(&path)?;
    replace_file(&path, &metadata.join(name)).at("publish", &path)?;
    sync_directory(metadata)
}

fn read_json<T: for<'de> Deserialize<'de>>(metadata: &Path, name: &str) -> Result<Option<T>> {
    let path = metadata.join(name);
    match std::fs::read(&path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(LocalError::Io {
            action: "read",
            path,
            source,
        }),
    }
}

fn remove_json(metadata: &Path, name: &str) -> Result<()> {
    let path = metadata.join(name);
    match std::fs::remove_file(&path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(LocalError::Io {
            action: "remove",
            path,
            source: error,
        }),
        _ => sync_directory(metadata),
    }
}

fn hex(bytes: &[u8]) -> String {
    hex::encode(bytes)
}

fn unhex(text: &str) -> Result<Vec<u8>> {
    hex::decode(text).map_err(|error| LocalError::Integrity(format!("commit.json: {error}")))
}

/// The files and folders `rows` place, by path: live items whose parents are
/// live in the base, and roots whose parents are not, at the place they were
/// added.
fn base_tree(
    rows: &Rows,
    roots: &BTreeMap<ItemId, String>,
) -> Result<BTreeMap<String, CommittedNode>> {
    fn path_of(
        id: &ItemId,
        rows: &Rows,
        roots: &BTreeMap<ItemId, String>,
        paths: &mut HashMap<ItemId, Option<String>>,
        depth: usize,
    ) -> Result<Option<String>> {
        if let Some(path) = paths.get(id) {
            return Ok(path.clone());
        }
        if depth > 4096 {
            return Err(integrity("the folders form a cycle"));
        }
        let row = &rows[id];
        let parent = match &row.parent_id {
            None => Some(String::new()),
            Some(parent) if rows.get(parent).is_some_and(Row::live) => {
                path_of(parent, rows, roots, paths, depth + 1)?.map(|path| format!("{path}/"))
            }
            Some(_) => roots.get(id).map(|path| {
                path.rsplit_once('/')
                    .map_or(String::new(), |(parent, _)| format!("{parent}/"))
            }),
        };
        let path = parent.map(|parent| format!("{parent}{}", row.name));
        paths.insert(id.clone(), path.clone());
        Ok(path)
    }
    let mut paths = HashMap::new();
    let mut tree = BTreeMap::new();
    for row in rows.values().filter(|row| row.live()) {
        let Some(path) = path_of(&row.item_id, rows, roots, &mut paths, 0)? else {
            continue;
        };
        let node = CommittedNode {
            item_id: row.item_id.clone(),
            kind: row.kind,
            head_seq: row.head_seq,
            blob_id: row.content.as_ref().map(|(id, _)| id.clone()),
            plain_digest: row
                .content
                .as_ref()
                .map(|(id, _)| crate::objects::plain_digest(id))
                .transpose()?,
            size: row
                .content
                .as_ref()
                .map(|(_, size)| i64::try_from(*size).map_err(|_| integrity("size overflow")))
                .transpose()?,
        };
        if tree.insert(path.clone(), node).is_some() {
            return Err(integrity(format!("two items are at {path}")));
        }
    }
    Ok(tree)
}

/// The paths a base with `roots` has on disk: none for every path.
fn selection(
    tree: &BTreeMap<String, CommittedNode>,
    roots: &BTreeMap<ItemId, String>,
) -> Vec<String> {
    let by_id: HashMap<&ItemId, &String> = tree
        .iter()
        .map(|(path, node)| (&node.item_id, path))
        .collect();
    let mut paths: Vec<String> = roots
        .iter()
        .map(|(id, path)| {
            by_id
                .get(id)
                .map_or_else(|| path.clone(), |path| (*path).clone())
        })
        .collect();
    paths.sort();
    paths.dedup();
    paths
}

/// Whether the path `at` is `top` or below it; every path is below "".
fn under(at: &str, top: &str) -> bool {
    top.is_empty() || at == top || at.starts_with(&format!("{top}/"))
}

/// The profile's view of every item the base holds.
fn current_items(rows: &Rows) -> Result<BTreeMap<ItemId, CurrentItem>> {
    rows.values()
        .map(|row| {
            Ok((
                row.item_id.clone(),
                CurrentItem {
                    item_id: row.item_id.clone(),
                    item_type: row.kind.as_item_type().into(),
                    parent_item_id: row.parent_id.clone(),
                    name: row.name.clone(),
                    name_key: compute_name_key(&row.name).map_err(integrity)?,
                    head_seq: row.head_seq,
                    lifecycle_state: if row.live() {
                        ProfileLifecycleState::Live
                    } else {
                        ProfileLifecycleState::Trash
                    },
                    trash_commit_id: None,
                    content: row
                        .content
                        .as_ref()
                        .map(|(id, size)| synck_file_folder::BlobRef {
                            blob_id: id.clone(),
                            size: *size,
                        }),
                },
            ))
        })
        .collect()
}

/// Whether `(changed_seq, item)` sorts strictly after `position`.
fn after(position: &StatePosition, changed_seq: u64, item: &ItemId) -> bool {
    changed_seq > position.changed_seq
        || changed_seq == position.changed_seq
            && position
                .item_id
                .as_ref()
                .is_none_or(|at| item.as_str() > at.as_str())
}

/// Drop `root` and what `rows` file below it, but never a folder above a
/// root: the feed does not follow those.
fn depart(rows: &mut Rows, root: &ItemId) {
    if rows.get(root).is_none_or(|row| row.ancestor) {
        return;
    }
    let mut gone = BTreeSet::from([root.clone()]);
    loop {
        let before = gone.len();
        for row in rows.values() {
            if row
                .parent_id
                .as_ref()
                .is_some_and(|parent| gone.contains(parent))
            {
                gone.insert(row.item_id.clone());
            }
        }
        if gone.len() == before {
            break;
        }
    }
    rows.retain(|id, _| !gone.contains(id));
}

/// The base after the feed's pages from `after`: `rows` with every entry and
/// departure applied, and where the last page left the feed. `held` holds
/// the heads already accepted, which the server may not lower. None when the
/// server answers `STATE_RESET`.
fn read_feed(
    remote: &Remote,
    mut rows: Rows,
    mut position: StatePosition,
    mut view: Vec<u8>,
    roots: &[ItemId],
    held: &Rows,
    held_through: Option<&Cursor>,
) -> Result<Option<(Rows, Feed)>> {
    loop {
        let request = StateRequest {
            after: position.clone(),
            limit: MAX_PAGE_RECORDS,
            roots: roots.to_vec(),
            view,
        };
        let Some(page) = remote.state(&request)? else {
            if request.after.changed_seq == 0 && request.after.item_id.is_none() {
                return Err(integrity("the server asked to read from the start again"));
            }
            return Ok(None);
        };
        check_page(&request, &page, held_through)?;
        let mut last = position.clone();
        for entry in &page.entries {
            if !after(&last, entry.changed_seq, &entry.item_id) {
                return Err(integrity("state entries are out of order"));
            }
            let seen = rows
                .get(&entry.item_id)
                .or_else(|| held.get(&entry.item_id));
            if seen.is_some_and(|row| entry.head_seq < row.head_seq) {
                return Err(integrity(format!(
                    "the server moved {} back to an older head",
                    entry.item_id
                )));
            }
            match Row::from_entry(entry, false)? {
                Some(row) => {
                    rows.insert(row.item_id.clone(), row);
                }
                None => {
                    rows.remove(&entry.item_id);
                }
            }
            last = StatePosition {
                repository: position.repository.clone(),
                changed_seq: entry.changed_seq,
                item_id: Some(entry.item_id.clone()),
            };
        }
        // A departed item leaves with what it holds, unless a later entry of
        // this page brings it back. The feed resumes after the later of the
        // last entry and the last departure.
        for departure in &page.departed {
            let back = page.entries.iter().any(|entry| {
                entry.item_id == departure.item_id && entry.changed_seq > departure.changed_seq
            });
            if !back {
                depart(&mut rows, &departure.item_id);
            }
            if after(&last, departure.changed_seq, &departure.item_id) {
                last = StatePosition {
                    repository: position.repository.clone(),
                    changed_seq: departure.changed_seq,
                    item_id: Some(departure.item_id.clone()),
                };
            }
        }
        position = last;
        view = page.view;
        if !page.has_more {
            return Ok(Some((
                rows,
                Feed {
                    position,
                    through: page.through,
                    view,
                },
            )));
        }
    }
}

/// `rows` (the folders above the roots) with `roots` read from the bootstrap
/// position, as `read_feed` reads them. A read the server resets midway
/// starts again, three times at most.
fn read_from_start(
    remote: &Remote,
    repository: &RepositoryIdentity,
    rows: &Rows,
    roots: &[ItemId],
    held: &Rows,
    held_through: Option<&Cursor>,
) -> Result<(Rows, Feed)> {
    for _ in 0..3 {
        let start = StatePosition {
            repository: repository.clone(),
            changed_seq: 0,
            item_id: None,
        };
        if let Some(read) = read_feed(
            remote,
            rows.clone(),
            start,
            Vec::new(),
            roots,
            held,
            held_through,
        )? {
            return Ok(read);
        }
    }
    Err(LocalError::Server {
        status: "STATE_RESET".into(),
    })
}

/// A page answers its request and stays within what its cursor published.
fn check_page(
    request: &StateRequest,
    page: &StatePage,
    held_through: Option<&Cursor>,
) -> Result<()> {
    let position = &request.after;
    if page.after != *position
        || page.through.repository != position.repository
        || page.entries.len() + page.departed.len() > request.limit
        || page.has_more && page.entries.is_empty() && page.departed.is_empty()
        || page
            .entries
            .iter()
            .any(|entry| entry.changed_seq > page.through.repo_seq)
        || page.departed.iter().any(|departure| {
            departure.changed_seq > page.through.repo_seq
                || !after(position, departure.changed_seq, &departure.item_id)
        })
        || held_through.is_some_and(|through| through.repo_seq > page.through.repo_seq)
    {
        return Err(integrity("a state page does not answer its request"));
    }
    Ok(())
}

/// The new head of each item `events` change: the base they name plus one per
/// event, as Core numbers them.
fn new_heads(events: &[synck_vcs::types::EventProposal]) -> Result<BTreeMap<ItemId, i64>> {
    let mut heads = BTreeMap::new();
    for event in events {
        let item = event
            .item_id
            .clone()
            .ok_or_else(|| LocalError::Integrity("an event names no item".into()))?;
        let head = heads.entry(item).or_insert(event.base_seq.unwrap_or(0));
        *head += 1;
    }
    Ok(heads)
}

impl ServerCheckout {
    /// Open and lock the checkout at `root`, finishing an interrupted pull.
    pub fn open(root: &Path) -> Result<Self> {
        let root_path = root.canonicalize().at("resolve", root)?;
        let metadata_path = root_path.join(".synck");
        let lock = acquire_lock(&metadata_path, false)?;
        let config: Config = serde_json::from_reader(open_regular_file_nofollow(
            &metadata_path.join("config.json"),
        )?)?;
        if config.kind != KIND {
            return Err(LocalError::Invalid("not a server checkout".into()));
        }
        let local = LocalDatabase::without_history(metadata_path.join(LOCAL_DATABASE));
        initialize_checkout_schema(&local)?;
        crate::repository::cleanup_tmp(&metadata_path.join("tmp"))?;
        let checkout = Self {
            root: Dir::open_ambient_dir(&root_path, ambient_authority()).at("open", &root_path)?,
            root_path,
            metadata_path,
            config,
            local,
            token: None,
            _lock: lock,
        };
        if let Some(intent) = read_json::<PullIntent>(&checkout.metadata_path, PULL_INTENT)? {
            checkout.complete_pull(&intent)?;
        }
        Ok(checkout)
    }

    pub fn root_path(&self) -> &Path {
        &self.root_path
    }

    pub fn url(&self) -> &str {
        &self.config.url
    }

    pub fn repository_id(&self) -> &synck_vcs::types::RepoId {
        &self.config.repository.repo_id
    }

    pub fn author(&self) -> &str {
        &self.config.author
    }

    /// Send `token` on this checkout's requests instead of reading
    /// `.synck/remote-token`.
    pub fn with_token(mut self, token: &str) -> Self {
        self.token = Some(token.to_string());
        self
    }

    /// Keep the token given with [`Self::with_token`] in
    /// `.synck/remote-token`, for later commands opened without one.
    pub fn remember_token(&self) -> Result<()> {
        let token = self
            .token
            .as_deref()
            .ok_or_else(|| LocalError::Invalid("no token to remember".into()))?;
        write_token(&self.metadata_path, token)
    }

    fn remote(&self) -> Result<Remote> {
        let remote = match &self.token {
            Some(token) => Remote::new(&self.config.url, token)?,
            None => remote_client(&self.metadata_path, &self.config.url)?,
        }
        .speaking_3();
        connect(&remote, Some(&self.config.repository))?;
        Ok(remote)
    }

    fn load(&self) -> Result<Base> {
        let connection = self.local.open_readonly()?;
        let mut statement = connection.prepare(
            "SELECT item_id, item_type, parent_id, name, head_seq, lifecycle_state,
                    content_id, content_size, changed_seq, ancestor
             FROM local_checkout_items",
        )?;
        let parse = |id: String| {
            ItemId::parse(id).map_err(|error| LocalError::Integrity(error.to_string()))
        };
        let mut rows = Rows::new();
        let mut query = statement.query([])?;
        while let Some(row) = query.next()? {
            let item_id = parse(row.get(0)?)?;
            let kind = match row.get::<_, String>(1)?.as_str() {
                "FILE" => NodeKind::File,
                _ => NodeKind::Folder,
            };
            let content = match (
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<i64>>(7)?,
            ) {
                (Some(id), Some(size)) => Some((
                    ObjectId::parse(&id)
                        .map_err(|error| LocalError::Integrity(error.to_string()))?,
                    u64::try_from(size)
                        .map_err(|_| LocalError::Integrity("negative size".into()))?,
                )),
                _ => None,
            };
            rows.insert(
                item_id.clone(),
                Row {
                    item_id,
                    kind,
                    parent_id: row.get::<_, Option<String>>(2)?.map(parse).transpose()?,
                    name: row.get(3)?,
                    head_seq: row.get(4)?,
                    lifecycle: row.get(5)?,
                    content,
                    changed_seq: row.get::<_, i64>(8)? as u64,
                    ancestor: row.get(9)?,
                },
            );
        }
        let roots = connection
            .prepare("SELECT item_id, path FROM local_checkout_roots")?
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .map(|row| {
                let (id, path) = row?;
                Ok((parse(id)?, path))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let position = connection
            .prepare("SELECT position, through, view FROM local_checkout_position")?
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            })?
            .next()
            .transpose()?
            .and_then(|(position, through, view)| Some((position, through?, view)))
            .map(|(position, through, view)| -> Result<_> {
                Ok(Feed {
                    position: serde_json::from_str(&position)?,
                    through: serde_json::from_str(&through)?,
                    view,
                })
            })
            .transpose()?;
        Ok(Base {
            rows,
            roots,
            position,
        })
    }

    /// Install a base change in one transaction.
    fn install(
        &self,
        upserts: &[Row],
        removed: &[ItemId],
        roots: Option<&BTreeMap<ItemId, String>>,
        position: Option<(&StatePosition, &Cursor, &[u8])>,
    ) -> Result<()> {
        let mut connection = self.local.open_writable()?;
        let transaction = connection.transaction()?;
        for id in removed {
            transaction.execute(
                "DELETE FROM local_checkout_items WHERE item_id = ?1",
                [id.as_str()],
            )?;
        }
        for row in upserts {
            transaction.execute(
                "INSERT OR REPLACE INTO local_checkout_items(item_id, item_type, parent_id, name,
                     head_seq, lifecycle_state, content_id, content_size, changed_seq, ancestor)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    row.item_id.as_str(),
                    row.kind.as_item_type(),
                    row.parent_id.as_ref().map(ItemId::as_str),
                    row.name,
                    row.head_seq,
                    row.lifecycle,
                    row.content.as_ref().map(|(id, _)| id.as_str()),
                    row.content.as_ref().map(|(_, size)| *size as i64),
                    row.changed_seq as i64,
                    row.ancestor,
                ],
            )?;
        }
        if let Some(roots) = roots {
            transaction.execute("DELETE FROM local_checkout_roots", [])?;
            for (id, path) in roots {
                transaction.execute(
                    "INSERT INTO local_checkout_roots(item_id, path) VALUES (?1, ?2)",
                    params![id.as_str(), path],
                )?;
            }
        }
        if let Some((position, through, view)) = position {
            transaction.execute(
                "INSERT OR REPLACE INTO local_checkout_position(singleton, position, through, view)
                 VALUES (1, ?1, ?2, ?3)",
                params![
                    serde_json::to_string(position)?,
                    serde_json::to_string(through)?,
                    view
                ],
            )?;
        }
        transaction.commit()?;
        Ok(())
    }

    fn object_path(&self, id: &ObjectId) -> Result<PathBuf> {
        Ok(self
            .metadata_path
            .join(OBJECTS)
            .join(crate::objects::plain_digest(id)?))
    }

    /// Fetch the objects not cached yet, verified, into `objects/`.
    fn cache(&self, remote: &Remote, ids: impl IntoIterator<Item = ObjectId>) -> Result<()> {
        let mut missing = Vec::new();
        for id in ids.into_iter().collect::<BTreeSet<_>>() {
            if !self.object_path(&id)?.exists() {
                missing.push(id);
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        remote.get_objects(&missing, |id, _, bytes| {
            let staged = self
                .metadata_path
                .join("tmp")
                .join(format!("object-{}", Uuid::new_v4()));
            let mut file = std::fs::File::create(&staged).at("create", &staged)?;
            let mut verified = VerifyingWriter::new(id.clone(), &mut file);
            std::io::copy(bytes, &mut verified)
                .map_err(|error| LocalError::Unreachable(error.to_string()))?;
            verified
                .finish()
                .map_err(|error| integrity(format!("object {id}: {error}")))?;
            file.sync_all().at("sync", &staged)?;
            drop(file);
            replace_file(&staged, &self.object_path(id)?).at("cache object", &staged)?;
            Ok(())
        })?;
        sync_directory(&self.metadata_path.join(OBJECTS))
    }

    /// Remove cached objects the base no longer names, unless a commit is
    /// being sent.
    fn prune(&self, rows: &Rows) -> Result<()> {
        if self.metadata_path.join(COMMIT_INTENT).exists() {
            return Ok(());
        }
        let kept: HashSet<String> = rows
            .values()
            .filter_map(|row| row.content.as_ref())
            .map(|(id, _)| crate::objects::plain_digest(id))
            .collect::<Result<_>>()?;
        let directory = self.metadata_path.join(OBJECTS);
        for entry in std::fs::read_dir(&directory).at("read", &directory)? {
            let entry = entry.at("read", &directory)?;
            if !entry
                .file_name()
                .to_str()
                .is_some_and(|name| kept.contains(name))
            {
                std::fs::remove_file(entry.path()).at("remove", &entry.path())?;
            }
        }
        Ok(())
    }

    fn read_object(&self, id: &ObjectId, size: u64) -> Result<FileBytes> {
        if size > TEXT_DIFF_MAX_BYTES {
            return Ok(FileBytes::TooLarge);
        }
        let path = self.object_path(id)?;
        Ok(FileBytes::Bytes(std::fs::read(&path).at("read", &path)?))
    }

    fn read_working(&self, display: &str, node: &WorkingNode) -> Result<FileBytes> {
        if node.size.is_some_and(|size| size > TEXT_DIFF_MAX_BYTES) {
            return Ok(FileBytes::TooLarge);
        }
        let mut options = OpenOptions::new();
        options.read(true).follow(FollowSymlinks::No);
        let relative = display_to_path(display);
        let mut bytes = Vec::new();
        self.root
            .open_with(&relative, &options)
            .at("open", &relative)?
            .read_to_end(&mut bytes)
            .at("read", &relative)?;
        Ok(FileBytes::Bytes(bytes))
    }

    /// Replace the working file `display` with `bytes`, atomically.
    fn replace_working(&self, display: &str, bytes: &[u8]) -> Result<()> {
        let target = self.root_path.join(display_to_path(display));
        let parent = target.parent().expect("a working path has a parent");
        let staged = parent.join(format!(".synck-tmp-{}", Uuid::new_v4()));
        let mut file = std::fs::File::create(&staged).at("create", &staged)?;
        let written = file.write_all(bytes).and_then(|()| file.sync_all());
        drop(file);
        if let Err(source) = written.and_then(|()| replace_file(&staged, &target)) {
            let _ = std::fs::remove_file(&staged);
            return Err(LocalError::Io {
                action: "write",
                path: target,
                source,
            });
        }
        sync_directory(parent)
    }

    fn observe(
        &self,
        tree: &BTreeMap<String, CommittedNode>,
        selection: &[String],
    ) -> Result<(
        BTreeMap<String, WorkingNode>,
        Vec<Change>,
        HashMap<String, ItemId>,
    )> {
        observe_server_checkout(&self.local, &self.root, tree, selection)
    }

    fn unresolved(&self) -> Result<Vec<Conflict>> {
        Ok(read_conflicts(&self.metadata_path)?
            .into_iter()
            .filter(|record| record.conflicted)
            .map(Conflict::from)
            .collect())
    }

    pub fn status(&self) -> Result<ServerStatus> {
        let base = self.load()?;
        let tree = base_tree(&base.rows, &base.roots)?;
        let (_, changes, _) = self.observe(&tree, &selection(&tree, &base.roots))?;
        let pending = read_json::<CommitIntent>(&self.metadata_path, COMMIT_INTENT)?;
        Ok(ServerStatus {
            changes,
            conflicts: self.unresolved()?,
            pending_commit: pending.map(|intent| intent.commit_id),
            through: base.position.map_or(0, |feed| feed.through.repo_seq),
            fetched: read_json(&self.metadata_path, FETCHED)?.unwrap_or_default(),
        })
    }

    /// The selected paths: those added, or every path when empty. A path
    /// the server no longer serves is not one.
    pub fn checkout_paths(&self) -> Result<Vec<String>> {
        let base = self.load()?;
        Ok(selection(
            &base_tree(&base.rows, &base.roots)?,
            &base.held_roots(),
        ))
    }

    /// The checked-out paths the server no longer serves at their place,
    /// from one paths read: what a pull after `STATE_RESET` may drop. A
    /// root moved elsewhere is named too, and so is one the server answers
    /// with a bare entry (`changed_seq` 0: a folder it names to place
    /// others, such as one above what the caller may read).
    pub fn missing_paths(&self) -> Result<Vec<String>> {
        let remote = self.remote()?;
        let base = self.load()?;
        let tree = base_tree(&base.rows, &base.roots)?;
        let roots: Vec<(String, ItemId)> = tree
            .iter()
            .filter(|(_, node)| base.roots.contains_key(&node.item_id))
            .map(|(path, node)| (path.clone(), node.item_id.clone()))
            .take(MAX_PAGE_RECORDS)
            .collect();
        if roots.is_empty() {
            return Ok(Vec::new());
        }
        let page = remote.paths(&PathsRequest {
            repository: self.config.repository.clone(),
            paths: roots.iter().map(|(path, _)| path.clone()).collect(),
        })?;
        if page.entries.len() != roots.len() {
            return Err(integrity("a paths page does not answer its request"));
        }
        Ok(roots
            .into_iter()
            .zip(page.entries)
            .filter(|((_, id), entry)| {
                entry
                    .as_ref()
                    .filter(|entry| entry.changed_seq > 0)
                    .map(|entry| &entry.item_id)
                    != Some(id)
            })
            .map(|((path, _), _)| path)
            .collect())
    }

    /// The working files' text changes against the base.
    pub fn diff(&self, caller: &Path, inputs: &[PathBuf]) -> Result<Vec<TextDiffEntry>> {
        let base = self.load()?;
        let tree = base_tree(&base.rows, &base.roots)?;
        let (working, all, working_ids) = self.observe(&tree, &selection(&tree, &base.roots))?;
        let changes = select_changes(
            &self.root_path,
            caller,
            inputs,
            &tree,
            &working,
            &working_ids,
            &all,
        )?;
        let mut entries = Vec::new();
        for change in changes {
            let old = historical_file_for_change(&tree, &change);
            let new = working
                .get(&change.path)
                .filter(|node| node.kind == NodeKind::File);
            if old.is_none() && new.is_none() {
                continue;
            }
            let old_bytes = old
                .map(|(_, node)| {
                    self.read_object(
                        node.blob_id.as_ref().expect("a FILE has content"),
                        node.size.expect("a FILE has a size") as u64,
                    )
                })
                .transpose()?;
            let new_bytes = new
                .map(|node| self.read_working(&change.path, node))
                .transpose()?;
            if let Some(entry) = text_diff_entry(
                old.map(|(path, _)| path.to_string()),
                new.map(|_| change.path.clone()),
                old_bytes,
                new_bytes,
            )? {
                entries.push(entry);
            }
        }
        Ok(entries)
    }

    /// The server, after sending a pending commit again. A commit it
    /// refuses leaves its changes in the working files.
    fn connect_finishing_commit(&self) -> Result<Remote> {
        let remote = self.remote()?;
        match self.finish_commit(&remote) {
            Err(LocalError::ChangedOnBothSides { .. }) => {}
            result => result?,
        }
        Ok(remote)
    }

    /// Take in the server's changes since the base, keeping local ones. With
    /// `include`, check out only those paths instead (the working tree must be
    /// clean).
    pub fn pull(&self, include: &[String]) -> Result<PullOutcome> {
        let remote = self.connect_finishing_commit()?;
        let base = self.load()?;
        let tree = base_tree(&base.rows, &base.roots)?;
        let current = selection(&tree, &base.roots);
        if !include.is_empty() {
            let status = self.status()?;
            if !status.changes.is_empty() || !status.conflicts.is_empty() {
                return Err(LocalError::Invalid(
                    "commit or restore the working tree's changes before changing what is checked out"
                        .into(),
                ));
            }
            return self.reselect(&remote, &normalize_paths(include)?);
        }
        let Some(feed) = base.position.clone() else {
            return self.reselect(&remote, &current);
        };
        let roots: Vec<ItemId> = base.roots.keys().cloned().collect();
        let read = read_feed(
            &remote,
            base.rows.clone(),
            feed.position,
            feed.view,
            &roots,
            &base.rows,
            Some(&feed.through),
        )?;
        let (rows, after, reset) = match read {
            Some((rows, after)) => (rows, after, false),
            // What this checkout may read changed: read its roots again.
            None => {
                let ancestors: Rows = base
                    .rows
                    .iter()
                    .filter(|(_, row)| row.ancestor)
                    .map(|(id, row)| (id.clone(), row.clone()))
                    .collect();
                let (rows, after) = read_from_start(
                    &remote,
                    &self.config.repository,
                    &ancestors,
                    &roots,
                    &base.rows,
                    Some(&feed.through),
                )?;
                (rows, after, true)
            }
        };
        let (rows, roots, after, lost) =
            self.settle(&remote, &base, rows, base.roots.clone(), after)?;
        self.advance(&remote, &base, rows, roots, after, reset, lost)
    }

    /// Check out `paths` as well, keeping local changes. A path the checkout
    /// already holds changes nothing; any other reads every root again from
    /// the start, which also takes in the server's changes to them.
    pub fn add(&self, paths: &[String]) -> Result<PullOutcome> {
        let paths = normalize_paths(paths)?;
        if paths.is_empty() {
            return Err(LocalError::Invalid("name the paths to check out".into()));
        }
        let remote = self.connect_finishing_commit()?;
        let base = self.load()?;
        let mut current = selection(&base_tree(&base.rows, &base.roots)?, &base.held_roots());
        if let Some(feed) = &base.position
            && (base.roots.is_empty()
                || paths
                    .iter()
                    .all(|path| current.iter().any(|root| under(path, root))))
        {
            let through = feed.through.repo_seq as i64;
            return Ok(PullOutcome {
                from_repo_seq: through,
                to_repo_seq: through,
                ..PullOutcome::default()
            });
        }
        current.extend(paths);
        self.reselect(&remote, &normalize_paths(&current)?)
    }

    /// What changed on the server under `input` (from `caller`; the
    /// checkout's top for `.` there) since the base, from a state read rooted
    /// there. It changes neither the base nor the working files, and keeps
    /// what it found for `status` until a pull takes it in. A server whose
    /// view of this checkout changed answers `STATE_RESET`: then `pull`.
    pub fn fetch(&self, caller: &Path, input: &Path) -> Result<Fetched> {
        let path = if caller.join(input).canonicalize().ok().as_deref() == Some(&self.root_path) {
            String::new()
        } else {
            normalize_input_path(&self.root_path, caller, input)?
        };
        let remote = self.connect_finishing_commit()?;
        let base = self.load()?;
        let Some(feed) = &base.position else {
            return Err(LocalError::Invalid(
                "this checkout is unfinished; synck pull finishes it".into(),
            ));
        };
        let tree = base_tree(&base.rows, &base.roots)?;
        // The read's roots, placed where they are here: the item at `path`
        // inside what is checked out, or else the roots below `path`.
        let current = selection(&tree, &base.roots);
        let scope: BTreeMap<ItemId, String> = if current.iter().any(|root| under(&path, root))
            || current.is_empty() && !path.is_empty()
        {
            let node = tree.get(&path).ok_or_else(|| {
                LocalError::Invalid(format!("{path} is not a checked-out file or folder"))
            })?;
            BTreeMap::from([(node.item_id.clone(), path.clone())])
        } else {
            let scope: BTreeMap<_, _> = tree
                .iter()
                .filter(|(at, node)| base.roots.contains_key(&node.item_id) && under(at, &path))
                .map(|(at, node)| (node.item_id.clone(), at.clone()))
                .collect();
            if scope.is_empty() && !base.roots.is_empty() {
                return Err(LocalError::Invalid(format!(
                    "nothing is checked out under {path}"
                )));
            }
            scope
        };
        // Only the items under the roots: a departure of a folder above
        // them is then one this read never held.
        let rows: Rows = tree
            .iter()
            .filter(|(at, _)| scope.is_empty() || scope.values().any(|top| under(at, top)))
            .map(|(_, node)| (node.item_id.clone(), base.rows[&node.item_id].clone()))
            .collect();
        let old = base_tree(&rows, &scope)?;
        // The base holds everything to its sequence; an entry at that
        // sequence comes again and changes nothing.
        let start = StatePosition {
            repository: self.config.repository.clone(),
            changed_seq: feed.through.repo_seq,
            item_id: None,
        };
        let ids: Vec<ItemId> = scope.keys().cloned().collect();
        let Some((rows, after)) = read_feed(
            &remote,
            rows,
            start,
            feed.view.clone(),
            &ids,
            &base.rows,
            Some(&feed.through),
        )?
        else {
            return Err(LocalError::Server {
                status: "STATE_RESET".into(),
            });
        };
        let new = base_tree(&rows, &scope)?;

        let (_, changes, _) = self.observe(&tree, &current)?;
        let local = |at: &str, below: bool| {
            changes.iter().any(|change| {
                [Some(&change.path), change.source_path.as_ref()]
                    .into_iter()
                    .flatten()
                    .any(|changed| changed == at || below && under(changed, at))
            })
        };
        let by_id = |tree: &BTreeMap<String, CommittedNode>| -> HashMap<ItemId, (String, i64)> {
            tree.iter()
                .map(|(at, node)| (node.item_id.clone(), (at.clone(), node.head_seq)))
                .collect()
        };
        let (old, new) = (by_id(&old), by_id(&new));
        let mut fetched = Fetched {
            path: path.clone(),
            base: feed.through.repo_seq,
            through: after.through.repo_seq,
            fetched_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            server: Vec::new(),
            both: Vec::new(),
            added: Vec::new(),
            removed: Vec::new(),
        };
        for (id, (at, head)) in &old {
            match new.get(id) {
                None if local(at, true) => fetched.both.push(at.clone()),
                None => fetched.removed.push(at.clone()),
                Some((_, now)) if now == head => {}
                Some(_) if local(at, false) => fetched.both.push(at.clone()),
                Some(_) => fetched.server.push(at.clone()),
            }
        }
        for (id, (at, _)) in &new {
            if !old.contains_key(id) {
                if local(at, false) {
                    fetched.both.push(at.clone());
                } else {
                    fetched.added.push(at.clone());
                }
            }
        }
        for paths in [
            &mut fetched.server,
            &mut fetched.both,
            &mut fetched.added,
            &mut fetched.removed,
        ] {
            paths.sort();
        }
        let mut kept: Vec<Fetched> = read_json(&self.metadata_path, FETCHED)?.unwrap_or_default();
        kept.retain(|record| record.path != path);
        if fetched.changes() > 0 {
            kept.push(fetched.clone());
        }
        write_json(&self.metadata_path, FETCHED, &kept)?;
        Ok(fetched)
    }

    /// Check out `paths` (every path when empty) from scratch: read each
    /// root's state from the start and bring the working files to it.
    fn reselect(&self, remote: &Remote, paths: &[String]) -> Result<PullOutcome> {
        let base = self.load()?;
        let (roots, ancestors) = self.resolve_roots(remote, paths)?;
        let ids: Vec<ItemId> = roots.keys().cloned().collect();
        let rows = ancestors
            .into_iter()
            .map(|row| (row.item_id.clone(), row))
            .collect();
        let held_through = base.position.as_ref().map(|feed| &feed.through);
        let (rows, after) = read_from_start(
            remote,
            &self.config.repository,
            &rows,
            &ids,
            &base.rows,
            held_through,
        )?;
        let (rows, roots, after, lost) = self.settle(remote, &base, rows, roots, after)?;
        self.advance(remote, &base, rows, roots, after, false, lost)
    }

    /// The roots that stay after a read of `roots` into `rows`, with the
    /// paths of those lost. A root the server no longer serves gives way to
    /// the topmost folders the base held under it that the server still
    /// serves, read again with the other roots: a narrower view keeps what
    /// it still reads, and the folders between become ones above the roots.
    /// When no root at all is left the lost ones stay, as no roots would
    /// follow every path. Folders above no remaining root leave the base,
    /// so none lingers as a change or blocks a later checkout.
    fn settle(
        &self,
        remote: &Remote,
        base: &Base,
        rows: Rows,
        roots: BTreeMap<ItemId, String>,
        after: Feed,
    ) -> Result<(Rows, BTreeMap<ItemId, String>, Feed, Vec<String>)> {
        if roots.keys().all(|id| rows.contains_key(id)) {
            return Ok((rows, roots, after, Vec::new()));
        }
        let old_tree = base_tree(&base.rows, &base.roots)?;
        let old_paths: HashMap<&ItemId, &String> = old_tree
            .iter()
            .map(|(path, node)| (&node.item_id, path))
            .collect();
        let mut lost = Vec::new();
        let mut kept = BTreeMap::new();
        let mut tops = Vec::new();
        for (id, path) in &roots {
            if rows.contains_key(id) {
                kept.insert(id.clone(), path.clone());
            } else {
                let at = old_paths.get(id).map_or(path, |at| *at);
                lost.push(at.clone());
                tops.extend(old_paths.get(id).copied());
            }
        }
        lost.sort();
        // The folders the base held under the lost roots, shallowest first.
        let mut below: Vec<(&String, &ItemId)> = old_tree
            .iter()
            .filter(|(path, node)| {
                node.kind == NodeKind::Folder
                    && tops.iter().any(|top| path.starts_with(&format!("{top}/")))
            })
            .map(|(path, node)| (path, &node.item_id))
            .collect();
        below.sort_by_key(|(path, _)| path.matches('/').count());
        below.truncate(MAX_PAGE_RECORDS.saturating_sub(kept.len()));
        let mut settled = None;
        if !below.is_empty() {
            // They start as folders above the roots; the read replaces those
            // it serves.
            let mut seed: Rows = base
                .rows
                .iter()
                .filter(|(_, row)| row.ancestor)
                .map(|(id, row)| (id.clone(), row.clone()))
                .collect();
            for id in roots.keys().chain(below.iter().map(|(_, id)| *id)) {
                if let Some(row) = base.rows.get(id).filter(|_| !kept.contains_key(id)) {
                    seed.insert(
                        id.clone(),
                        Row {
                            ancestor: true,
                            ..row.clone()
                        },
                    );
                }
            }
            let ids: Vec<ItemId> = kept
                .keys()
                .chain(below.iter().map(|(_, id)| *id))
                .cloned()
                .collect();
            let (read, read_after) = read_from_start(
                remote,
                &self.config.repository,
                &seed,
                &ids,
                &base.rows,
                base.position.as_ref().map(|feed| &feed.through),
            )?;
            let mut more = kept.clone();
            for (path, id) in &below {
                let top = read.get(*id).is_some_and(|row| {
                    !row.ancestor
                        && row
                            .parent_id
                            .as_ref()
                            .and_then(|parent| read.get(parent))
                            .is_none_or(|parent| parent.ancestor)
                });
                if top {
                    more.insert((*id).clone(), (*path).clone());
                }
            }
            if more.len() > kept.len() {
                settled = Some((read, more, read_after));
            }
        }
        let (mut rows, roots, after) = match settled {
            Some(settled) => settled,
            None if kept.is_empty() => return Ok((rows, roots, after, lost)),
            None => (rows, kept, after),
        };
        let mut above = HashSet::new();
        for id in roots.keys() {
            let mut at = rows.get(id).and_then(|row| row.parent_id.clone());
            while let Some(parent) = at.filter(|parent| above.insert(parent.clone())) {
                at = rows.get(&parent).and_then(|row| row.parent_id.clone());
            }
        }
        rows.retain(|id, row| !row.ancestor || above.contains(id));
        Ok((rows, roots, after, lost))
    }

    /// The items at `paths`, as roots under their real names, and the folders
    /// above them. Paths inside another are dropped.
    fn resolve_roots(
        &self,
        remote: &Remote,
        paths: &[String],
    ) -> Result<(BTreeMap<ItemId, String>, Vec<Row>)> {
        let paths: Vec<&String> = paths
            .iter()
            .filter(|path| {
                !paths
                    .iter()
                    .any(|other| path.starts_with(&format!("{other}/")))
            })
            .collect();
        if paths.is_empty() {
            return Ok((BTreeMap::new(), Vec::new()));
        }
        let mut asked = BTreeSet::new();
        for path in &paths {
            let mut prefix = String::new();
            for name in path.split('/') {
                prefix = if prefix.is_empty() {
                    name.to_string()
                } else {
                    format!("{prefix}/{name}")
                };
                asked.insert(prefix.clone());
            }
        }
        if asked.len() > MAX_PAGE_RECORDS {
            return Err(LocalError::Invalid(
                "too many paths to check out at once".into(),
            ));
        }
        let asked: Vec<String> = asked.into_iter().collect();
        let page = remote.paths(&PathsRequest {
            repository: self.config.repository.clone(),
            paths: asked.clone(),
        })?;
        if page.entries.len() != asked.len() {
            return Err(integrity("a paths page does not answer its request"));
        }
        let found: HashMap<&String, Option<StateEntry>> = asked.iter().zip(page.entries).collect();
        let mut roots = BTreeMap::new();
        let mut ancestors = BTreeMap::new();
        for path in paths {
            let mut prefix = String::new();
            let mut real = String::new();
            let names: Vec<&str> = path.split('/').collect();
            for (index, name) in names.iter().enumerate() {
                prefix = if prefix.is_empty() {
                    (*name).to_string()
                } else {
                    format!("{prefix}/{name}")
                };
                let entry = found[&prefix].as_ref().ok_or_else(|| {
                    LocalError::Invalid(format!("{path} is not in the repository"))
                })?;
                let last = index + 1 == names.len();
                let row = Row::from_entry(entry, !last)?
                    .filter(|row| last || row.kind == NodeKind::Folder)
                    .ok_or_else(|| {
                        LocalError::Invalid(format!("{prefix} is not a file or folder"))
                    })?;
                real = if real.is_empty() {
                    row.name.clone()
                } else {
                    format!("{real}/{}", row.name)
                };
                if last {
                    roots.insert(row.item_id.clone(), real.clone());
                } else {
                    ancestors.insert(row.item_id.clone(), row);
                }
            }
        }
        ancestors.retain(|id, _| !roots.contains_key(id));
        Ok((roots, ancestors.into_values().collect()))
    }

    /// Bring the working files and the base from `base` to `rows`, keeping
    /// every local change and merging files changed on both sides. After a
    /// `reset`, an item that left `rows` with local changes in or below it
    /// leaves the base but keeps its working files. `lost` names the roots
    /// `settle` dropped.
    #[allow(clippy::too_many_arguments)]
    fn advance(
        &self,
        remote: &Remote,
        base: &Base,
        rows: Rows,
        roots: BTreeMap<ItemId, String>,
        after: Feed,
        reset: bool,
        lost: Vec<String>,
    ) -> Result<PullOutcome> {
        let old_tree = base_tree(&base.rows, &base.roots)?;
        let new_tree = base_tree(&rows, &roots)?;
        let old_selection = selection(&old_tree, &base.roots);
        let new_selection = selection(&new_tree, &roots);
        let observed =
            if base.position.is_none() || old_selection.is_empty() || new_selection.is_empty() {
                Vec::new()
            } else {
                let mut paths = old_selection;
                paths.extend(new_selection);
                paths.sort();
                paths.dedup();
                paths
            };
        let (working, _, working_ids) = self.observe(&old_tree, &observed)?;
        let mut records = read_conflicts(&self.metadata_path)?;
        let settled: HashSet<ItemId> = records
            .iter()
            .filter(|record| {
                new_tree.get(&record.path).is_some_and(|node| {
                    node.item_id == record.item_id && node.head_seq == record.head_seq
                }) && working
                    .get(&record.path)
                    .and_then(|node| node.digest_hex.as_deref())
                    == Some(record.digest.as_str())
            })
            .map(|record| record.item_id.clone())
            .collect();
        let mut plan = plan_pull(&old_tree, &new_tree, &working, &working_ids, true, &settled)?;
        let mut kept = Vec::new();
        if reset {
            // A local change to an item no longer served, or below a folder
            // no longer served: no write may touch it, and the files stay.
            let gone: Vec<(&String, &ItemId)> = old_tree
                .iter()
                .filter(|(_, node)| !rows.contains_key(&node.item_id))
                .map(|(path, node)| (path, &node.item_id))
                .collect();
            let mut keep = HashSet::new();
            plan.conflicts.retain(|path| {
                let mut left: Vec<ItemId> = working_ids
                    .get(path)
                    .filter(|id| !rows.contains_key(*id))
                    .cloned()
                    .into_iter()
                    .collect();
                left.extend(
                    gone.iter()
                        .filter(|(gone, _)| path == *gone || path.starts_with(&format!("{gone}/")))
                        .map(|(_, id)| (*id).clone()),
                );
                if left.is_empty() {
                    return true;
                }
                keep.extend(left);
                kept.push(path.clone());
                false
            });
            plan.items.retain(|item| !keep.contains(&item.item_id));
        }
        if !plan.conflicts.is_empty() {
            return Err(LocalError::CannotMerge {
                paths: plan.conflicts,
            });
        }
        // Every byte the pull writes is cached before anything is written, so
        // finishing it never needs the server.
        let mut wanted = Vec::new();
        for item in &plan.items {
            if let Some(state) = item.before.as_ref().filter(|state| state.live)
                && let Some(id) = &state.blob_id
            {
                wanted.push(id.clone());
            }
        }
        for path in &plan.merges {
            wanted.extend(new_tree[path].blob_id.clone());
            wanted.extend(old_tree.get(path).and_then(|node| node.blob_id.clone()));
        }
        self.cache(remote, wanted)?;
        reject_ignored_restore_descendants(&self.root, &new_tree, &plan.items, &working)?;
        self.validate_inverse_destinations(&plan.items)?;

        let mut merged = Vec::new();
        for path in &plan.merges {
            let theirs = &new_tree[path];
            let mine = &working[path];
            let text = self.merge_text(old_tree.get(path), theirs, path, mine)?;
            let (digest, theirs_path, conflicted) = match &text {
                Some((bytes, conflicted)) => (hex(&Sha256::digest(bytes)), None, *conflicted),
                None => (
                    mine.digest_hex
                        .clone()
                        .expect("a scanned FILE has a digest"),
                    Some(self.theirs_path(path)?),
                    true,
                ),
            };
            let merge_base = theirs_path
                .is_some()
                .then(|| merge_base(&records, &theirs.item_id, old_tree.get(path)))
                .flatten();
            records.retain(|record| record.path != *path);
            records.push(Merged {
                path: path.clone(),
                item_id: theirs.item_id.clone(),
                head_seq: theirs.head_seq,
                digest,
                theirs: theirs_path.clone(),
                conflicted,
                base: merge_base,
            });
            merged.push((path, theirs, text, theirs_path));
        }
        if !merged.is_empty() {
            write_conflicts(&self.metadata_path, &records)?;
        }
        for (path, theirs, text, theirs_path) in merged {
            match (text, theirs_path) {
                (Some((bytes, _)), _) => self.replace_working(path, &bytes)?,
                (None, Some(copy)) => self.write_target_file(
                    &copy,
                    theirs.blob_id.as_ref().expect("a FILE has content"),
                    theirs.size.expect("a FILE has a size"),
                )?,
                (None, None) => unreachable!("a merge keeps text or both versions"),
            }
        }

        let merges = plan.merges;
        let intent = PullIntent {
            items: plan.items,
            upserts: rows
                .values()
                .filter(|row| base.rows.get(&row.item_id) != Some(row))
                .cloned()
                .collect(),
            removed: base
                .rows
                .keys()
                .filter(|id| !rows.contains_key(*id))
                .cloned()
                .collect(),
            roots,
            position: after.position,
            through: after.through,
            view: after.view,
        };
        if !intent.items.is_empty() {
            write_json(&self.metadata_path, PULL_INTENT, &intent)?;
        }
        self.complete_pull(&intent)?;
        let conflicts: Vec<String> = self
            .unresolved()?
            .into_iter()
            .map(|conflict| conflict.path)
            .collect();
        let (updated, removed) = pulled_paths(&intent.items, &merges, &conflicts);
        Ok(PullOutcome {
            from_repo_seq: base
                .position
                .as_ref()
                .map_or(0, |feed| feed.through.repo_seq as i64),
            to_repo_seq: intent.through.repo_seq as i64,
            updated,
            removed,
            conflicts,
            kept,
            lost,
            ..PullOutcome::default()
        })
    }

    /// Write the pull's working files, then install its base. Each step
    /// checks what is there first, so a pull interrupted anywhere finishes.
    fn complete_pull(&self, intent: &PullIntent) -> Result<()> {
        if !intent.items.is_empty() {
            self.materialize_inverse_items(&intent.items, PULL_STAGE)?;
        }
        self.install(
            &intent.upserts,
            &intent.removed,
            Some(&intent.roots),
            Some((&intent.position, &intent.through, &intent.view)),
        )?;
        let base = self.load()?;
        let tree = base_tree(&base.rows, &base.roots)?;
        self.observe(&tree, &selection(&tree, &base.roots))?;
        if !intent.items.is_empty() {
            self.remove_inverse_stage(PULL_STAGE)?;
            remove_json(&self.metadata_path, PULL_INTENT)?;
        }
        // The base now holds every change a fetch found.
        remove_json(&self.metadata_path, FETCHED)?;
        // A clean merge is an ordinary change once the base is the server's.
        let mut records = read_conflicts(&self.metadata_path)?;
        let before = records.len();
        records.retain(|record| record.conflicted);
        if records.len() != before {
            write_conflicts(&self.metadata_path, &records)?;
        }
        self.prune(&base.rows)
    }

    /// The three-way text merge of a file changed on both sides, or None when
    /// a side is not text or too large.
    fn merge_text(
        &self,
        base: Option<&CommittedNode>,
        theirs: &CommittedNode,
        path: &str,
        mine: &WorkingNode,
    ) -> Result<Option<(Vec<u8>, bool)>> {
        let text = |bytes: FileBytes| match bytes {
            FileBytes::Bytes(bytes) => crate::merge::text(path, bytes),
            FileBytes::TooLarge => None,
        };
        let object = |node: &CommittedNode| {
            self.read_object(
                node.blob_id.as_ref().expect("a FILE has content"),
                node.size.expect("a FILE has a size") as u64,
            )
        };
        let base_text = match base {
            Some(node) => text(object(node)?),
            None => Some(String::new()),
        };
        let (Some(base), Some(mine), Some(theirs)) = (
            base_text,
            text(self.read_working(path, mine)?),
            text(object(theirs)?),
        ) else {
            return Ok(None);
        };
        let merged = crate::merge::merge_text(&base, &mine, &theirs);
        Ok(Some((merged.text.into_bytes(), merged.conflicted)))
    }

    fn theirs_path(&self, path: &str) -> Result<String> {
        crate::merge::theirs_path(path, |candidate| {
            std::fs::symlink_metadata(self.root_path.join(display_to_path(candidate))).is_ok()
        })
        .ok_or_else(|| {
            LocalError::Invalid(format!(
                "no free name beside {path} for the repository's version"
            ))
        })
    }

    /// Mark conflicts resolved. A text file must no longer hold markers.
    pub fn resolve(&self, caller: &Path, inputs: &[PathBuf]) -> Result<Vec<String>> {
        let mut records = read_conflicts(&self.metadata_path)?;
        let mut resolved = Vec::new();
        for input in inputs {
            let path = normalize_input_path(&self.root_path, caller, input)?;
            let Some(index) = records
                .iter()
                .position(|record| record.conflicted && record.path == path)
            else {
                return Err(LocalError::Invalid(format!(
                    "no unresolved conflict at {path}"
                )));
            };
            if records[index].theirs.is_none() {
                let file = self.root_path.join(display_to_path(&path));
                if crate::merge::has_conflict_markers(&std::fs::read(&file).at("read", &file)?) {
                    return Err(LocalError::Invalid(format!(
                        "{path} still has conflict markers"
                    )));
                }
            }
            records.remove(index);
            resolved.push(path);
        }
        write_conflicts(&self.metadata_path, &records)?;
        Ok(resolved)
    }

    /// Put the base's version of a file back, or with `item_seq` an earlier
    /// version of it from its history on the server.
    pub fn restore(&self, caller: &Path, input: &Path, item_seq: Option<i64>) -> Result<()> {
        let path = normalize_input_path(&self.root_path, caller, input)?;
        let base = self.load()?;
        let tree = base_tree(&base.rows, &base.roots)?;
        let node = tree
            .get(&path)
            .filter(|node| node.kind == NodeKind::File)
            .ok_or_else(|| LocalError::Invalid(format!("{path} is not a checked-out file")))?;
        let (id, size) = match item_seq {
            None => (
                node.blob_id.clone().expect("a FILE has content"),
                node.size.expect("a FILE has a size") as u64,
            ),
            Some(seq) => {
                let version = self
                    .file_versions(&node.item_id)?
                    .into_iter()
                    .find(|version| version.item_seq == seq)
                    .ok_or_else(|| LocalError::Invalid(format!("{path} has no version {seq}")))?;
                (
                    ObjectId::parse(&version.blob_id)
                        .map_err(|error| LocalError::Integrity(error.to_string()))?,
                    version.size as u64,
                )
            }
        };
        if !self.object_path(&id)?.exists() {
            self.cache(&self.remote()?, [id.clone()])?;
        }
        let FileBytes::Bytes(bytes) = self.read_object(&id, 0)? else {
            unreachable!("read in full");
        };
        if bytes.len() as u64 != size {
            return Err(integrity(format!("object {id} is not its size")));
        }
        if let Some(parent) = Path::new(&path)
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(self.root_path.join(parent)).at("create", parent)?;
        }
        self.replace_working(&path, &bytes)?;
        let mut records = read_conflicts(&self.metadata_path)?;
        let before = records.len();
        records.retain(|record| record.path != path);
        if records.len() != before {
            write_conflicts(&self.metadata_path, &records)?;
        }
        Ok(())
    }

    /// Copy out the version both sides of an unresolved conflict started
    /// from, for a program that merges the file.
    pub fn export_base(&self, caller: &Path, input: &Path, destination: &Path) -> Result<()> {
        let path = normalize_input_path(&self.root_path, caller, input)?;
        let base = conflict_base(&self.metadata_path, &path)?;
        let (parent, _, destination) =
            resolve_export_destination(caller, destination, &self.metadata_path)?;
        if !self.object_path(&base.blob_id)?.exists() {
            self.cache(&self.remote()?, [base.blob_id.clone()])?;
        }
        let staged = parent.join(format!(".synck-tmp-{}", Uuid::new_v4()));
        let result = std::fs::copy(self.object_path(&base.blob_id)?, &staged)
            .at("write", &staged)
            .and_then(|_| crate::repository::sync_file(&staged))
            .and_then(|()| {
                crate::repository::rename_noreplace(&staged, &destination)
                    .at("publish export", &destination)
            });
        if result.is_err() {
            let _ = std::fs::remove_file(&staged);
        }
        result?;
        sync_directory(&parent)
    }

    /// Send the working tree's changes, or those under `inputs`, as one
    /// commit. Nothing changes here unless the server accepts it.
    pub fn commit(
        &self,
        caller: &Path,
        inputs: &[PathBuf],
        message: Option<&str>,
        dry_run: bool,
    ) -> Result<ServerCommit> {
        validate_commit_message(message)?;
        let remote = if dry_run { None } else { Some(self.remote()?) };
        if let Some(remote) = &remote {
            self.finish_commit(remote)?;
        }
        let unresolved = self.unresolved()?;
        if !unresolved.is_empty() {
            return Err(LocalError::Unresolved {
                paths: unresolved
                    .into_iter()
                    .map(|conflict| conflict.path)
                    .collect(),
            });
        }
        let base = self.load()?;
        let tree = base_tree(&base.rows, &base.roots)?;
        let (working, all, working_ids) = self.observe(&tree, &selection(&tree, &base.roots))?;
        let changes = select_changes(
            &self.root_path,
            caller,
            inputs,
            &tree,
            &working,
            &working_ids,
            &all,
        )?;
        if changes.is_empty() {
            return Ok(ServerCommit::Clean);
        }
        let mut objects = HashMap::new();
        for change in &changes {
            let Some(node) = working
                .get(&change.path)
                .filter(|node| node.kind == NodeKind::File)
            else {
                continue;
            };
            if matches!(change.kind, ChangeKind::Add | ChangeKind::Modify) || change.content_changed
            {
                let digest = node
                    .digest_hex
                    .as_deref()
                    .expect("a scanned FILE has a digest");
                let id = ObjectId::parse(&format!("sha256:{digest}"))
                    .map_err(|error| LocalError::Integrity(error.to_string()))?;
                objects.insert(change.path.clone(), id);
            }
        }
        let built = build_intents(&tree, &working, &changes, &working_ids, &objects, None)?;
        let mut intents = built.intents;
        let current = current_items(&base.rows)?;
        fill_trash_descendants(&mut intents, &current);
        let events = materialize_events(
            &self.config.repository.repo_id,
            message,
            intents.clone(),
            &current,
        )?;
        let Some(remote) = remote else {
            return Ok(ServerCommit::DryRun {
                events: events.events.len() + events.ref_events.len(),
                changes,
            });
        };
        for (path, id) in &objects {
            self.capture(path, id, working[path].size.expect("a FILE has a size"))?;
        }
        // Metadata objects travel with the commit; they wait in the cache.
        for metadata in events
            .events
            .iter()
            .filter_map(|event| event.set_metadata.as_ref())
            .chain(
                events
                    .ref_events
                    .iter()
                    .filter_map(|event| event.set_metadata.as_ref()),
            )
            .filter_map(|metadata| metadata.payload())
        {
            let path = self.object_path(&metadata.id())?;
            if !path.exists() {
                std::fs::write(&path, metadata.payload()).at("write", &path)?;
            }
        }

        let mut records: Vec<ProposalRecord> = events
            .events
            .iter()
            .cloned()
            .map(ProposalRecord::Item)
            .chain(events.ref_events.iter().cloned().map(ProposalRecord::Ref))
            .collect();
        let mut guards = events.subtree_guards.clone();
        guards.sort_unstable_by(|left, right| left.root_item_id.cmp(&right.root_item_id));
        for guard in guards {
            records.extend(ProposalRecord::subtree_guard(guard).map_err(integrity)?);
        }
        let operation_id = Uuid::new_v4().to_string();
        let (pages, request) = proposal_pages(
            &self.config.repository,
            &operation_id,
            &records,
            CommitMetadata {
                author_id: self.config.author.clone(),
                committer_id: self.config.author.clone(),
                message: message.map(str::to_string),
                occurred_at: None,
            },
        )?;
        let commit_id = synck_sync::validate_submit(&request)
            .map_err(integrity)?
            .commit_id
            .to_string();
        let rows = committed_rows(&base.rows, &intents, &events.events)?;
        let paths = changes
            .iter()
            .filter_map(|change| {
                let id = working_ids
                    .get(&change.path)
                    .or_else(|| built.created_ids.get(&change.path))
                    .or_else(|| tree.get(&change.path).map(|node| &node.item_id))?;
                Some((id.clone(), change.path.clone()))
            })
            .collect();
        let intent = CommitIntent {
            operation_id,
            commit_id: commit_id.clone(),
            pages: pages
                .iter()
                .map(|page| synck_sync::encode(page).map(|bytes| hex(&bytes)))
                .collect::<std::result::Result<_, _>>()
                .map_err(integrity)?,
            request: hex(&synck_sync::encode(&request).map_err(integrity)?),
            rows,
            paths,
        };
        write_json(&self.metadata_path, COMMIT_INTENT, &intent)?;
        self.send(&remote, &intent)?;
        Ok(ServerCommit::Committed(commit_id))
    }

    /// Copy a working file into the object cache, checking it still holds
    /// the bytes the scan saw.
    fn capture(&self, path: &str, id: &ObjectId, size: u64) -> Result<()> {
        let target = self.object_path(id)?;
        if target.exists() {
            return Ok(());
        }
        let mut options = OpenOptions::new();
        options.read(true).follow(FollowSymlinks::No);
        let relative = display_to_path(path);
        let mut source = self
            .root
            .open_with(&relative, &options)
            .at("open", &relative)?;
        let staged = self
            .metadata_path
            .join("tmp")
            .join(format!("capture-{}", Uuid::new_v4()));
        let mut file = std::fs::File::create(&staged).at("create", &staged)?;
        let mut verified = VerifyingWriter::new(id.clone(), &mut file);
        let copied = std::io::copy(&mut source, &mut verified).at("copy", &relative)?;
        if copied != size || verified.finish().is_err() {
            return Err(LocalError::Invalid(format!(
                "{path} changed while it was being committed; commit again"
            )));
        }
        file.sync_all().at("sync", &staged)?;
        drop(file);
        replace_file(&staged, &target).at("cache object", &staged)?;
        Ok(())
    }

    /// Send the pending commit again, if any: its receipt, or acceptance,
    /// installs its rows. Anything but an unreachable server drops it; its
    /// changes stay in the working files.
    fn finish_commit(&self, remote: &Remote) -> Result<()> {
        match read_json::<CommitIntent>(&self.metadata_path, COMMIT_INTENT)? {
            Some(intent) => self.send(remote, &intent),
            None => Ok(()),
        }
    }

    fn send(&self, remote: &Remote, intent: &CommitIntent) -> Result<()> {
        let request: SubmitRequest =
            synck_sync::decode(&unhex(&intent.request)?).map_err(integrity)?;
        let pages = intent
            .pages
            .iter()
            .map(|page| synck_sync::decode::<ProposalPage>(&unhex(page)?).map_err(integrity))
            .collect::<Result<Vec<_>>>()?;
        let result = self.submit(remote, &request, &pages);
        let drop_intent = || remove_json(&self.metadata_path, COMMIT_INTENT);
        match result {
            Ok(Ok(receipt)) => {
                receipt.validate_for(&request).map_err(integrity)?;
                let changed = receipt
                    .published
                    .as_ref()
                    .map_or(0, |cursor| cursor.repo_seq);
                let rows: Vec<Row> = intent
                    .rows
                    .iter()
                    .cloned()
                    .map(|mut row| {
                        row.changed_seq = changed;
                        row
                    })
                    .collect();
                let removed: Vec<ItemId> = Vec::new();
                self.install(&rows, &removed, None, None)?;
                drop_intent()?;
                // Record where the committed items are now, so a move made
                // here is the base's place for them.
                let base = self.load()?;
                let tree = base_tree(&base.rows, &base.roots)?;
                self.observe(&tree, &selection(&tree, &base.roots))?;
                self.prune(&base.rows)
            }
            Ok(Err(items)) => {
                drop_intent()?;
                let mut paths: Vec<String> = items
                    .iter()
                    .map(|item| {
                        intent
                            .paths
                            .get(item)
                            .cloned()
                            .unwrap_or_else(|| item.to_string())
                    })
                    .collect();
                paths.sort();
                paths.dedup();
                Err(LocalError::ChangedOnBothSides { paths })
            }
            // Only an unanswered commit is kept to send again. Any other
            // failure drops it: its changes are still in the working files,
            // and one the server took after all comes back at the next pull.
            Err(error @ LocalError::Unreachable(_)) => Err(error),
            Err(error) => {
                drop_intent()?;
                Err(error)
            }
        }
    }

    /// The receipt of the accepted commit, or the items whose heads moved.
    fn submit(
        &self,
        remote: &Remote,
        request: &SubmitRequest,
        pages: &[ProposalPage],
    ) -> Result<std::result::Result<Receipt, Vec<ItemId>>> {
        if let Some(receipt) = remote.receipt(&request.operation_id)? {
            return Ok(Ok(receipt));
        }
        // Pages expire a day after the first; one expiry starts them over.
        'upload: for _ in 0..2 {
            for page in pages {
                if remote.put_page(page)?.is_none() {
                    continue 'upload;
                }
            }
            let mut uploaded = false;
            loop {
                match remote.submit(request, &[])? {
                    Submitted::Result(SubmitResult::Accepted { receipt }) => {
                        return Ok(Ok(receipt));
                    }
                    Submitted::Result(SubmitResult::Conflict { items }) => {
                        return Ok(Err(items.into_iter().map(|head| head.item_id).collect()));
                    }
                    Submitted::Result(SubmitResult::PolicyLimit { .. }) => {
                        return Err(LocalError::Server {
                            status: "POLICY_LIMIT".into(),
                        });
                    }
                    Submitted::Missing(objects) if !uploaded => {
                        self.upload(remote, &objects)?;
                        uploaded = true;
                    }
                    Submitted::Missing(_) => {
                        return Err(integrity("objects stay missing after upload"));
                    }
                    Submitted::Expired => continue 'upload,
                }
            }
        }
        Err(LocalError::Server {
            status: "UPLOAD_EXPIRED".into(),
        })
    }

    fn upload(&self, remote: &Remote, ids: &[ObjectId]) -> Result<()> {
        let mut pack = Vec::new();
        let mut bytes = 0;
        for (index, id) in ids.iter().enumerate() {
            let path = self.object_path(id)?;
            let size = std::fs::metadata(&path)
                .map_err(|_| {
                    integrity(format!(
                        "the server wants {id}, which this commit does not hold"
                    ))
                })?
                .len();
            pack.push((id.clone(), path, size));
            bytes += size;
            if pack.len() == MAX_PACK_OBJECTS || bytes >= PACK_BYTES || index + 1 == ids.len() {
                remote.put_objects(&pack)?;
                pack.clear();
                bytes = 0;
            }
        }
        Ok(())
    }

    /// Finish the commit being sent, if any. A server checkout commits and
    /// sends in one step, so there is nothing else to push.
    pub fn push(&self) -> Result<Option<String>> {
        let Some(intent) = read_json::<CommitIntent>(&self.metadata_path, COMMIT_INTENT)? else {
            return Ok(None);
        };
        self.send(&self.remote()?, &intent)?;
        Ok(Some(intent.commit_id))
    }

    /// A live file's content versions, from its history on the server.
    pub fn versions(&self, caller: &Path, input: &Path) -> Result<Vec<VersionEntry>> {
        let node = self.live_file(caller, input)?;
        self.file_versions(&node.item_id)
    }

    fn live_file(&self, caller: &Path, input: &Path) -> Result<CommittedNode> {
        let path = normalize_input_path(&self.root_path, caller, input)?;
        let base = self.load()?;
        base_tree(&base.rows, &base.roots)?
            .remove(&path)
            .ok_or_else(|| LocalError::Invalid(format!("path is not a tracked live file: {path}")))
    }

    fn file_versions(&self, item: &ItemId) -> Result<Vec<VersionEntry>> {
        let mut versions = Vec::new();
        for (row, _) in self.item_history(item)? {
            if !synck_file_folder::is_file_content_event(&row.event_type) {
                continue;
            }
            let proposal = row
                .proposal()
                .map_err(|error| LocalError::Integrity(error.to_string()))?;
            if proposal.set_content.is_none() {
                continue;
            }
            let (blob_id, size) = content_from_event(&proposal)?;
            versions.push(VersionEntry {
                item_seq: row.item_seq,
                commit_id: row.commit_id.to_string(),
                created_at: row.created_at,
                blob_id: blob_id.to_string(),
                size,
            });
        }
        Ok(versions)
    }

    /// The commits that changed a live file or folder, oldest first. The
    /// server serves no messages here, and each change names the item's
    /// current path.
    pub fn history(&self, caller: &Path, input: &Path) -> Result<Vec<HistoryCommit>> {
        let path = normalize_input_path(&self.root_path, caller, input)?;
        let base = self.load()?;
        let node = base_tree(&base.rows, &base.roots)?
            .remove(&path)
            .ok_or_else(|| {
                LocalError::Invalid(format!("path is not a tracked live item: {path}"))
            })?;
        let mut commits: Vec<HistoryCommit> = Vec::new();
        for (row, commit) in self.item_history(&node.item_id)? {
            let proposal = row
                .proposal()
                .map_err(|error| LocalError::Integrity(error.to_string()))?;
            let kind = if proposal.create_item.is_some() {
                ChangeKind::Add
            } else if proposal.set_in_trash == Some(true) || proposal.set_tombstoned == Some(true) {
                ChangeKind::Delete
            } else if let Some(kind) =
                ChangeKind::relocation(proposal.set_parent.is_some(), proposal.set_name.is_some())
            {
                kind
            } else {
                ChangeKind::Modify
            };
            let change = Change {
                kind,
                item_type: node.kind.as_item_type().into(),
                path: path.clone(),
                source_path: None,
                content_changed: proposal.set_content.is_some(),
            };
            match commits.last_mut() {
                Some(last) if last.commit_id == commit.commit_id.to_string() => {
                    last.changes.push(change);
                    last.event_count += 1;
                }
                _ => commits.push(HistoryCommit {
                    repo_seq: commit.repo_seq as i64,
                    commit_id: commit.commit_id.to_string(),
                    created_at: commit.occurred_at,
                    author: commit.author_id.to_string(),
                    message: None,
                    changes: vec![change],
                    event_count: 1,
                }),
            }
        }
        Ok(commits)
    }

    /// One item's published events with their commits, read through
    /// `/items/histories`, checked to follow on from each other.
    fn item_history(
        &self,
        item: &ItemId,
    ) -> Result<Vec<(synck_vcs::types::EventRow, synck_sync::ItemCommit)>> {
        let remote = self.remote()?;
        let mut position = ItemHistoryPosition {
            item_id: item.clone(),
            after_seq: 0,
            after_ref_seq: 0,
        };
        let mut rows = Vec::new();
        loop {
            let page = remote.item_histories(&ItemHistoriesRequest {
                repository: self.config.repository.clone(),
                items: vec![position.clone()],
                limit: MAX_PAGE_RECORDS,
            })?;
            let [history] = <[_; 1]>::try_from(page.pages)
                .map_err(|_| integrity("an item history page is not the item's"))?;
            if history.item_id != *item
                || history.has_more && history.events.is_empty() && history.refs.is_empty()
            {
                return Err(integrity("an item history page is not the item's"));
            }
            for event in history.events {
                let CommitEventRow::Item(row) = event else {
                    return Err(integrity("an item event row is a ref's"));
                };
                if row.item_id != *item || row.item_seq as u64 != position.after_seq + 1 {
                    return Err(integrity("item events do not follow on"));
                }
                position.after_seq = row.item_seq as u64;
                let commit = history
                    .commits
                    .iter()
                    .find(|commit| commit.commit_id == row.commit_id)
                    .cloned()
                    .ok_or_else(|| integrity("an item event has no commit"))?;
                rows.push((row, commit));
            }
            for event in history.refs {
                let CommitEventRow::Ref(row) = event else {
                    return Err(integrity("a ref event row is an item's"));
                };
                if row.ref_seq as u64 != position.after_ref_seq + 1 {
                    return Err(integrity("ref events do not follow on"));
                }
                position.after_ref_seq = row.ref_seq as u64;
            }
            if !history.has_more {
                return Ok(rows);
            }
        }
    }
}

/// Fill each trash intent with the live descendants it takes along, as the
/// profile requires them.
fn fill_trash_descendants(intents: &mut [Intent], current: &BTreeMap<ItemId, CurrentItem>) {
    let relocated = synck_file_folder::relocated_items(intents);
    let mut children: BTreeMap<&ItemId, Vec<&CurrentItem>> = BTreeMap::new();
    for item in current.values() {
        if let Some(parent) = &item.parent_item_id {
            children.entry(parent).or_default().push(item);
        }
    }
    for intent in intents.iter_mut() {
        let Intent::Trash { root, descendants } = intent else {
            continue;
        };
        let mut found = Vec::new();
        let mut pending = vec![&root.item_id];
        while let Some(parent) = pending.pop() {
            for child in children.get(parent).into_iter().flatten() {
                pending.push(&child.item_id);
                if child.lifecycle_state == ProfileLifecycleState::Live
                    && !synck_file_folder::leaves_subtree(current, &root.item_id, child, &relocated)
                {
                    found.push(ItemBase {
                        item_id: child.item_id.clone(),
                        base_seq: child.head_seq,
                    });
                }
            }
        }
        found.sort_by(|left, right| left.item_id.cmp(&right.item_id));
        *descendants = found;
    }
}

/// The rows of the items a commit changes, as the server holds them once it
/// accepts the commit.
fn committed_rows(
    rows: &Rows,
    intents: &[Intent],
    events: &[synck_vcs::types::EventProposal],
) -> Result<Vec<Row>> {
    let heads = new_heads(events)?;
    let mut changed: BTreeMap<ItemId, Row> = BTreeMap::new();
    let take = |changed: &BTreeMap<ItemId, Row>, id: &ItemId| -> Result<Row> {
        changed
            .get(id)
            .or_else(|| rows.get(id))
            .cloned()
            .ok_or_else(|| LocalError::Integrity(format!("{id} is not in the base")))
    };
    let mut updates = Vec::new();
    for intent in intents {
        match intent {
            Intent::CreateFolder { item_id, location }
            | Intent::CreateFile {
                item_id, location, ..
            } => {
                let content = match intent {
                    Intent::CreateFile { content, .. } => {
                        Some((content.blob_id.clone(), content.size))
                    }
                    _ => None,
                };
                updates.push(Row {
                    item_id: item_id.clone(),
                    kind: if content.is_some() {
                        NodeKind::File
                    } else {
                        NodeKind::Folder
                    },
                    parent_id: location.parent_item_id.clone(),
                    name: location.name.clone(),
                    head_seq: 0,
                    lifecycle: LIVE,
                    content,
                    changed_seq: 0,
                    ancestor: false,
                });
            }
            Intent::UpdateFolder {
                item_id, location, ..
            } => {
                let mut row = take(&changed, item_id)?;
                row.parent_id = location.parent_item_id.clone();
                row.name = location.name.clone();
                updates.push(row);
            }
            Intent::UpdateFile {
                item_id,
                location,
                content,
                ..
            } => {
                let mut row = take(&changed, item_id)?;
                if let Some(location) = location {
                    row.parent_id = location.parent_item_id.clone();
                    row.name = location.name.clone();
                }
                if let Some(content) = content {
                    row.content = Some((content.blob_id.clone(), content.size));
                }
                updates.push(row);
            }
            Intent::Trash { root, descendants } => {
                for base in std::iter::once(root).chain(descendants) {
                    let mut row = take(&changed, &base.item_id)?;
                    row.lifecycle = TRASH;
                    updates.push(row);
                }
            }
            Intent::Restore { .. } => {
                return Err(LocalError::Integrity(
                    "a working tree commit restores nothing".into(),
                ));
            }
        }
        for row in updates.drain(..) {
            changed.insert(row.item_id.clone(), row);
        }
    }
    for (id, head) in heads {
        changed
            .get_mut(&id)
            .ok_or_else(|| {
                LocalError::Integrity(format!("an event changes {id}, which no intent does"))
            })?
            .head_seq = head;
    }
    Ok(changed.into_values().collect())
}

/// `input`, given from `caller`, as a path from the top of the working tree
/// at `root`.
pub fn repository_path(root: &Path, caller: &Path, input: &Path) -> Result<String> {
    normalize_input_path(root, caller, input)
}

/// Replace `old` with `new` in the text of the working file `path` (relative
/// to `root`), atomically. `old` must occur once, or with `all` at least
/// once. Returns how many were replaced.
pub fn edit_text(root: &Path, path: &str, old: &str, new: &str, all: bool) -> Result<usize> {
    if old.is_empty() {
        return Err(LocalError::Invalid("--old must not be empty".into()));
    }
    let target = root.join(display_to_path(path));
    let metadata = std::fs::symlink_metadata(&target).at("inspect", &target)?;
    if !metadata.file_type().is_file() {
        return Err(LocalError::Invalid(format!("{path} is not a file")));
    }
    let text = String::from_utf8(std::fs::read(&target).at("read", &target)?)
        .map_err(|_| LocalError::Invalid(format!("{path} is not UTF-8 text")))?;
    let count = text.matches(old).count();
    match count {
        0 => {
            return Err(LocalError::Invalid(format!(
                "the text to replace is not in {path}"
            )));
        }
        1 => {}
        _ if all => {}
        _ => {
            return Err(LocalError::Invalid(format!(
                "the text to replace occurs {count} times in {path}; give more of it, or --all"
            )));
        }
    }
    let edited = text.replace(old, new);
    let parent = target.parent().expect("a file has a parent");
    let staged = parent.join(format!(".synck-tmp-{}", Uuid::new_v4()));
    let mut file = std::fs::File::create(&staged).at("create", &staged)?;
    let written = file
        .set_permissions(metadata.permissions())
        .and_then(|()| file.write_all(edited.as_bytes()))
        .and_then(|()| file.sync_all());
    drop(file);
    if let Err(source) = written.and_then(|()| replace_file(&staged, &target)) {
        let _ = std::fs::remove_file(&staged);
        return Err(LocalError::Io {
            action: "write",
            path: target,
            source,
        });
    }
    sync_directory(parent)?;
    Ok(count)
}

impl InverseTarget for ServerCheckout {
    fn target_root(&self) -> &Path {
        &self.root_path
    }

    fn target_metadata(&self) -> &Path {
        &self.metadata_path
    }

    fn write_target_file(&self, display: &str, blob_id: &ObjectId, size: i64) -> Result<()> {
        let target = self.root_path.join(display_to_path(display));
        let parent = target.parent().expect("a working path has a parent");
        let staged = parent.join(format!(".synck-tmp-{}", Uuid::new_v4()));
        let source = self.object_path(blob_id)?;
        let result = (|| -> Result<()> {
            let mut reader = std::fs::File::open(&source).at("open", &source)?;
            let mut file = std::fs::File::create(&staged).at("create", &staged)?;
            let mut verified = VerifyingWriter::new(blob_id.clone(), &mut file);
            let copied = std::io::copy(&mut reader, &mut verified).at("copy", &source)?;
            verified.finish().map_err(|error| {
                LocalError::Integrity(format!("cached object {blob_id}: {error}"))
            })?;
            if copied as i64 != size {
                return Err(LocalError::Integrity(format!(
                    "cached object {blob_id} is not its size"
                )));
            }
            file.sync_all().at("sync", &staged)?;
            rename_noreplace(&staged, &target).at("publish file", &target)?;
            sync_directory(parent)
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&staged);
        }
        result
    }

    fn create_target_folder(&self, display: &str) -> Result<()> {
        let target = self.root_path.join(display_to_path(display));
        match std::fs::symlink_metadata(&target) {
            Ok(metadata) if metadata.file_type().is_dir() => Ok(()),
            Ok(_) => Err(LocalError::Invalid(format!("{display} is not a folder"))),
            Err(_) => {
                std::fs::create_dir(&target).at("create", &target)?;
                sync_directory(target.parent().expect("a working path has a parent"))
            }
        }
    }
}
