//! Format 8 repositories: canonical data and content without a working checkout.
//!
//! Opening and reading never repairs history or touches a working tree. Imported
//! copies are followers. Local activation records an operator's source-retirement
//! acknowledgment; it is not a distributed fencing or federation handoff protocol.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::ambient_authority;
use cap_std::fs::{Dir, OpenOptions as CapOptions};
use rusqlite::{OptionalExtension as _, params};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use synck_file_folder::{
    BlobRef, CurrentItem, Intent, IntentProposal, Location, ProfileLifecycleState,
};
use synck_items::reader::{ItemReader, ReadContext, ReadableItem, RefReadContext};
use synck_sync::{HistoryPage, HistoryRequest, RepositoryIdentity};
use synck_vcs::config::CoreConfig;
use synck_vcs::limits::{MAX_ACTOR_ID_BYTES, MAX_MESSAGE_BYTES};
use synck_vcs::object::{
    EncryptedFrameCheck, Form, HEADER_BYTES, Object, SaltedFrame, content_form,
};
use synck_vcs::repo::Repo;
use synck_vcs::state::{NamespaceKey, StateIndexStore, StateTree};
use synck_vcs::storage::{Storage, StorageBackend};
use synck_vcs::types::{
    AcceptedCommit, CommitEventRow, CommitId, CommitProposal, EventContent, EventProposal,
    ItemCursor, ItemId, ItemRevision, ItemRow, LifecycleState, ObjectId, RefEventProposal,
    RepoEventCursor, RepoId, Timestamp,
};
use synck_vcs::verify::{
    SemanticVerifier, VerifyCommit, VerifyCommitEvent, VerifyEvent, VerifyItem, VerifyRefEvent,
};
use synck_vcs_sqlite::SqliteStorage;
use uuid::Uuid;

use crate::chunk_store::{ChunkStore, OBJECT_STORE_FILE, StorageMode};
use crate::error::{IoContext, LocalError, Result};
use crate::ooxml::{OoxmlKind, chunk_region_lengths};
use crate::repository::{
    RepositoryLock, is_cap_link_or_reparse, is_link_or_reparse, open_regular_file_nofollow,
    remove_tree_nofollow, rename_between_noreplace, rename_noreplace, replace_file, sync_directory,
    sync_file, sync_open_directory,
};

pub const FORMAT_VERSION: u32 = 8;
const MAX_PAYLOAD_BYTES: usize = HEADER_BYTES + synck_items::body_events::MAX_BODY_BYTES;
pub(crate) fn unsupported_format(version: Option<u64>) -> LocalError {
    let reader = match version {
        Some(6) => {
            "Open format 6 with Synck 0.1.x, export its working files, and initialize a new repository with this release."
        }
        Some(7) => {
            "Open format 7 with Synck 0.4.0, export its working files, and initialize a new repository with this release."
        }
        _ => {
            "Open this repository with the release that created it; this release has no migration reader."
        }
    };
    let version = version.map_or_else(|| "missing".to_string(), |value| value.to_string());
    invalid(format!(
        "unsupported repository format {version}; Synck {} requires format-{FORMAT_VERSION}. {reader}",
        env!("CARGO_PKG_VERSION")
    ))
}

const PAGE: usize = 512;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Authority {
    Follower,
    Local,
    /// Independent continuation with no synchronization or rejoin contract.
    IndependentLocal,
}

/// A repository's `config.json`, as `read_config` reads it.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub storage_mode: StorageMode,
    format_version: u32,
    pub repo_id: RepoId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    author: Option<String>,
    pub authority: Authority,
    /// Fixed at creation. The CLI verifies an encrypted repository but holds no key.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub encrypted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    remote: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    hold: bool,
    /// Stored apart, in `checkout.json`.
    #[serde(skip)]
    checkout: Option<crate::checkout::Checkout>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceCursor {
    pub repo_id: RepoId,
    pub parent_item_id: Option<ItemId>,
    pub through_repo_seq: Option<i64>,
    pub name_key: String,
    pub item_id: ItemId,
}

#[derive(Debug, Serialize)]
pub struct NamespacePage {
    pub items: Vec<ItemRow>,
    pub next_cursor: Option<NamespaceCursor>,
}

/// One commit of a complete repository's history, newest-first listing.
#[derive(Debug, Serialize)]
pub struct PortableLogEntry {
    pub repo_seq: i64,
    pub commit_id: CommitId,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub author: String,
    pub committer: String,
    pub message: Option<String>,
    pub events: Vec<PortableLogEvent>,
}

/// One accepted event: its item or ref ledger, position and type.
#[derive(Debug, Serialize)]
pub struct PortableLogEvent {
    pub ledger: &'static str,
    pub item_id: ItemId,
    pub seq: i64,
    pub event_type: String,
}

#[derive(Debug, Serialize)]
pub struct PortableLogPage {
    pub commits: Vec<PortableLogEntry>,
    /// Pass as `before` to read the next, older page. Null at the start.
    pub next_before: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct PortableItem {
    pub item: ReadableItem,
    /// Exact attached-ref history, retained independently from item_seq.
    pub refs: Vec<PortableRef>,
}

/// One attached-ref event and its decoded envelope.
#[derive(Debug, Serialize)]
pub struct PortableRef {
    pub ref_seq: i64,
    pub event_type: String,
    pub commit_id: CommitId,
    pub repo_seq: Option<i64>,
    pub created_at: Timestamp,
    pub event: RefEventProposal,
}

#[derive(Debug, Serialize)]
pub struct VerificationReport {
    pub repo_id: RepoId,
    pub terminal_repo_seq: i64,
    pub commits: u64,
    pub items: u64,
    pub objects: usize,
    pub metadata: usize,
    pub missing_objects: Vec<ObjectId>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub remote_backed_objects: Vec<ObjectId>,
    pub missing_metadata: Vec<ObjectId>,
    pub state_digest: String,
}

/// The OS lock excludes other opens. Canonical writers require exclusive
/// mutable access, so safe callers cannot overlap a write with an archive or
/// composed read on this same handle. Direct external database writes are not
/// supported and bypass that consistency contract.
pub struct PortableRepository {
    agent_lock_tokens: Vec<String>,
    root: PathBuf,
    metadata: Dir,
    config: Config,
    storage: SqliteStorage,
    /// Kept for the value's life, so its reads share one connection.
    object_store: ChunkStore,
    _lock: Arc<RepositoryLock>,
    /// A clone's view of its origin: the origin's checkout files are the
    /// origin's, though this view has no checkout.
    origin_view: bool,
    read_only_clone: bool,
    on_demand: bool,
}

struct BoundedEmailSource<'a> {
    bytes: &'a mut Vec<u8>,
    limit: u64,
}
impl Write for BoundedEmailSource<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() as u64 > self.limit.saturating_sub(self.bytes.len() as u64) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "EMAIL source exceeds parser limit",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A refusal of what the caller asked for: `LocalError::Invalid`.
pub fn invalid(error: impl std::fmt::Display) -> LocalError {
    LocalError::Invalid(error.to_string())
}
/// Stored data that breaks an invariant: `LocalError::Integrity`.
pub fn corrupt(error: impl std::fmt::Display) -> LocalError {
    LocalError::Integrity(error.to_string())
}

/// Open `name` in `dir` for reading: a regular file, never a link.
pub fn regular(dir: &Dir, name: &str, display: &Path) -> Result<File> {
    regular_with_access(dir, name, display, false)
}

fn regular_with_access(dir: &Dir, name: &str, display: &Path, writable: bool) -> Result<File> {
    let mut options = CapOptions::new();
    options
        .read(true)
        .write(writable)
        .follow(FollowSymlinks::No);
    let file = dir
        .open_with(name, &options)
        .at("open portable file", display)?;
    let info = file.metadata().at("inspect portable file", display)?;
    if !info.is_file() || is_cap_link_or_reparse(&info) {
        return Err(corrupt("portable entry is not a regular file"));
    }
    Ok(file.into_std())
}

fn read_small(dir: &Dir, name: &str, max: u64, display: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    regular(dir, name, display)?
        .take(max + 1)
        .read_to_end(&mut bytes)
        .at("read portable file", display)?;
    if bytes.len() as u64 > max {
        return Err(corrupt("portable metadata exceeds its size bound"));
    }
    Ok(bytes)
}

/// Open a repository directory: a real directory, never a link.
pub fn directory(path: &Path) -> Result<Dir> {
    let info = fs::symlink_metadata(path).at("inspect portable directory", path)?;
    if !info.is_dir() || is_link_or_reparse(&info) {
        return Err(corrupt("portable directory is a link or not a directory"));
    }
    Dir::open_ambient_dir(path, ambient_authority()).at("open portable directory", path)
}

/// Copy stored object `id` to `out`, from the chunk store when `chunked` is
/// given, else from `.synck/objects`, and return its length. Both stores hash
/// the bytes they write and refuse a digest other than `id`.
pub fn copy_stored(
    root: &Path,
    metadata: &Dir,
    chunked: Option<&ChunkStore>,
    id: &ObjectId,
    mut out: &mut dyn Write,
) -> Result<u64> {
    if let Some(store) = chunked {
        let size = store.blob_size(id)?;
        store.copy_blob(id, size, &mut out)?;
        return Ok(size);
    }
    let name = id
        .as_str()
        .strip_prefix("sha256:")
        .ok_or_else(|| corrupt("blob ID has no digest"))?;
    let dir = metadata.open_dir_nofollow("objects").map_err(corrupt)?;
    let mut file = regular(&dir, name, &root.join(".synck/objects").join(name))?;
    let mut hasher = Sha256::new();
    let mut size = 0u64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).map_err(invalid)?;
        if count == 0 {
            break;
        }
        out.write_all(&buffer[..count]).map_err(invalid)?;
        hasher.update(&buffer[..count]);
        size = size
            .checked_add(count as u64)
            .ok_or_else(|| corrupt("blob size overflow"))?;
    }
    if hex::encode(hasher.finalize()) != name {
        return Err(corrupt("blob digest mismatch"));
    }
    Ok(size)
}

fn entries(dir: &Dir) -> Result<BTreeSet<String>> {
    dir.entries()
        .map_err(invalid)?
        .map(|entry| portable_entry_name(entry.map_err(invalid)?))
        .collect()
}

fn portable_entry_name(entry: cap_std::fs::DirEntry) -> Result<String> {
    if entry.file_type().map_err(invalid)?.is_symlink() {
        return Err(corrupt("linked portable entry"));
    }
    entry
        .file_name()
        .into_string()
        .map_err(|_| corrupt("non-UTF-8 portable entry name"))
}

fn digest_name(value: &str) -> Result<&str> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(corrupt("noncanonical object filename"));
    }
    Ok(value)
}

fn hash(file: &mut File) -> Result<(String, u64)> {
    let mut digest = Sha256::new();
    let mut count = 0u64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let size = file.read(&mut buffer).map_err(invalid)?;
        if size == 0 {
            break;
        }
        digest.update(&buffer[..size]);
        count = count
            .checked_add(size as u64)
            .ok_or_else(|| corrupt("object size overflow"))?;
    }
    Ok((hex::encode(digest.finalize()), count))
}

fn create_file(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path).at("create private portable file", path)
}

pub(crate) fn private_directory(path: &Path) -> Result<()> {
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .create(path)
        .at("create private portable directory", path)
}

fn ensure_private_directory(path: &Path) -> Result<()> {
    match private_directory(path) {
        Ok(()) => Ok(()),
        Err(LocalError::Io { source, .. })
            if source.kind() == std::io::ErrorKind::AlreadyExists =>
        {
            directory(path).map(|_| ())
        }
        Err(error) => Err(error),
    }
}

fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = create_file(path)?;
    file.write_all(bytes).at("write portable file", path)?;
    file.sync_all().at("sync portable file", path)
}

fn author_valid(author: &str) -> Result<()> {
    if author.trim().is_empty() || author.len() > MAX_ACTOR_ID_BYTES {
        return Err(invalid(
            "author must be nonblank and within the Core author limit",
        ));
    }
    Ok(())
}

/// Commit attribution and idempotency for one direct FILE write.
///
/// The repository author always remains the committer. A repeated
/// `operation_id` returns the write already accepted under it.
#[derive(Clone, Debug, Default)]
pub struct WriteOptions {
    pub message: Option<String>,
    pub author: Option<String>,
    pub occurred_at: Option<Timestamp>,
    pub operation_id: Option<Uuid>,
    pub derived_from: Option<ItemRevision>,
    pub merged_from: Option<ItemRevision>,
}

impl WriteOptions {
    /// Record the requested source revision on a FILE write.
    pub(crate) fn mark_file_write(&self, events: &mut [EventProposal]) {
        for event in events {
            match (event.event_type.as_str(), event.create_item.as_mut()) {
                ("FILE::CREATE", Some(create)) => {
                    create.derived_from.clone_from(&self.derived_from)
                }
                ("FILE::SET_CONTENT", None) => event.merged_from.clone_from(&self.merged_from),
                _ => {}
            }
        }
    }

    fn validate(&self) -> Result<()> {
        if let Some(message) = &self.message
            && (message.is_empty() || message.len() > MAX_MESSAGE_BYTES)
        {
            return Err(invalid(format!(
                "message must be 1 to {MAX_MESSAGE_BYTES} UTF-8 bytes"
            )));
        }
        if let Some(author) = &self.author {
            author_valid(author)?;
        }
        Ok(())
    }
}

/// Read and check `config.json` in a repository's `.synck`. A clone's config
/// names its origin and is refused: history is the origin's.
pub fn read_config(metadata: &Dir, root: &Path, allow_remote: bool) -> Result<Config> {
    let bytes = read_small(
        metadata,
        "config.json",
        64 * 1024,
        &root.join(".synck/config.json"),
    )?;
    let value: serde_json::Value = serde_json::from_slice(&bytes)?;
    if let Some(origin) = value.get("origin").and_then(serde_json::Value::as_str) {
        return Err(invalid(format!(
            "this is a clone of {origin}; give repository and item commands the origin's path"
        )));
    }
    if value.get("remote").is_some() && !allow_remote {
        return Err(remote_write());
    }
    let version = value
        .get("format_version")
        .and_then(serde_json::Value::as_u64);
    if version != Some(u64::from(FORMAT_VERSION)) {
        return Err(unsupported_format(version));
    }
    Ok(serde_json::from_value(value)?)
}

fn remote_write() -> LocalError {
    invalid("use working-tree commands for a sync server clone, or give this command a standalone copy")
}

/// Caller operation IDs share the namespace of other direct repository writes.
pub(crate) fn stored_operation_id(id: &Uuid) -> String {
    format!("portable:{id}")
}

impl PortableRepository {
    /// Open exactly this format-8 repository. No discovery, migration, recovery,
    /// checkout scan, indexing or authoritative database writes occur here.
    pub fn open(root: &Path) -> Result<Self> {
        Self::open_inner(root, false)
    }

    /// Open a portable repository or an HTTPS clone for history and item reads.
    pub fn open_for_read(root: &Path) -> Result<Self> {
        Self::open_inner(root, true)
    }

    fn open_inner(root: &Path, allow_remote: bool) -> Result<Self> {
        let root_dir = directory(root)?;
        let metadata = root_dir
            .open_dir_nofollow(".synck")
            .at("open portable metadata", root.join(".synck"))?;
        #[cfg(test)]
        crate::repository::run_open_lock_hook();
        let lock = regular_with_access(&metadata, "lock", &root.join(".synck/lock"), true)?;
        let lock = match RepositoryLock::acquire(lock) {
            Ok(lock) => lock,
            Err(std::fs::TryLockError::WouldBlock) => return Err(LocalError::Busy),
            Err(std::fs::TryLockError::Error(error)) => return Err(invalid(error)),
        };
        let mut config = read_config(&metadata, root, allow_remote)?;
        let read_only_clone = config.remote.is_some();
        let on_demand = if let Some(url) = &config.remote {
            let (_, repo_id) = crate::remote::parse_url(url)?;
            if repo_id != config.repo_id || config.encrypted {
                return Err(corrupt("invalid HTTPS clone origin"));
            }
            crate::commands::read_held(&root.join(".synck"))?.on_demand
        } else {
            false
        };
        // A checkout takes effect with the config that names its writer.
        if config.authority != Authority::Follower {
            config.checkout = crate::checkout::read_checkout(&root.join(".synck"))?;
        }
        if let Some(author) = &config.author {
            author_valid(author)?;
        } else if config.authority != Authority::Follower {
            return Err(corrupt("local writer has no author"));
        }
        {
            let name = "objects";
            metadata.open_dir_nofollow(name).at(
                "open portable content directory",
                root.join(".synck").join(name),
            )?;
        }
        regular(
            &metadata,
            "repository.sqlite3",
            &root.join(".synck/repository.sqlite3"),
        )?;
        let storage = SqliteStorage::new(root.join(".synck/repository.sqlite3"))
            .with_encrypted(config.encrypted);
        storage.open_readonly().map_err(corrupt)?;
        let object_store =
            ChunkStore::new(root.join(".synck").join(OBJECT_STORE_FILE), &config.repo_id);
        if config.storage_mode == StorageMode::Chunked {
            object_store.open_reader()?;
        }
        Ok(Self {
            agent_lock_tokens: Vec::new(),
            root: root.to_path_buf(),
            metadata,
            config,
            storage,
            object_store,
            _lock: lock,
            origin_view: false,
            read_only_clone,
            on_demand,
        })
    }

    pub(crate) fn from_locked_checkout(
        root: &Path,
        storage: SqliteStorage,
        lock: Arc<RepositoryLock>,
        config: &crate::repository::Config,
        tokens: &[String],
        on_demand: bool,
    ) -> Result<Self> {
        // `checkout` lives in its own file, so serde does not carry it. A
        // clone's view is its origin's store, with no working tree.
        let mut value = serde_json::to_value(config)?;
        let fields = value.as_object_mut().expect("config is an object");
        if !on_demand {
            fields.remove("hold");
            fields.remove("remote");
        }
        let clone = fields.remove("origin").is_some();
        let mut view: Config = serde_json::from_value(value)?;
        view.checkout = if clone { None } else { config.checkout.clone() };
        let object_store =
            ChunkStore::new(root.join(".synck").join(OBJECT_STORE_FILE), &view.repo_id);
        Ok(Self {
            agent_lock_tokens: tokens.to_vec(),
            root: root.to_path_buf(),
            metadata: directory(&root.join(".synck"))?,
            config: view,
            storage,
            object_store,
            _lock: lock,
            origin_view: clone,
            read_only_clone: false,
            on_demand,
        })
    }

    fn checkout_adapter(&self) -> Result<crate::Repository> {
        self.reject_remote_write()?;
        let checkout = self
            .config
            .checkout
            .clone()
            .ok_or_else(|| invalid("repository has no checkout"))?;
        let config = crate::repository::Config::complete(
            self.repo_id().clone(),
            self.config
                .author
                .clone()
                .ok_or_else(|| corrupt("checkout has no author"))?,
            self.authority(),
            checkout,
            self.storage_mode(),
        );
        crate::checkout::validate_config(&config)?;
        let mut repository = crate::Repository::from_portable(
            &self.root,
            self.storage.clone(),
            Arc::clone(&self._lock),
            config,
        )?;
        repository.set_agent_lock_tokens(&self.agent_lock_tokens)?;
        Ok(repository)
    }

    pub fn set_agent_lock_tokens(&mut self, tokens: &[String]) -> Result<()> {
        if !tokens.is_empty() && self.config.checkout.is_none() {
            return Err(invalid("agent reservations require a local checkout"));
        }
        crate::agent_locks::validate_tokens(tokens)?;
        self.agent_lock_tokens = tokens.to_vec();
        Ok(())
    }

    pub fn storage_mode(&self) -> StorageMode {
        self.config.storage_mode
    }

    fn object_store(&self) -> &ChunkStore {
        &self.object_store
    }

    /// Makes the objects one write stored durable before its history names
    /// them: one barrier for all of them, not one each.
    fn sync_objects(&self) -> Result<()> {
        match self.storage_mode() {
            StorageMode::Chunked => {
                self.object_store.sync_wal()?;
                self.object_store.shrink_wal()
            }
            StorageMode::WholeFile => sync_directory(&self.root.join(".synck/objects")),
        }
    }

    fn stored_objects(&self) -> Result<BTreeMap<String, u64>> {
        if self.storage_mode() == StorageMode::Chunked {
            return self.object_store().inventory();
        }
        let objects = self
            .metadata
            .open_dir_nofollow("objects")
            .map_err(corrupt)?;
        let mut stored = BTreeMap::new();
        for name in entries(&objects)? {
            digest_name(&name)?;
            let mut file = regular(
                &objects,
                &name,
                &self.root.join(".synck/objects").join(&name),
            )?;
            let (digest, size) = hash(&mut file)?;
            if digest != name {
                return Err(corrupt("stored object hash mismatch"));
            }
            stored.insert(name, size);
        }
        Ok(stored)
    }

    /// Objects held clones keep for commits not yet pushed and for withdrawn
    /// saves that have not expired, and the pins of clones that are gone or no
    /// longer held. A working tree with its own store, an HTTPS clone, keeps
    /// the objects of its own withdrawn saves.
    fn held_pins(&self) -> Result<(BTreeSet<String>, Vec<PathBuf>)> {
        let directory = self
            .root
            .join(".synck")
            .join(crate::commands::PINS_DIRECTORY);
        let root = self
            .root
            .canonicalize()
            .at("resolve repository root", &self.root)?;
        let mut objects = crate::commands::live_withdrawn_objects(&self.root.join(".synck"))?;
        let now = chrono::Utc::now();
        let mut stale = Vec::new();
        let entries = match fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok((objects, stale));
            }
            Err(source) => {
                return Err(LocalError::Io {
                    action: "read held-object pins",
                    path: directory,
                    source,
                });
            }
        };
        for entry in entries {
            let path = entry.at("read held-object pins", &directory)?.path();
            let pin: crate::commands::Pin =
                serde_json::from_slice(&fs::read(&path).at("read", &path)?)?;
            let config: Option<serde_json::Value> =
                fs::read(pin.clone.join(".synck").join("config.json"))
                    .ok()
                    .and_then(|bytes| serde_json::from_slice(&bytes).ok());
            let held = config.is_some_and(|config| {
                config.get("hold") == Some(&serde_json::Value::Bool(true))
                    && config.get("repo_id").and_then(serde_json::Value::as_str)
                        == Some(self.repo_id().as_str())
                    && config
                        .get("origin")
                        .and_then(serde_json::Value::as_str)
                        .and_then(|origin| Path::new(origin).canonicalize().ok())
                        == Some(root.clone())
            });
            if held && path.file_name() == crate::commands::pin_path(&root, &pin.clone).file_name()
            {
                objects.extend(pin.objects);
                for withdrawn in pin
                    .withdrawn
                    .into_iter()
                    .filter(|withdrawn| withdrawn.until > now)
                {
                    objects.extend(withdrawn.objects);
                }
            } else {
                stale.push(path);
            }
        }
        Ok((objects, stale))
    }

    pub async fn storage_report(&self) -> Result<crate::StorageReport> {
        self.verify().await?;
        let (mut referenced, _) = self.references().await?;
        referenced.extend(self.held_pins()?.0);
        let stored = self.stored_objects()?;
        let mut report = crate::StorageReport {
            referenced_objects: 0,
            referenced_bytes: 0,
            unreachable_objects: 0,
            unreachable_bytes: 0,
        };
        for (name, size) in stored {
            if referenced.contains(&name) {
                report.referenced_objects += 1;
                report.referenced_bytes += size;
            } else {
                report.unreachable_objects += 1;
                report.unreachable_bytes += size;
            }
        }
        Ok(report)
    }

    pub async fn gc(&mut self) -> Result<crate::GcReport> {
        self.reject_remote_write()?;
        if self.recovery_pending()? {
            return Err(invalid(
                "finish checkout recovery before garbage collection",
            ));
        }
        self.verify().await?;
        self.remove_abandoned_checkout()?;
        // The repository lock is held, so nothing in staging belongs to a live writer.
        self.clear_staging()?;
        // The repository lock is held from here through removal, and every writer
        // holds it from reusing an object through its commit.
        let (mut referenced, _) = self.references().await?;
        let (pinned, stale) = self.held_pins()?;
        referenced.extend(pinned);
        for path in stale {
            fs::remove_file(&path).at("remove stale held-object pin", &path)?;
        }
        if self.storage_mode() == StorageMode::Chunked {
            self.object_store().recover_incomplete()?;
            // Verify and remove optimization leftovers before collecting their chunks.
            self.remove_whole_file_objects()?;
            let (removed_objects, removed_bytes) = self.object_store().gc(&referenced)?;
            return Ok(crate::GcReport {
                removed_objects,
                removed_bytes,
                expired_withdrawn: Vec::new(),
            });
        }
        let stored = self.stored_objects()?;
        let objects = self
            .metadata
            .open_dir_nofollow("objects")
            .map_err(corrupt)?;
        let mut report = crate::GcReport {
            removed_objects: 0,
            removed_bytes: 0,
            expired_withdrawn: Vec::new(),
        };
        for (name, size) in stored {
            if !referenced.contains(&name) {
                objects.remove_file(&name).map_err(corrupt)?;
                report.removed_objects += 1;
                report.removed_bytes += size;
            }
        }
        sync_directory(&self.root.join(".synck/objects"))?;
        Ok(report)
    }

    /// Convert physical storage only. Canonical history and all IDs stay intact.
    pub async fn optimize_storage(&mut self) -> Result<bool> {
        self.reject_remote_write()?;
        if self.recovery_pending()? {
            return Err(invalid(
                "finish checkout selection before optimizing storage",
            ));
        }
        self.verify().await?;
        if self.storage_mode() == StorageMode::Chunked {
            self.remove_whole_file_objects()?;
            return Ok(false);
        }
        if self.config.format_version != FORMAT_VERSION {
            return Err(invalid(
                "import older repositories before optimizing storage",
            ));
        }
        let store = self.object_store();
        // A failed earlier attempt remains non-authoritative and can be resumed.
        if !store
            .path()
            .try_exists()
            .at("inspect object store", store.path())?
        {
            let temporary = self
                .staging_directory()?
                .join(format!("object-store-{}.sqlite3", Uuid::new_v4()));
            ChunkStore::create(&temporary, self.repo_id())?;
            rename_noreplace(&temporary, store.path()).at("publish object store", store.path())?;
            sync_open_directory(&self.metadata, &self.root.join(".synck"))?;
        }
        store.recover_incomplete()?;
        let objects = self
            .metadata
            .open_dir_nofollow("objects")
            .map_err(corrupt)?;
        for name in entries(&objects)? {
            digest_name(&name)?;
            let (digest, _) =
                store.store_object_file(&self.root.join(".synck/objects").join(&name))?;
            if digest != name {
                return Err(corrupt("object digest changed during optimization"));
            }
        }
        store.verify_all()?;
        store.sync_wal()?;
        store.shrink_wal()?;
        self.config.storage_mode = StorageMode::Chunked;
        if let Err(error) = self.write_config() {
            self.config.storage_mode = StorageMode::WholeFile;
            return Err(error);
        }
        self.remove_whole_file_objects()?;
        Ok(true)
    }

    fn remove_whole_file_objects(&self) -> Result<()> {
        let objects = self
            .metadata
            .open_dir_nofollow("objects")
            .map_err(corrupt)?;
        for name in entries(&objects)? {
            digest_name(&name)?;
            // Never remove an unexpected entry or the last unverified copy.
            let mut file = regular(
                &objects,
                &name,
                &self.root.join(".synck/objects").join(&name),
            )?;
            let (digest, size) = hash(&mut file)?;
            if digest != name {
                return Err(corrupt("invalid whole-file object"));
            }
            let id = ObjectId::parse(format!("sha256:{name}")).map_err(corrupt)?;
            self.object_store().verify_blob(&id, size)?;
            objects.remove_file(&name).map_err(corrupt)?;
        }
        sync_directory(&self.root.join(".synck/objects"))
    }

    /// The filesystem view is explicit; bare opening never scans or repairs it.
    pub fn checkout_paths(&self) -> Option<&[String]> {
        self.config
            .checkout
            .as_ref()
            .map(|checkout| checkout.paths.as_slice())
    }

    pub async fn checkout_path_warnings(&self) -> Result<Vec<PathBuf>> {
        self.checkout_adapter()?.checkout_path_warnings().await
    }

    /// Enable an independent filesystem checkout in this complete repository.
    /// The existing source may remain live. There is no synchronization or rejoin.
    pub async fn enable_checkout(&mut self, author: &str, paths: &[String]) -> Result<()> {
        self.reject_remote_write()?;
        author_valid(author)?;
        self.holds_keys()?;
        let paths = crate::checkout::normalize_paths(paths)?;
        if let Some(checkout) = &self.config.checkout {
            if self.config.author.as_deref() != Some(author) || checkout.paths != paths {
                return Err(invalid("checkout already enabled; use checkout selection"));
            }
            // A repeat finishes whatever the first attempt recorded.
            let mut working = self.checkout_adapter()?;
            working.recover_current().await?;
            working.finish_checkout_transition().await?;
            self.config.checkout = working.config().checkout.clone();
            return Ok(());
        }
        self.verify().await?;
        let root = directory(&self.root)?;
        if entries(&root)? != BTreeSet::from([".synck".to_string()]) {
            return Err(invalid(
                "checkout requires a directory containing only .synck; existing files are never overwritten",
            ));
        }
        self.staging_directory()?;
        crate::repository::initialize_checkout_schema(
            &crate::local_database::LocalDatabase::beside(&self.storage),
        )?;
        let checkout = crate::checkout::Checkout {
            hidden_files: Default::default(),
            paths,
            pending: Some(crate::checkout::Transition {
                previous_paths: None,
            }),
            baseline: None,
            committing: None,
        };
        // Share this exact lock with the temporary adapter. No second opener
        // or lock gap is involved.
        let config = crate::repository::Config::complete(
            self.repo_id().clone(),
            author.to_string(),
            Authority::IndependentLocal,
            checkout.clone(),
            self.storage_mode(),
        );
        let mut working = crate::repository::Repository::from_portable(
            &self.root,
            self.storage.clone(),
            Arc::clone(&self._lock),
            config,
        )?;
        working.recover_current().await?;
        working.validate_checkout_selection().await?;
        // A follower ignores checkout state, so its config is the commit point and
        // goes last: a kill before it leaves a follower that can simply start again.
        // A writer reads checkout state, so its config has to be right first.
        let follower = self.config.authority == Authority::Follower;
        let before = self.config.clone();
        self.config.author = Some(author.to_string());
        self.config.authority = Authority::IndependentLocal;
        let mut written = false;
        let published: Result<()> = (|| {
            if !follower {
                self.write_config()?;
                written = true;
            }
            working.write_checkout_source(&[])?;
            working.publish_checkout_config()?;
            if follower {
                self.write_config()?;
            }
            Ok(())
        })();
        if let Err(error) = published {
            if !written {
                self.config = before;
            }
            return Err(error);
        }
        self.config.checkout = Some(checkout);
        working.finish_checkout_transition().await?;
        self.config.checkout = working.config().checkout.clone();
        Ok(())
    }

    pub fn repo_id(&self) -> &RepoId {
        &self.config.repo_id
    }
    /// The authority and author a clone of this repository writes with.
    pub(crate) fn clone_source(&self) -> Result<(Authority, Option<String>)> {
        if self.config.authority == Authority::Follower || self.config.encrypted {
            return Err(invalid(
                "only an unencrypted repository that accepts local commits can be cloned",
            ));
        }
        Ok((self.config.authority, self.config.author.clone()))
    }

    pub(crate) fn head_repo_seq(&self) -> Result<i64> {
        let connection = self.storage.open_readonly().map_err(corrupt)?;
        Ok(connection.query_row(
            "SELECT COALESCE(max(repo_seq), 0) FROM vcs_commits WHERE repo_id = ?1",
            [self.repo_id().as_str()],
            |row| row.get(0),
        )?)
    }

    pub fn authority(&self) -> Authority {
        self.config.authority
    }

    /// The caller is explicitly retiring the former local writer. This records
    /// that acknowledgment; it cannot fence an inaccessible remote authority.
    pub async fn activate(&mut self, author: &str, source_retired: bool) -> Result<()> {
        self.reject_remote_write()?;
        if !source_retired {
            return Err(invalid(
                "activation requires explicit acknowledgment that the source writer is retired",
            ));
        }
        author_valid(author)?;
        self.holds_keys()?;
        self.verify().await?;
        self.remove_abandoned_checkout()?;
        self.config.author = Some(author.into());
        self.config.authority = Authority::Local;
        self.write_config()
    }

    /// Checkout files with no checkout are what a kill during `enable_checkout` left.
    /// A writer would read them, so a repository becoming one must not keep them.
    fn remove_abandoned_checkout(&self) -> Result<()> {
        if self.config.checkout.is_some() || self.origin_view {
            return Ok(());
        }
        for name in crate::checkout::CHECKOUT_FILES {
            match self.metadata.remove_file(name) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(invalid(error)),
            }
        }
        sync_open_directory(&self.metadata, &self.root.join(".synck"))
    }

    fn write_config(&self) -> Result<()> {
        let path = self
            .staging_directory()?
            .join(format!("config-{}.json", Uuid::new_v4()));
        write_new(&path, &serde_json::to_vec(&self.config)?)?;
        replace_file(&path, &self.root.join(".synck/config.json"))
            .at("publish repository config", &path)?;
        sync_open_directory(&self.metadata, &self.root.join(".synck"))
    }

    fn core(&self) -> Repo {
        Repo::new(
            Storage::new(Arc::new(self.storage.clone())),
            CoreConfig {
                encrypted: self.config.encrypted,
                follows_domains: false,
                ..CoreConfig::default()
            },
        )
    }
    fn holds_keys(&self) -> Result<()> {
        if self.config.encrypted {
            return Err(invalid(
                "this repository is encrypted, and this client holds no key: it can only verify it",
            ));
        }
        Ok(())
    }

    /// Staging lives in `.synck/tmp`. A kill can leave it behind, and it is cleared
    /// under the lock by `gc` and by opening a checkout.
    fn staging_directory(&self) -> Result<PathBuf> {
        match self.metadata.create_dir("tmp") {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                self.metadata.open_dir_nofollow("tmp").map_err(corrupt)?;
            }
            Err(error) => return Err(invalid(error)),
        }
        Ok(self.root.join(".synck/tmp"))
    }

    fn clear_staging(&self) -> Result<()> {
        crate::repository::cleanup_tmp(&self.staging_directory()?)
    }

    /// A named journal is an operation that opening the checkout must finish.
    fn recovery_pending(&self) -> Result<bool> {
        let present = |name: &str| match self.metadata.symlink_metadata(name) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(invalid(error)),
        };
        if let Some(checkout) = &self.config.checkout
            && (checkout.pending.is_some() || present(crate::checkout::CHECKOUT_SOURCE_FILE)?)
        {
            return Ok(true);
        }
        for name in crate::commands::INTENT_NAMES {
            if present(name)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn reject_remote_write(&self) -> Result<()> {
        if self.read_only_clone {
            return Err(remote_write());
        }
        Ok(())
    }

    fn writable(&self) -> Result<()> {
        self.reject_remote_write()?;
        self.holds_keys()?;
        if self.config.format_version != FORMAT_VERSION
            || self.config.authority == Authority::Follower
        {
            Err(invalid(
                "portable repository is a read-only follower; explicit activation is required",
            ))
        } else {
            Ok(())
        }
    }

    async fn local_owner(&self, id: &ItemId, kind: &str) -> Result<ItemRow> {
        self.writable()?;
        let item = self
            .storage
            .get_item_readonly(self.repo_id(), id)
            .await
            .map_err(corrupt)?
            .ok_or_else(|| invalid("item not found"))?;
        if item.item_type != kind
            || item.lifecycle_state != LifecycleState::Live
            || item.federation_stream_id.is_some()
        {
            return Err(invalid(
                "operation requires a live local owner of the supported item type; federated authority is retained",
            ));
        }
        Ok(item)
    }

    /// The live tree item at `path`, names separated by `/` from the top level.
    /// Names compare by their canonical key, as the namespace does.
    pub fn item_at_path(&self, path: &str) -> Result<ItemId> {
        let missing = || invalid(format!("no live item at repository path {path}"));
        let connection = self.storage.open_readonly().map_err(corrupt)?;
        let mut query = connection.prepare(
            "SELECT item_id FROM vcs_items WHERE repo_id=?1 AND parent_folder_id IS ?2 \
             AND name_key=?3 AND lifecycle_state='LIVE'",
        )?;
        let mut item: Option<String> = None;
        for name in path.split('/') {
            let name_key = synck_vcs::naming::compute_name_key(name).map_err(|_| missing())?;
            let mut rows = query.query(params![self.repo_id().as_str(), item, name_key])?;
            item = Some(rows.next()?.ok_or_else(missing)?.get(0)?);
        }
        ItemId::parse(item.expect("split yields at least one name")).map_err(corrupt)
    }

    /// Accepted live namespace, ordered by canonical name then item ID. Current
    /// pages are not a frozen multi-request snapshot; pin a historical revision
    /// when stable pagination is required.
    pub async fn list_items(
        &self,
        parent: Option<&ItemId>,
        after: Option<&NamespaceCursor>,
        limit: usize,
    ) -> Result<NamespacePage> {
        if limit == 0 || limit > PAGE {
            return Err(invalid("namespace page limit must be 1..=512"));
        }
        if after.is_some_and(|cursor| {
            &cursor.repo_id != self.repo_id()
                || cursor.parent_item_id.as_ref() != parent
                || cursor.through_repo_seq.is_some()
        }) {
            return Err(invalid(
                "namespace cursor belongs to another repository or parent",
            ));
        }
        if let Some(parent) = parent {
            let item = self
                .storage
                .get_item_readonly(self.repo_id(), parent)
                .await
                .map_err(corrupt)?
                .ok_or_else(|| invalid("parent not found"))?;
            if item.item_type != "FOLDER" || item.lifecycle_state != LifecycleState::Live {
                return Err(invalid("namespace parent must be a live folder"));
            }
        }
        let connection = self.storage.open_readonly().map_err(corrupt)?;
        let mut query=connection.prepare("SELECT item_id FROM vcs_items WHERE repo_id=?1 AND parent_folder_id IS ?2 AND lifecycle_state='LIVE' AND name_key IS NOT NULL AND (?3 IS NULL OR (name_key,item_id)>(?3,?4)) ORDER BY name_key,item_id LIMIT ?5")?;
        let ids = query
            .query_map(
                params![
                    self.repo_id().as_str(),
                    parent.map(ItemId::as_str),
                    after.map(|c| c.name_key.as_str()),
                    after.map(|c| c.item_id.as_str()),
                    limit as i64 + 1
                ],
                |row| row.get::<_, String>(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let more = ids.len() > limit;
        let ids = ids
            .into_iter()
            .take(limit)
            .map(|id| ItemId::parse(id).map_err(corrupt))
            .collect::<Result<Vec<_>>>()?;
        let mut fetched = self
            .storage
            .get_items_readonly(self.repo_id(), &ids)
            .await
            .map_err(corrupt)?
            .into_iter()
            .map(|item| (item.item_id.clone(), item))
            .collect::<BTreeMap<_, _>>();
        let items = ids
            .iter()
            .map(|id| {
                fetched
                    .remove(id)
                    .ok_or_else(|| corrupt("namespace item disappeared"))
            })
            .collect::<Result<Vec<_>>>()?;
        let next_cursor = if more {
            items.last().map(|item| NamespaceCursor {
                repo_id: self.repo_id().clone(),
                parent_item_id: parent.cloned(),
                through_repo_seq: None,
                name_key: item.name_key.clone().expect("a listed item has a name"),
                item_id: item.item_id.clone(),
            })
        } else {
            None
        };
        Ok(NamespacePage { items, next_cursor })
    }

    /// Stable historical namespace page, rebuilding the disposable cache as needed.
    /// Live records in item ID order, after `after`. With `link`, only those
    /// filed in that folder. Records have no path, so a namespace listing omits them.
    pub async fn list_records(
        &self,
        link: Option<&ItemId>,
        after: Option<&ItemId>,
        limit: usize,
    ) -> Result<Vec<ItemRow>> {
        if !(1..=512).contains(&limit) {
            return Err(invalid("record page limit must be 1..=512"));
        }
        let connection = self.storage.open_readonly().map_err(corrupt)?;
        let mut query = connection.prepare(
            "SELECT item_id FROM vcs_items WHERE repo_id=?1 AND name_key IS NULL \
             AND lifecycle_state='LIVE' AND (?2 IS NULL OR link_folder_id=?2) \
             AND (?3 IS NULL OR item_id>?3) ORDER BY item_id LIMIT ?4",
        )?;
        let ids = query
            .query_map(
                params![
                    self.repo_id().as_str(),
                    link.map(ItemId::as_str),
                    after.map(ItemId::as_str),
                    limit as i64
                ],
                |row| row.get::<_, String>(0),
            )?
            .map(|id| ItemId::parse(id?).map_err(corrupt))
            .collect::<Result<Vec<_>>>()?;
        let mut items = self
            .storage
            .get_items_readonly(self.repo_id(), &ids)
            .await
            .map_err(corrupt)?;
        items.sort_by(|left, right| left.item_id.as_str().cmp(right.item_id.as_str()));
        Ok(items)
    }

    pub async fn list_historical_items(
        &self,
        through: i64,
        parent: Option<&ItemId>,
        after: Option<&NamespaceCursor>,
        limit: usize,
    ) -> Result<NamespacePage> {
        self.check_revision(Some(through))?;
        if limit == 0 || limit > synck_vcs::state::CHILD_PAGE_SIZE {
            return Err(invalid("historical page limit must be 1..=256"));
        }
        if after.is_some_and(|cursor| {
            &cursor.repo_id != self.repo_id()
                || cursor.parent_item_id.as_ref() != parent
                || cursor.through_repo_seq != Some(through)
        }) {
            return Err(invalid(
                "historical cursor belongs to another checkpoint or parent",
            ));
        }
        let mut store = self
            .storage
            .state_index_store(self.repo_id().clone())
            .map_err(corrupt)?;
        synck_vcs::state::catch_up_state_index(
            &self.core(),
            self.repo_id(),
            &mut store,
            Some(through),
        )
        .await
        .map_err(corrupt)?;
        let root_id = store
            .root_at(through)
            .await
            .map_err(corrupt)?
            .ok_or_else(|| corrupt("historical checkpoint is missing after replay"))?
            .state_root;
        let mut tree = StateTree::new(&mut store);
        let root = tree.read_root(root_id).await.map_err(corrupt)?;
        if root.repo_id != *self.repo_id() || root.repo_seq != through {
            return Err(corrupt("historical root checkpoint mismatch"));
        }
        if let Some(parent) = parent {
            let item = tree
                .get_item(root.item_map_root, parent)
                .await
                .map_err(corrupt)?
                .ok_or_else(|| invalid("historical parent not found"))?;
            if item.item_type != "FOLDER" || item.lifecycle_state != LifecycleState::Live {
                return Err(invalid("historical parent must be a live folder"));
            }
        }
        let mut cursor =
            after.map(|cursor| NamespaceKey::new(parent.cloned(), cursor.name_key.clone()));
        let mut entries = Vec::new();
        loop {
            let page = tree
                .child_page(
                    root.item_map_root,
                    root.namespace_root,
                    parent,
                    cursor.as_ref(),
                )
                .await
                .map_err(corrupt)?;
            entries.extend(page.entries);
            if entries.len() > limit || page.next_cursor.is_none() {
                break;
            }
            cursor = page.next_cursor;
        }
        let more = entries.len() > limit;
        let items = entries
            .into_iter()
            .take(limit)
            .map(|(_, item)| ItemRow {
                repo_id: self.repo_id().clone(),
                item_id: item.item_id,
                item_type: item.item_type,
                parent_folder_id: item.parent_folder_id,
                name: item.name,
                name_key: item.name_key,
                record_key: item.record_key,
                link_folder_id: item.link_folder_id,
                head_seq: item.head_seq,
                ref_head_seq: item.ref_head_seq,
                lifecycle_state: item.lifecycle_state,
                created_at: item.created_at,
                created_by: item.created_by,
                federation_stream_id: item.federation_stream_id,
            })
            .collect::<Vec<_>>();
        let next_cursor = if more {
            items.last().map(|item| NamespaceCursor {
                repo_id: self.repo_id().clone(),
                parent_item_id: parent.cloned(),
                through_repo_seq: Some(through),
                name_key: item.name_key.clone().expect("a listed item has a name"),
                item_id: item.item_id.clone(),
            })
        } else {
            None
        };
        Ok(NamespacePage { items, next_cursor })
    }

    fn check_revision(&self, through: Option<i64>) -> Result<()> {
        if let Some(seq) = through {
            let found:bool=self.storage.open_readonly().map_err(corrupt)?.query_row("SELECT EXISTS(SELECT 1 FROM vcs_commits WHERE repo_id=?1 AND repo_seq=?2 AND commit_id IS NOT NULL)",params![self.repo_id().as_str(),seq],|row|row.get(0))?;
            if !found {
                return Err(invalid(
                    "historical sequence is not a sealed repository checkpoint",
                ));
            }
        }
        Ok(())
    }

    /// Replay only the requested owner's item history. Referenced bodies are
    /// restored in an in-memory view; stored canonical bytes remain unchanged.
    pub async fn show_item(&self, id: &ItemId, through: Option<i64>) -> Result<PortableItem> {
        self.check_revision(through)?;
        let mut reader = self.read_owner(id, through).await?;
        let mut refs = Vec::new();
        let mut ref_from = 1;
        'refs: loop {
            let page = self
                .storage
                .list_ref_events_for_owner_readonly(self.repo_id(), id, ref_from, PAGE)
                .await
                .map_err(corrupt)?;
            if page.is_empty() {
                break;
            }
            let done = page.len() < PAGE;
            for row in page {
                if through.is_some_and(|seq| row.repo_seq.is_none_or(|position| position > seq)) {
                    break 'refs;
                }
                ref_from = row
                    .ref_seq
                    .checked_add(1)
                    .ok_or_else(|| corrupt("ref sequence exhausted"))?;
                let event = row.proposal()?;
                let commit = self
                    .storage
                    .get_commit_readonly(self.repo_id(), &row.commit_id)
                    .await
                    .map_err(corrupt)?
                    .ok_or_else(|| corrupt("ref event has no commit"))?;
                reader
                    .apply_ref(
                        &event,
                        RefReadContext {
                            ref_seq: row.ref_seq,
                            created_at: row.created_at,
                            author: &commit.author_id,
                            committer: &commit.committer_id,
                        },
                    )
                    .map_err(corrupt)?;
                refs.push(PortableRef {
                    ref_seq: row.ref_seq,
                    event_type: row.event_type,
                    commit_id: row.commit_id,
                    repo_seq: row.repo_seq,
                    created_at: row.created_at,
                    event,
                });
            }
            if done {
                break;
            }
        }
        let item = reader.snapshot().map_err(corrupt)?;
        Ok(PortableItem { item, refs })
    }

    async fn read_owner(&self, id: &ItemId, through: Option<i64>) -> Result<ItemReader> {
        let mut reader = ItemReader::for_repository(self.repo_id().clone(), id.clone());
        let mut from = 1;
        'history: loop {
            let page = self
                .storage
                .list_events_for_item_readonly(self.repo_id(), id, from, PAGE)
                .await
                .map_err(corrupt)?;
            if page.is_empty() {
                break;
            }
            let done = page.len() < PAGE;
            for row in page {
                if through.is_some_and(|seq| row.repo_seq.is_none_or(|event_seq| event_seq > seq)) {
                    break 'history;
                }
                let mut event: EventProposal = row.proposal()?;
                let mut body_erased = false;
                if let Some(reference) = event
                    .set_content
                    .as_ref()
                    .and_then(|content| content.roles().get("body"))
                {
                    if self.on_demand || self.object_held(&reference.id)? {
                        let context = format!("item {id} at revision {}", row.item_seq);
                        let body =
                            self.read_body_for(&reference.id, &context, Some(reference.size))?;
                        let objects = BTreeMap::from([(reference.id.clone(), body)]);
                        synck_items::body_events::restore(
                            std::slice::from_mut(&mut event),
                            &objects,
                        )
                        .map_err(corrupt)?;
                    } else {
                        body_erased = true;
                    }
                }
                let commit = self
                    .storage
                    .get_commit_readonly(self.repo_id(), &row.commit_id)
                    .await
                    .map_err(corrupt)?
                    .ok_or_else(|| corrupt("item event has no commit"))?;
                let context = ReadContext {
                    item_seq: row.item_seq,
                    created_at: row.created_at,
                    occurred_at: commit.occurred_at,
                    author: &commit.author_id,
                    committer: &commit.committer_id,
                };
                if body_erased {
                    reader.apply_with_erased_body(&event, context)
                } else {
                    reader.apply(&event, context)
                }
                .map_err(corrupt)?;
                from = row
                    .item_seq
                    .checked_add(1)
                    .ok_or_else(|| corrupt("item sequence exhausted"))?;
            }
            if done {
                break;
            }
            // The next event may lie beyond a pinned checkpoint.
            if let Some(seq) = through {
                let next = self
                    .storage
                    .list_events_for_item_readonly(self.repo_id(), id, from, 1)
                    .await
                    .map_err(corrupt)?;
                if next
                    .first()
                    .is_none_or(|event| event.repo_seq.is_none_or(|position| position > seq))
                {
                    break;
                }
            }
        }
        Ok(reader)
    }

    /// Whether this repository holds an object; erasure leaves only its reference.
    fn object_held(&self, id: &ObjectId) -> Result<bool> {
        if self.storage_mode() == StorageMode::Chunked {
            return self.object_store().holds_blob(id);
        }
        match self
            .metadata
            .symlink_metadata(format!("objects/{}", &id.as_str()[7..]))
        {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(corrupt(error)),
        }
    }

    fn ensure_content(
        &self,
        id: &ObjectId,
        context: &str,
        form: Form,
        size: Option<u64>,
    ) -> Result<()> {
        if self.on_demand {
            let url = self.config.remote.as_deref().expect("on-demand origin");
            let store = crate::remote::Store::new(
                &self.root,
                self.storage.clone(),
                self.repo_id(),
                self.storage_mode(),
            );
            let _objects = (self.storage_mode() == StorageMode::Chunked)
                .then(|| self.object_store().open_readonly())
                .transpose()?;
            store.ensure_content(url, [(id, context, size)], form)?;
        }
        Ok(())
    }

    pub fn read_body(&self, id: ObjectId) -> Result<Object> {
        let context = id.to_string();
        self.read_body_for(&id, &context, None)
    }

    fn read_body_for(&self, id: &ObjectId, context: &str, size: Option<u64>) -> Result<Object> {
        self.ensure_content(id, context, Form::Salted, size)?;
        let bytes = if self.storage_mode() == StorageMode::Chunked {
            let size = self.object_store().blob_size(id)?;
            if size > MAX_PAYLOAD_BYTES as u64 {
                return Err(corrupt("body exceeds size bound"));
            }
            let mut bytes = Vec::with_capacity(size as usize);
            self.object_store().copy_blob(id, size, &mut bytes)?;
            bytes
        } else {
            let dir = self
                .metadata
                .open_dir_nofollow("objects")
                .map_err(corrupt)?;
            let name = &id.as_str()[7..];
            read_small(
                &dir,
                name,
                MAX_PAYLOAD_BYTES as u64,
                &self.root.join(".synck/objects").join(name),
            )?
        };
        let object = Object::verify(id, bytes).map_err(corrupt)?;
        Ok(object)
    }

    /// Stream exact blob bytes. On error the caller must discard any partial
    /// output; publish extracted files only after this returns success.
    pub fn copy_blob(&self, id: &ObjectId, out: &mut dyn Write) -> Result<u64> {
        self.ensure_content(id, id.as_str(), Form::Opaque, None)?;
        self.copy_stored_object(id, out)
    }

    pub(crate) fn copy_stored_object(&self, id: &ObjectId, out: &mut dyn Write) -> Result<u64> {
        let store = self.object_store();
        let chunked = (self.storage_mode() == StorageMode::Chunked).then_some(store);
        copy_stored(&self.root, &self.metadata, chunked, id, out)
    }

    /// Export FILE primary bytes or an imported EMAIL's exact original source.
    /// The destination must be absent. The temporary
    /// output is never published until its content identity and size pass.
    /// Recompute presentation from the preserved original with the current parser.
    /// This view is never written back into canonical history.
    pub async fn render_email(
        &self,
        id: &ItemId,
        through: Option<i64>,
    ) -> Result<synck_items::imported_email::ParsedImportedEmail> {
        let item = self.show_item(id, through).await?.item.projection;
        if item.item_type != "EMAIL" {
            return Err(invalid("email rendering requires an EMAIL item"));
        }
        let source = &item
            .content_roles
            .get("source")
            .ok_or_else(|| corrupt("EMAIL has no source role"))?;
        let mailcal = &item.metadata_json["mailcal"];
        // A provider message has no source descriptor; its source is raw MIME.
        let format = match mailcal["source"]["format"]
            .as_str()
            .or_else(|| mailcal["provider"].is_string().then_some("eml"))
        {
            Some("eml") => synck_items::imported_email::ImportedEmailFormat::Eml,
            Some("msg") => synck_items::imported_email::ImportedEmailFormat::Msg,
            _ => return Err(invalid("unsupported EMAIL source format")),
        };
        let mut bytes = Vec::new();
        // Imported sources have the profile's size bound; refuse a forged size
        // before allocating an unbounded presentation buffer.
        let limit = crate::email_import::SOURCE_BYTES;
        self.ensure_content(
            &source.id,
            &format!("email {id}"),
            Form::Plain,
            Some(source.size),
        )?;
        self.copy_stored_object(
            &source.id,
            &mut BoundedEmailSource {
                bytes: &mut bytes,
                limit,
            },
        )?;
        let limits = synck_items::imported_email::ImportedEmailLimits::for_source_limit_and_parser_concurrency(limit, 1);
        synck_items::imported_email::parse_imported_email_owned(format, bytes, &limits)
            .map_err(invalid)
    }

    pub async fn export_file(
        &self,
        id: &ItemId,
        destination: &Path,
        through: Option<i64>,
    ) -> Result<u64> {
        self.check_revision(through)?;
        // Ref presentation can be unsupported while ordinary FILE content is
        // still readable. Its exact ref ledger remains available in the archive.
        let reader = self.read_owner(id, through).await?;
        let item = reader.snapshot().map_err(corrupt)?.projection;
        let (blob, expected_size) = match item.item_type.as_str() {
            "FILE" => (
                item.content_blob_id
                    .ok_or_else(|| invalid("FILE has no primary content"))?,
                item.size,
            ),
            "EMAIL" => {
                let source = item
                    .content_roles
                    .get("source")
                    .ok_or_else(|| invalid("EMAIL has no exact imported source"))?;
                let size = i64::try_from(source.size).map_err(corrupt)?;
                (source.id.to_string(), Some(size))
            }
            _ => return Err(invalid("item export requires a FILE or imported EMAIL")),
        };
        let blob = ObjectId::parse(blob).map_err(corrupt)?;
        let context = match through {
            Some(seq) => format!("item {id} at repository sequence {seq}"),
            None => format!("item {id}"),
        };
        self.ensure_content(
            &blob,
            &context,
            Form::Plain,
            expected_size.map(|size| size as u64),
        )?;
        let name = destination
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| invalid("export destination must name a new file"))?;
        let parent_path = destination
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .canonicalize()
            .at("resolve file export parent", destination)?;
        crate::agent_locks::guard_output(
            &self.root,
            &crate::agent_locks::Scope {
                metadata: &self.root.join(".synck"),
                tree: Some(""),
            },
            self.repo_id().as_str(),
            &self.agent_lock_tokens,
            &parent_path.join(name),
        )?;
        let parent = directory(&parent_path)?;
        match parent.symlink_metadata(name) {
            Ok(_) => return Err(invalid("export destination already exists")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(invalid(error)),
        }
        let temporary = format!(".synck-file-export-{}", Uuid::new_v4());
        let mut options = CapOptions::new();
        options
            .write(true)
            .create_new(true)
            .follow(FollowSymlinks::No);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut output = parent
            .open_with(&temporary, &options)
            .at("create verified file export", destination)?
            .into_std();
        let result = (|| {
            let size = self.copy_stored_object(&blob, &mut output)?;
            if expected_size.is_some_and(|expected| u64::try_from(expected).ok() != Some(size)) {
                return Err(corrupt("source descriptor size differs from verified blob"));
            }
            output
                .sync_all()
                .at("sync verified file export", destination)?;
            Ok(size)
        })();
        drop(output);
        let size = match result {
            Ok(size) => size,
            Err(error) => {
                let _ = parent.remove_file(&temporary);
                return Err(error);
            }
        };
        if let Err(error) = rename_between_noreplace(
            &parent,
            std::ffi::OsStr::new(&temporary),
            &parent,
            std::ffi::OsStr::new(name),
            &parent_path.join(&temporary),
            destination,
        )
        .at("publish verified file export", destination)
        {
            let _ = parent.remove_file(&temporary);
            return Err(error);
        }
        sync_open_directory(&parent, &parent_path).map_err(|error| {
            LocalError::PublishedNeedsDurability {
                operation: "portable file export",
                path: destination.to_path_buf(),
                detail: error.to_string(),
            }
        })?;
        Ok(size)
    }

    async fn references(&self) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
        let mut blobs = BTreeSet::new();
        let mut metadata = BTreeSet::new();
        let mut cursor = None;
        loop {
            let page = self
                .storage
                .list_repo_commit_events_readonly(self.repo_id(), cursor.as_ref(), PAGE)
                .await
                .map_err(corrupt)?;
            if page.is_empty() {
                break;
            }
            let done = page.len() < PAGE;
            for row in page {
                let refs =
                    synck_items::references::commit_event_references(&row).map_err(corrupt)?;
                blobs.extend(
                    refs.objects
                        .into_iter()
                        .map(|id| id.as_str()[7..].to_string()),
                );
                if let Some(id) = refs.metadata {
                    metadata.insert(id.as_str()[7..].to_string());
                }
                cursor = Some(RepoEventCursor {
                    repo_seq: row
                        .repo_seq()
                        .ok_or_else(|| corrupt("unsequenced canonical history"))?,
                    commit_event_idx: row.commit_event_idx(),
                });
            }
            if done {
                break;
            }
        }
        Ok((blobs, metadata))
    }

    /// Full explicit integrity/closure verification; bare open never runs it.
    /// List sealed commits newest first, with each commit's events. `before`
    /// is an exclusive repository sequence for paging toward older history.
    pub async fn log(&self, before: Option<i64>, limit: usize) -> Result<PortableLogPage> {
        if !(1..=512).contains(&limit) {
            return Err(invalid("limit must be between 1 and 512"));
        }
        let connection = self.storage.open_readonly().map_err(corrupt)?;
        let mut statement = connection.prepare(
            "SELECT repo_seq FROM vcs_commits WHERE repo_id=?1 AND repo_seq IS NOT NULL \
             AND (?2 IS NULL OR repo_seq<?2) ORDER BY repo_seq DESC LIMIT ?3",
        )?;
        let sequences = statement
            .query_map(
                params![
                    self.repo_id().as_str(),
                    before,
                    i64::try_from(limit).map_err(invalid)?
                ],
                |row| row.get::<_, i64>(0),
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let (Some(&newest), Some(&oldest)) = (sequences.first(), sequences.last()) else {
            return Ok(PortableLogPage {
                commits: Vec::new(),
                next_before: None,
            });
        };
        let older: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM vcs_commits WHERE repo_id=?1 AND repo_seq<?2)",
            params![self.repo_id().as_str(), oldest],
            |row| row.get(0),
        )?;
        let rows = self
            .storage
            .list_commits_by_repo_seq_readonly(self.repo_id(), oldest, Some(newest), limit)
            .await
            .map_err(corrupt)?;
        let mut commits = Vec::with_capacity(rows.len());
        for commit in rows.into_iter().rev() {
            let event_count = usize::try_from(commit.event_count).map_err(corrupt)?;
            let events = self
                .storage
                .list_commit_events_readonly(self.repo_id(), &commit.commit_id, event_count + 1)
                .await
                .map_err(corrupt)?
                .into_iter()
                .map(|row| match row {
                    CommitEventRow::Item(event) => PortableLogEvent {
                        ledger: "ITEM",
                        item_id: event.item_id,
                        seq: event.item_seq,
                        event_type: event.event_type,
                    },
                    CommitEventRow::Ref(event) => PortableLogEvent {
                        ledger: "REF",
                        item_id: event.owner_item_id,
                        seq: event.ref_seq,
                        event_type: event.event_type,
                    },
                })
                .collect();
            commits.push(PortableLogEntry {
                repo_seq: commit
                    .repo_seq
                    .ok_or_else(|| corrupt("unsequenced commit"))?,
                commit_id: commit.commit_id,
                created_at: commit.created_at,
                author: commit.author_id.to_string(),
                committer: commit.committer_id.to_string(),
                message: commit.message,
                events,
            });
        }
        Ok(PortableLogPage {
            commits,
            next_before: older.then_some(oldest),
        })
    }

    pub async fn verify(&self) -> Result<VerificationReport> {
        let findings = crate::integrity::physical_core_findings(&self.storage, self.repo_id())?;
        if !findings.is_empty() {
            return Err(corrupt(findings.summary()));
        }
        self.storage
            .verify_metadata_objects(self.repo_id())
            .map_err(corrupt)?;
        self.storage
            .verify_checkpoints(self.repo_id())
            .map_err(corrupt)?;
        let connection = self.storage.open_readonly().map_err(corrupt)?;
        for table in [
            "vcs_metadata_objects",
            "vcs_commits",
            "vcs_history_generations",
            "vcs_events",
            "vcs_ref_events",
            "vcs_items",
            "vcs_federation_domains",
        ] {
            let foreign: bool = connection.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE repo_id<>?1)"),
                [self.repo_id().as_str()],
                |row| row.get(0),
            )?;
            if foreign {
                return Err(corrupt("portable database contains another repository"));
            }
        }
        let pending: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM vcs_commits WHERE commit_id IS NULL OR repo_seq IS NULL)",
            [],
            |row| row.get(0),
        )?;
        if pending {
            return Err(corrupt(
                "repository has an accepted commit with no position",
            ));
        }
        let held = self
            .on_demand
            .then(|| crate::commands::read_held(&self.root.join(".synck")))
            .transpose()?;
        let mut sent = connection.prepare_cached(
            "SELECT operation_id = ?3 FROM vcs_commits WHERE repo_id = ?1 AND commit_id = ?2",
        )?;
        let mut expected_heads = HashMap::new();
        let mut verifier = SemanticVerifier::new(self.config.encrypted);
        // The same item can name a different object in every revision. Keep
        // closure indexes on disk, independent of the number of event rows.
        let closure = rusqlite::Connection::open("")?;
        closure.execute_batch(
            "PRAGMA temp_store=FILE;
             CREATE TABLE objects (
                 id BLOB PRIMARY KEY, declared_size BLOB NOT NULL, forms INTEGER NOT NULL,
                 stored_size BLOB, remote_backed INTEGER NOT NULL
             ) WITHOUT ROWID;
             CREATE TABLE metadata (id BLOB PRIMARY KEY) WITHOUT ROWID;
             BEGIN",
        )?;
        let mut add_object = closure.prepare(
            "INSERT INTO objects(id, declared_size, forms, remote_backed) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(id) DO UPDATE SET forms = forms | excluded.forms,
                 remote_backed = remote_backed OR excluded.remote_backed
             WHERE declared_size = excluded.declared_size",
        )?;
        let mut add_metadata = closure.prepare("INSERT OR IGNORE INTO metadata VALUES (?1)")?;
        let mut from = 1;
        let mut count = 0;
        let mut terminal = 0;
        loop {
            let page = self
                .storage
                .list_commits_by_repo_seq_readonly(self.repo_id(), from, None, PAGE)
                .await
                .map_err(corrupt)?;
            if page.is_empty() {
                break;
            }
            let done = page.len() < PAGE;
            for commit in page {
                // Pushed commits and commits installed from the origin both
                // supply remote content. Held local commits alone do not.
                let remote_backed = if let Some(held) = &held {
                    commit.repo_seq.is_some_and(|seq| seq <= held.pushed_seq)
                        || held.confirmed.contains(&commit.commit_id)
                        || sent.query_row(
                            params![
                                self.repo_id().as_str(),
                                synck_vcs::types::commit_id_to_digest_bytes(&commit.commit_id)
                                    .as_slice(),
                                commit.commit_id.as_str(),
                            ],
                            |row| row.get::<_, Option<bool>>(0),
                        )? == Some(true)
                } else {
                    false
                };
                let header = VerifyCommit::from(&commit);
                let mut replay = verifier.begin_commit(&header);
                self.storage.visit_commit_events(
                    self.repo_id(),
                    &commit.commit_id,
                    0,
                    usize::try_from(commit.event_count).map_err(corrupt)? + 1,
                    false,
                    |row| {
                        let (content, metadata, parent) = match &row {
                            CommitEventRow::Item(event) => {
                                let proposal = event.proposal()?;
                                if self.config.checkout.is_some()
                                    && synck_file_folder::is_file_content_event(&event.event_type)
                                {
                                    let (blob, size) =
                                        crate::event_profile::parse_content(&proposal)
                                            .map_err(corrupt)?;
                                    expected_heads.insert(
                                        event.item_id.to_string(),
                                        (event.item_seq, blob.to_string(), size),
                                    );
                                }
                                (
                                    proposal.set_content,
                                    proposal.set_metadata,
                                    event.parent_folder_id.clone(),
                                )
                            }
                            CommitEventRow::Ref(event) => {
                                let proposal = event.proposal()?;
                                (proposal.set_content, proposal.set_metadata, None)
                            }
                        };
                        if let Some(metadata) = metadata {
                            add_metadata.execute([metadata.id().as_bytes().as_slice()])?;
                        }
                        if let Some(content) = content {
                            for (role, entry) in content.roles() {
                                let form = content_form(self.config.encrypted, role);
                                if add_object.execute(params![
                                    entry.id.as_bytes().as_slice(),
                                    entry.size.to_be_bytes().as_slice(),
                                    1 << form as u32,
                                    remote_backed,
                                ])? == 0
                                {
                                    return Err(corrupt(format!(
                                        "object {} has conflicting declared sizes",
                                        entry.id
                                    )));
                                }
                            }
                        }
                        let replayed_parent = replay.push(VerifyOwned::from(row).borrowed());
                        if let Some(finding) = replay.finding() {
                            return Err(corrupt(finding));
                        }
                        if parent != replayed_parent {
                            return Err(corrupt(format!(
                                "commit {} stores a parent replay does not give",
                                commit.commit_id
                            )));
                        }
                        Ok(true)
                    },
                )?;
                if let Some(finding) = replay.finish().into_iter().next() {
                    return Err(corrupt(finding));
                }
                terminal = commit
                    .repo_seq
                    .ok_or_else(|| corrupt("unsequenced commit"))?;
                count += 1;
            }
            from = terminal
                .checked_add(1)
                .ok_or_else(|| corrupt("repository sequence exhausted"))?;
            if done {
                break;
            }
        }
        if self.config.checkout.is_some() {
            let mut findings = crate::integrity::Findings::default();
            crate::integrity::verify_projection(
                &crate::local_database::LocalDatabase::beside(&self.storage).open_readonly()?,
                self.repo_id().as_str(),
                &expected_heads,
                &mut findings,
            )?;
            if !findings.is_empty() {
                return Err(corrupt(findings.summary()));
            }
        }
        let mut items = Vec::new();
        let mut cursor = None;
        loop {
            let page = self
                .storage
                .list_items_readonly(self.repo_id(), cursor.as_ref(), None, PAGE)
                .await
                .map_err(corrupt)?;
            if page.is_empty() {
                break;
            }
            let done = page.len() < PAGE;
            for item in page {
                cursor = Some(ItemCursor {
                    created_at: item.created_at,
                    item_id: item.item_id.clone(),
                });
                items.push(VerifyItem {
                    item_id: item.item_id,
                    item_type: item.item_type,
                    parent_folder_id: item.parent_folder_id,
                    name: item.name,
                    name_key: item.name_key,
                    record_key: item.record_key,
                    link_folder_id: item.link_folder_id,
                    head_seq: item.head_seq,
                    ref_head_seq: item.ref_head_seq,
                    lifecycle_state: item.lifecycle_state,
                    created_at: item.created_at,
                    created_by: item.created_by,
                    federation_stream_id: item.federation_stream_id,
                });
            }
            if done {
                break;
            }
        }
        let item_count = items.len() as u64;
        let state_digest = verifier.state_digest().map_err(corrupt)?;
        if let Some(finding) = verifier.finish(&items).into_iter().next() {
            return Err(corrupt(finding));
        }
        drop((add_object, add_metadata));
        let chunked = self.storage_mode() == StorageMode::Chunked;
        if chunked {
            let mut mark = closure.prepare("UPDATE objects SET stored_size=?2 WHERE id=?1")?;
            self.object_store().visit_verified(|id, size| {
                mark.execute(params![
                    id.as_bytes().as_slice(),
                    size.to_be_bytes().as_slice()
                ])?;
                Ok(())
            })?;
        } else {
            let directory = self
                .metadata
                .open_dir_nofollow("objects")
                .map_err(corrupt)?;
            let mut seen = closure.prepare("SELECT 1 FROM objects WHERE id=?1")?;
            for entry in directory.entries().map_err(invalid)? {
                let name = portable_entry_name(entry.map_err(invalid)?)?;
                if digest_name(&name).is_ok() {
                    let id = ObjectId::parse(format!("sha256:{name}")).map_err(corrupt)?;
                    if seen
                        .query_row([id.as_bytes().as_slice()], |_| Ok(()))
                        .optional()?
                        .is_none()
                    {
                        self.verify_object(&id, Form::Opaque, true)?;
                    }
                }
            }
        }
        let mut missing_objects = Vec::new();
        let mut remote_backed_objects = Vec::new();
        let mut object_count = 0;
        let mut objects = closure.prepare(
            "SELECT id, declared_size, forms, stored_size, remote_backed FROM objects ORDER BY id",
        )?;
        let mut rows = objects.query([])?;
        while let Some(row) = rows.next()? {
            let id = ObjectId::from_digest(row.get(0)?);
            let declared = u64::from_be_bytes(row.get(1)?);
            let forms: u32 = row.get(2)?;
            let stored = if chunked {
                row.get::<_, Option<[u8; 8]>>(3)?.map(u64::from_be_bytes)
            } else {
                match self
                    .metadata
                    .symlink_metadata(format!("objects/{}", &id.as_str()[7..]))
                {
                    Ok(entry) => Some(entry.len()),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    Err(error) => return Err(corrupt(error)),
                }
            };
            object_count += 1;
            let Some(stored) = stored else {
                if row.get::<_, bool>(4)? {
                    remote_backed_objects.push(id);
                } else {
                    missing_objects.push(id);
                }
                continue;
            };
            if stored != declared {
                return Err(corrupt(format!(
                    "object {id} is {stored} bytes, not its declared size"
                )));
            }
            for form in [Form::Plain, Form::Salted, Form::Encrypted, Form::Opaque] {
                if forms & (1 << form as u32) != 0 {
                    self.verify_object(&id, form, !chunked)?;
                }
            }
        }
        let mut metadata = closure.prepare("SELECT id FROM metadata ORDER BY id")?;
        let mut rows = metadata.query([])?;
        let mut ids = Vec::with_capacity(PAGE);
        let mut metadata_count = 0;
        let mut missing_metadata = Vec::new();
        while let Some(row) = rows.next()? {
            ids.push(ObjectId::from_digest(row.get(0)?));
            metadata_count += 1;
            if ids.len() == PAGE {
                missing_metadata.extend(
                    self.storage
                        .missing_metadata(self.repo_id(), ids.drain(..))
                        .map_err(corrupt)?,
                );
            }
        }
        missing_metadata.extend(
            self.storage
                .missing_metadata(self.repo_id(), ids)
                .map_err(corrupt)?,
        );
        if self.on_demand
            && let Some(id) = missing_metadata.first()
        {
            return Err(corrupt(format!(
                "on-demand clone is missing metadata object {id}"
            )));
        }
        Ok(VerificationReport {
            repo_id: self.repo_id().clone(),
            terminal_repo_seq: terminal,
            commits: count,
            items: item_count,
            objects: object_count,
            metadata: metadata_count,
            missing_objects,
            remote_backed_objects,
            missing_metadata,
            state_digest,
        })
    }

    /// Resume explicitly accepted local mutations after an indexing or
    /// checkout failure. Never called by open/read, and never allowed for
    /// followers.
    pub async fn finalize(&mut self) -> Result<()> {
        self.writable()?;
        self.finish_acceptance().await
    }

    async fn finish_acceptance(&mut self) -> Result<()> {
        self.storage
            .catch_up_state_index(self.repo_id())
            .await
            .map_err(corrupt)?;
        if self.config.checkout.is_some() {
            self.checkout_adapter()?.recover_current().await?;
        }
        let connection = self.storage.open_writable().map_err(corrupt)?;
        connection.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
        drop(connection);
        sync_file(&self.root.join(".synck/repository.sqlite3"))?;
        sync_open_directory(&self.metadata, &self.root.join(".synck"))
    }

    async fn accepted(&mut self, commit: AcceptedCommit) -> Result<CommitId> {
        self.finished(commit.commit_id).await
    }

    /// A commit is durable once accepted. An error here says it needs recovery, and a
    /// replay of an accepted operation comes through here for the kill it follows.
    async fn finished(&mut self, id: CommitId) -> Result<CommitId> {
        self.finish_acceptance()
            .await
            .map_err(|error| LocalError::AcceptedNeedsRecovery {
                commit_id: id.to_string(),
                detail: error.to_string(),
            })?;
        Ok(id)
    }

    fn proposal(&self, events: Vec<EventProposal>) -> CommitProposal {
        self.proposal_with(events, &WriteOptions::default())
    }

    fn proposal_with(
        &self,
        mut events: Vec<EventProposal>,
        options: &WriteOptions,
    ) -> CommitProposal {
        options.mark_file_write(&mut events);
        let committer = self.config.author.clone().expect("validated local author");
        CommitProposal {
            author_id: options.author.clone().unwrap_or_else(|| committer.clone()),
            committer_id: committer,
            message: options.message.clone(),
            occurred_at: options.occurred_at,
            operation_id: Some(stored_operation_id(
                &options.operation_id.unwrap_or_else(Uuid::now_v7),
            )),
            events,
        }
    }

    /// Find the email import already accepted under `operation_id`. A reused ID must
    /// name the same source, link and title; anything else is a caller error.
    async fn replayed_email_import(
        &self,
        options: &WriteOptions,
        create: &EventProposal,
    ) -> Result<Option<(ItemId, CommitId)>> {
        let Some(operation_id) = options.operation_id else {
            return Ok(None);
        };
        let core = self.core();
        let Some(commit) = core
            .get_commit_by_operation_id(self.repo_id().clone(), &stored_operation_id(&operation_id))
            .await?
        else {
            return Ok(None);
        };
        let accepted = core
            .list_events_for_commit(self.repo_id().clone(), commit.commit_id.clone(), 1)
            .await?;
        let accepted = accepted.first().map(|row| row.proposal()).transpose()?;
        let title = |event: &EventProposal| {
            event
                .set_metadata
                .as_ref()
                .and_then(synck_vcs::metadata::MetadataRef::value)
                .and_then(|metadata: &serde_json::Value| metadata.get("title"))
                .cloned()
        };
        let link = |event: &EventProposal| {
            event
                .create_item
                .as_ref()
                .and_then(|item| item.link.clone())
        };
        let source = |event: &EventProposal| {
            event
                .set_content
                .as_ref()
                .and_then(|content| content.get("source"))
                .cloned()
        };
        match accepted {
            Some(accepted)
                if accepted.event_type == create.event_type
                    && link(&accepted) == link(create)
                    && source(&accepted) == source(create)
                    && title(&accepted) == title(create) =>
            {
                let item = accepted
                    .item_id
                    .ok_or_else(|| corrupt("accepted event has no item ID"))?;
                Ok(Some((item, commit.commit_id)))
            }
            _ => Err(invalid(
                "operation ID was already used for a different write",
            )),
        }
    }

    /// Find the FILE write already accepted under `operation_id`.
    ///
    /// A reused ID must name the same FILE (or, for a creation, the same
    /// location) and the same bytes; anything else is a caller error.
    async fn replayed_file_write(
        &self,
        options: &WriteOptions,
        item: Option<&ItemId>,
        location: Option<&Location>,
        content: &BlobRef,
    ) -> Result<Option<(ItemId, CommitId)>> {
        let Some(operation_id) = options.operation_id else {
            return Ok(None);
        };
        let core = self.core();
        let Some(commit) = core
            .get_commit_by_operation_id(self.repo_id().clone(), &stored_operation_id(&operation_id))
            .await?
        else {
            return Ok(None);
        };
        let events = core
            .list_events_for_commit(
                self.repo_id().clone(),
                commit.commit_id.clone(),
                usize::try_from(commit.event_count).map_err(corrupt)?,
            )
            .await?
            .iter()
            .map(|row| row.proposal())
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut written = None;
        for event in &events {
            let Some(blob) = synck_file_folder::file_blob_reference(event).map_err(corrupt)? else {
                continue;
            };
            let id = event
                .item_id
                .as_ref()
                .ok_or_else(|| corrupt("accepted FILE event has no item ID"))?;
            let same_item = match (item, location) {
                (Some(item), _) => id == item,
                (None, Some(location)) => events.iter().any(|create| {
                    create.item_id.as_ref() == Some(id)
                        && create.create_item.as_ref().is_some_and(|created| {
                            created.item_type == "FILE"
                                && created.name.as_ref() == Some(&location.name)
                                && created.parent_folder_id == location.parent_item_id
                        })
                }),
                (None, None) => false,
            };
            let same_sources = event.merged_from == options.merged_from
                && events.iter().all(|create| {
                    create.create_item.as_ref().is_none_or(|created| {
                        create.item_id.as_ref() != Some(id)
                            || created.derived_from == options.derived_from
                    })
                });
            if same_item && same_sources && blob.size == content.size {
                let mut previous = crate::objects::PlainDigest::default();
                let mut proposed = crate::objects::PlainDigest::default();
                self.copy_blob(&blob.blob_id, &mut previous)?;
                self.copy_blob(&content.blob_id, &mut proposed)?;
                if previous.finish() == proposed.finish() {
                    written = Some(id.clone());
                    break;
                }
            }
        }
        match written {
            Some(id) => Ok(Some((id, commit.commit_id))),
            None => Err(invalid(
                "operation ID was already used for a different write",
            )),
        }
    }

    /// Check a present object against its ID and form. `ChunkStore::verify_all`
    /// has already hashed every object in a chunked store.
    fn verify_object(&self, id: &ObjectId, form: Form, unhashed: bool) -> Result<()> {
        match form {
            Form::Plain | Form::Opaque if unhashed => self
                .copy_stored_object(id, &mut std::io::sink())
                .map(|_| ()),
            Form::Plain | Form::Opaque => Ok(()),
            Form::Salted => {
                let mut frame = SaltedFrame::default();
                self.copy_stored_object(id, &mut frame)?;
                frame.finish().map_err(corrupt)
            }
            Form::Encrypted => {
                let mut frame = EncryptedFrameCheck::default();
                self.copy_stored_object(id, &mut frame)?;
                frame.finish().map_err(corrupt)
            }
        }
    }

    /// Stores one object; `sync_objects` makes the write's objects durable.
    fn store_bytes(&self, bytes: &[u8]) -> Result<String> {
        if self.storage_mode() == StorageMode::Chunked {
            return self.object_store().store_bytes_before_batch_checkpoint(bytes);
        }
        let folder = "objects";
        let name = hex::encode(Sha256::digest(bytes));
        let path = self.root.join(".synck").join(folder).join(&name);
        if path.try_exists().at("inspect immutable object", &path)? {
            let dir = self.metadata.open_dir_nofollow(folder).map_err(corrupt)?;
            let mut existing = regular(&dir, &name, &path)?;
            if hash(&mut existing)?.0 != name {
                return Err(corrupt("existing immutable object is corrupt"));
            }
            // A prior attempt may have published this object but failed to
            // sync its directory before returning an error.
            sync_directory(&self.root.join(".synck").join(folder))?;
            return Ok(name);
        }
        let temporary = self
            .staging_directory()?
            .join(format!("object-{}", Uuid::new_v4()));
        let result = (|| {
            write_new(&temporary, bytes)?;
            rename_noreplace(&temporary, &path).at("publish immutable object", &path)
        })();
        if let Err(error) = result {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        sync_directory(&self.root.join(".synck").join(folder))?;
        Ok(name)
    }

    /// Stores one file's content; `sync_objects` makes it durable.
    fn store_file(&self, source: &Path) -> Result<BlobRef> {
        let file = open_regular_file_nofollow(source)?;
        let before = file.metadata().at("inspect capture source", source)?;
        let regions = OoxmlKind::from_path(source)
            .and_then(|kind| chunk_region_lengths(file.try_clone().ok()?, before.len(), kind));
        let mut file = file;
        std::io::Seek::rewind(&mut file).at("rewind capture source", source)?;
        let store = self.object_store();
        let captured = crate::raw_object::capture(
            file,
            before.len(),
            regions,
            &self.root.join(".synck/objects"),
            &self.staging_directory()?,
            (self.storage_mode() == StorageMode::Chunked).then_some(store),
            false,
            None,
        )?;
        let after = fs::symlink_metadata(source).at("inspect capture source", source)?;
        if !after.is_file()
            || before.len() != after.len()
            || before.modified().ok() != after.modified().ok()
        {
            return Err(invalid("file changed while being captured"));
        }
        Ok(BlobRef {
            blob_id: captured.id,
            size: captured.size,
        })
    }

    async fn profile_current(&self, seeds: Vec<ItemId>) -> Result<BTreeMap<ItemId, CurrentItem>> {
        let mut current = BTreeMap::new();
        let mut pending = seeds;
        while let Some(id) = pending.pop() {
            if current.contains_key(&id) {
                continue;
            }
            let item = self
                .storage
                .get_item_readonly(self.repo_id(), &id)
                .await
                .map_err(corrupt)?
                .ok_or_else(|| invalid("item not found"))?;
            if let Some(parent) = item.parent_folder_id.clone() {
                pending.push(parent);
            }
            current.insert(
                id,
                CurrentItem {
                    item_id: item.item_id,
                    item_type: item.item_type,
                    parent_item_id: item.parent_folder_id,
                    name: item
                        .name
                        .ok_or_else(|| corrupt("a tree item has no name"))?,
                    name_key: item
                        .name_key
                        .ok_or_else(|| corrupt("a tree item has no name key"))?,
                    head_seq: item.head_seq,
                    lifecycle_state: match item.lifecycle_state {
                        LifecycleState::Live => ProfileLifecycleState::Live,
                        LifecycleState::Trash => ProfileLifecycleState::Trash,
                        LifecycleState::Tombstoned => ProfileLifecycleState::Tombstoned,
                    },
                    trash_commit_id: None,
                    content: None,
                },
            );
        }
        Ok(current)
    }

    // Filesystem writes use the normal selected commit path. If acceptance
    // fails, the supplied bytes remain visible as an uncommitted edit; they
    // must never be replaced by stale checkout bytes on the next commit.
    async fn write_checkout_file(
        &self,
        item: Option<&ItemId>,
        parent: Option<&ItemId>,
        name: &str,
        content: &BlobRef,
        options: &WriteOptions,
    ) -> Result<(ItemId, CommitId)> {
        if self.recovery_pending()? {
            return Err(invalid(
                "finish checkout recovery with synck status before writing files",
            ));
        }
        let working = self.checkout_adapter()?;
        working.recover_current().await?;
        let tree = working.complete_file_tree().await?;
        let path = if let Some(id) = item {
            tree.iter()
                .find(|(_, node)| &node.item_id == id)
                .map(|(path, _)| path.clone())
                .ok_or_else(|| invalid("file has no filesystem checkout path"))?
        } else if let Some(parent) = parent {
            let path = tree
                .iter()
                .find(|(_, node)| {
                    &node.item_id == parent && node.kind == crate::worktree::NodeKind::Folder
                })
                .map(|(path, _)| path)
                .ok_or_else(|| invalid("parent has no filesystem checkout path"))?;
            format!("{path}/{name}")
        } else {
            name.to_owned()
        };
        working.guard_agent_paths(&[&path])?;
        if !working.checkout_observes(&path) {
            return Err(invalid(
                "file is outside checkout selection; widen it first",
            ));
        }
        let size = i64::try_from(content.size).map_err(invalid)?;
        // A write killed before acceptance leaves these bytes at the target, and
        // repeating it finishes the job.
        let written =
            crate::commands::verify_working_file(&working, &path, &content.blob_id, size).is_ok();
        let changes = working.status().await?;
        if changes.iter().any(|change| {
            (change.path == path
                && !(written
                    && matches!(
                        change.kind,
                        crate::worktree::ChangeKind::Add | crate::worktree::ChangeKind::Modify
                    )))
                || change.source_path.as_deref() == Some(&path)
                || path.starts_with(&format!("{}/", change.path))
        }) {
            return Err(invalid(
                "commit or restore changes to the target before writing it",
            ));
        }
        if !written {
            if item.is_none() {
                crate::worktree::validate_new_checkout_file(
                    working.root(),
                    &path,
                    working.hidden_files_mode(),
                )?;
            } else {
                let expected = &tree[&path];
                crate::commands::verify_working_file(
                    &working,
                    &path,
                    expected
                        .blob_id
                        .as_ref()
                        .ok_or_else(|| corrupt("file has no blob"))?,
                    expected.size.ok_or_else(|| corrupt("file has no size"))?,
                )?;
            }
            working.write_working_file(&path, &content.blob_id, size, item.is_some())?;
        }
        #[cfg(test)]
        if review_tests::FAIL_CHECKOUT_FILE_COMMIT.with(|fail| fail.replace(false)) {
            return Err(invalid("injected failure before file acceptance"));
        }
        let outcome = working
            .commit_selected_with(
                working.root_path(),
                &[PathBuf::from(&path)],
                options,
                Some((&path, content)),
                &HashMap::new(),
            )
            .await?;
        let commit = match outcome {
            crate::CommitOutcome::Committed(id) => CommitId::parse(id).map_err(corrupt)?,
            // Equal bytes add no history, so a requested merge would not be recorded.
            crate::CommitOutcome::Clean if options.merged_from.is_some() => {
                return Err(LocalError::Invalid(
                    "a merge with no change to the bytes records nothing".into(),
                ));
            }
            crate::CommitOutcome::Clean => {
                let head = working
                    .log(Some(1))
                    .await?
                    .into_iter()
                    .next()
                    .ok_or_else(|| corrupt("file write has no history"))?;
                CommitId::parse(head.commit_id).map_err(corrupt)?
            }
        };
        let tree = working.committed_tree().await?;
        let node = tree
            .get(&path)
            .ok_or_else(|| corrupt("file write was not committed"))?;
        if node.plain_digest.as_deref() != Some(working.plain_digest(&content.blob_id)?.as_str()) {
            return Err(LocalError::AcceptedNeedsRecovery {
                commit_id: commit.to_string(),
                detail: "file changed during write; inspect status and history before retrying"
                    .into(),
            });
        }
        Ok((node.item_id.clone(), commit))
    }

    pub async fn create_file(
        &mut self,
        parent: Option<ItemId>,
        name: &str,
        source: &Path,
    ) -> Result<(ItemId, CommitId)> {
        self.create_file_with(parent, name, source, &WriteOptions::default())
            .await
    }

    /// Create a FILE with caller attribution.
    pub async fn create_file_with(
        &mut self,
        parent: Option<ItemId>,
        name: &str,
        source: &Path,
        options: &WriteOptions,
    ) -> Result<(ItemId, CommitId)> {
        self.writable()?;
        options.validate()?;
        let content = self.store_file(source)?;
        self.sync_objects()?;
        self.create_file_content(parent, name, content, options)
            .await
    }

    /// Create a FILE from another FILE's current bytes, recording that revision
    /// as its origin. Identical bytes are one object, so nothing is copied.
    pub async fn duplicate_file_with(
        &mut self,
        source: &ItemId,
        parent: Option<ItemId>,
        name: &str,
        options: &WriteOptions,
    ) -> Result<(ItemId, CommitId)> {
        self.writable()?;
        options.validate()?;
        let item = self.show_item(source, None).await?.item.projection;
        let (Some(blob_id), Some(size)) = (item.content_blob_id, item.size) else {
            return Err(invalid("only a FILE with content can be duplicated"));
        };
        let content = BlobRef {
            blob_id: ObjectId::parse(blob_id).map_err(corrupt)?,
            size: u64::try_from(size).map_err(corrupt)?,
        };
        let options = WriteOptions {
            derived_from: Some(ItemRevision {
                item_id: source.clone(),
                item_seq: item.latest_item_seq,
            }),
            ..options.clone()
        };
        self.create_file_content(parent, name, content, &options)
            .await
    }

    async fn create_file_content(
        &mut self,
        parent: Option<ItemId>,
        name: &str,
        content: BlobRef,
        options: &WriteOptions,
    ) -> Result<(ItemId, CommitId)> {
        let location = Location {
            parent_item_id: parent.clone(),
            name: name.into(),
        };
        if let Some(replayed) = self
            .replayed_file_write(options, None, Some(&location), &content)
            .await?
        {
            let (item, commit) = replayed;
            return Ok((item, self.finished(commit).await?));
        }
        if let Some(parent) = parent.as_ref() {
            self.local_owner(parent, "FOLDER").await?;
        }
        let name_key = synck_vcs::naming::compute_name_key(name).map_err(invalid)?;
        let connection = self.storage.open_readonly().map_err(corrupt)?;
        let occupied:bool=connection.query_row("SELECT EXISTS(SELECT 1 FROM vcs_items WHERE repo_id=?1 AND parent_folder_id IS ?2 AND name_key=?3 AND lifecycle_state='LIVE')",params![self.repo_id().as_str(),parent.as_ref().map(ItemId::as_str),name_key],|row|row.get(0))?;
        if occupied {
            return Err(invalid("an item already occupies the requested name"));
        }
        let current = self
            .profile_current(parent.iter().cloned().collect())
            .await?;
        let id = ItemId::new();
        let materialized = synck_file_folder::validate_and_materialize(
            self.repo_id(),
            &IntentProposal {
                message: None,
                intents: vec![Intent::CreateFile {
                    item_id: id.clone(),
                    location,
                    content: content.clone(),
                }],
            },
            &current,
        )?;
        if self.config.checkout.is_some() {
            return self
                .write_checkout_file(None, parent.as_ref(), name, &content, options)
                .await;
        }
        let commit = self
            .core()
            .append_file_folder_checked(
                self.repo_id().clone(),
                self.proposal_with(materialized.events, options),
                &[],
                &materialized.subtree_guards,
            )
            .await?;
        Ok((id, self.accepted(commit).await?))
    }

    /// Import exact EML/MSG source bytes as one EMAIL and its attachment subitems.
    /// Source header identities and dates never replace the local commit author/time.
    pub async fn import_email(
        &mut self,
        link: Option<ItemId>,
        source: &Path,
        title: Option<&str>,
    ) -> Result<(ItemId, CommitId)> {
        self.import_email_with(link, source, title, &WriteOptions::default())
            .await
    }

    /// Import an email with caller attribution. A replayed operation ID returns
    /// its original item and commit.
    pub async fn import_email_with(
        &mut self,
        link: Option<ItemId>,
        source: &Path,
        title: Option<&str>,
        options: &WriteOptions,
    ) -> Result<(ItemId, CommitId)> {
        self.writable()?;
        options.validate()?;
        let filename = source
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                invalid("EMAIL_IMPORT_INVALID_FORMAT: email source filename must be UTF-8")
            })?;
        let id = ItemId::new();
        let prepared = crate::email_import::prepare(&id, link.clone(), filename, title, source)?;
        let create = prepared
            .events
            .first()
            .ok_or_else(|| corrupt("an email import has no events"))?;
        if let Some((item, commit)) = self.replayed_email_import(options, create).await? {
            return Ok((item, self.finished(commit).await?));
        }
        if let Some(link) = link.as_ref() {
            self.local_owner(link, "FOLDER").await?;
        }
        for (_, bytes) in prepared.objects {
            self.store_bytes(&bytes)?;
        }
        self.sync_objects()?;
        let commit = self
            .core()
            .append(
                self.repo_id().clone(),
                self.proposal_with(prepared.events, options),
            )
            .await?;
        Ok((id, self.accepted(commit).await?))
    }

    pub async fn save_file(&mut self, id: &ItemId, source: &Path) -> Result<CommitId> {
        self.save_file_with(id, source, None, &WriteOptions::default())
            .await
    }

    /// Record new FILE content with caller attribution.
    ///
    /// With `base_content`, the save is accepted only while the FILE's current
    /// content is exactly that blob; otherwise it fails with
    /// `LocalError::Conflict` carrying the current head. A replayed operation
    /// ID returns its original commit before any base comparison.
    pub async fn save_file_with(
        &mut self,
        id: &ItemId,
        source: &Path,
        base_content: Option<&ObjectId>,
        options: &WriteOptions,
    ) -> Result<CommitId> {
        self.writable()?;
        options.validate()?;
        let content = self.store_file(source)?;
        self.sync_objects()?;
        if let Some((_, commit)) = self
            .replayed_file_write(options, Some(id), None, &content)
            .await?
        {
            return self.finished(commit).await;
        }
        let item = self.local_owner(id, "FILE").await?;
        let name = item
            .name
            .as_deref()
            .ok_or_else(|| corrupt("a FILE has no name"))?;
        let readable = self.show_item(id, None).await?;
        let head = match (
            readable.item.projection.content_blob_id,
            readable.item.projection.size,
        ) {
            (Some(blob), Some(size)) => Some(BlobRef {
                blob_id: ObjectId::parse(blob).map_err(corrupt)?,
                size: u64::try_from(size).map_err(corrupt)?,
            }),
            _ => None,
        };
        if let Some(expected) = base_content {
            let head = head
                .as_ref()
                .ok_or_else(|| corrupt("FILE has no current content"))?;
            if *expected != head.blob_id {
                return Err(LocalError::Conflict {
                    item_id: id.to_string(),
                    head_seq: item.head_seq,
                    blob_id: head.blob_id.to_string(),
                    size: head.size,
                    expected: expected.to_string(),
                });
            }
        }
        if self.config.checkout.is_some() {
            return self
                .write_checkout_file(Some(id), None, name, &content, options)
                .await
                .map(|(_, commit)| commit);
        }
        let mut current = self.profile_current(vec![id.clone()]).await?;
        current.get_mut(id).expect("target loaded").content = head;
        let materialized = synck_file_folder::validate_and_materialize(
            self.repo_id(),
            &IntentProposal {
                message: None,
                intents: vec![Intent::UpdateFile {
                    item_id: id.clone(),
                    base_seq: item.head_seq,
                    location: None,
                    content: Some(content.clone()),
                }],
            },
            &current,
        )?;
        let commit = self
            .core()
            .append_file_folder_checked(
                self.repo_id().clone(),
                self.proposal_with(materialized.events, options),
                &[],
                &materialized.subtree_guards,
            )
            .await?;
        self.accepted(commit).await
    }

    pub async fn create_chat(&mut self, title: &str) -> Result<(ItemId, CommitId)> {
        self.writable()?;
        if title.trim().is_empty() {
            return Err(invalid("chat title must not be empty"));
        }
        let id = ItemId::new();
        let profile = json!({"chat_kind":"ROOM"});
        synck_items::subitems::parse_chat_profile_event(&profile).map_err(invalid)?;
        let events = vec![
            EventProposal::from_fields(
                json!({"item_id":id,"event_type":"CHAT::CREATE","create_item":{"item_type":"CHAT"},"set_metadata":{"title":title}}),
            )?,
            EventProposal::from_fields(
                json!({"item_id":id,"event_type":"CHAT::SET_PROFILE","set_metadata":profile}),
            )?,
        ];
        let accepted = self
            .core()
            .append(self.repo_id().clone(), self.proposal(events))
            .await?;
        Ok((id, self.accepted(accepted).await?))
    }

    pub async fn append_chat_message(&mut self, chat: &ItemId, body: &str) -> Result<CommitId> {
        self.append_chat_message_with_attachments(chat, body, &[])
            .await
    }

    pub async fn append_chat_message_with_attachments(
        &mut self,
        chat: &ItemId,
        body: &str,
        attachments: &[PathBuf],
    ) -> Result<CommitId> {
        let owner = self.local_owner(chat, "CHAT").await?;
        synck_items::body_events::validate_body("CHAT::MESSAGE::CREATE", body).map_err(invalid)?;
        let object = Object::new(body.as_bytes()).map_err(invalid)?;
        self.store_bytes(object.payload())?;
        let content = EventContent::body(object.id(), object.payload().len() as u64);
        let event: EventProposal = EventProposal::from_fields(
            json!({"item_id":chat,"event_type":"CHAT::MESSAGE::CREATE","set_content":content}),
        )?;
        synck_items::subitems::extract_chat_message_fields(
            self.config
                .author
                .as_deref()
                .expect("validated local author"),
            self.config
                .author
                .as_deref()
                .expect("validated local author"),
            &json!({}),
            &json!({"body":body}),
        )
        .map_err(invalid)?;
        let mut events = vec![event];
        for source in attachments {
            let blob = self.store_file(source)?;
            let name = source
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| invalid("attachment filename must be UTF-8"))?;
            let meta = json!({"kind":"EMBEDDED","name":name,"size":blob.size});
            let content = json!({"blob_id":blob.blob_id});
            synck_items::subitems::extract_chat_attachment_fields(&meta, &content)
                .map_err(invalid)?;
            events.push(EventProposal::from_fields(json!({"item_id":chat,"event_type":"CHAT::MESSAGE.ATTACHMENT::CREATE","set_metadata":{"parent_item_seq":owner.head_seq + 1,"meta":meta},"set_content":EventContent::source(blob.blob_id, blob.size)}))?);
        }
        self.sync_objects()?;
        let commit = self
            .core()
            .append_materializing_base_seq(self.repo_id().clone(), self.proposal(events))
            .await?;
        self.accepted(commit).await
    }

    /// Copy a complete verified repository to an absent destination. The copy
    /// starts as a follower and needs no identity until explicit activation.
    pub async fn archive(&self, destination: &Path) -> Result<()> {
        self.copy_to(destination, self.storage_mode(), CopyPart::All)
            .await
    }

    pub async fn archive_with_mode(&self, destination: &Path, mode: StorageMode) -> Result<()> {
        self.copy_to(destination, mode, CopyPart::All).await
    }

    /// Copy `part` of this repository to `destination`, read in place, the
    /// same way a copy from a sync server is made: see [`CopyPart`]. `mode`
    /// is the layout of a new copy.
    pub async fn copy_to(
        &self,
        destination: &Path,
        mode: StorageMode,
        part: CopyPart,
    ) -> Result<()> {
        if self.recovery_pending()? {
            return Err(invalid(
                "finish checkout recovery before copying the repository",
            ));
        }
        crate::agent_locks::guard_output(
            &self.root,
            &crate::agent_locks::Scope {
                metadata: &self.root.join(".synck"),
                tree: Some(""),
            },
            self.repo_id().as_str(),
            &self.agent_lock_tokens,
            destination,
        )?;
        // A repository with nothing published has no generation yet.
        let identity = match self
            .storage
            .history_identity(self.repo_id())
            .map_err(corrupt)?
        {
            Some(identity) => identity,
            None => RepositoryIdentity {
                repo_id: self.repo_id().clone(),
                generation: Uuid::now_v7(),
            },
        };
        copy_repository(
            &LocalSource(self),
            &identity,
            self.config.encrypted,
            destination,
            mode,
            part,
        )
        .await
    }
}

/// A repository on this machine as a copy's source, read in place.
struct LocalSource<'a>(&'a PortableRepository);

impl crate::remote::Source for LocalSource<'_> {
    async fn history(&self, request: &HistoryRequest) -> Result<HistoryPage> {
        self.0
            .storage
            .history_page(request)
            .await
            .map_err(corrupt)?
            .ok_or_else(|| corrupt("the source's history changed during the copy"))
    }

    fn get_objects(
        &self,
        ids: &[ObjectId],
        mut each: impl FnMut(&ObjectId, u64, &mut dyn Read) -> Result<()>,
    ) -> Result<()> {
        let repository = self.0;
        let store = crate::remote::Store::new(
            &repository.root,
            repository.storage.clone(),
            repository.repo_id(),
            repository.storage_mode(),
        );
        let metadata = repository
            .storage
            .metadata_objects(repository.repo_id(), ids)
            .map_err(corrupt)?;
        for (id, bytes) in ids.iter().zip(metadata) {
            if let Some(bytes) = bytes {
                each(id, bytes.len() as u64, &mut bytes.as_slice())?;
                continue;
            }
            let size = store.stored_size(id)?.ok_or_else(|| {
                invalid(format!(
                    "the source does not hold object {id}; copy its history alone, or copy from its server"
                ))
            })?;
            // The stored object streams through a pipe, so no copy of it is
            // made on the way.
            let (mut reader, mut writer) = std::io::pipe().map_err(invalid)?;
            std::thread::scope(|scope| {
                let copy = scope.spawn(move || repository.copy_stored_object(id, &mut writer));
                let read = each(id, size, &mut (&mut reader).take(size));
                drop(reader);
                let copied = copy
                    .join()
                    .map_err(|_| corrupt("an object copy panicked"))?;
                read?;
                if copied? != size {
                    return Err(corrupt(format!("object {id} changed size while copied")));
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}

pub(crate) enum VerifyOwned {
    Item(VerifyEvent),
    Ref(VerifyRefEvent),
}
impl From<CommitEventRow> for VerifyOwned {
    fn from(row: CommitEventRow) -> Self {
        match row {
            CommitEventRow::Item(e) => Self::Item(VerifyEvent {
                commit_event_idx: e.commit_event_idx,
                item_id: e.item_id,
                item_seq: e.item_seq,
                event_type: e.event_type,
                payload: e.payload,
            }),
            CommitEventRow::Ref(e) => Self::Ref(VerifyRefEvent {
                commit_event_idx: e.commit_event_idx,
                owner_item_id: e.owner_item_id,
                ref_seq: e.ref_seq,
                event_type: e.event_type,
                payload: e.payload,
            }),
        }
    }
}
impl VerifyOwned {
    pub(crate) fn borrowed(&self) -> VerifyCommitEvent<'_> {
        match self {
            Self::Item(e) => VerifyCommitEvent::Item(e),
            Self::Ref(e) => VerifyCommitEvent::Ref(e),
        }
    }
}

fn destination_parent(destination: &Path) -> Result<(Dir, PathBuf, String)> {
    let name = destination
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("destination must name a new directory"))?
        .to_string();
    let parent_path = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .canonicalize()
        .at("resolve destination parent", destination)?;
    let parent = directory(&parent_path)?;
    match parent.symlink_metadata(&name) {
        Ok(_) => return Err(invalid("destination already exists")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(invalid(error)),
    }
    Ok((parent, parent_path, name))
}

fn staging(destination: &Path) -> Result<(Dir, PathBuf, String, PathBuf)> {
    let (parent, parent_path, name) = destination_parent(destination)?;
    let staging_name = format!(".synck-portable-{}", Uuid::new_v4());
    parent
        .create_dir(&staging_name)
        .at("create portable staging", &parent_path)?;
    let staging = parent_path.join(staging_name);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&staging, fs::Permissions::from_mode(0o700))
            .at("protect portable staging", &staging)?;
    }
    Ok((parent, parent_path.clone(), name, staging))
}

fn publish(
    parent: &Dir,
    parent_path: &Path,
    name: &str,
    staging: &Path,
    destination: &Path,
    operation: &'static str,
) -> Result<()> {
    if let Err(error) = rename_between_noreplace(
        parent,
        staging.file_name().expect("staging name"),
        parent,
        std::ffi::OsStr::new(name),
        staging,
        destination,
    )
    .at("publish portable directory", destination)
    {
        let _ = remove_tree_nofollow(staging);
        return Err(error);
    }
    sync_open_directory(parent, parent_path).map_err(|error| LocalError::PublishedNeedsDurability {
        operation,
        path: destination.to_path_buf(),
        detail: error.to_string(),
    })
}

/// Handle complete repositories before working-copy CLI discovery (bare or checked out).
pub async fn optimize_complete_repository(start: &Path) -> Result<Option<bool>> {
    let root = crate::repository::discover_root(start)?;
    let metadata = directory(&root.join(".synck"))?;
    let bytes = read_small(
        &metadata,
        "config.json",
        64 * 1024,
        &root.join(".synck/config.json"),
    )?;
    let value: serde_json::Value = serde_json::from_slice(&bytes)?;
    // An HTTPS clone's store is its own, behind its working tree.
    if value.get("format_version").and_then(|v| v.as_u64()) != Some(u64::from(FORMAT_VERSION))
        || value.get("remote").is_some()
    {
        return Ok(None);
    }
    Ok(Some(
        PortableRepository::open(&root)?.optimize_storage().await?,
    ))
}

/// Verify canonical history before opening the mutable checkout adapter.
pub async fn verify_complete_repository(start: &Path) -> Result<Option<VerificationReport>> {
    let root = crate::repository::discover_root(start)?;
    let metadata = directory(&root.join(".synck"))?;
    let bytes = read_small(
        &metadata,
        "config.json",
        64 * 1024,
        &root.join(".synck/config.json"),
    )?;
    let value: serde_json::Value = serde_json::from_slice(&bytes)?;
    // The caller chooses whether to verify a clone's history or its checkout.
    if value.get("format_version").and_then(|v| v.as_u64()) != Some(u64::from(FORMAT_VERSION))
        || value.get("origin").is_some()
        || value.get("remote").is_some()
    {
        return Ok(None);
    }
    let repository = PortableRepository::open(&root)?;
    let report = repository.verify().await?;
    Ok(Some(report))
}

/// Verified complete-repository copy into an absent destination; source is unchanged.
pub async fn import_repository(source: &Path, destination: &Path) -> Result<()> {
    PortableRepository::open(source)?.archive(destination).await
}

/// Verified copy with an explicit physical layout; source is unchanged.
pub async fn import_repository_with_mode(
    source: &Path,
    destination: &Path,
    mode: StorageMode,
) -> Result<()> {
    PortableRepository::open(source)?
        .archive_with_mode(destination, mode)
        .await
}

/// What a repository copy takes from its source.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub enum CopyPart {
    /// History and every object it names.
    #[default]
    All,
    /// History and its metadata objects, without content: the copy opens,
    /// `log` works and `verify` lists the content it lacks.
    History,
    /// Into an existing copy of the same repository: the content its history
    /// names and it lacks. A later run copies only what is still missing.
    Objects,
}

/// Verified complete copy, into an absent destination and as a follower, of
/// the repository a sync server serves at `url`, over protocol 2.
pub async fn import_remote_repository(
    url: &str,
    token: &str,
    destination: &Path,
    mode: StorageMode,
) -> Result<()> {
    copy_remote_repository(url, token, destination, mode, CopyPart::All).await
}

/// Copy `part` of the repository a sync server serves at `url`, over
/// protocol 2; `token` reads that repository.
pub async fn copy_remote_repository(
    url: &str,
    token: &str,
    destination: &Path,
    mode: StorageMode,
    part: CopyPart,
) -> Result<()> {
    let (_, remote, capabilities) = crate::remote::connect(url, token)?;
    copy_repository(
        &remote,
        &capabilities.latest.repository,
        capabilities.encrypted,
        destination,
        mode,
        part,
    )
    .await
}

/// Copy `part` of the repository `source` publishes. A new copy is verified,
/// built in a private staging directory that a retry resumes, and published
/// as a follower into the absent `destination`. It keeps the source's
/// generation, positions, acceptance times and checkpoints. An encrypted
/// repository is copied as stored: its keys belong to the product profile
/// and are not copied. `identity` is the history the source publishes.
pub async fn copy_repository(
    source: &impl crate::remote::Source,
    identity: &RepositoryIdentity,
    encrypted: bool,
    destination: &Path,
    mode: StorageMode,
    part: CopyPart,
) -> Result<()> {
    if part == CopyPart::Objects {
        return copy_objects(source, identity, destination).await;
    }
    let identity = identity.clone();
    let (parent, parent_path, name) = destination_parent(destination)?;
    // One private staging directory for retries of the same copy. A
    // different source generation, storage mode or part starts another.
    let key = Sha256::digest(serde_json::to_vec(&(&name, &identity, mode, part))?);
    let staging = parent_path.join(format!(".synck-copy-{}", hex::encode(key)));
    ensure_private_directory(&staging)?;
    let metadata = staging.join(".synck");
    ensure_private_directory(&metadata)?;
    let lock_path = metadata.join("lock");
    match write_new(&lock_path, &[]) {
        Ok(()) => {}
        Err(LocalError::Io { source, .. })
            if source.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    let lock = crate::repository::acquire_lock(&metadata, false)?;
    let objects = metadata.join("objects");
    ensure_private_directory(&objects)?;
    ensure_private_directory(&metadata.join("tmp"))?;
    let database = metadata.join("repository.sqlite3");
    let storage = SqliteStorage::new(database.clone()).with_encrypted(encrypted);
    storage.init_schema().await.map_err(corrupt)?;
    match storage
        .history_identity(&identity.repo_id)
        .map_err(corrupt)?
    {
        None => storage.create_history(&identity).map_err(corrupt)?,
        Some(existing) if existing == identity => {}
        Some(_) => return Err(corrupt("staging history belongs to another generation")),
    }
    let chunks = match mode {
        StorageMode::Chunked => {
            let path = metadata.join(OBJECT_STORE_FILE);
            if !path
                .try_exists()
                .at("inspect staged content store", &path)?
            {
                let temporary = metadata.join("tmp").join(OBJECT_STORE_FILE);
                // An interrupted initialization has no accepted content.
                for suffix in ["", "-wal", "-shm", "-journal"] {
                    let file = temporary.with_file_name(format!("{OBJECT_STORE_FILE}{suffix}"));
                    match fs::remove_file(&file) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(invalid(error)),
                    }
                }
                ChunkStore::create(&temporary, &identity.repo_id)?;
                rename_noreplace(&temporary, &path).at("install staged content store", &path)?;
                sync_directory(&metadata)?;
            }
            Some(ChunkStore::new(path, &identity.repo_id))
        }
        StorageMode::WholeFile => None,
    };
    crate::remote::copy_history(
        source,
        &identity,
        &staging,
        storage.clone(),
        chunks,
        part == CopyPart::All,
    )
    .await?;
    storage
        .catch_up_state_index(&identity.repo_id)
        .await
        .map_err(corrupt)?;
    let config = Config {
        format_version: FORMAT_VERSION,
        storage_mode: mode,
        repo_id: identity.repo_id.clone(),
        author: None,
        authority: Authority::Follower,
        encrypted,
        remote: None,
        hold: false,
        checkout: None,
    };
    let repository = PortableRepository {
        agent_lock_tokens: Vec::new(),
        root: staging.clone(),
        metadata: directory(&metadata)?,
        object_store: ChunkStore::new(
            staging.join(".synck").join(OBJECT_STORE_FILE),
            &config.repo_id,
        ),
        config,
        storage: storage.clone(),
        _lock: lock.clone(),
        origin_view: false,
        read_only_clone: false,
        on_demand: false,
    };
    let report = repository.verify().await?;
    if (part == CopyPart::All && !report.missing_objects.is_empty())
        || !report.missing_metadata.is_empty()
    {
        return Err(corrupt("the copy lacks objects its history names"));
    }
    let pending_config = metadata.join("tmp").join("config.json");
    match fs::remove_file(&pending_config) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(invalid(error)),
    }
    write_new(&pending_config, &serde_json::to_vec(&repository.config)?)?;
    replace_file(&pending_config, &metadata.join("config.json"))
        .at("publish copied configuration", &metadata)?;
    // An interrupted object download can leave a private temporary file.
    remove_tree_nofollow(&metadata.join("tmp"))?;
    drop(repository);
    let connection = storage.open_writable().map_err(corrupt)?;
    connection.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
    drop(connection);
    // Its kept read connection holds the database open.
    drop(storage);
    sync_file(&database)?;
    sync_directory(&objects)?;
    sync_directory(&metadata)?;
    sync_directory(&staging)?;
    // Windows cannot rename a directory with an open file inside, so it
    // publishes unlocked; an import that takes the staging lock meanwhile
    // makes the rename fail.
    #[cfg(windows)]
    drop(lock);
    publish(
        &parent,
        &parent_path,
        &name,
        &staging,
        destination,
        "repository copy",
    )
}

/// Download into the existing copy at `destination` the content its history
/// names that it lacks. Each object is verified and stored on its own, so an
/// interrupted run loses nothing.
async fn copy_objects(
    source: &impl crate::remote::Source,
    identity: &RepositoryIdentity,
    destination: &Path,
) -> Result<()> {
    let repository = PortableRepository::open(destination)?;
    let repo_id = repository.repo_id();
    if repository
        .storage
        .history_identity(repo_id)
        .map_err(corrupt)?
        .as_ref()
        != Some(identity)
    {
        return Err(invalid(
            "the destination is not a copy of the source repository",
        ));
    }
    ensure_private_directory(&repository.root.join(".synck").join("tmp"))?;
    let store = crate::remote::Store::new(
        &repository.root,
        repository.storage.clone(),
        repo_id,
        repository.storage_mode(),
    );
    let mut cursor = None;
    loop {
        let page = repository
            .storage
            .list_repo_commit_events_readonly(repo_id, cursor.as_ref(), PAGE)
            .await
            .map_err(corrupt)?;
        let Some(last) = page.last() else {
            break;
        };
        cursor = Some(RepoEventCursor {
            repo_seq: last
                .repo_seq()
                .ok_or_else(|| corrupt("unsequenced canonical history"))?,
            commit_event_idx: last.commit_event_idx(),
        });
        if store.copy_missing_content(source, &page)? != 0 {
            store.sync_content()?;
        }
        if page.len() < PAGE {
            break;
        }
    }
    Ok(())
}

/// Create an independent complete repository and checkout. Existing ordinary
/// files remain uncommitted; existing metadata and nested repositories are refused.
pub async fn init_repository(destination: &Path, author: &str) -> Result<RepoId> {
    init_repository_with_mode(destination, author, StorageMode::Chunked).await
}

pub async fn init_repository_with_mode(
    destination: &Path,
    author: &str,
    storage_mode: StorageMode,
) -> Result<RepoId> {
    Ok(
        init_repository_with_name_repair(destination, author, storage_mode)
            .await?
            .0,
    )
}

/// Initialize a checkout and rename its existing non-portable names, reporting
/// each. Repairs run after publishing metadata, so an interruption leaves a
/// recoverable journal in the initialized repository rather than untracked
/// temporary files.
pub async fn init_repository_with_name_repair(
    destination: &Path,
    author: &str,
    storage_mode: StorageMode,
) -> Result<(RepoId, Vec<crate::NameRepair>)> {
    author_valid(author)?;
    let existing = match fs::symlink_metadata(destination) {
        Ok(_) => Some(
            destination
                .canonicalize()
                .at("resolve new repository", destination)?,
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(invalid(error)),
    };
    let ancestor_root = match &existing {
        Some(root) => {
            directory(root)?;
            root.clone()
        }
        None => destination
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .canonicalize()
            .at("resolve initialization parent", destination)?,
    };
    for ancestor in ancestor_root.ancestors() {
        match fs::symlink_metadata(ancestor.join(".synck")) {
            Ok(_) => return Err(invalid("new repository is inside an existing repository")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(invalid(error)),
        }
    }
    let ignore_bytes = if let Some(root) = &existing {
        match fs::symlink_metadata(root.join(".synckignore")) {
            Ok(_) => {
                crate::worktree::validate_synckignore(root)?;
                let mut bytes = Vec::new();
                open_regular_file_nofollow(&root.join(".synckignore"))?
                    .read_to_end(&mut bytes)
                    .map_err(invalid)?;
                Some(bytes)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(invalid(error)),
        }
    } else {
        None
    };
    let (parent, parent_path, name, staging) = if let Some(root) = existing.as_ref() {
        let name = format!(".synck-init-{}", Uuid::new_v4());
        let staging = root.join(&name);
        private_directory(&staging)?;
        (directory(root)?, root.clone(), name, staging)
    } else {
        staging(destination)?
    };
    let repo_id = RepoId::new();
    let mut fix_names = false;
    let result = async {
        let metadata = staging.join(".synck");
        private_directory(&metadata)?;
        for directory_name in ["objects", "tmp"] {
            private_directory(&metadata.join(directory_name))?;
        }
        write_new(&metadata.join("lock"), &[])?;
        write_new(&metadata.join(crate::repository::MONITOR_LOCK_FILE), &[])?;
        let database = metadata.join("repository.sqlite3");
        let storage = SqliteStorage::new(database.clone());
        storage.init_schema().await.map_err(corrupt)?;
        storage
            .create_history(&synck_sync::RepositoryIdentity {
                repo_id: repo_id.clone(),
                generation: Uuid::now_v7(),
            })
            .map_err(corrupt)?;
        storage
            .catch_up_state_index(&repo_id)
            .await
            .map_err(corrupt)?;
        crate::repository::initialize_checkout_schema(
            &crate::local_database::LocalDatabase::beside(&storage),
        )?;
        write_new(
            &metadata.join("config.json"),
            &serde_json::to_vec(&Config {
                format_version: FORMAT_VERSION,
                storage_mode,
                repo_id: repo_id.clone(),
                author: Some(author.into()),
                authority: Authority::IndependentLocal,
                encrypted: false,
                remote: None,
                hold: false,
                checkout: None,
            })?,
        )?;
        crate::checkout::write_checkout(
            &metadata,
            &crate::checkout::Checkout {
                hidden_files: Default::default(),
                paths: Vec::new(),
                pending: None,
                baseline: None,
                committing: None,
            },
        )?;
        if storage_mode == StorageMode::Chunked {
            ChunkStore::create(&metadata.join(OBJECT_STORE_FILE), &repo_id)?;
        }
        if let Some(bytes) = &ignore_bytes {
            write_new(&staging.join(".synckignore"), bytes)?;
        } else {
            crate::repository::create_default_synckignore(&staging)?;
        }
        if let Some(root) = &existing {
            fix_names =
                crate::worktree::validate_initial_tree(&directory(root)?, &directory(&staging)?)?;
        }
        let working = crate::Repository::discover(&staging).await?;
        if !matches!(
            working
                .commit_selected(
                    &staging,
                    &[PathBuf::from(".synckignore")],
                    Some("Initialize Synck repository")
                )
                .await?,
            crate::CommitOutcome::Committed(_)
        ) {
            return Err(corrupt("initial ignore commit produced no changes"));
        }
        drop(working);
        let candidate = PortableRepository::open(&staging)?;
        candidate.verify().await?;
        drop(candidate);
        let connection = storage.open_writable().map_err(corrupt)?;
        connection.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
        drop(connection);
        sync_file(&database)?;
        sync_directory(&metadata)?;
        sync_directory(&staging)
    }
    .await;
    if let Err(error) = result {
        let _ = remove_tree_nofollow(&staging);
        return Err(error);
    }
    if let Some(root) = existing {
        let publication = (|| {
            let target = root.join(".synck");
            if let Some(bytes) = &ignore_bytes {
                let mut current = Vec::new();
                open_regular_file_nofollow(&root.join(".synckignore"))?
                    .read_to_end(&mut current)
                    .map_err(invalid)?;
                if &current != bytes {
                    return Err(invalid(".synckignore changed during initialization"));
                }
                fs::remove_file(staging.join(".synckignore")).map_err(invalid)?;
            } else {
                rename_noreplace(&staging.join(".synckignore"), &root.join(".synckignore"))
                    .at("publish ignore file", &root)?;
            }
            if let Err(error) = rename_noreplace(&staging.join(".synck"), &target) {
                if ignore_bytes.is_none() {
                    let _ = fs::remove_file(root.join(".synckignore"));
                }
                let _ = remove_tree_nofollow(&staging);
                return Err(invalid(error));
            }
            fs::remove_dir(&staging).at("remove initialization staging", &staging)?;
            sync_directory(&root).map_err(|error| LocalError::PublishedNeedsDurability {
                operation: "complete repository initialization",
                path: root,
                detail: error.to_string(),
            })?;
            Ok(())
        })();
        if publication.is_err() {
            let _ = remove_tree_nofollow(&staging);
        }
        publication?;
    } else {
        publish(
            &parent,
            &parent_path,
            &name,
            &staging,
            destination,
            "complete repository initialization",
        )?;
    }
    let repairs = if fix_names {
        crate::Repository::discover(destination)
            .await?
            .fix_names()
            .await?
    } else {
        Vec::new()
    };
    Ok((repo_id, repairs))
}

#[cfg(test)]
mod review_tests {
    use super::*;

    thread_local! {
        pub(super) static FAIL_CHECKOUT_FILE_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    #[tokio::test]
    async fn failed_checkout_file_acceptance_leaves_a_recoverable_working_edit() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("repo");
        init_repository(&root, "tester").await.unwrap();
        let source = temp.path().join("source.txt");
        fs::write(&source, b"preserve on failure").unwrap();
        let mut repo = PortableRepository::open(&root).unwrap();
        FAIL_CHECKOUT_FILE_COMMIT.with(|fail| fail.set(true));
        let error = repo
            .create_file(None, "new.txt", &source)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("injected failure"));
        assert_eq!(
            fs::read(root.join("new.txt")).unwrap(),
            b"preserve on failure"
        );
        assert_eq!(repo.verify().await.unwrap().commits, 1);
        drop(repo);
        let working = crate::Repository::discover(&root).await.unwrap();
        assert_eq!(working.status().await.unwrap().len(), 1);
        working.commit("retry preserved edit").await.unwrap();
        assert!(working.status().await.unwrap().is_empty());
        working.verify_complete().await.unwrap();
    }

    #[tokio::test]
    async fn open_reads_storage_authority_after_a_concurrent_optimization() {
        for checkout_opener in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().join("repo");
            init_repository_with_mode(&root, "tester", StorageMode::WholeFile)
                .await
                .unwrap();
            let optimize_root = root.clone();
            crate::repository::OPEN_LOCK_HOOK.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    // Pause this opener immediately before it acquires the lock;
                    // another writer completes conversion before it resumes.
                    std::thread::spawn(move || {
                        tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap()
                            .block_on(async {
                                PortableRepository::open(&optimize_root)
                                    .unwrap()
                                    .optimize_storage()
                                    .await
                                    .unwrap();
                            });
                    })
                    .join()
                    .unwrap();
                }))
            });
            if checkout_opener {
                let repo = crate::Repository::discover(&root).await.unwrap();
                assert_eq!(repo.storage_mode(), StorageMode::Chunked);
                fs::write(root.join("file.txt"), b"after optimize").unwrap();
                repo.commit("use current storage authority").await.unwrap();
                repo.verify_complete().await.unwrap();
            } else {
                let mut repo = PortableRepository::open(&root).unwrap();
                assert_eq!(repo.storage_mode(), StorageMode::Chunked);
                let source = temp.path().join("source.txt");
                fs::write(&source, b"after optimize").unwrap();
                repo.create_file(None, "file.txt", &source).await.unwrap();
                repo.verify().await.unwrap();
            }
        }
    }
}
