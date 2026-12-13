use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(test)]
use std::sync::{LazyLock, Mutex};

use cap_fs_ext::DirExt;
use cap_std::ambient_authority;
use cap_std::fs::Dir;
use rusqlite::{Connection, OptionalExtension, params, params_from_iter, types::Value};
use serde::{Deserialize, Serialize};
use synck_file_folder::{BlobRef, CurrentItem, Intent, Location, ProfileLifecycleState};
use synck_vcs::config::CoreConfig;
use synck_vcs::naming::compute_name_key;
use synck_vcs::repo::Repo;
use synck_vcs::state::{StateIndexStore, StateProjectorStore};
use synck_vcs::storage::Storage;
use synck_vcs::types::{CommitEventRow, CommitId, ItemId, ObjectId, RepoId};
use synck_vcs_sqlite::SqliteStorage;
use uuid::Uuid;

use crate::chunk_store::{ChunkStore, OBJECT_STORE_FILE, StorageMode};
use crate::error::{IoContext, LocalError, Result};

use crate::portable::FORMAT_VERSION;
const LOCAL_SCHEMA_VERSION: i64 = 18;
pub(crate) const MONITOR_LOCK_FILE: &str = "monitor.lock";
const PAGE_SIZE: usize = 1_024;
const SQLITE_ITEM_ID_CHUNK_SIZE: usize = 900;

#[cfg(test)]
type RecordedIdLoad = (String, Vec<String>);

#[cfg(test)]
static CURRENT_ITEM_LOADS: LazyLock<Mutex<Vec<RecordedIdLoad>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));
#[cfg(test)]
static STATE_INDEX_CATCH_UPS: LazyLock<Mutex<Vec<String>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));
const DEFAULT_SYNCKIGNORE: &str = "\
# macOS archive metadata
__MACOSX/

# Windows metadata
Thumbs.db
ehthumbs.db
ehthumbs_vista.db
desktop.ini
/$RECYCLE.BIN/
/System Volume Information/

# Microsoft Office temporary files
~$*

# Editor temporary files
*~
*.swp
*.swo
*.tmp

# Build and dependency caches
node_modules/
__pycache__/
*.pyc
.pytest_cache/
.mypy_cache/
.venv/
.next/
";

const LOCAL_SCHEMA: &str = include_str!("local-schema.sql");

/// Version 15 dropped the repository ID from every row, made the keyed tables
/// WITHOUT ROWID and removed the unused object digest table. A local database
/// holds one repository, so every row carries over.
const LOCAL_SCHEMA_14_OUT: &str = "
    ALTER TABLE local_projection_state RENAME TO v14_projection_state;
    ALTER TABLE local_file_heads RENAME TO v14_file_heads;
    ALTER TABLE local_worktree_identities RENAME TO v14_worktree_identities;
    ALTER TABLE local_worktree_entries RENAME TO v14_worktree_entries;
    ALTER TABLE local_worktree_scan_state RENAME TO v14_worktree_scan_state;
    DROP TABLE local_object_digests;
    DROP TABLE local_schema_meta;
";
const LOCAL_SCHEMA_14_IN: &str = "
    INSERT INTO local_projection_state
        SELECT 1, applied_repo_seq FROM v14_projection_state;
    INSERT INTO local_file_heads
        SELECT item_id, item_seq, blob_id, size_bytes FROM v14_file_heads;
    INSERT INTO local_worktree_identities
        SELECT item_id, node_kind, device_id, file_id, birth_seconds, birth_nanos, path
        FROM v14_worktree_identities;
    INSERT INTO local_worktree_entries
        SELECT path, node_kind, device_id, file_id, birth_seconds, birth_nanos,
               size_bytes, mtime_seconds, mtime_nanos, change_seconds, change_nanos,
               plain_sha256, stat_valid
        FROM v14_worktree_entries;
    INSERT INTO local_worktree_scan_state
        SELECT 1, ignore_sha256, monitor_instance_id, monitor_sequence
        FROM v14_worktree_scan_state;
    DROP TABLE v14_projection_state;
    DROP TABLE v14_file_heads;
    DROP TABLE v14_worktree_identities;
    DROP TABLE v14_worktree_entries;
    DROP TABLE v14_worktree_scan_state;
";

/// Version 16 records the untracked links and other entries that are neither
/// files nor folders, which scans skip. Version 15 refused them, so it had none.
const LOCAL_SCHEMA_15_TO_16: &str = "
    CREATE TABLE local_worktree_skipped (
        path TEXT PRIMARY KEY CHECK (path <> '')
    ) STRICT, WITHOUT ROWID;
    UPDATE local_schema_meta SET version = 16;
";

/// Version 17 adds the state a sync server reads its state feed from
/// (SynckHub Core's `state_read.rs`). It starts empty and is built from history.
const LOCAL_SCHEMA_16_TO_17: &str = "
    CREATE TABLE local_state_position (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        repo_seq INTEGER NOT NULL CHECK (repo_seq >= 0),
        checkpoint BLOB CHECK (checkpoint IS NULL OR length(checkpoint) = 32)
    ) STRICT;
    CREATE TABLE local_state_items (
        item_id TEXT PRIMARY KEY,
        location_id TEXT,
        changed_seq INTEGER NOT NULL CHECK (changed_seq > 0),
        moved_seq INTEGER NOT NULL CHECK (moved_seq >= 0),
        content TEXT NOT NULL,
        metadata_id TEXT,
        name_metadata_id TEXT
    ) STRICT, WITHOUT ROWID;
    CREATE INDEX local_state_items_by_change ON local_state_items (changed_seq, item_id);
    CREATE INDEX local_state_items_by_move ON local_state_items (moved_seq, item_id)
    WHERE moved_seq > 0;
    CREATE INDEX local_state_items_by_location ON local_state_items (location_id)
    WHERE location_id IS NOT NULL;
    UPDATE local_schema_meta SET version = 17;
";

/// Version 18 adds a server checkout's base: one row per file and folder it
/// follows, the subtrees it follows and its state feed position
/// (`server_checkout.rs`). Other working trees leave them empty.
const LOCAL_SCHEMA_17_TO_18: &str = "
    CREATE TABLE local_checkout_items (
        item_id TEXT PRIMARY KEY,
        item_type TEXT NOT NULL CHECK (item_type IN ('FILE', 'FOLDER')),
        parent_id TEXT,
        name TEXT NOT NULL CHECK (name <> ''),
        head_seq INTEGER NOT NULL CHECK (head_seq > 0),
        lifecycle_state INTEGER NOT NULL CHECK (lifecycle_state IN (1, 2, 3)),
        content_id TEXT,
        content_size INTEGER,
        changed_seq INTEGER NOT NULL CHECK (changed_seq >= 0),
        ancestor INTEGER NOT NULL CHECK (ancestor IN (0, 1)),
        CHECK ((item_type = 'FILE') = (content_id IS NOT NULL)),
        CHECK ((content_id IS NULL) = (content_size IS NULL)),
        CHECK (content_size IS NULL OR content_size >= 0)
    ) STRICT, WITHOUT ROWID;

    CREATE TABLE local_checkout_roots (
        item_id TEXT PRIMARY KEY,
        path TEXT NOT NULL UNIQUE CHECK (path <> '')
    ) STRICT, WITHOUT ROWID;

    CREATE TABLE local_checkout_position (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        position TEXT NOT NULL,
        through TEXT,
        view BLOB NOT NULL DEFAULT X''
    ) STRICT;
    UPDATE local_schema_meta SET version = 18;
";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HiddenFilesMode {
    #[default]
    Ignore,
    Track,
}

impl HiddenFilesMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ignore => "ignore",
            Self::Track => "track",
        }
    }
}

/// Working-copy commands need a working tree. Name a bare complete repository
/// explicitly instead of reporting the first missing working-copy file.
fn reject_bare_complete_repository(metadata_path: &Path) -> Result<()> {
    let Ok(bytes) = fs::read(metadata_path.join("config.json")) else {
        return Ok(());
    };
    let Ok(config) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return Ok(());
    };
    match config.get("format_version").and_then(serde_json::Value::as_i64) {
        Some(version) if version == i64::from(FORMAT_VERSION) && !metadata_path.join("checkout.json").exists() => Err(LocalError::Invalid(
            "this is a complete repository without a checkout; read it with synck item and synck repository commands (synck repository log lists its history), or enable file editing with synck repository checkout".to_string(),
        )),
        _ => Ok(()),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) storage_mode: Option<StorageMode>,
    format_version: u32,
    repo_id: RepoId,
    author: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    authority: Option<crate::portable::Authority>,
    /// A checkout needs keys this client does not hold, so only false is opened.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    encrypted: bool,
    /// A clone names the repository root whose history and content objects it
    /// reads in place. Its own `.synck` keeps only this working tree's state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) origin: Option<PathBuf>,
    /// A held clone keeps its own copy of the origin's history and commits
    /// to it until `push`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) hold: bool,
    /// An HTTPS clone's repository URL on a sync server. It keeps its own
    /// history and content, like a held clone with a store of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) remote: Option<String>,
    /// Stored apart, in `checkout.json`.
    #[serde(skip)]
    pub(crate) checkout: Option<crate::checkout::Checkout>,
}

impl Config {
    pub(crate) fn complete(
        repo_id: RepoId,
        author: String,
        authority: crate::portable::Authority,
        checkout: crate::checkout::Checkout,
        storage_mode: StorageMode,
    ) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            storage_mode: Some(storage_mode),
            repo_id,
            author,
            authority: Some(authority),
            encrypted: false,
            origin: None,
            hold: false,
            remote: None,
            checkout: Some(checkout),
        }
    }

    pub(crate) fn clone_of(
        origin: PathBuf,
        repo_id: RepoId,
        author: String,
        authority: crate::portable::Authority,
        checkout: crate::checkout::Checkout,
        storage_mode: StorageMode,
        hold: bool,
    ) -> Self {
        Self {
            origin: Some(origin),
            hold,
            ..Self::complete(repo_id, author, authority, checkout, storage_mode)
        }
    }

    pub(crate) fn remote_clone(
        remote: String,
        repo_id: RepoId,
        author: String,
        checkout: crate::checkout::Checkout,
        storage_mode: StorageMode,
        hold: bool,
    ) -> Self {
        Self {
            remote: Some(remote),
            hold,
            ..Self::complete(
                repo_id,
                author,
                crate::portable::Authority::Local,
                checkout,
                storage_mode,
            )
        }
    }

    pub(crate) fn format_version(&self) -> u32 {
        self.format_version
    }

    pub(crate) fn repo_id(&self) -> &RepoId {
        &self.repo_id
    }

    pub(crate) fn author(&self) -> &str {
        &self.author
    }
}

/// The repository lock, held until the last reference is dropped.
pub struct RepositoryLock {
    file: File,
}

impl RepositoryLock {
    pub(crate) fn acquire(file: File) -> std::result::Result<Arc<Self>, std::fs::TryLockError> {
        file.try_lock()?;
        Ok(Arc::new(Self { file }))
    }
}

impl Drop for RepositoryLock {
    fn drop(&mut self) {
        // Closing alone can leave a Unix flock held by a child between fork
        // and exec. Release it explicitly when the last owning view is gone.
        let _ = self.file.unlock();
    }
}

pub struct Repository {
    pub(crate) agent_lock_tokens: Vec<String>,
    root_path: PathBuf,
    metadata_path: PathBuf,
    /// Where content objects live, and history unless the clone is held:
    /// `metadata_path`, or the origin's `.synck` in a clone.
    store_path: PathBuf,
    root: Dir,
    config: Config,
    pub(crate) on_demand: bool,
    _lock: Arc<RepositoryLock>,
    /// A clone holds its origin's lock for the whole command, as the origin's
    /// own commands do, so history has one writer at a time.
    origin_lock: Option<Arc<RepositoryLock>>,
    storage: SqliteStorage,
    local: crate::local_database::LocalDatabase,
    /// The repository sequence this working tree's files are based on.
    baseline: std::sync::atomic::AtomicI64,
    /// The working tree was at HEAD when the command started, so every commit
    /// the command itself appends advances its baseline.
    at_head: std::sync::atomic::AtomicBool,
    repo: Repo,
    pub(crate) storage_mode: StorageMode,
    /// Idle connections to the history, local and object-store databases. While
    /// any connection is open, opening another reuses the WAL index. The first one
    /// rebuilds it from the whole WAL and forgets what was checkpointed, so a WAL
    /// past the checkpoint threshold was copied again on every transaction and
    /// never restarted. Every transaction opens its own connection.
    _keep_open: Vec<std::sync::Mutex<Connection>>,
    /// The object store; a chunked one keeps its reader open from `open`.
    object_store: ChunkStore,
}

impl Repository {
    /// Open the checkout containing `start`, reporting any repository format
    /// other than 7 with one plain message.
    pub async fn discover_complete(start: &Path) -> Result<Self> {
        let root = discover_root(start)?;
        let file = open_regular_file_nofollow(&root.join(".synck/config.json"))?;
        let config: serde_json::Value = serde_json::from_reader(file)?;
        if config.get("format_version").and_then(|v| v.as_u64()) != Some(u64::from(FORMAT_VERSION))
        {
            return Err(crate::portable::unsupported_format(
                config.get("format_version").and_then(|v| v.as_u64()),
            ));
        }
        Self::discover(start).await
    }

    pub async fn discover(start: &Path) -> Result<Self> {
        Self::open_checkout(discover_root(start)?, None).await
    }

    /// Materialize a clone at its canonical destination under the transfer lock.
    pub(crate) async fn open_clone_checkout(
        destination: PathBuf,
        lock: Arc<RepositoryLock>,
    ) -> Result<Self> {
        Self::open_checkout(destination, Some(lock)).await
    }

    async fn open_checkout(
        root_path: PathBuf,
        clone_lock: Option<Arc<RepositoryLock>>,
    ) -> Result<Self> {
        let metadata_path = root_path.join(".synck");
        reject_bare_complete_repository(&metadata_path)?;
        validate_metadata_layout(&metadata_path)?;
        #[cfg(test)]
        run_open_lock_hook();
        let cloning = clone_lock.is_some();
        let lock = match clone_lock {
            Some(lock) => lock,
            None => acquire_lock(&metadata_path, false)?,
        };
        let config_path = metadata_path.join("config.json");
        let mut config_bytes = Vec::new();
        std::io::Read::read_to_end(
            &mut open_regular_file_nofollow(&config_path)?,
            &mut config_bytes,
        )
        .at("read", &config_path)?;
        let mut config: Config = serde_json::from_slice(&config_bytes)?;
        config.checkout = crate::checkout::read_checkout(&metadata_path)?;
        if config.format_version != FORMAT_VERSION {
            return Err(crate::portable::unsupported_format(Some(u64::from(
                config.format_version,
            ))));
        }
        if config.checkout.is_none()
            || config.encrypted
            || !config
                .authority
                .is_some_and(|authority| authority != crate::portable::Authority::Follower)
            || config.author.is_empty()
        {
            return Err(LocalError::Invalid(
                "expected a complete format-8 repository with an independent checkout".into(),
            ));
        }

        ensure_monitor_lock(&metadata_path)?;
        cleanup_tmp(&metadata_path.join("tmp"))?;
        let (store_path, origin_lock) = match &config.origin {
            None => {
                validate_store_layout(&metadata_path)?;
                (metadata_path.clone(), None)
            }
            Some(origin) => {
                let store_path = origin.join(".synck");
                open_origin_store(&store_path, &config)?;
                // Wait rather than fail: concurrent commits from clones are
                // expected, and each holds the lock only for one command.
                let origin_lock = acquire_lock(&store_path, true)?;
                reject_unfinished_origin_operation(&store_path)?;
                cleanup_tmp(&store_path.join("tmp"))?;
                (store_path, Some(origin_lock))
            }
        };

        let history_path = if config.hold || config.remote.is_some() {
            validate_entries(&metadata_path, &[crate::commands::HELD_FILE], &[])?;
            &metadata_path
        } else {
            &store_path
        };
        let on_demand =
            config.remote.is_some() && crate::commands::read_held(&metadata_path)?.on_demand;
        let storage = SqliteStorage::new(history_path.join("repository.sqlite3"));
        let local = crate::local_database::LocalDatabase::new(
            storage.clone(),
            metadata_path.join("repository.local.sqlite3"),
        );
        let history = storage.open_readonly().map_err(|error| {
            LocalError::Integrity(format!("cannot read Core VCS schema: {error}"))
        })?;
        initialize_checkout_schema(&local)?;
        let keep_open = vec![
            std::sync::Mutex::new(history),
            std::sync::Mutex::new(local.open_readonly()?),
        ];
        crate::checkout::validate_config(&config)?;
        let storage_mode = config.storage_mode.unwrap_or_default();
        let object_store = ChunkStore::new(store_path.join(OBJECT_STORE_FILE), &config.repo_id);
        match storage_mode {
            StorageMode::WholeFile => {
                validate_optional_object_store_path(object_store.path())?;
            }
            StorageMode::Chunked => {
                // Open the kept reader first: the recovery's writer then reuses
                // its WAL index instead of building one that closes with it.
                object_store.keep_reader(object_store.open_readonly()?);
                object_store.recover_incomplete()?;
            }
        }

        let root = Dir::open_ambient_dir(&root_path, ambient_authority())
            .at("open repository root", &root_path)?;
        let core_config = CoreConfig::default();
        let repo = Repo::new(Storage::new(Arc::new(storage.clone())), core_config);

        let mut repository = Self {
            agent_lock_tokens: Vec::new(),
            root_path,
            metadata_path,
            store_path,
            root,
            config,
            on_demand,
            _lock: lock,
            origin_lock,
            storage,
            local,
            baseline: std::sync::atomic::AtomicI64::new(0),
            at_head: std::sync::atomic::AtomicBool::new(false),
            repo,
            storage_mode,
            _keep_open: keep_open,
            object_store,
        };
        // Publish whatever was accepted before this command, then decide whether
        // this working tree is at HEAD. Nothing appended before now is its own.
        repository.recover_pending_unwind().await?;
        repository.recover_current().await?;
        repository.load_baseline()?;
        if cloning {
            crate::remote::validate_clone_worktree(&repository).await?;
        }
        let _ = repository.validate_pending_operations()?;
        repository.recover_name_repairs()?;
        repository.finish_checkout_transition().await?;
        repository.recover_pending_working_tree_edit()?;
        repository.recover_pending_move().await?;
        repository.recover_pending_recover().await?;
        repository.recover_pending_revert().await?;
        repository.recover_pending_worktree_restore().await?;
        repository.recover_pending_pull().await?;
        if repository.remote().is_some() {
            let intent = repository
                .metadata_path
                .join(crate::remote::CLONE_INTENT_FILE);
            match fs::remove_file(&intent) {
                Ok(()) => sync_directory(&repository.metadata_path)?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error).at("remove clone intent", &intent),
            }
        }
        Ok(repository)
    }

    pub async fn verify_complete(&self) -> Result<crate::portable::VerificationReport> {
        let report = self.portable_view()?.verify().await?;
        self.verify_named_versions().await?;
        self.verify_withdrawn()?;
        self.status().await?;
        Ok(report)
    }

    /// Named versions are labels in each FILE's ref ledger. Canonical
    /// verification checks their bytes; this also checks what they label.
    pub(crate) async fn verify_named_versions(&self) -> Result<()> {
        let mut findings = crate::integrity::Findings::default();
        self.version_findings(&mut findings).await?;
        if findings.is_empty() {
            Ok(())
        } else {
            Err(LocalError::Integrity(findings.summary()))
        }
    }

    /// Copy `part` of this repository into `destination`, as `synck
    /// repository export` does; see `PortableRepository::copy_to`.
    pub async fn copy_to(
        &self,
        destination: &Path,
        mode: Option<StorageMode>,
        part: crate::portable::CopyPart,
    ) -> Result<()> {
        self.recover_current().await?;
        let portable = self.portable_view()?;
        portable
            .copy_to(destination, mode.unwrap_or(portable.storage_mode()), part)
            .await
    }

    /// The repository's history and objects. A clone's view is its origin's
    /// store without any working tree.
    pub(crate) fn portable_view(&self) -> Result<crate::portable::PortableRepository> {
        crate::portable::PortableRepository::from_locked_checkout(
            self.store_path
                .parent()
                .expect("store path is inside a root"),
            if self.config.hold {
                self.origin_storage()
            } else {
                self.storage.clone()
            },
            Arc::clone(self.origin_lock.as_ref().unwrap_or(&self._lock)),
            &self.config,
            &self.agent_lock_tokens,
            self.on_demand,
        )
    }

    pub(crate) fn from_portable(
        root_path: &Path,
        storage: SqliteStorage,
        lock: Arc<RepositoryLock>,
        config: Config,
    ) -> Result<Self> {
        let local = crate::local_database::LocalDatabase::beside(&storage);
        initialize_checkout_schema(&local)?;
        let storage_mode = config.storage_mode.unwrap_or_default();
        let root_path = root_path
            .canonicalize()
            .at("resolve checkout root", root_path)?;
        let metadata_path = root_path.join(".synck");
        let root = Dir::open_ambient_dir(&root_path, ambient_authority())
            .at("open checkout root", &root_path)?;
        let repo = Repo::new(
            Storage::new(Arc::new(storage.clone())),
            CoreConfig::default(),
        );
        let object_store = ChunkStore::new(metadata_path.join(OBJECT_STORE_FILE), &config.repo_id);
        let repository = Self {
            agent_lock_tokens: Vec::new(),
            root_path,
            store_path: metadata_path.clone(),
            metadata_path,
            root,
            config,
            on_demand: false,
            _lock: lock,
            origin_lock: None,
            storage,
            local,
            baseline: std::sync::atomic::AtomicI64::new(0),
            at_head: std::sync::atomic::AtomicBool::new(false),
            repo,
            storage_mode,
            _keep_open: Vec::new(),
            object_store,
        };
        repository.load_baseline()?;
        Ok(repository)
    }

    pub(crate) fn publish_checkout_config(&self) -> Result<()> {
        let mut checkout = self.config.checkout.clone().expect("checkout adapter");
        checkout.baseline = Some(self.baseline());
        crate::checkout::write_checkout(&self.metadata_path, &checkout)
    }

    /// The repository sequence this working tree's files are based on.
    pub(crate) fn baseline(&self) -> i64 {
        self.baseline.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn at_head(&self) -> bool {
        self.at_head.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Read the recorded baseline from disk; an adapter's config may be older.
    /// A working tree recorded before baselines existed had no other writer,
    /// so it is at HEAD. A tree behind only by commits that change no file or
    /// folder, such as imported email, is too.
    fn load_baseline(&self) -> Result<()> {
        let head = self.head_repo_seq()?;
        let on_disk = crate::checkout::read_checkout(&self.metadata_path)?;
        let mut recorded = on_disk.as_ref().and_then(|checkout| checkout.baseline);
        let committing = on_disk
            .as_ref()
            .and_then(|checkout| checkout.committing.as_deref());
        // This tree's own commit, made at HEAD; later commits are another
        // tree's.
        if let Some(operation_id) = committing
            && let Some(repo_seq) = self.operation_repo_seq(operation_id)?
            && recorded.is_some_and(|baseline| baseline < repo_seq)
        {
            recorded = Some(repo_seq);
        }
        let baseline = match recorded {
            Some(baseline) if baseline > head => {
                return Err(LocalError::Integrity(format!(
                    "working tree is based on repository sequence {baseline}, past HEAD {head}"
                )));
            }
            Some(baseline)
                if baseline < head
                    && (self.files_changed_after(baseline)?
                        || (self.remote().is_some() && self.has_reordered_checkout_base()?)) =>
            {
                baseline
            }
            _ => head,
        };
        self.baseline
            .store(baseline, std::sync::atomic::Ordering::SeqCst);
        self.at_head
            .store(baseline == head, std::sync::atomic::Ordering::SeqCst);
        // A checkout being enabled is published later, with this baseline.
        let on_disk_baseline = on_disk.as_ref().and_then(|checkout| checkout.baseline);
        if on_disk.is_some() && (on_disk_baseline != Some(baseline) || committing.is_some()) {
            self.record_baseline(baseline)?;
        }
        if baseline == head && self.remote().is_some() {
            self.clear_reordered_checkout_base()?;
        }
        Ok(())
    }

    /// The sequence of the commit `operation_id` made, if any.
    fn operation_repo_seq(&self, operation_id: &str) -> Result<Option<i64>> {
        let connection = self.storage.open_readonly().map_err(|error| {
            LocalError::Integrity(format!("cannot read repository history: {error}"))
        })?;
        Ok(connection
            .query_row(
                "SELECT repo_seq FROM vcs_commits WHERE repo_id = ?1 AND operation_id = ?2",
                params![self.config.repo_id.as_str(), operation_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()?
            .flatten())
    }

    /// Call before appending a commit the working files already hold. At
    /// HEAD, the commit will become the baseline; recording its operation
    /// first lets the next open find it if this process dies in between.
    pub(crate) fn record_own_commit(&self, operation_id: &str) -> Result<()> {
        if !self.at_head() {
            return Ok(());
        }
        let Some(mut checkout) = crate::checkout::read_checkout(&self.metadata_path)? else {
            return Ok(());
        };
        checkout.committing = Some(operation_id.to_string());
        crate::checkout::write_checkout(&self.metadata_path, &checkout)
    }

    pub(crate) fn head_repo_seq(&self) -> Result<i64> {
        head_repo_seq(&self.storage, &self.config.repo_id)
    }

    /// The history every working tree of the repository shares: the origin's.
    /// Only a held clone reads another.
    pub(crate) fn origin_storage(&self) -> SqliteStorage {
        SqliteStorage::new(self.store_path.join("repository.sqlite3"))
    }

    /// Commits may stay here unsent: a held clone, or any HTTPS clone.
    pub(crate) fn held(&self) -> bool {
        self.config.hold || self.config.remote.is_some()
    }

    /// The sync server URL of an HTTPS clone.
    pub(crate) fn remote(&self) -> Option<&str> {
        self.config.remote.as_deref()
    }

    /// An HTTPS clone without `--hold` sends each commit when it is made.
    pub fn sends_at_once(&self) -> bool {
        self.config.remote.is_some() && !self.config.hold
    }

    /// Commits are being added that the working files do not have yet.
    pub(crate) fn leave_head(&self) {
        self.at_head
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    fn files_changed_after(&self, repo_seq: i64) -> Result<bool> {
        let connection = self.storage.open_readonly().map_err(|error| {
            LocalError::Integrity(format!("cannot read repository history: {error}"))
        })?;
        Ok(connection.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM vcs_commits c JOIN vcs_events e
                   ON e.repo_id = c.repo_id AND e.commit_pk = c.commit_pk
                 WHERE c.repo_id = ?1 AND c.repo_seq > ?2
                   AND (e.event_type GLOB 'FILE::*' OR e.event_type GLOB 'FOLDER::*'))",
            params![self.config.repo_id.as_str(), repo_seq],
            |row| row.get(0),
        )?)
    }

    /// Base the working tree on `repo_seq`: HEAD after a commit made at HEAD,
    /// a pull, or a restore of the whole tree.
    pub(crate) fn advance_baseline(&self, repo_seq: i64) -> Result<()> {
        self.update_baseline(repo_seq, false)
    }

    /// An unwind can recover before the in-memory baseline has been loaded.
    pub(crate) fn reset_baseline(&self, repo_seq: i64) -> Result<()> {
        self.update_baseline(repo_seq, true)
    }

    fn update_baseline(&self, repo_seq: i64, reset: bool) -> Result<()> {
        let at_head = repo_seq == self.head_repo_seq()?;
        self.at_head
            .store(at_head, std::sync::atomic::Ordering::SeqCst);
        if reset || self.baseline() != repo_seq {
            self.record_baseline(repo_seq)?;
            self.baseline
                .store(repo_seq, std::sync::atomic::Ordering::SeqCst);
        }
        if at_head && self.remote().is_some() {
            self.clear_reordered_checkout_base()?;
        }
        Ok(())
    }

    /// Change only the baseline on disk: a checkout transition may be holding
    /// an unpublished selection in memory.
    fn record_baseline(&self, repo_seq: i64) -> Result<()> {
        let mut checkout = crate::checkout::read_checkout(&self.metadata_path)?
            .ok_or_else(|| LocalError::Integrity("checkout state is missing".into()))?;
        checkout.baseline = Some(repo_seq);
        checkout.committing = None;
        crate::checkout::write_checkout(&self.metadata_path, &checkout)
    }

    pub(crate) fn store_path(&self) -> &Path {
        &self.store_path
    }

    pub(crate) fn local_db(&self) -> &crate::local_database::LocalDatabase {
        &self.local
    }

    pub(crate) fn root_path(&self) -> &Path {
        &self.root_path
    }

    pub(crate) fn metadata_path(&self) -> &Path {
        &self.metadata_path
    }

    pub fn repository_root(&self) -> &Path {
        &self.root_path
    }

    pub fn repository_id(&self) -> &RepoId {
        &self.config.repo_id
    }

    pub(crate) fn root(&self) -> &Dir {
        &self.root
    }

    pub(crate) fn config(&self) -> &Config {
        &self.config
    }

    pub(crate) fn config_mut(&mut self) -> &mut Config {
        &mut self.config
    }

    pub(crate) fn core(&self) -> &Repo {
        &self.repo
    }

    pub(crate) fn storage(&self) -> &SqliteStorage {
        &self.storage
    }

    pub(crate) fn storage_mode(&self) -> StorageMode {
        self.storage_mode
    }

    pub fn hidden_files_mode(&self) -> HiddenFilesMode {
        self.config
            .checkout
            .as_ref()
            .expect("checkout adapter")
            .hidden_files
    }

    pub fn set_hidden_files_mode(&mut self, mode: HiddenFilesMode) -> Result<()> {
        let previous = self.hidden_files_mode();
        if mode == previous {
            return Ok(());
        }
        // Invalidate before publishing the preference: an interrupted update
        // can cause an extra scan, but cannot reuse a scan under a new policy.
        self.local
            .open_writable()?
            .execute("DELETE FROM local_worktree_scan_state", [])?;
        self.config
            .checkout
            .as_mut()
            .expect("checkout adapter")
            .hidden_files = mode;
        if let Err(error) = self.publish_checkout_config() {
            self.config
                .checkout
                .as_mut()
                .expect("checkout adapter")
                .hidden_files = previous;
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn object_store(&self) -> &ChunkStore {
        &self.object_store
    }

    /// A new value of the object store, with connections of its own, for a
    /// thread that writes beside others or a reader that owns its store.
    pub(crate) fn new_object_store(&self) -> ChunkStore {
        ChunkStore::new(
            self.store_path.join(OBJECT_STORE_FILE),
            self.config.repo_id(),
        )
    }

    pub fn set_author(&mut self, author: &str) -> Result<()> {
        if author.is_empty() {
            return Err(LocalError::Invalid("author must not be empty".to_string()));
        }
        if author == self.config.author {
            return Ok(());
        }

        let temporary = self
            .metadata_path
            .join("tmp")
            .join(format!("config-{}", Uuid::new_v4()));
        let destination = self.metadata_path.join("config.json");
        let next = Config {
            format_version: self.config.format_version,
            repo_id: self.config.repo_id.clone(),
            author: author.to_string(),
            ..self.config.clone()
        };
        let result = (|| -> Result<()> {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temporary)
                .at("create repository config", &temporary)?;
            serde_json::to_writer_pretty(&mut file, &next)?;
            file.write_all(b"\n")
                .at("write repository config", &temporary)?;
            file.sync_all().at("sync repository config", &temporary)?;
            replace_file(&temporary, &destination).at("replace repository config", &destination)?;
            sync_directory(&self.metadata_path.join("tmp"))?;
            sync_directory(&self.metadata_path)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result?;
        self.config = next;
        Ok(())
    }

    pub(crate) async fn recover_current(&self) -> Result<()> {
        self.catch_up_projection().await?;
        if self.at_head() {
            self.advance_baseline(self.head_repo_seq()?)?;
        }
        Ok(())
    }

    pub(crate) async fn recover(&self) -> Result<()> {
        self.recover_current().await?;
        self.catch_up_state_index().await
    }

    fn load_current_file_folder_items(
        &self,
        connection: &Connection,
        item_ids: &BTreeSet<ItemId>,
    ) -> Result<BTreeMap<ItemId, CurrentItem>> {
        if item_ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        #[cfg(test)]
        CURRENT_ITEM_LOADS.lock().unwrap().push((
            self.config.repo_id.to_string(),
            item_ids.iter().map(ToString::to_string).collect(),
        ));
        let mut current = BTreeMap::new();
        for chunk in item_ids
            .iter()
            .collect::<Vec<_>>()
            .chunks(SQLITE_ITEM_ID_CHUNK_SIZE)
        {
            let placeholders = (2..chunk.len() + 2)
                .map(|index| format!("?{index}"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT i.item_id, i.item_type, i.parent_folder_id, i.name, i.name_key,
                    i.head_seq, i.lifecycle_state, lower(hex(c.commit_id)),
                    f.blob_id, f.size_bytes
             FROM vcs_items i
             JOIN vcs_events e
               ON e.repo_id = i.repo_id AND e.item_id = i.item_id
              AND e.item_seq = i.head_seq
             JOIN vcs_commits c
               ON c.repo_id = e.repo_id AND c.commit_pk = e.commit_pk
             LEFT JOIN local_file_heads f
               ON f.item_id = i.item_id
             WHERE i.repo_id = ?1 AND i.item_type IN ('FILE', 'FOLDER')
               AND i.item_id IN ({placeholders})
             ORDER BY i.item_id"
            );
            let parameters = std::iter::once(Value::Text(self.config.repo_id.to_string()))
                .chain(chunk.iter().map(|item_id| Value::Text(item_id.to_string())));
            let mut statement = connection.prepare(&sql)?;
            let rows = statement.query_map(params_from_iter(parameters), current_item_columns)?;
            for row in rows {
                let item = parse_current_item(row?)?;
                current.insert(item.item_id.clone(), item);
            }
        }
        if current.len() != item_ids.len() {
            let missing = item_ids
                .iter()
                .find(|item_id| !current.contains_key(*item_id))
                .expect("different set sizes have a missing requested item");
            return Err(LocalError::Integrity(format!(
                "missing current FILE/FOLDER item {missing}"
            )));
        }
        Ok(current)
    }

    pub(crate) fn current_file_folder_context(
        &self,
        intents: &mut [Intent],
    ) -> Result<BTreeMap<ItemId, CurrentItem>> {
        let connection = self.local.open_readonly().map_err(|error| {
            LocalError::Invalid(format!("cannot read current FILE/FOLDER context: {error}"))
        })?;
        let created = intents
            .iter()
            .filter_map(|intent| match intent {
                Intent::CreateFolder { item_id, .. } | Intent::CreateFile { item_id, .. } => {
                    Some(item_id.clone())
                }
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        let mut required = BTreeSet::new();
        let mut lifecycle_roots = Vec::new();
        for intent in intents.iter() {
            match intent {
                Intent::CreateFolder { location, .. } | Intent::CreateFile { location, .. } => {
                    if let Some(parent_id) = &location.parent_item_id
                        && !created.contains(parent_id)
                    {
                        required.insert(parent_id.clone());
                    }
                }
                Intent::UpdateFolder {
                    item_id, location, ..
                } => {
                    required.insert(item_id.clone());
                    if let Some(parent_id) = &location.parent_item_id
                        && !created.contains(parent_id)
                    {
                        required.insert(parent_id.clone());
                    }
                }
                Intent::UpdateFile {
                    item_id, location, ..
                } => {
                    required.insert(item_id.clone());
                    if let Some(parent_id) = location
                        .as_ref()
                        .and_then(|location| location.parent_item_id.as_ref())
                        && !created.contains(parent_id)
                    {
                        required.insert(parent_id.clone());
                    }
                }
                Intent::Trash { root, descendants }
                | Intent::Restore {
                    root, descendants, ..
                } => {
                    required.insert(root.item_id.clone());
                    required.extend(descendants.iter().map(|item| item.item_id.clone()));
                    lifecycle_roots.push(root.item_id.clone());
                }
            }
        }

        let mut current = self.load_current_file_folder_items(&connection, &required)?;
        let mut closures = BTreeMap::new();
        for root_id in lifecycle_roots {
            let root = current.get(&root_id).ok_or_else(|| {
                LocalError::Integrity(format!("missing lifecycle root {root_id}"))
            })?;
            let descendants = if root.item_type == "FOLDER" {
                self.descendant_ids(&connection, &root_id)?
            } else {
                Vec::new()
            };
            required.extend(descendants.iter().cloned());
            closures.insert(root_id, descendants);
        }
        let missing = required
            .iter()
            .filter(|item_id| !current.contains_key(*item_id))
            .cloned()
            .collect::<BTreeSet<_>>();
        for id in &missing {
            let kind: String = connection.query_row(
                "SELECT item_type FROM vcs_items WHERE repo_id=?1 AND item_id=?2",
                params![self.config.repo_id.as_str(), id.as_str()],
                |row| row.get(0),
            )?;
            if kind != "FILE" && kind != "FOLDER" {
                return Err(LocalError::Invalid(
                    "operation would affect non-filesystem items".into(),
                ));
            }
        }

        current.extend(self.load_current_file_folder_items(&connection, &missing)?);

        let relocated = synck_file_folder::relocated_items(intents);
        for intent in intents.iter_mut() {
            let Intent::Trash {
                root, descendants, ..
            } = intent
            else {
                continue;
            };
            let mut expected = closures[&root.item_id]
                .iter()
                .filter_map(|item_id| {
                    let item = &current[item_id];
                    (item.lifecycle_state == ProfileLifecycleState::Live
                        && !synck_file_folder::leaves_subtree(
                            &current,
                            &root.item_id,
                            item,
                            &relocated,
                        ))
                    .then(|| synck_file_folder::ItemBase {
                        item_id: item_id.clone(),
                        base_seq: item.head_seq,
                    })
                })
                .collect::<Vec<_>>();
            expected.sort_by(|left, right| left.item_id.cmp(&right.item_id));
            if !descendants.is_empty() && descendants != &expected {
                return Err(LocalError::Invalid(
                    "LIFECYCLE_MISMATCH: trash descendants do not match current closure"
                        .to_string(),
                ));
            }
            *descendants = expected;
        }

        let visible = self.checkout_visible_item_ids(&connection)?;
        for intent in intents.iter() {
            let target = match intent {
                Intent::UpdateFile { item_id, .. } | Intent::UpdateFolder { item_id, .. } => {
                    Some(item_id)
                }
                Intent::Trash { root, descendants } => {
                    if descendants
                        .iter()
                        .any(|item| !visible.contains(&item.item_id))
                    {
                        return Err(LocalError::Invalid(
                            "folder deletion would affect omitted or non-filesystem items".into(),
                        ));
                    }
                    Some(&root.item_id)
                }
                _ => None,
            };
            if let Some(id) = target {
                let federated: bool = connection.query_row(
                    "SELECT federation_stream_id IS NOT NULL FROM vcs_items WHERE repo_id=?1 AND item_id=?2",
                    params![self.config.repo_id.as_str(), id.as_str()],
                    |row| row.get(0),
                )?;
                if federated {
                    return Err(LocalError::Invalid(
                        "externally sequenced items cannot be edited in a local checkout".into(),
                    ));
                }
            }
        }

        let mut ancestor_frontier = BTreeSet::new();
        let mut namespace_keys = BTreeSet::new();
        for intent in intents.iter() {
            match intent {
                Intent::CreateFolder { location, .. }
                | Intent::CreateFile { location, .. }
                | Intent::UpdateFolder { location, .. } => {
                    record_final_location(
                        location,
                        &created,
                        &mut ancestor_frontier,
                        &mut namespace_keys,
                    )?;
                }
                Intent::UpdateFile {
                    location: Some(location),
                    ..
                } => {
                    record_final_location(
                        location,
                        &created,
                        &mut ancestor_frontier,
                        &mut namespace_keys,
                    )?;
                }
                Intent::Restore {
                    root,
                    trash_commit_id,
                    location,
                    ..
                } => {
                    let root_item = &current[&root.item_id];
                    let root_location = location.clone().unwrap_or_else(|| Location {
                        parent_item_id: root_item.parent_item_id.clone(),
                        name: root_item.name.clone(),
                    });
                    record_final_location(
                        &root_location,
                        &created,
                        &mut ancestor_frontier,
                        &mut namespace_keys,
                    )?;
                    for item_id in &closures[&root.item_id] {
                        let item = &current[item_id];
                        if item.lifecycle_state == ProfileLifecycleState::Trash
                            && item.trash_commit_id.as_ref() == Some(trash_commit_id)
                        {
                            namespace_keys
                                .insert((item.parent_item_id.clone(), item.name_key.clone()));
                        }
                    }
                }
                Intent::UpdateFile { location: None, .. } | Intent::Trash { .. } => {}
            }
        }

        let mut visited_ancestors = BTreeSet::new();
        while !ancestor_frontier.is_empty() {
            ancestor_frontier.retain(|item_id| {
                !created.contains(item_id) && visited_ancestors.insert(item_id.clone())
            });
            let missing = ancestor_frontier
                .iter()
                .filter(|item_id| !current.contains_key(*item_id))
                .cloned()
                .collect::<BTreeSet<_>>();
            current.extend(self.load_current_file_folder_items(&connection, &missing)?);
            let mut next = BTreeSet::new();
            for item_id in &ancestor_frontier {
                if let Some(parent_id) = current[item_id].parent_item_id.as_ref() {
                    next.insert(parent_id.clone());
                }
            }
            ancestor_frontier = next;
        }

        let occupants = self.namespace_occupant_ids(&connection, &namespace_keys)?;
        let current_ids = current.keys().cloned().collect::<BTreeSet<_>>();
        let missing = occupants
            .difference(&current_ids)
            .cloned()
            .collect::<BTreeSet<_>>();
        current.extend(self.load_current_file_folder_items(&connection, &missing)?);
        Ok(current)
    }

    fn descendant_ids(
        &self,
        connection: &Connection,
        root_item_id: &ItemId,
    ) -> Result<Vec<ItemId>> {
        let mut statement = connection.prepare(
            "WITH RECURSIVE descendants(item_id) AS (
                 SELECT item_id FROM vcs_items
                 WHERE repo_id = ?1 AND parent_folder_id = ?2
                   AND lifecycle_state <> 'TOMBSTONED'
                 UNION
                 SELECT child.item_id FROM vcs_items child
                 JOIN descendants parent
                   ON child.repo_id = ?1 AND child.parent_folder_id = parent.item_id
                 WHERE child.lifecycle_state <> 'TOMBSTONED'
             )
             SELECT item_id FROM descendants",
        )?;
        let rows = statement.query_map(
            params![self.config.repo_id.as_str(), root_item_id.as_str()],
            |row| row.get::<_, String>(0),
        )?;
        rows.map(|row| {
            let value = row?;
            ItemId::parse(&value).map_err(|error| {
                LocalError::Integrity(format!("invalid stored item ID {value:?}: {error}"))
            })
        })
        .collect()
    }

    fn namespace_occupant_ids(
        &self,
        connection: &Connection,
        keys: &BTreeSet<(Option<ItemId>, String)>,
    ) -> Result<BTreeSet<ItemId>> {
        let mut occupants = BTreeSet::new();
        for chunk in keys.iter().collect::<Vec<_>>().chunks(400) {
            if chunk.is_empty() {
                continue;
            }
            let predicates = (0..chunk.len())
                .map(|index| {
                    let parent = index * 2 + 2;
                    let name = parent + 1;
                    format!("(parent_folder_id IS ?{parent} AND name_key = ?{name})")
                })
                .collect::<Vec<_>>()
                .join(" OR ");
            let sql = format!(
                "SELECT item_id FROM vcs_items
                 WHERE repo_id = ?1 AND lifecycle_state = 'LIVE'
                   AND item_type IN ('FILE', 'FOLDER') AND ({predicates})"
            );
            let mut parameters = vec![Value::Text(self.config.repo_id.to_string())];
            for (parent_id, name_key) in chunk {
                parameters.push(match parent_id {
                    Some(item_id) => Value::Text(item_id.to_string()),
                    None => Value::Null,
                });
                parameters.push(Value::Text(name_key.clone()));
            }
            let mut statement = connection.prepare(&sql)?;
            let rows =
                statement.query_map(params_from_iter(parameters), |row| row.get::<_, String>(0))?;
            for row in rows {
                let value = row?;
                occupants.insert(ItemId::parse(&value).map_err(|error| {
                    LocalError::Integrity(format!("invalid stored item ID {value:?}: {error}"))
                })?);
            }
        }
        Ok(occupants)
    }

    pub(crate) async fn catch_up_state_index(&self) -> Result<()> {
        let mut store = self
            .storage
            .state_index_store(self.config.repo_id.clone())
            .map_err(|error| LocalError::Integrity(error.to_string()))?;
        self.catch_up_state_index_in(&mut store).await
    }

    pub(crate) async fn catch_up_state_index_in<S: StateProjectorStore>(
        &self,
        store: &mut S,
    ) -> Result<()> {
        #[cfg(test)]
        STATE_INDEX_CATCH_UPS
            .lock()
            .unwrap()
            .push(self.config.repo_id.to_string());
        synck_vcs::state::catch_up_state_index(&self.repo, &self.config.repo_id, store, None)
            .await
            .map_err(|error| LocalError::Integrity(error.to_string()))?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn state_index_catch_ups(&self) -> usize {
        STATE_INDEX_CATCH_UPS
            .lock()
            .unwrap()
            .iter()
            .filter(|repo_id| *repo_id == self.config.repo_id.as_str())
            .count()
    }

    pub async fn rebuild_state_index(&self) -> Result<()> {
        let mut store = self
            .storage
            .state_index_store(self.config.repo_id.clone())
            .map_err(|error| LocalError::Integrity(error.to_string()))?;
        store
            .remove_head()
            .await
            .map_err(|error| LocalError::Integrity(error.to_string()))?;
        synck_vcs::state::catch_up_state_index(&self.repo, &self.config.repo_id, &mut store, None)
            .await
            .map_err(|error| LocalError::Integrity(error.to_string()))?;
        Ok(())
    }

    async fn catch_up_projection(&self) -> Result<()> {
        let mut connection = self.local.open_writable().map_err(|error| {
            LocalError::Invalid(format!("cannot open repository database: {error}"))
        })?;
        let transaction = connection.transaction()?;
        let applied: Option<i64> = transaction
            .query_row(
                "SELECT applied_repo_seq FROM local_projection_state",
                [],
                |row| row.get(0),
            )
            .optional()?;
        let mut last_repo_seq = applied.unwrap_or(0);
        if applied.is_none() {
            transaction.execute("DELETE FROM local_file_heads", [])?;
        }
        let mut next_repo_seq = last_repo_seq.saturating_add(1);
        loop {
            let commits = self
                .repo
                .list_commits_by_repo_seq(
                    self.config.repo_id.clone(),
                    next_repo_seq,
                    None,
                    PAGE_SIZE,
                )
                .await?;
            if commits.is_empty() {
                break;
            }
            for commit in &commits {
                let repo_seq = commit.repo_seq.ok_or_else(|| {
                    LocalError::Integrity("repository commit is not sequenced".to_string())
                })?;
                let event_limit = usize::try_from(commit.event_count)
                    .ok()
                    .and_then(|count| count.checked_add(1))
                    .ok_or_else(|| {
                        LocalError::Integrity("commit event count is invalid".to_string())
                    })?;
                self.storage.visit_commit_events(
                    &self.config.repo_id,
                    &commit.commit_id,
                    0,
                    event_limit,
                    false,
                    |row| {
                        if let CommitEventRow::Item(event) = &row
                            && synck_file_folder::is_file_content_event(&event.event_type)
                        {
                            let proposal = event.proposal()?;
                            let (blob_id, size) = crate::event_profile::parse_content(&proposal)
                                .map_err(LocalError::Integrity)?;
                            transaction.prepare_cached(
                                "INSERT INTO local_file_heads(item_id,item_seq,blob_id,size_bytes)
                                 VALUES(?1,?2,?3,?4) ON CONFLICT(item_id) DO UPDATE SET
                                 item_seq=excluded.item_seq, blob_id=excluded.blob_id, size_bytes=excluded.size_bytes"
                            )?.execute(params![event.item_id.as_str(), event.item_seq, blob_id.as_str(), size])?;
                        }
                        Ok::<_, LocalError>(true)
                    },
                )?;
                last_repo_seq = repo_seq;
                next_repo_seq = repo_seq.checked_add(1).ok_or_else(|| {
                    LocalError::Integrity("repository sequence overflow".to_string())
                })?;
            }
            if commits.len() < PAGE_SIZE {
                break;
            }
        }
        transaction.execute(
            "INSERT INTO local_projection_state(singleton, applied_repo_seq) VALUES (1, ?1)
             ON CONFLICT(singleton) DO UPDATE SET applied_repo_seq = excluded.applied_repo_seq",
            params![last_repo_seq],
        )?;
        transaction.commit()?;
        Ok(())
    }
}

type CurrentItemColumns = (
    String,
    String,
    Option<String>,
    String,
    String,
    i64,
    String,
    String,
    Option<String>,
    Option<i64>,
);

fn current_item_columns(row: &rusqlite::Row<'_>) -> rusqlite::Result<CurrentItemColumns> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
    ))
}

fn parse_current_item(columns: CurrentItemColumns) -> Result<CurrentItem> {
    let (
        item_id,
        item_type,
        parent_item_id,
        name,
        name_key,
        head_seq,
        lifecycle,
        head_commit_digest,
        blob_id,
        size,
    ) = columns;
    let item_id = ItemId::parse(&item_id).map_err(|error| {
        LocalError::Integrity(format!("invalid stored item ID {item_id:?}: {error}"))
    })?;
    let parent_item_id = parent_item_id
        .map(|value| {
            ItemId::parse(&value).map_err(|error| {
                LocalError::Integrity(format!("invalid stored parent item ID {value:?}: {error}"))
            })
        })
        .transpose()?;
    let lifecycle_state = match lifecycle.as_str() {
        "LIVE" => ProfileLifecycleState::Live,
        "TRASH" => ProfileLifecycleState::Trash,
        "TOMBSTONED" => ProfileLifecycleState::Tombstoned,
        other => {
            return Err(LocalError::Integrity(format!(
                "invalid stored lifecycle state {other:?}"
            )));
        }
    };
    let trash_commit_id = (lifecycle_state == ProfileLifecycleState::Trash)
        .then(|| CommitId::parse(format!("sha256:{head_commit_digest}")))
        .transpose()
        .map_err(|error| LocalError::Integrity(format!("invalid trash commit ID: {error}")))?;
    let content = match item_type.as_str() {
        "FILE" => Some(BlobRef {
            blob_id: ObjectId::parse(blob_id.ok_or_else(|| {
                LocalError::Integrity(format!("FILE {item_id} has no projected blob"))
            })?)
            .map_err(|error| {
                LocalError::Integrity(format!("FILE {item_id} has invalid blob: {error}"))
            })?,
            size: u64::try_from(size.ok_or_else(|| {
                LocalError::Integrity(format!("FILE {item_id} has no projected size"))
            })?)
            .map_err(|_| LocalError::Integrity(format!("FILE {item_id} has negative size")))?,
        }),
        "FOLDER" => {
            if blob_id.is_some() || size.is_some() {
                return Err(LocalError::Integrity(format!(
                    "FOLDER {item_id} has projected content"
                )));
            }
            None
        }
        other => {
            return Err(LocalError::Integrity(format!(
                "requested item {item_id} has unsupported type {other}"
            )));
        }
    };
    Ok(CurrentItem {
        item_id,
        item_type,
        parent_item_id,
        name,
        name_key,
        head_seq,
        lifecycle_state,
        trash_commit_id,
        content,
    })
}

fn record_final_location(
    location: &Location,
    created: &BTreeSet<ItemId>,
    ancestor_frontier: &mut BTreeSet<ItemId>,
    namespace_keys: &mut BTreeSet<(Option<ItemId>, String)>,
) -> Result<()> {
    if let Some(parent_id) = &location.parent_item_id
        && !created.contains(parent_id)
    {
        ancestor_frontier.insert(parent_id.clone());
    }
    let name_key = compute_name_key(&location.name)
        .map_err(|error| LocalError::Invalid(format!("invalid item name: {error}")))?;
    namespace_keys.insert((location.parent_item_id.clone(), name_key));
    Ok(())
}

pub fn create_default_synckignore(root: &Path) -> Result<()> {
    let path = root.join(".synckignore");
    let mut file = match OpenOptions::new().create_new(true).write(true).open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            return crate::worktree::validate_synckignore(root);
        }
        Err(error) => return Err(error).at("create", &path),
    };
    let result = file
        .write_all(DEFAULT_SYNCKIGNORE.as_bytes())
        .at("write", &path)
        .and_then(|()| file.sync_all().at("sync", &path));
    drop(file);
    if result.is_err() {
        let _ = fs::remove_file(&path);
    }
    result?;
    sync_directory(root)?;
    crate::worktree::validate_synckignore(root)
}

pub(crate) fn discover_root(start: &Path) -> Result<PathBuf> {
    let start = start
        .canonicalize()
        .at("resolve current directory", start.to_path_buf())?;
    for directory in start.ancestors() {
        let candidate = directory.join(".synck");
        match fs::symlink_metadata(&candidate) {
            Ok(metadata) => {
                if !metadata.file_type().is_dir() || is_link_or_reparse(&metadata) {
                    return Err(LocalError::Invalid(format!(
                        "invalid repository metadata entry {}",
                        candidate.display()
                    )));
                }
                return Ok(directory.to_path_buf());
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(LocalError::Io {
                    action: "inspect",
                    path: candidate,
                    source,
                });
            }
        }
    }
    Err(LocalError::Invalid(
        "not inside a Synck repository".to_string(),
    ))
}

/// History and content objects: a repository's own `.synck`, or a clone's origin.
pub(crate) fn validate_store_layout(store: &Path) -> Result<()> {
    validate_entries(store, &["repository.sqlite3", "lock"], &["objects", "tmp"])?;
    validate_optional_object_store_path(&store.join(OBJECT_STORE_FILE))
}

fn validate_entries(directory: &Path, files: &[&str], directories: &[&str]) -> Result<()> {
    for name in files {
        let path = directory.join(name);
        let entry = fs::symlink_metadata(&path).at("inspect", &path)?;
        if !entry.file_type().is_file() || is_link_or_reparse(&entry) {
            return Err(LocalError::Invalid(format!(
                "repository entry is not a regular file: {}",
                path.display()
            )));
        }
    }
    for name in directories {
        let path = directory.join(name);
        let entry = fs::symlink_metadata(&path).at("inspect", &path)?;
        if !entry.file_type().is_dir() || is_link_or_reparse(&entry) {
            return Err(LocalError::Invalid(format!(
                "repository entry is not a directory: {}",
                path.display()
            )));
        }
    }
    Ok(())
}

/// Take the lock of the repository whose `.synck` is `metadata`, waiting for
/// it when `wait`, else failing with `LocalError::Busy`.
pub fn acquire_lock(metadata: &Path, wait: bool) -> Result<Arc<RepositoryLock>> {
    let lock_path = metadata.join("lock");
    let file = open_regular_file_nofollow_writable(&lock_path)?;
    let locked = if wait {
        file.lock().map_err(std::fs::TryLockError::Error)
    } else {
        file.try_lock()
    };
    match locked {
        Ok(()) => Ok(Arc::new(RepositoryLock { file })),
        Err(std::fs::TryLockError::WouldBlock) => Err(LocalError::Busy),
        Err(std::fs::TryLockError::Error(source)) => Err(LocalError::Io {
            action: "lock",
            path: lock_path,
            source,
        }),
    }
}

pub(crate) fn head_repo_seq(storage: &SqliteStorage, repo_id: &RepoId) -> Result<i64> {
    let connection = storage.open_readonly().map_err(|error| {
        LocalError::Integrity(format!("cannot read repository history: {error}"))
    })?;
    Ok(connection.query_row(
        "SELECT COALESCE(max(repo_seq), 0) FROM vcs_commits WHERE repo_id = ?1",
        [repo_id.as_str()],
        |row| row.get(0),
    )?)
}

/// A clone's origin must still be the repository it was cloned from.
fn open_origin_store(store: &Path, clone: &Config) -> Result<()> {
    let missing = |error: LocalError| {
        LocalError::Invalid(format!(
            "this clone's origin is not available at {}: {error}",
            store
                .parent()
                .expect("store path is inside a root")
                .display()
        ))
    };
    validate_store_layout(store).map_err(missing)?;
    let path = store.join("config.json");
    let bytes = fs::read(&path).at("read", &path).map_err(missing)?;
    let origin: serde_json::Value = serde_json::from_slice(&bytes)?;
    if origin.get("repo_id").and_then(serde_json::Value::as_str) != Some(clone.repo_id.as_str())
        || origin.get("origin").is_some()
    {
        return Err(LocalError::Invalid(format!(
            "{} is no longer this clone's origin repository",
            store
                .parent()
                .expect("store path is inside a root")
                .display()
        )));
    }
    Ok(())
}

/// The origin's own working tree finishes an interrupted operation against
/// the HEAD it recorded. A commit from a clone first would strand it.
pub fn reject_unfinished_origin_operation(store: &Path) -> Result<()> {
    for name in crate::commands::INTENT_NAMES {
        if store.join(name).symlink_metadata().is_ok() {
            return Err(LocalError::Invalid(format!(
                "the origin has an unfinished operation; run any synck command in {} first",
                store
                    .parent()
                    .expect("store path is inside a root")
                    .display()
            )));
        }
    }
    Ok(())
}

/// This working tree's own state: a clone has no history or objects here.
fn validate_metadata_layout(metadata: &Path) -> Result<()> {
    validate_entries(metadata, &["config.json", "lock"], &["tmp"])?;
    let monitor_lock = metadata.join(MONITOR_LOCK_FILE);
    match fs::symlink_metadata(&monitor_lock) {
        Ok(entry) if entry.file_type().is_file() && !is_link_or_reparse(&entry) => {}
        Ok(_) => {
            return Err(LocalError::Invalid(format!(
                "repository monitor lock is not a regular file: {}",
                monitor_lock.display()
            )));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(LocalError::Io {
                action: "inspect repository monitor lock",
                path: monitor_lock,
                source,
            });
        }
    }
    let monitor_socket = metadata.join("monitor.sock");
    match fs::symlink_metadata(&monitor_socket) {
        #[cfg(unix)]
        Ok(entry) => {
            use std::os::unix::fs::FileTypeExt;
            if !entry.file_type().is_socket() || is_link_or_reparse(&entry) {
                return Err(LocalError::Invalid(format!(
                    "repository monitor endpoint is not a socket: {}",
                    monitor_socket.display()
                )));
            }
        }
        #[cfg(not(unix))]
        Ok(_) => {
            return Err(LocalError::Invalid(format!(
                "unexpected repository monitor endpoint: {}",
                monitor_socket.display()
            )));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(LocalError::Io {
                action: "inspect repository monitor endpoint",
                path: monitor_socket,
                source,
            });
        }
    }
    Ok(())
}

fn ensure_monitor_lock(metadata: &Path) -> Result<()> {
    let path = metadata.join(MONITOR_LOCK_FILE);
    match OpenOptions::new().create_new(true).write(true).open(&path) {
        Ok(file) => {
            file.sync_all().at("sync", &path)?;
            sync_directory(metadata)
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let entry = fs::symlink_metadata(&path).at("inspect", &path)?;
            if !entry.file_type().is_file() || is_link_or_reparse(&entry) {
                return Err(LocalError::Invalid(format!(
                    "repository monitor lock is not a regular file: {}",
                    path.display()
                )));
            }
            Ok(())
        }
        Err(source) => Err(LocalError::Io {
            action: "create repository monitor lock",
            path,
            source,
        }),
    }
}

fn validate_optional_object_store_path(path: &Path) -> Result<()> {
    let present = match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if !metadata.file_type().is_file() || is_link_or_reparse(&metadata) {
                return Err(LocalError::Invalid(format!(
                    "repository object database is not a regular file: {}",
                    path.display()
                )));
            }
            true
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(source) => {
            return Err(LocalError::Io {
                action: "inspect object database",
                path: path.to_path_buf(),
                source,
            });
        }
    };
    for suffix in ["-wal", "-shm"] {
        let mut sidecar_name = path.as_os_str().to_os_string();
        sidecar_name.push(suffix);
        let sidecar = PathBuf::from(sidecar_name);
        match fs::symlink_metadata(&sidecar) {
            Ok(metadata)
                if present && metadata.file_type().is_file() && !is_link_or_reparse(&metadata) => {}
            Ok(_) => {
                return Err(LocalError::Invalid(format!(
                    "repository object database sidecar is invalid: {}",
                    sidecar.display()
                )));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(LocalError::Io {
                    action: "inspect object database sidecar",
                    path: sidecar,
                    source,
                });
            }
        }
    }
    Ok(())
}

fn validate_local_schema(connection: &Connection) -> Result<()> {
    let expected = Connection::open_in_memory()?;
    expected.execute_batch(LOCAL_SCHEMA)?;
    if local_schema_objects(connection)? != local_schema_objects(&expected)? {
        return Err(LocalError::Integrity(format!(
            "local SQLite schema definition does not match version {LOCAL_SCHEMA_VERSION}"
        )));
    }
    let unknown_objects: i64 = connection.query_row(
        "SELECT count(*) FROM sqlite_schema
         WHERE sql IS NOT NULL
           AND name NOT GLOB 'sqlite_*'
           AND NOT (
               name GLOB 'local_*' OR tbl_name GLOB 'local_*'
           )",
        [],
        |row| row.get(0),
    )?;
    if unknown_objects != 0 {
        return Err(LocalError::Integrity(
            "local SQLite schema contains unknown objects".to_string(),
        ));
    }
    Ok(())
}

fn local_schema_objects(connection: &Connection) -> Result<synck_vcs_sqlite::schema::SchemaShape> {
    Ok(synck_vcs_sqlite::schema::inspect(connection, "local_")?)
}

pub(crate) fn cleanup_tmp(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).at("inspect", path)?;
    if !metadata.file_type().is_dir() || is_link_or_reparse(&metadata) {
        return Err(LocalError::Invalid(format!(
            "repository temporary entry is not a directory: {}",
            path.display()
        )));
    }
    let directory = Dir::open_ambient_dir(path, ambient_authority()).at("open", path)?;
    clear_directory(&directory, path)
}

pub(crate) fn remove_tree_nofollow(path: &Path) -> Result<()> {
    let parent_path = path
        .parent()
        .ok_or_else(|| LocalError::Invalid(format!("cannot remove {}", path.display())))?;
    let name = path
        .file_name()
        .ok_or_else(|| LocalError::Invalid(format!("cannot remove {}", path.display())))?;
    let parent = Dir::open_ambient_dir(parent_path, ambient_authority())
        .at("open directory", parent_path)?;
    remove_entry(&parent, name, path)
}

fn clear_directory(directory: &Dir, display: &Path) -> Result<()> {
    let entries = directory
        .entries()
        .at("read directory", display)?
        .collect::<std::io::Result<Vec<_>>>()
        .at("read directory", display)?;
    for entry in entries {
        let name = entry.file_name();
        remove_entry(directory, &name, &display.join(&name))?;
    }
    Ok(())
}

fn remove_entry(parent: &Dir, name: &std::ffi::OsStr, display: &Path) -> Result<()> {
    let metadata = parent.symlink_metadata(name).at("inspect", display)?;
    if metadata.file_type().is_dir() && !is_cap_link_or_reparse(&metadata) {
        let child = parent
            .open_dir_nofollow(name)
            .at("open directory", display)?;
        clear_directory(&child, display)?;
        child.remove_open_dir().at("remove directory", display)?;
    } else if metadata.file_type().is_dir() {
        parent.remove_dir(name).at("remove", display)?;
    } else {
        parent.remove_file_or_symlink(name).at("remove", display)?;
    }
    Ok(())
}

/// `fsync` leaves a rename in the drive's cache on Apple systems. Some filesystems have
/// no full flush, and there `fsync` is all there is.
#[cfg(unix)]
fn flush_directory(directory: impl rustix::fd::AsFd) -> io::Result<()> {
    #[cfg(target_vendor = "apple")]
    match rustix::fs::fcntl_fullfsync(&directory) {
        Ok(()) => return Ok(()),
        Err(
            rustix::io::Errno::NOTSUP
            | rustix::io::Errno::OPNOTSUPP
            | rustix::io::Errno::INVAL
            | rustix::io::Errno::NOTTY,
        ) => {}
        Err(error) => return Err(error.into()),
    }
    rustix::fs::fsync(directory).map_err(io::Error::from)
}

/// Make a directory's entries durable.
pub fn sync_directory(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use rustix::fs::{CWD, Mode, OFlags, openat};

        let directory = openat(
            CWD,
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map_err(std::io::Error::from)
        .at("open directory", path)?;
        flush_directory(directory).at("sync directory", path)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        };

        let directory = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
            .at("open directory", path)?;
        use std::os::windows::fs::MetadataExt;
        if directory
            .metadata()
            .at("inspect directory", path)?
            .file_attributes()
            & FILE_ATTRIBUTE_REPARSE_POINT
            != 0
        {
            return Err(LocalError::Invalid(format!(
                "cannot sync reparse-point directory: {}",
                path.display()
            )));
        }
        directory.sync_all().at("sync directory", path)
    }
    #[cfg(not(any(unix, windows)))]
    Err(LocalError::Invalid(
        "directory durability is unsupported on this platform".to_string(),
    ))
}

pub(crate) fn sync_open_directory(directory: &Dir, display: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        // cap-std opens directories with O_PATH on Linux, and fsync on an
        // O_PATH descriptor fails with EBADF. Sync a real read-only
        // descriptor for the same directory instead.
        use rustix::fs::{Mode, OFlags, openat};
        let handle = openat(
            directory,
            ".",
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)
        .at("open directory for sync", display)?;
        flush_directory(handle).at("sync directory", display)
    }
    #[cfg(windows)]
    {
        use cap_fs_ext::{FollowSymlinks, OpenOptionsFollowExt};
        use cap_std::fs::OpenOptions as CapOpenOptions;
        use cap_std::fs::OpenOptionsExt;
        use windows_sys::Win32::Foundation::{GENERIC_READ, GENERIC_WRITE};
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ,
            FILE_SHARE_WRITE,
        };

        let mut options = CapOpenOptions::new();
        options
            .access_mode(GENERIC_READ | GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .follow(FollowSymlinks::No);
        let handle = directory
            .open_with(".", &options)
            .at("open directory for sync", display)?;
        let metadata = handle
            .metadata()
            .at("inspect directory for sync", display)?;
        if !metadata.file_type().is_dir() || is_cap_link_or_reparse(&metadata) {
            return Err(LocalError::Integrity(format!(
                "directory sync authority is not a regular directory: {}",
                display.display()
            )));
        }
        handle.sync_all().at("sync directory", display)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = directory;
        Err(LocalError::Invalid(
            "directory durability is unsupported on this platform".to_string(),
        ))
    }
}

/// Writes a file's data and orders it before every later write, without emptying
/// the drive cache: about 0.5 ms on an Apple SSD against 4 ms for a full flush. It
/// is durable after the operation's next full flush. Other systems sync in full.
pub(crate) fn sync_ordered(file: &cap_std::fs::File) -> io::Result<()> {
    #[cfg(target_vendor = "apple")]
    {
        use std::os::fd::{AsFd, AsRawFd};
        // SAFETY: F_BARRIERFSYNC takes no argument and `file` keeps the descriptor open.
        if unsafe { libc::fcntl(file.as_fd().as_raw_fd(), libc::F_BARRIERFSYNC) } != -1 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if !barrier_unsupported(&error) {
            return Err(error);
        }
    }
    file.sync_all()
}

/// `sync_ordered` for a folder's entries.
pub(crate) fn sync_directory_ordered(path: &Path) -> Result<()> {
    #[cfg(target_vendor = "apple")]
    {
        use rustix::fd::AsRawFd;
        use rustix::fs::{CWD, Mode, OFlags, openat};

        let directory = openat(
            CWD,
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map_err(std::io::Error::from)
        .at("open directory", path)?;
        // SAFETY: F_BARRIERFSYNC takes no argument and `directory` keeps the descriptor open.
        if unsafe { libc::fcntl(directory.as_raw_fd(), libc::F_BARRIERFSYNC) } != -1 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if !barrier_unsupported(&error) {
            return Err(error).at("sync directory", path);
        }
        flush_directory(directory).at("sync directory", path)
    }
    #[cfg(not(target_vendor = "apple"))]
    sync_directory(path)
}

#[cfg(target_vendor = "apple")]
fn barrier_unsupported(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::ENOTSUP | libc::EOPNOTSUPP | libc::EINVAL | libc::ENOTTY)
    )
}

pub(crate) fn sync_file(path: &Path) -> Result<()> {
    open_regular_file_with_access_nofollow(path, true)?
        .sync_all()
        .at("sync", path)
}

/// Open a regular file for reading, refusing a link.
pub fn open_regular_file_nofollow(path: &Path) -> Result<File> {
    open_regular_file_with_access_nofollow(path, false)
}

fn open_regular_file_nofollow_writable(path: &Path) -> Result<File> {
    open_regular_file_with_access_nofollow(path, true)
}

fn open_regular_file_with_access_nofollow(path: &Path, writable: bool) -> Result<File> {
    #[cfg(unix)]
    let file = {
        use rustix::fs::{CWD, Mode, OFlags, openat};

        let access = if writable {
            OFlags::RDWR
        } else {
            OFlags::RDONLY
        };
        let descriptor = openat(
            CWD,
            path,
            access | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map_err(std::io::Error::from)
        .at("open", path)?;
        File::from(descriptor)
    };
    #[cfg(windows)]
    let file = {
        use std::os::windows::fs::OpenOptionsExt;

        let mut options = OpenOptions::new();
        options
            .read(true)
            .write(writable)
            .custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
        options.open(path).at("open", path)?
    };
    #[cfg(not(any(unix, windows)))]
    return Err(LocalError::Invalid(
        "no-follow file access is unsupported on this platform".to_string(),
    ));

    let metadata = file.metadata().at("inspect", path)?;
    if !metadata.file_type().is_file() || is_link_or_reparse(&metadata) {
        return Err(LocalError::Integrity(format!(
            "entry is not a no-follow regular file: {}",
            path.display()
        )));
    }
    Ok(file)
}

pub(crate) fn is_link_or_reparse(metadata: &fs::Metadata) -> bool {
    if metadata.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;

        return metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0;
    }
    #[cfg(not(windows))]
    false
}

pub(crate) fn is_cap_link_or_reparse(metadata: &cap_std::fs::Metadata) -> bool {
    if metadata.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use cap_std::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;

        return metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0;
    }
    #[cfg(not(windows))]
    false
}

pub(crate) fn rename_between_noreplace(
    source_dir: &Dir,
    source_name: &OsStr,
    destination_dir: &Dir,
    destination_name: &OsStr,
    _source_path: &Path,
    _destination_path: &Path,
) -> io::Result<()> {
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    {
        rustix::fs::renameat_with(
            source_dir,
            source_name,
            destination_dir,
            destination_name,
            rustix::fs::RenameFlags::NOREPLACE,
        )
        .map_err(io::Error::from)
    }
    #[cfg(windows)]
    {
        rename_between_noreplace_windows(source_dir, source_name, destination_dir, destination_name)
    }
    #[cfg(not(any(
        windows,
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android"
    )))]
    {
        let _ = (source_dir, source_name, destination_dir, destination_name);
        rename_noreplace(_source_path, _destination_path)
    }
}

#[cfg(windows)]
fn rename_between_noreplace_windows(
    source_dir: &Dir,
    source_name: &OsStr,
    destination_dir: &Dir,
    destination_name: &OsStr,
) -> io::Result<()> {
    use cap_fs_ext::{FollowSymlinks, OpenOptionsFollowExt};
    use cap_std::fs::OpenOptions as CapOpenOptions;
    use cap_std::fs::OpenOptionsExt;
    use std::mem::{offset_of, size_of};
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Wdk::Storage::FileSystem::{
        FILE_RENAME_INFORMATION, FileRenameInformation, NtSetInformationFile,
    };
    use windows_sys::Win32::Foundation::{
        ERROR_ALREADY_EXISTS, ERROR_FILE_EXISTS, RtlNtStatusToDosError,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        DELETE, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
    };
    use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;

    let mut options = CapOpenOptions::new();
    options
        .access_mode(DELETE | FILE_READ_ATTRIBUTES)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .follow(FollowSymlinks::No);
    let source = source_dir.open_with(source_name, &options)?;
    let destination_name = destination_name.encode_wide().collect::<Vec<_>>();
    let header_len = offset_of!(FILE_RENAME_INFORMATION, FileName);
    let byte_len = destination_name
        .len()
        .checked_mul(size_of::<u16>())
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "destination name is too long")
        })?;
    let total_len = header_len.checked_add(byte_len).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "destination name is too long")
    })?;
    let word_len = total_len.div_ceil(size_of::<usize>());
    let mut buffer = vec![0_usize; word_len];
    let buffer_bytes = buffer.as_mut_ptr().cast::<u8>();
    let info = buffer_bytes.cast::<FILE_RENAME_INFORMATION>();
    let mut io_status = IO_STATUS_BLOCK::default();
    // SAFETY: `buffer` is pointer-aligned and includes the fixed fields plus every UTF-16 code
    // unit. The source and destination directory handles remain alive for the synchronous call.
    unsafe {
        (*info).Anonymous.ReplaceIfExists = false;
        (*info).RootDirectory = destination_dir.as_raw_handle();
        (*info).FileNameLength = u32::try_from(byte_len).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "destination name is too long")
        })?;
        std::ptr::copy_nonoverlapping(
            destination_name.as_ptr().cast::<u8>(),
            buffer_bytes.add(header_len),
            byte_len,
        );
        let status = NtSetInformationFile(
            source.as_raw_handle(),
            &mut io_status,
            buffer.as_ptr().cast(),
            u32::try_from(total_len).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "destination name is too long")
            })?,
            FileRenameInformation,
        );
        if status < 0 {
            let error = io::Error::from_raw_os_error(RtlNtStatusToDosError(status) as i32);
            if error.raw_os_error().is_some_and(|code| {
                code == ERROR_FILE_EXISTS as i32 || code == ERROR_ALREADY_EXISTS as i32
            }) {
                return Err(io::Error::new(io::ErrorKind::AlreadyExists, error));
            }
            return Err(error);
        }
    }
    Ok(())
}

pub(crate) fn rename_noreplace(source: &Path, destination: &Path) -> std::io::Result<()> {
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    {
        rustix::fs::renameat_with(
            rustix::fs::CWD,
            source,
            rustix::fs::CWD,
            destination,
            rustix::fs::RenameFlags::NOREPLACE,
        )
        .map_err(std::io::Error::from)
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{MOVEFILE_WRITE_THROUGH, MoveFileExW};

        let source = windows_extended_length_path_units(
            &source.as_os_str().encode_wide().collect::<Vec<_>>(),
        );
        let destination = windows_extended_length_path_units(
            &destination.as_os_str().encode_wide().collect::<Vec<_>>(),
        );
        // SAFETY: both paths are live NUL-terminated wide strings.
        if unsafe {
            MoveFileExW(
                source.as_ptr(),
                destination.as_ptr(),
                MOVEFILE_WRITE_THROUGH,
            )
        } == 0
        {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(any(
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android",
        windows
    )))]
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "exclusive directory publication is unsupported on this platform",
    ))
}

pub(crate) fn replace_file(source: &Path, destination: &Path) -> std::io::Result<()> {
    #[cfg(not(windows))]
    {
        fs::rename(source, destination)
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{
            MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
        };

        let source = windows_extended_length_path_units(
            &source.as_os_str().encode_wide().collect::<Vec<_>>(),
        );
        let destination = windows_extended_length_path_units(
            &destination.as_os_str().encode_wide().collect::<Vec<_>>(),
        );
        // SAFETY: both paths are live NUL-terminated wide strings.
        if unsafe {
            MoveFileExW(
                source.as_ptr(),
                destination.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        } == 0
        {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
}

#[cfg(any(windows, test))]
pub(crate) fn windows_extended_length_path_units(path: &[u16]) -> Vec<u16> {
    const BACKSLASH: u16 = b'\\' as u16;
    const SLASH: u16 = b'/' as u16;
    const QUESTION: u16 = b'?' as u16;
    const COLON: u16 = b':' as u16;

    let mut output = Vec::with_capacity(path.len() + 8);
    if path.starts_with(&[BACKSLASH, BACKSLASH, QUESTION, BACKSLASH]) {
        output.extend_from_slice(path);
    } else if path.starts_with(&[BACKSLASH, BACKSLASH]) {
        output.extend("\\\\?\\UNC\\".encode_utf16());
        output.extend_from_slice(&path[2..]);
    } else if path.len() >= 3 && path[1] == COLON && matches!(path[2], BACKSLASH | SLASH) {
        output.extend("\\\\?\\".encode_utf16());
        output.extend(
            path.iter()
                .map(|unit| if *unit == SLASH { BACKSLASH } else { *unit }),
        );
    } else {
        output.extend_from_slice(path);
    }
    output.push(0);
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::init;
    use synck_vcs::types::{CommitProposal, CreateItem, EventProposal};

    #[tokio::test]
    async fn repository_lock_is_held_until_the_last_view_drops() {
        let temporary = tempfile::tempdir().unwrap();
        init(temporary.path(), "author").await.unwrap();
        let repository = Repository::discover(temporary.path()).await.unwrap();
        let view = repository.portable_view().unwrap();
        drop(repository);
        assert!(matches!(
            Repository::discover(temporary.path()).await,
            Err(LocalError::Busy)
        ));
        drop(view);
        Repository::discover(temporary.path()).await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn repository_lock_is_released_while_a_forked_child_retains_its_descriptor() {
        use std::os::fd::AsRawFd;
        use std::os::unix::net::UnixStream;

        struct Child {
            pid: libc::pid_t,
            release: UnixStream,
        }
        impl Drop for Child {
            fn drop(&mut self) {
                let _ = self.release.shutdown(std::net::Shutdown::Write);
                // SAFETY: `pid` is this test's child and a null status is allowed.
                unsafe {
                    while libc::waitpid(self.pid, std::ptr::null_mut(), 0) < 0
                        && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted
                    {
                    }
                }
            }
        }

        let temporary = tempfile::tempdir().unwrap();
        init(temporary.path(), "author").await.unwrap();
        let repository = Repository::discover(temporary.path()).await.unwrap();
        let (release, inherited) = UnixStream::pair().unwrap();
        let release_fd = release.as_raw_fd();
        let inherited_fd = inherited.as_raw_fd();
        // SAFETY: the child below makes only async-signal-safe calls.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0);
        if pid == 0 {
            // Only async-signal-safe calls are allowed after a multithreaded
            // fork. Keep inherited descriptors alive until the parent is done.
            // SAFETY: close, read and _exit are async-signal-safe, and `byte` outlives the read.
            unsafe {
                libc::close(release_fd);
                let mut byte = 0_u8;
                while libc::read(inherited_fd, (&mut byte as *mut u8).cast(), 1) < 0 {}
                libc::_exit(0);
            }
        }
        drop(inherited);
        let child = Child { pid, release };
        drop(repository);
        let reopened = Repository::discover(temporary.path()).await;
        drop(child);
        reopened.unwrap();
    }

    #[test]
    fn directory_publication_never_replaces_an_existing_target() {
        let temporary = tempfile::tempdir().unwrap();
        let source = temporary.path().join("source");
        let destination = temporary.path().join("destination");
        fs::create_dir(&source).unwrap();
        fs::write(source.join("payload"), b"payload").unwrap();
        fs::create_dir(&destination).unwrap();

        let error = rename_noreplace(&source, &destination).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert!(source.join("payload").is_file());
        assert!(destination.read_dir().unwrap().next().is_none());
    }

    #[test]
    fn durability_helpers_flush_files_and_directories() {
        let temporary = tempfile::tempdir().unwrap();
        let file = temporary.path().join("file");
        fs::write(&file, b"content").unwrap();

        sync_file(&file).unwrap();
        sync_directory(temporary.path()).unwrap();
    }

    #[tokio::test]
    async fn content_commit_loads_current_context_for_changed_files_only() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path();
        for index in 0..100 {
            fs::write(root.join(format!("file-{index}")), b"initial").unwrap();
        }
        init(root, "author").await.unwrap();
        let repository = Repository::discover(root).await.unwrap();
        repository.commit("initial").await.unwrap();
        let target = repository.committed_tree().await.unwrap()["file-0"]
            .item_id
            .to_string();
        let repo_id = repository.config().repo_id().to_string();
        let before = CURRENT_ITEM_LOADS
            .lock()
            .unwrap()
            .iter()
            .filter(|(loaded_repo_id, _)| loaded_repo_id == &repo_id)
            .count();

        fs::write(root.join("file-0"), b"changed").unwrap();
        repository.commit("edit one").await.unwrap();

        let loads = CURRENT_ITEM_LOADS.lock().unwrap();
        let new_loads = loads
            .iter()
            .filter(|(loaded_repo_id, _)| loaded_repo_id == &repo_id)
            .skip(before)
            .map(|(_, item_ids)| item_ids.clone())
            .collect::<Vec<_>>();
        assert_eq!(new_loads, vec![vec![target]]);
    }

    #[tokio::test]
    async fn live_folder_move_does_not_load_descendants() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path();
        fs::create_dir(root.join("source")).unwrap();
        fs::create_dir(root.join("destination")).unwrap();
        for index in 0..100 {
            fs::write(root.join(format!("source/file-{index}")), b"content").unwrap();
        }
        init(root, "author").await.unwrap();
        let repository = Repository::discover(root).await.unwrap();
        repository.commit("initial").await.unwrap();
        let committed = repository.committed_tree().await.unwrap();
        let source_id = committed["source"].item_id.to_string();
        let destination_id = committed["destination"].item_id.to_string();
        let descendant_ids = committed
            .iter()
            .filter(|(path, _)| path.starts_with("source/"))
            .map(|(_, node)| node.item_id.to_string())
            .collect::<BTreeSet<_>>();
        let repo_id = repository.config().repo_id().to_string();
        let before = CURRENT_ITEM_LOADS
            .lock()
            .unwrap()
            .iter()
            .filter(|(loaded_repo_id, _)| loaded_repo_id == &repo_id)
            .count();

        repository
            .move_path(
                root,
                Path::new("source"),
                Path::new("destination/source"),
                "move folder",
            )
            .await
            .unwrap();

        let loads = CURRENT_ITEM_LOADS.lock().unwrap();
        let loaded = loads
            .iter()
            .filter(|(loaded_repo_id, _)| loaded_repo_id == &repo_id)
            .skip(before)
            .flat_map(|(_, item_ids)| item_ids.iter().cloned())
            .collect::<BTreeSet<_>>();
        assert_eq!(loaded, BTreeSet::from([source_id, destination_id]));
        assert!(loaded.is_disjoint(&descendant_ids));
    }

    #[tokio::test]
    async fn projection_assembles_one_commit_across_event_pages() {
        let temporary = tempfile::tempdir().unwrap();
        init(temporary.path(), "author").await.unwrap();
        let repository = Repository::discover(temporary.path()).await.unwrap();
        let item_ids = (0..PAGE_SIZE + 1)
            .map(|_| ItemId::new())
            .collect::<Vec<_>>();
        let creates = item_ids
            .iter()
            .enumerate()
            .map(|(index, item_id)| EventProposal {
                set_link: None,
                merged_from: None,
                item_id: Some(item_id.clone()),
                event_type: "FOLDER::CREATE".to_string(),
                set_metadata: None,
                set_content: None,
                create_item: Some(CreateItem {
                    key: None,
                    link: None,
                    derived_from: None,
                    item_type: "FOLDER".to_string(),
                    parent_folder_id: None,
                    name: Some(format!("folder-{index}")),
                }),
                set_parent: None,
                set_name: None,
                set_tombstoned: None,
                set_in_trash: None,
                set_is_federated: None,
                set_federation_stream_id: None,
                base_seq: None,
            })
            .collect();
        repository
            .core()
            .append(
                repository.config().repo_id().clone(),
                CommitProposal {
                    author_id: "author".to_string(),
                    committer_id: "author".to_string(),
                    message: Some("create folders".to_string()),
                    occurred_at: None,
                    operation_id: Some(Uuid::new_v4().to_string()),
                    events: creates,
                },
            )
            .await
            .unwrap();
        repository.recover().await.unwrap();

        let renames = item_ids
            .iter()
            .enumerate()
            .map(|(index, item_id)| EventProposal {
                set_link: None,
                merged_from: None,
                item_id: Some(item_id.clone()),
                event_type: "FOLDER::SET_NAME".to_string(),
                set_metadata: None,
                set_content: None,
                create_item: None,
                set_parent: None,
                set_name: Some(format!("renamed-{index}")),
                set_tombstoned: None,
                set_in_trash: None,
                set_is_federated: None,
                set_federation_stream_id: None,
                base_seq: Some(1),
            })
            .collect();
        repository
            .core()
            .append(
                repository.config().repo_id().clone(),
                CommitProposal {
                    author_id: "author".to_string(),
                    committer_id: "author".to_string(),
                    message: Some("rename folders".to_string()),
                    occurred_at: None,
                    operation_id: Some(Uuid::new_v4().to_string()),
                    events: renames,
                },
            )
            .await
            .unwrap();
        repository.recover().await.unwrap();

        let connection = repository.local.open_readonly().unwrap();
        let applied: i64 = connection
            .query_row(
                "SELECT applied_repo_seq FROM local_projection_state",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(applied, 3);
    }

    #[cfg(unix)]
    #[test]
    fn durability_and_read_helpers_reject_symlinks_at_open() {
        use std::os::unix::fs::symlink;

        let temporary = tempfile::tempdir().unwrap();
        let file = temporary.path().join("file");
        let file_link = temporary.path().join("file-link");
        let directory = temporary.path().join("directory");
        let directory_link = temporary.path().join("directory-link");
        fs::write(&file, b"content").unwrap();
        fs::create_dir(&directory).unwrap();
        symlink(&file, &file_link).unwrap();
        symlink(&directory, &directory_link).unwrap();

        assert!(open_regular_file_nofollow(&file_link).is_err());
        assert!(sync_file(&file_link).is_err());
        assert!(sync_directory(&directory_link).is_err());
        assert_eq!(fs::read(&file).unwrap(), b"content");
        assert!(directory.is_dir());
    }

    #[tokio::test]
    async fn core_accepts_a_commit_above_the_old_event_limit() {
        let temporary = tempfile::tempdir().unwrap();
        init(temporary.path(), "author").await.unwrap();
        let repository = Repository::discover(temporary.path()).await.unwrap();
        let events = (0..10_001)
            .map(|index| EventProposal {
                set_link: None,
                merged_from: None,
                item_id: Some(synck_vcs::types::ItemId::new()),
                event_type: "FOLDER::CREATE".to_string(),
                set_metadata: None,
                set_content: None,
                create_item: Some(CreateItem {
                    key: None,
                    link: None,
                    derived_from: None,
                    item_type: "FOLDER".to_string(),
                    parent_folder_id: None,
                    name: Some(format!("folder-{index}")),
                }),
                set_parent: None,
                set_name: None,
                set_tombstoned: None,
                set_in_trash: None,
                set_is_federated: None,
                set_federation_stream_id: None,
                base_seq: None,
            })
            .collect();
        let accepted = repository
            .core()
            .append(
                repository.config().repo_id().clone(),
                CommitProposal {
                    author_id: "author".to_string(),
                    committer_id: "author".to_string(),
                    message: Some("large".to_string()),
                    occurred_at: None,
                    operation_id: Some(Uuid::new_v4().to_string()),
                    events,
                },
            )
            .await
            .unwrap();
        assert_eq!(accepted.created_items.len(), 10_001);
    }

    #[tokio::test]
    async fn local_projection_replays_canonical_move_history() {
        let temporary = tempfile::tempdir().unwrap();
        init(temporary.path(), "author").await.unwrap();
        let repository = Repository::discover(temporary.path()).await.unwrap();
        let item_id = ItemId::new();
        repository
            .core()
            .append(
                repository.config().repo_id().clone(),
                CommitProposal {
                    author_id: "author".to_string(),
                    committer_id: "author".to_string(),
                    message: Some("create".to_string()),
                    occurred_at: None,
                    operation_id: Some(Uuid::new_v4().to_string()),
                    events: vec![EventProposal {
                        set_link: None,
                        merged_from: None,
                        item_id: Some(item_id.clone()),
                        event_type: "FOLDER::CREATE".to_string(),
                        set_metadata: None,
                        set_content: None,
                        create_item: Some(CreateItem {
                            key: None,
                            link: None,
                            derived_from: None,
                            item_type: "FOLDER".to_string(),
                            parent_folder_id: None,
                            name: Some("before".to_string()),
                        }),
                        set_parent: None,
                        set_name: None,
                        set_tombstoned: None,
                        set_in_trash: None,
                        set_is_federated: None,
                        set_federation_stream_id: None,
                        base_seq: None,
                    }],
                },
            )
            .await
            .unwrap();
        repository.recover().await.unwrap();
        repository
            .core()
            .append(
                repository.config().repo_id().clone(),
                CommitProposal {
                    author_id: "author".to_string(),
                    committer_id: "author".to_string(),
                    message: Some("move".to_string()),
                    occurred_at: None,
                    operation_id: Some(Uuid::new_v4().to_string()),
                    events: vec![EventProposal {
                        set_link: None,
                        merged_from: None,
                        item_id: Some(item_id),
                        event_type: "FOLDER::MOVE".to_string(),
                        set_metadata: None,
                        set_content: None,
                        create_item: None,
                        set_parent: Some(None),
                        set_name: Some("after".to_string()),
                        set_tombstoned: None,
                        set_in_trash: None,
                        set_is_federated: None,
                        set_federation_stream_id: None,
                        base_seq: Some(1),
                    }],
                },
            )
            .await
            .unwrap();
        repository.recover().await.unwrap();
        let tree = repository.committed_tree().await.unwrap();
        assert!(tree.contains_key("after"));
        assert!(!tree.contains_key("before"));
    }

    #[tokio::test]
    async fn reserved_control_names_never_enter_history() {
        let temporary = tempfile::tempdir().unwrap();
        init(temporary.path(), "author").await.unwrap();
        let repository = Repository::discover(temporary.path()).await.unwrap();
        let error = repository
            .core()
            .append(
                repository.config().repo_id().clone(),
                CommitProposal {
                    author_id: "author".to_string(),
                    committer_id: "author".to_string(),
                    message: Some("reserved name".to_string()),
                    occurred_at: None,
                    operation_id: Some(Uuid::new_v4().to_string()),
                    events: vec![EventProposal {
                        set_link: None,
                        merged_from: None,
                        item_id: Some(ItemId::new()),
                        event_type: "FOLDER::CREATE".to_string(),
                        set_metadata: None,
                        set_content: None,
                        create_item: Some(CreateItem {
                            key: None,
                            link: None,
                            derived_from: None,
                            item_type: "FOLDER".to_string(),
                            parent_folder_id: None,
                            name: Some(".SyNcK".to_string()),
                        }),
                        set_parent: None,
                        set_name: None,
                        set_tombstoned: None,
                        set_in_trash: None,
                        set_is_federated: None,
                        set_federation_stream_id: None,
                        base_seq: None,
                    }],
                },
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("reserved"), "{error}");
    }
}

/// Initialize the separate checkout database without modifying canonical history.
pub fn initialize_checkout_schema(local: &crate::local_database::LocalDatabase) -> Result<()> {
    let mut connection = local.create()?;
    let transaction =
        connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let exists: bool = transaction.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='local_schema_meta')",
        [],
        |r| r.get(0),
    )?;
    let version: i64 = if exists {
        transaction.query_row(
            "SELECT version FROM local_schema_meta WHERE singleton = 1",
            [],
            |row| row.get(0),
        )?
    } else {
        transaction.execute_batch(LOCAL_SCHEMA)?;
        LOCAL_SCHEMA_VERSION
    };
    match version {
        LOCAL_SCHEMA_VERSION => {}
        17 => transaction.execute_batch(LOCAL_SCHEMA_17_TO_18)?,
        16 => {
            transaction.execute_batch(LOCAL_SCHEMA_16_TO_17)?;
            transaction.execute_batch(LOCAL_SCHEMA_17_TO_18)?;
        }
        15 => {
            transaction.execute_batch(LOCAL_SCHEMA_15_TO_16)?;
            transaction.execute_batch(LOCAL_SCHEMA_16_TO_17)?;
            transaction.execute_batch(LOCAL_SCHEMA_17_TO_18)?;
        }
        14 => {
            transaction.execute_batch(LOCAL_SCHEMA_14_OUT)?;
            transaction.execute_batch(LOCAL_SCHEMA)?;
            transaction.execute_batch(LOCAL_SCHEMA_14_IN)?;
        }
        _ => {
            return Err(LocalError::Invalid(format!(
                "unsupported local schema version {version}"
            )));
        }
    }
    validate_local_schema(&transaction)?;
    transaction.commit()?;
    Ok(())
}

#[cfg(test)]
thread_local! {
    pub(crate) static OPEN_LOCK_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn run_open_lock_hook() {
    let hook = OPEN_LOCK_HOOK.with(|slot| slot.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}
