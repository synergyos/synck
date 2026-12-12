//! A repository published by a sync server. Reads take no lock and write
//! no history: published history is immutable and each read is one SQLite
//! snapshot, so the repository's own working tree keeps working. The state
//! reads keep their cache in the local database (`state_read.rs`). Writes wait for
//! the repository lock, as a clone's commands wait for their origin's, and the
//! working tree takes in a commit accepted here at its next `pull`, as it takes
//! in a clone's. Only a repository that orders its own history can be served.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use synck_sync::{
    CommitLogPage, CommitLogRequest, CommitMetadata, Cursor, HistoryPage, HistoryRequest, ItemHead,
    ItemHistoriesPage, ItemHistoriesRequest,
};
use synck_vcs::types::{CommitRow, RefEventProposal};

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cap_fs_ext::DirExt as _;
use cap_std::fs::Dir;
use rusqlite::params;
use sha2::{Digest as _, Sha256};
use synck_local::agent_locks::{self, AgentLease, AgentLock};
use synck_local::portable::{
    Authority, copy_stored, corrupt, directory, invalid, read_config, regular,
};
use synck_local::server_support::{
    ChunkStore, IoContext as _, LocalDatabase, OBJECT_STORE_FILE, acquire_lock, capture,
    initialize_checkout_schema, is_conflict, open_regular_file_nofollow,
    reject_unfinished_origin_operation, sync_directory,
};
use synck_local::{LocalError, Result, StorageMode};
use synck_vcs::config::CoreConfig;
use synck_vcs::object::{EncryptedFrameCheck, Form, SaltedFrame, content_form};
use synck_vcs::repo::Repo;
use synck_vcs::storage::{Storage, StorageBackend as _};
use synck_vcs::types::{
    CommitId, CommitProposal, EventProposal, ItemId, LifecycleState, ObjectId, RepoId, Timestamp,
};
use synck_vcs_sqlite::SqliteStorage;
use uuid::Uuid;

/// An operation's key: its ID scoped to the writer's token name and the
/// history generation, as the protocol scopes operations. A commit accepted
/// here stores it as its operation ID, so the prefix keeps it apart from the
/// repository's other writes. Token names hold no newline and a generation
/// has a fixed length, so the hashed text is unambiguous.
pub fn operation_key(generation: &Uuid, writer: &str, operation_id: &str) -> String {
    let scoped = format!("{generation}\n{writer}\n{operation_id}");
    format!("sync:{}", hex::encode(Sha256::digest(scoped.as_bytes())))
}

/// The working tree recorded for reservations taken through a server: never
/// a local tree, so a local `pull` does not answer to them.
const REMOTE_TREE: &str = "sync";
/// Bounds a walk up the folder tree.
const MAX_DEPTH: usize = 4096;

pub struct ServedRepository {
    root: PathBuf,
    metadata: Dir,
    repo_id: RepoId,
    encrypted: bool,
    storage_mode: StorageMode,
    storage: SqliteStorage,
    /// The repository's local database, where the state reads keep their map.
    pub(crate) local: LocalDatabase,
    /// Idle connections to the history and object databases, held so their
    /// WAL indexes survive between requests. The databases keep their WAL
    /// when a connection closes, and the first connection to open one
    /// rebuilds its index from the whole WAL. Object uploads leave their
    /// frames in the WAL until `accept` checkpoints.
    _wal_indexes: std::sync::Mutex<Vec<rusqlite::Connection>>,
}

/// One object of a pack, by where it is stored, with its size.
pub enum PackEntry {
    Metadata(u64),
    Content(u64),
}

/// A verified protocol 2 upload, in stream order.

pub struct Proposal {
    pub repository_head: Option<u64>,
    /// `operation_key` of the submission.
    pub operation_key: String,
    /// What the submission's digests say the commit is.
    pub commit_id: CommitId,
    pub metadata: CommitMetadata,
    pub events: Vec<EventProposal>,
    pub ref_events: Vec<RefEventProposal>,
    pub guards: Vec<ItemHead>,
    pub subtree_guards: Vec<synck_vcs::types::SubtreeClosureGuard>,
    /// Reservation tokens the writer holds, as `--lock-token` gives them.
    pub lock_tokens: Vec<String>,
}

#[derive(Debug)]
pub enum Acceptance {
    Accepted(Accepted),
    /// The heads of every item the proposal touches; zero for an absent item.
    Conflict(Vec<ItemHead>),
    /// Content the proposal names that the store does not hold.
    MissingObjects(Vec<ObjectId>),
}

#[derive(Debug)]
pub struct Accepted {
    pub commit_id: CommitId,
    pub accepted_at: Timestamp,
    /// Acceptance publishes, so every accepted commit has its position.
    pub published: Cursor,
}

impl ServedRepository {
    pub fn open(root: &Path) -> Result<Self> {
        let root_dir = directory(root)?;
        let metadata = root_dir
            .open_dir_nofollow(".synck")
            .at("open portable metadata", root.join(".synck"))?;
        let config = read_config(&metadata, root, false)?;
        if config.authority == Authority::Follower {
            return Err(invalid(
                "a follower does not order its history; serve the repository it follows",
            ));
        }
        regular(
            &metadata,
            "repository.sqlite3",
            &root.join(".synck/repository.sqlite3"),
        )?;
        let storage = SqliteStorage::new(root.join(".synck/repository.sqlite3"))
            .with_encrypted(config.encrypted);
        let local = LocalDatabase::beside(&storage);
        initialize_checkout_schema(&local)?;
        let mut wal_indexes = vec![storage.open_readonly().map_err(corrupt)?];
        if config.storage_mode == StorageMode::Chunked {
            let store =
                ChunkStore::new(root.join(".synck").join(OBJECT_STORE_FILE), &config.repo_id);
            wal_indexes.push(store.open_readonly()?);
        }
        Ok(Self {
            root: root.to_path_buf(),
            metadata,
            repo_id: config.repo_id,
            encrypted: config.encrypted,
            storage_mode: config.storage_mode,
            storage,
            local,
            _wal_indexes: std::sync::Mutex::new(wal_indexes),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn repository_id(&self) -> &RepoId {
        &self.repo_id
    }

    pub fn encrypted(&self) -> bool {
        self.encrypted
    }

    pub fn identity(&self) -> Result<synck_sync::RepositoryIdentity> {
        self.storage
            .history_identity(&self.repo_id)
            .map_err(corrupt)?
            .ok_or_else(|| corrupt("repository has no history generation"))
    }

    /// In the negotiated `protocol_version`. Blocking SQLite reads: call it
    /// off async worker threads.
    pub fn capabilities(&self, protocol_version: u16) -> Result<synck_sync::Capabilities> {
        let latest = self
            .storage
            .history_head(&self.identity()?)
            .map_err(corrupt)?;
        Ok(synck_sync::Capabilities {
            protocol_version,
            encrypted: self.encrypted,
            latest,
            policy: synck_sync::ServerPolicy::default(),
        })
    }

    fn object_store(&self) -> ChunkStore {
        ChunkStore::new(
            self.root.join(".synck").join(OBJECT_STORE_FILE),
            &self.repo_id,
        )
    }

    /// A stored object's length, or `None` when it is not stored.
    fn stored_size(&self, store: &ChunkStore, id: &ObjectId) -> Result<Option<u64>> {
        if self.storage_mode == StorageMode::Chunked {
            if !store.holds_blob(id)? {
                return Ok(None);
            }
            return store.blob_size(id).map(Some);
        }
        let name = id
            .as_str()
            .strip_prefix("sha256:")
            .ok_or_else(|| corrupt("object ID has no digest"))?;
        let objects = self
            .metadata
            .open_dir_nofollow("objects")
            .map_err(corrupt)?;
        match objects.symlink_metadata(name) {
            Ok(entry) => Ok(Some(entry.len())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error).at(
                "inspect object",
                self.root.join(".synck/objects").join(name),
            ),
        }
    }

    /// Where each object of a pack of `ids` is stored and its size, read
    /// through one connection to each database; no object is read. `None`
    /// when one of them is not stored. Blocking.
    pub fn pack_entries(&self, ids: &[ObjectId]) -> Result<Option<Vec<PackEntry>>> {
        let metadata = self
            .storage
            .metadata_reader(&self.repo_id)
            .map_err(corrupt)?;
        let chunks = (self.storage_mode == StorageMode::Chunked)
            .then(|| self.object_store().reader())
            .transpose()?;
        let objects = self
            .metadata
            .open_dir_nofollow("objects")
            .map_err(corrupt)?;
        let mut entries = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(size) = metadata.size(id).map_err(corrupt)? {
                entries.push(PackEntry::Metadata(size));
                continue;
            }
            let size = match &chunks {
                Some(chunks) => chunks.blob_size(id)?,
                None => {
                    let name = id
                        .as_str()
                        .strip_prefix("sha256:")
                        .ok_or_else(|| corrupt("object ID has no digest"))?;
                    match objects.symlink_metadata(name) {
                        Ok(entry) => Some(entry.len()),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                        Err(error) => {
                            return Err(error).at(
                                "inspect object",
                                self.root.join(".synck/objects").join(name),
                            );
                        }
                    }
                }
            };
            match size {
                Some(size) => entries.push(PackEntry::Content(size)),
                None => return Ok(None),
            }
        }
        Ok(Some(entries))
    }

    /// Write the object pack of `ids`, as `pack_entries` found them, ending
    /// after the object that brings it to `budget` bytes. Each object is read
    /// and checked only as it is sent. Blocking.
    pub fn write_pack(
        &self,
        ids: &[ObjectId],
        entries: Vec<PackEntry>,
        budget: u64,
        out: &mut dyn Write,
    ) -> Result<()> {
        let metadata = self
            .storage
            .metadata_reader(&self.repo_id)
            .map_err(corrupt)?;
        let chunks = (self.storage_mode == StorageMode::Chunked)
            .then(|| self.object_store().reader())
            .transpose()?;
        let mut sent = 0;
        for (id, entry) in ids.iter().zip(entries) {
            if sent >= budget {
                break;
            }
            let (PackEntry::Metadata(size) | PackEntry::Content(size)) = entry;
            let mut header = id.as_bytes().to_vec();
            header.extend(size.to_be_bytes());
            out.write_all(&header).at("send object pack", &self.root)?;
            match (entry, &chunks) {
                (PackEntry::Metadata(_), _) => {
                    let bytes = metadata
                        .read(id)
                        .map_err(corrupt)?
                        .filter(|bytes| bytes.len() as u64 == size)
                        .ok_or_else(|| corrupt(format!("object {id} changed while sent")))?;
                    out.write_all(&bytes).at("send object pack", &self.root)?
                }
                (PackEntry::Content(_), Some(chunks)) => {
                    chunks.copy_blob(id, size, &mut &mut *out)?
                }
                (PackEntry::Content(_), None) => {
                    if copy_stored(&self.root, &self.metadata, None, id, out)? != size {
                        return Err(corrupt(format!("object {id} changed size while sent")));
                    }
                }
            }
            sent += size;
        }
        Ok(())
    }

    fn copy_from(&self, store: &ChunkStore, id: &ObjectId, out: &mut dyn Write) -> Result<u64> {
        let chunked = (self.storage_mode == StorageMode::Chunked).then_some(store);
        copy_stored(&self.root, &self.metadata, chunked, id, out)
    }

    /// Store each source's bytes as its ID, under one repository lock. An
    /// object's form is checked when a commit names it, since only the commit
    /// gives it a role. Blocking: waits for the lock.
    pub fn install_objects<'a>(
        &self,
        objects: impl IntoIterator<Item = (&'a ObjectId, &'a Path)>,
    ) -> Result<()> {
        let metadata = self.root.join(".synck");
        let _lock = acquire_lock(&metadata, true)?;
        match self.metadata.create_dir("tmp") {
            Err(error) if error.kind() != std::io::ErrorKind::AlreadyExists => {
                return Err(error).at("create staging directory", metadata.join("tmp"));
            }
            _ => {}
        }
        let store = self.object_store();
        for (id, source) in objects {
            let file = open_regular_file_nofollow(source)?;
            let size = file.metadata().at("inspect object upload", source)?.len();
            let captured = capture(
                file,
                size,
                None,
                &metadata.join("objects"),
                &metadata.join("tmp"),
                (self.storage_mode == StorageMode::Chunked).then_some(&store),
                // Durable at the checkpoint `accept` takes before it appends.
                false,
                None,
            )?;
            if captured.id != *id {
                return Err(invalid(format!(
                    "object bytes are {}, not {id}",
                    captured.id
                )));
            }
        }
        Ok(())
    }

    /// The commit accepted for an `operation_key`, if any. Takes no lock.
    pub async fn accepted(&self, operation_key: &str) -> Result<Option<Accepted>> {
        let commit = self
            .storage
            .get_commit_by_operation_id_readonly(&self.repo_id, operation_key)
            .await
            .map_err(corrupt)?;
        commit.map(|commit| self.receipt(commit)).transpose()
    }

    fn receipt(&self, commit: CommitRow) -> Result<Accepted> {
        let repo_seq = commit
            .repo_seq
            .ok_or_else(|| corrupt("an accepted commit has no position"))?;
        let published = self
            .storage
            .history_cursor(&self.identity()?, repo_seq)
            .map_err(corrupt)?
            .ok_or_else(|| corrupt("an accepted commit has no checkpoint"))?;
        Ok(Accepted {
            commit_id: commit.commit_id,
            accepted_at: commit.created_at,
            published,
        })
    }

    /// Accept and publish a proposal with every Core check a local commit
    /// gets. A retry of an accepted operation returns its commit; one
    /// that names another commit is refused. Waits for the repository lock.
    pub async fn accept(&self, proposal: Proposal) -> Result<Acceptance> {
        let metadata = self.root.join(".synck");
        let _lock = acquire_lock(&metadata, true)?;
        reject_unfinished_origin_operation(&metadata)?;
        let core = Repo::new(
            Storage::new(Arc::new(self.storage.clone())),
            CoreConfig {
                encrypted: self.encrypted,
                follows_domains: false,
                ..CoreConfig::default()
            },
        );
        if let Some(commit) = core
            .get_commit_by_operation_id(self.repo_id.clone(), &proposal.operation_key)
            .await?
        {
            if commit.commit_id != proposal.commit_id {
                return Err(invalid(
                    "operation ID was already used for a different commit",
                ));
            }
            return Ok(Acceptance::Accepted(self.receipt(commit)?));
        }
        if let Some(head) = proposal.repository_head
            && !self
                .storage
                .repository_head_matches(&self.repo_id, head)
                .map_err(corrupt)?
        {
            // A cursor fence can fail without any touched item changing (for
            // example, a new child elsewhere). The client must pull full history.
            return Ok(Acceptance::Conflict(Vec::new()));
        }
        let tokens = &proposal.lock_tokens;
        agent_locks::validate_tokens(tokens)?;
        let repo_id = self.repo_id.as_str();
        if !tokens.is_empty() || agent_locks::any(&metadata, repo_id)? {
            let paths = self.proposal_paths(&proposal).await?;
            let paths: Vec<&str> = paths.iter().map(String::as_str).collect();
            let scope = agent_locks::Scope {
                metadata: &metadata,
                tree: None,
            };
            agent_locks::guard(&scope, repo_id, tokens, Some(&paths))?;
        }
        let mut missing = self.unusable_objects(&core, &proposal).await?;
        missing.extend(self.install_metadata(&proposal)?);
        if !missing.is_empty() {
            return Ok(Acceptance::MissingObjects(missing));
        }
        // Uploads lost to a crash before this point answer OBJECTS_MISSING above.
        if self.storage_mode == StorageMode::Chunked {
            self.object_store().sync_wal()?;
        } else {
            sync_directory(&self.root.join(".synck/objects"))?;
        }
        let mut items: Vec<ItemId> = proposal
            .events
            .iter()
            .filter_map(|event| event.item_id.clone())
            .chain(
                proposal
                    .ref_events
                    .iter()
                    .map(|event| event.owner_item_id.clone()),
            )
            .chain(proposal.guards.iter().map(|guard| guard.item_id.clone()))
            .collect();
        items.sort();
        items.dedup();
        let guards: Vec<(ItemId, i64)> = proposal
            .guards
            .iter()
            .map(|guard| (guard.item_id.clone(), guard.head_seq))
            .collect();
        // A replayed commit carries no subtree guard: an item added to a folder
        // it trashes since it was made must not stay live there.
        if self.trash_leaves_live_item(&core, &proposal.events).await? {
            return self.conflict(&core, items).await;
        }
        let accepted = core
            .append_file_folder_checked_with_refs(
                self.repo_id.clone(),
                CommitProposal {
                    author_id: proposal.metadata.author_id,
                    committer_id: proposal.metadata.committer_id,
                    message: proposal.metadata.message,
                    occurred_at: proposal.metadata.occurred_at,
                    operation_id: Some(proposal.operation_key),
                    events: proposal.events,
                },
                proposal.ref_events,
                &guards,
                &proposal.subtree_guards,
            )
            .await;
        let accepted = match accepted {
            Ok(accepted) => accepted,
            // An absent item or parent is a head of zero.
            Err(error)
                if is_conflict(&error)
                    || matches!(error, synck_vcs::errors::CoreError::ItemNotFound { .. }) =>
            {
                return self.conflict(&core, items).await;
            }
            Err(error) => return Err(error.into()),
        };
        if accepted.commit_id != proposal.commit_id {
            return Err(LocalError::Integrity(format!(
                "proposal for commit {} was accepted as {}",
                proposal.commit_id, accepted.commit_id
            )));
        }
        let commit = core
            .get_commit(self.repo_id.clone(), accepted.commit_id)
            .await?
            .ok_or_else(|| corrupt("accepted commit is missing"))?;
        Ok(Acceptance::Accepted(self.receipt(commit)?))
    }

    /// Whether `events` leave a live item inside a folder they trash, on the
    /// commit's final tree: an editable clone refuses to replay that commit.
    /// Events Core refuses are left to Core.
    async fn trash_leaves_live_item(&self, core: &Repo, events: &[EventProposal]) -> Result<bool> {
        use synck_vcs::transition::{ItemState, apply_event};

        let removes = |event: &EventProposal| {
            event.set_in_trash == Some(true) || event.set_tombstoned.is_some()
        };
        if !events.iter().any(removes) {
            return Ok(false);
        }
        let mut ids: Vec<ItemId> = events.iter().filter_map(|e| e.item_id.clone()).collect();
        ids.sort();
        ids.dedup();
        let mut states: HashMap<ItemId, ItemState> = core
            .get_items(self.repo_id.clone(), ids)
            .await?
            .iter()
            .map(|row| (row.item_id.clone(), ItemState::from(row)))
            .collect();
        let mut removed = HashSet::new();
        for event in events {
            let Some(item_id) = &event.item_id else {
                continue;
            };
            if let Some(create) = &event.create_item {
                let Ok(state) = ItemState::from_create(create, None) else {
                    return Ok(false);
                };
                states.insert(item_id.clone(), state);
            }
            let Some(state) = states.get_mut(item_id) else {
                return Ok(false);
            };
            if apply_event(state, event).is_err() {
                return Ok(false);
            }
            if removes(event) {
                removed.insert(item_id.clone());
            }
        }
        removed.retain(|id| {
            let state = &states[id];
            state.item_type == "FOLDER" && state.lifecycle_state != LifecycleState::Live
        });
        if removed.is_empty() {
            return Ok(false);
        }
        // The canonical schema indexes live names. Walking through trash also
        // needs a parent lookup, so build one over the final rows for this check.
        let connection = self.storage.open_readonly().map_err(corrupt)?;
        connection.execute_batch(
            "CREATE TEMP TABLE final_items (
                 item_id TEXT PRIMARY KEY, parent_id TEXT, live INTEGER NOT NULL,
                 tombstoned INTEGER NOT NULL, removed INTEGER NOT NULL
             ) WITHOUT ROWID;
             CREATE TEMP TABLE final_children (
                 parent_id TEXT NOT NULL, item_id TEXT NOT NULL, live INTEGER NOT NULL,
                 PRIMARY KEY (parent_id, item_id)
             ) WITHOUT ROWID;",
        )?;
        {
            let mut insert =
                connection.prepare("INSERT INTO final_items VALUES (?1, ?2, ?3, ?4, ?5)")?;
            for (item_id, state) in &states {
                insert.execute(params![
                    item_id.as_str(),
                    state.parent_folder_id.as_ref().map(ItemId::as_str),
                    state.lifecycle_state == LifecycleState::Live,
                    state.lifecycle_state == LifecycleState::Tombstoned,
                    removed.contains(item_id),
                ])?;
            }
        }
        connection.execute(
            "INSERT INTO final_children
             SELECT parent_folder_id, item_id, lifecycle_state = 'LIVE' FROM vcs_items i
             WHERE repo_id = ?1 AND parent_folder_id IS NOT NULL
               AND lifecycle_state <> 'TOMBSTONED'
               AND NOT EXISTS (SELECT 1 FROM final_items f WHERE f.item_id = i.item_id)
             UNION ALL
             SELECT parent_id, item_id, live FROM final_items
             WHERE parent_id IS NOT NULL AND NOT tombstoned",
            [self.repo_id.as_str()],
        )?;
        Ok(connection.query_row(
            "WITH RECURSIVE descendants(item_id, live) AS (
                 SELECT item_id, 0 FROM final_items WHERE removed
                 UNION
                 SELECT child.item_id, child.live
                 FROM descendants parent
                 JOIN final_children child ON child.parent_id = parent.item_id
             )
             SELECT EXISTS (SELECT 1 FROM descendants WHERE live)",
            [],
            |row| row.get(0),
        )?)
    }

    /// A conflict listing the current heads of `items`; zero for an absent
    /// item.
    async fn conflict(&self, core: &Repo, items: Vec<ItemId>) -> Result<Acceptance> {
        let heads: HashMap<ItemId, i64> = core
            .get_items(self.repo_id.clone(), items.clone())
            .await?
            .into_iter()
            .map(|row| (row.item_id, row.head_seq))
            .collect();
        Ok(Acceptance::Conflict(
            items
                .into_iter()
                .map(|item_id| ItemHead {
                    head_seq: heads.get(&item_id).copied().unwrap_or(0),
                    item_id,
                })
                .collect(),
        ))
    }

    /// Objects the proposal names that are absent. A present object whose
    /// role selects a frame must hold one.
    async fn unusable_objects(&self, core: &Repo, proposal: &Proposal) -> Result<Vec<ObjectId>> {
        let mut item_types: HashMap<ItemId, String> = proposal
            .events
            .iter()
            .filter_map(|event| {
                Some((
                    event.item_id.clone()?,
                    event.create_item.as_ref()?.item_type.clone(),
                ))
            })
            .collect();
        let stored: Vec<ItemId> = proposal
            .events
            .iter()
            .filter(|event| event.set_content.is_some())
            .filter_map(|event| event.item_id.clone())
            .filter(|item_id| !item_types.contains_key(item_id))
            .collect();
        for row in core.get_items(self.repo_id.clone(), stored).await? {
            item_types.insert(row.item_id, row.item_type);
        }
        for event in &proposal.events {
            if let (Some(_), Some(item_id)) = (&event.set_content, &event.item_id)
                && !item_types.contains_key(item_id)
            {
                return Err(invalid(format!("content for unknown item {item_id}")));
            }
        }
        // Each role, on item and ref events alike, selects a form; an object
        // named in several roles must hold every form they select.
        let mut named: BTreeMap<ObjectId, (BTreeSet<Form>, BTreeSet<u64>)> = BTreeMap::new();
        let contents = proposal
            .events
            .iter()
            .filter_map(|event| event.set_content.as_ref())
            .chain(
                proposal
                    .ref_events
                    .iter()
                    .filter_map(|event| event.set_content.as_ref()),
            );
        for content in contents {
            for (role, entry) in content.roles() {
                let (forms, sizes) = named.entry(entry.id.clone()).or_default();
                forms.insert(content_form(self.encrypted, role));
                sizes.insert(entry.size);
            }
        }
        let store = self.object_store();
        let mut missing = Vec::new();
        for (id, (forms, sizes)) in named {
            if sizes.len() > 1 {
                return Err(invalid(format!(
                    "object {id} has more than one declared size"
                )));
            }
            let Some(size) = self.stored_size(&store, &id)? else {
                missing.push(id);
                continue;
            };
            if !sizes.contains(&size) {
                return Err(invalid(format!(
                    "object {id} is {size} bytes, not its declared size"
                )));
            }
            for form in forms {
                match form {
                    Form::Plain | Form::Opaque => {}
                    Form::Salted => {
                        let mut frame = SaltedFrame::default();
                        self.copy_from(&store, &id, &mut frame)?;
                        frame
                            .finish()
                            .map_err(|error| invalid(format!("object {id}: {error}")))?;
                    }
                    Form::Encrypted => {
                        let mut frame = EncryptedFrameCheck::default();
                        self.copy_from(&store, &id, &mut frame)?;
                        frame
                            .finish()
                            .map_err(|error| invalid(format!("object {id}: {error}")))?;
                    }
                }
            }
        }
        Ok(missing)
    }

    /// Metadata a proposal names arrives as an uploaded object and is
    /// installed through Core's metadata storage before the commit that
    /// points to it. Returns the IDs neither stored nor uploaded.
    fn install_metadata(&self, proposal: &Proposal) -> Result<Vec<ObjectId>> {
        let ids: BTreeSet<ObjectId> = proposal
            .events
            .iter()
            .filter_map(|event| event.set_metadata.as_ref())
            .chain(
                proposal
                    .ref_events
                    .iter()
                    .filter_map(|event| event.set_metadata.as_ref()),
            )
            .map(|metadata| metadata.id())
            .collect();
        let mut missing = Vec::new();
        let mut uploaded = Vec::new();
        let store = self.object_store();
        for id in self
            .storage
            .missing_metadata(&self.repo_id, ids)
            .map_err(corrupt)?
        {
            if self.stored_size(&store, &id)?.is_none() {
                missing.push(id);
                continue;
            }
            let mut bytes = Bounded(Vec::new());
            self.copy_from(&store, &id, &mut bytes)?;
            uploaded.push((id, bytes.0));
        }
        if !uploaded.is_empty() {
            self.storage
                .put_metadata_objects(&self.repo_id, &uploaded)
                .map_err(|error| invalid(error.to_string()))?;
        }
        Ok(missing)
    }

    /// The repository paths a proposal writes: each item it touches where it
    /// is now and where the proposal puts it. Records outside the tree have
    /// none.
    async fn proposal_paths(&self, proposal: &Proposal) -> Result<Vec<String>> {
        let mut stored: HashMap<ItemId, Option<(Option<ItemId>, Option<String>)>> = HashMap::new();
        let mut placed: HashMap<ItemId, (Option<ItemId>, Option<String>)> = HashMap::new();
        for event in &proposal.events {
            let Some(item_id) = &event.item_id else {
                continue;
            };
            let mut place = match &event.create_item {
                Some(create) => (create.parent_folder_id.clone(), create.name.clone()),
                None => match placed.get(item_id) {
                    Some(place) => place.clone(),
                    None => match self.stored_place(&mut stored, item_id).await? {
                        Some(place) => place,
                        None => continue,
                    },
                },
            };
            if let Some(parent) = &event.set_parent {
                place.0 = parent.clone();
            }
            if let Some(name) = &event.set_name {
                place.1 = Some(name.clone());
            }
            placed.insert(item_id.clone(), place);
        }
        let empty = HashMap::new();
        let mut paths = BTreeSet::new();
        for item_id in proposal
            .events
            .iter()
            .filter_map(|event| event.item_id.as_ref())
        {
            paths.extend(self.path(&mut stored, &empty, item_id).await?);
            paths.extend(self.path(&mut stored, &placed, item_id).await?);
        }
        for event in &proposal.ref_events {
            paths.extend(self.path(&mut stored, &empty, &event.owner_item_id).await?);
        }
        Ok(paths.into_iter().collect())
    }

    async fn stored_place(
        &self,
        stored: &mut HashMap<ItemId, Option<(Option<ItemId>, Option<String>)>>,
        item_id: &ItemId,
    ) -> Result<Option<(Option<ItemId>, Option<String>)>> {
        if let Some(place) = stored.get(item_id) {
            return Ok(place.clone());
        }
        let place = self
            .storage
            .get_item_readonly(&self.repo_id, item_id)
            .await
            .map_err(corrupt)?
            .map(|row| (row.parent_folder_id, row.name));
        stored.insert(item_id.clone(), place.clone());
        Ok(place)
    }

    /// `item_id`'s path with `placed` over the stored tree; `None` for an
    /// absent item, a record, or an item under one.
    async fn path(
        &self,
        stored: &mut HashMap<ItemId, Option<(Option<ItemId>, Option<String>)>>,
        placed: &HashMap<ItemId, (Option<ItemId>, Option<String>)>,
        item_id: &ItemId,
    ) -> Result<Option<String>> {
        let mut names = Vec::new();
        let mut current = Some(item_id.clone());
        while let Some(id) = current {
            if names.len() == MAX_DEPTH {
                return Err(corrupt("folder tree is deeper than a path can be"));
            }
            let place = match placed.get(&id) {
                Some(place) => Some(place.clone()),
                None => self.stored_place(stored, &id).await?,
            };
            let Some((parent, Some(name))) = place else {
                return Ok(None);
            };
            names.push(name);
            current = parent;
        }
        names.reverse();
        Ok(Some(names.join("/")))
    }

    /// Every reservation, live or expired. Waits for the repository lock.
    pub fn reservations(&self) -> Result<Vec<AgentLock>> {
        let metadata = self.root.join(".synck");
        let _lock = acquire_lock(&metadata, true)?;
        agent_locks::list(&metadata, self.repo_id.as_str())
    }

    /// Reserve repository paths for a remote writer, as `synck lock acquire`
    /// does for a local one. The writer has checked its own working tree;
    /// this one is not consulted. Waits for the repository lock.
    pub fn reserve(&self, paths: Vec<String>, owner: &str, ttl: u64) -> Result<AgentLease> {
        let metadata = self.root.join(".synck");
        let _lock = acquire_lock(&metadata, true)?;
        agent_locks::reserve(
            &metadata,
            self.repo_id.as_str(),
            paths,
            owner,
            ttl,
            REMOTE_TREE,
        )
    }

    pub fn renew_reservation(&self, token: &str, ttl: u64) -> Result<()> {
        let metadata = self.root.join(".synck");
        let _lock = acquire_lock(&metadata, true)?;
        agent_locks::renew(&metadata, self.repo_id.as_str(), token, ttl)
    }

    pub fn release_reservation(&self, token: &str) -> Result<usize> {
        let metadata = self.root.join(".synck");
        let _lock = acquire_lock(&metadata, true)?;
        agent_locks::release(&metadata, self.repo_id.as_str(), token)
    }

    pub fn break_reservations(&self, paths: &[String]) -> Result<usize> {
        let metadata = self.root.join(".synck");
        let _lock = acquire_lock(&metadata, true)?;
        agent_locks::break_paths(&metadata, self.repo_id.as_str(), paths)
    }

    /// One page of published history; `None` when the request's position is
    /// not on this history. Takes no lock.
    pub async fn history(&self, request: &HistoryRequest) -> Result<Option<HistoryPage>> {
        request
            .validate()
            .map_err(|error| invalid(error.to_string()))?;
        self.storage.history_page(request).await.map_err(corrupt)
    }

    /// Several items' published histories, `POST /items/histories`. Takes no
    /// lock.
    pub async fn item_histories(
        &self,
        request: &ItemHistoriesRequest,
    ) -> Result<ItemHistoriesPage> {
        request
            .validate()
            .map_err(|error| invalid(error.to_string()))?;
        self.storage
            .item_histories_page(request)
            .await
            .map_err(corrupt)
    }

    /// Published commits, newest first, `POST /commits`. Blocking.
    pub fn commit_log(&self, request: &CommitLogRequest) -> Result<CommitLogPage> {
        request
            .validate()
            .map_err(|error| invalid(error.to_string()))?;
        self.storage.commit_log_page(request).map_err(corrupt)
    }
}

/// Collects an uploaded metadata object, refusing anything larger than one.
struct Bounded(Vec<u8>);

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        // An encrypted object's frame around the largest plain payload.
        if self.0.len() + bytes.len() > synck_vcs::metadata::MAX_METADATA_BYTES + 1024 {
            return Err(std::io::Error::other("too large for a metadata object"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
