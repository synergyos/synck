//! Held work: a clone made with `--hold` keeps its commits until `push`.
//!
//! A held clone has its own copy of the origin's history, made when it was
//! cloned; content objects stay in the origin. Its commits append to the copy,
//! so `status`, `log`, `diff` and `restore` see them like any other. `pull`
//! replays the origin's newer commits into the copy and `push` replays the held
//! ones into the origin. A commit ID hashes neither the commit's sequence nor
//! its parents, so a replayed commit keeps its ID.
//!
//! Held commits are proposals: the origin decides. When the origin changed an
//! item a held commit changes too, `pull` keeps the held commits before the
//! first such one and withdraws that one and every later one: it records them
//! as withdrawn saves (`withdrawn.rs`), takes them out of the copy and leaves
//! their changes in the working files as changes not yet committed, merged
//! with the origin's like any other. Committing the result makes new proposals.

use super::*;
use crate::history_install::ReplayConflict;
use synck_vcs::config::CoreConfig;
use synck_vcs::errors::CoreError;
use synck_vcs::repo::Repo;
use synck_vcs::storage::{Storage, StorageBackend as _};
use synck_vcs_sqlite::SqliteStorage;

pub(crate) const HELD_FILE: &str = "held.json";
/// Held commits taken out of the copy, until the working tree is based on
/// what remains.
const UNWIND_INTENT_NAME: &str = "unwind.json";
/// After reordering, the working files can be based on a tree that no longer
/// occurs at any sequence. Retain the unwind's old tree until checkout.
const REORDERED_CHECKOUT_BASE: &str = "reordered-checkout-base.json";
/// In the origin's `.synck`: one file per held clone naming the objects its
/// unpushed commits reference.
pub(crate) const PINS_DIRECTORY: &str = "pins";
const PAGE: usize = 256;
/// SQLite limits are signed.
const UNBOUNDED: usize = i64::MAX as usize;

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Held {
    /// The origin's commits through this sequence are in the copy.
    pub(crate) origin_seq: i64,
    /// The copy's commits through this sequence are in the origin.
    pub(crate) pushed_seq: i64,
    /// An HTTPS clone's verified position in the server's history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) remote: Option<synck_sync::Cursor>,
    /// Local commits beyond the contiguous prefix that the authority accepted.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(crate) confirmed: BTreeSet<CommitId>,
    /// Guards prepared with a pending local operation, keyed by its operation ID.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) subtree_guards: BTreeMap<String, Vec<SubtreeClosureGuard>>,
    /// Keep the server's content on demand instead of downloading it with history.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) on_demand: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Pin {
    pub(crate) clone: PathBuf,
    pub(crate) objects: BTreeSet<String>,
    /// Objects of withdrawn saves, kept until each expires.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) withdrawn: Vec<PinnedUntil>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PinnedUntil {
    pub(crate) until: DateTime<Utc>,
    pub(crate) objects: BTreeSet<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Unwind {
    commits: Vec<String>,
    baseline: i64,
    held: Held,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reorder: Option<ReorderedHistory>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ReorderedHistory {
    /// Absent until the replacement history is installed.
    publication: CommitId,
    /// Still needed after the history swap, until the working tree is updated.
    checkout_base: BTreeMap<String, CommittedNode>,
}

/// What a push sent.
#[derive(Debug, Default)]
pub struct PushOutcome {
    pub pushed: Vec<String>,
}

pub(crate) fn read_held(metadata: &Path) -> Result<Held> {
    let path = metadata.join(HELD_FILE);
    let file = crate::repository::open_regular_file_nofollow(&path)?;
    Ok(serde_json::from_reader(file)?)
}

pub(crate) fn write_held(metadata: &Path, held: &Held) -> Result<()> {
    let path = metadata
        .join("tmp")
        .join(format!("held-{}.tmp", Uuid::new_v4()));
    std::fs::write(&path, serde_json::to_vec(held)?).at("write", &path)?;
    crate::repository::sync_file(&path)?;
    crate::repository::replace_file(&path, &metadata.join(HELD_FILE))
        .at("publish held state", &path)?;
    sync_directory(metadata)
}

/// `pins/<SHA-256 of the clone's root>.json` in the origin's store.
pub(crate) fn pin_path(store: &Path, clone: &Path) -> PathBuf {
    let name = hex::encode(Sha256::digest(clone.as_os_str().as_encoded_bytes()));
    store.join(PINS_DIRECTORY).join(format!("{name}.json"))
}

fn core(storage: SqliteStorage) -> Repo {
    Repo::new(
        Storage::new(std::sync::Arc::new(storage)),
        CoreConfig::default(),
    )
}

/// A history at `path` with no commits yet, for commits to be replayed into.
pub(crate) async fn empty_history(path: PathBuf, repo_id: &RepoId) -> Result<SqliteStorage> {
    let storage = SqliteStorage::new(path);
    storage
        .init_schema()
        .await
        .map_err(|error| LocalError::Integrity(error.to_string()))?;
    storage
        .create_history(&synck_sync::RepositoryIdentity {
            repo_id: repo_id.clone(),
            generation: uuid::Uuid::now_v7(),
        })
        .map_err(|error| LocalError::Integrity(error.to_string()))?;
    storage
        .catch_up_state_index(repo_id)
        .await
        .map_err(|error| LocalError::Integrity(error.to_string()))?;
    Ok(storage)
}

/// Whether Core refused a commit because an item or ref moved on since its base.
pub fn is_conflict(error: &CoreError) -> bool {
    matches!(
        error,
        CoreError::BaseSeqMismatch { .. }
            | CoreError::RefBaseSeqMismatch { .. }
            | CoreError::SubtreeChanged { .. }
            | CoreError::StorageError(synck_vcs::errors::StorageError::UniqueViolation { .. })
    )
}

/// The proposal a stored commit was accepted from.
pub(crate) async fn stored_proposal(
    source: &Repo,
    repo_id: &RepoId,
    commit: &CommitRow,
) -> Result<(CommitProposal, Vec<RefEventProposal>)> {
    let count = usize::try_from(commit.event_count)
        .map_err(|_| LocalError::Integrity("negative commit event count".into()))?;
    let rows = source
        .list_commit_events(repo_id.clone(), commit.commit_id.clone(), count)
        .await?;
    proposal_from_rows(commit, rows)
}

/// The proposal `commit` was accepted from, given its stored events in order.
pub(crate) fn proposal_from_rows(
    commit: &CommitRow,
    rows: Vec<CommitEventRow>,
) -> Result<(CommitProposal, Vec<RefEventProposal>)> {
    let count = usize::try_from(commit.event_count)
        .map_err(|_| LocalError::Integrity("negative commit event count".into()))?;
    let mut events = Vec::new();
    let mut ref_events = Vec::new();
    for row in rows {
        match row {
            CommitEventRow::Item(row) => {
                let mut event = decode_event_proposal(&row.payload)
                    .map_err(|error| LocalError::Integrity(error.to_string()))?;
                if let (Some(reference), Some(metadata)) =
                    (event.set_metadata.as_mut(), row.metadata)
                {
                    reference
                        .resolve(metadata)
                        .map_err(|error| LocalError::Integrity(error.to_string()))?;
                }
                events.push(event);
            }
            CommitEventRow::Ref(row) => {
                let mut event = decode_ref_event_proposal(&row.payload)
                    .map_err(|error| LocalError::Integrity(error.to_string()))?;
                if let (Some(reference), Some(metadata)) =
                    (event.set_metadata.as_mut(), row.metadata)
                {
                    reference
                        .resolve(metadata)
                        .map_err(|error| LocalError::Integrity(error.to_string()))?;
                }
                ref_events.push(event);
            }
        }
    }
    if events.len() + ref_events.len() != count {
        return Err(LocalError::Integrity(format!(
            "commit {} has missing events",
            commit.commit_id
        )));
    }
    Ok((
        CommitProposal {
            author_id: commit.author_id.clone(),
            committer_id: commit.committer_id.clone(),
            message: commit.message.clone(),
            occurred_at: commit.occurred_at,
            // Retries are found by commit ID before appending.
            operation_id: Some(commit.commit_id.to_string()),
            events,
        },
        ref_events,
    ))
}

/// Append `source`'s commits after sequence `after` that `target` lacks, in
/// order and with their IDs. Returns the last source sequence replayed, or
/// the items of the first commit `target` cannot take.
async fn replay(
    source: &SqliteStorage,
    target: &SqliteStorage,
    repo_id: &RepoId,
    after: i64,
) -> Result<std::result::Result<i64, ReplayConflict>> {
    let mut last = after;
    loop {
        let commits = source
            .list_commits_by_repo_seq_readonly(repo_id, last + 1, None, PAGE)
            .await?;
        let done = commits.len() < PAGE;
        for commit in commits {
            let seq = commit
                .repo_seq
                .ok_or_else(|| LocalError::Integrity("unsequenced commit in history".into()))?;
            if target
                .get_commit_readonly(repo_id, &commit.commit_id)
                .await?
                .is_none()
            {
                if let Err(items) = crate::history_install::install(
                    target,
                    &commit,
                    Some(commit.commit_id.to_string()),
                    crate::history_install::stored_pages(source, &commit),
                )
                .await?
                {
                    return Ok(Err(items));
                }
            }
            last = seq;
        }
        if done {
            return Ok(Ok(last));
        }
    }
}

impl Repository {
    fn origin_core(&self) -> Repo {
        core(self.origin_storage())
    }

    /// Paths of `items` at this clone's HEAD, for a conflict report.
    pub(crate) async fn item_paths(&self, items: &[ItemId]) -> Result<Vec<String>> {
        let items: HashSet<&ItemId> = items.iter().collect();
        let mut found = HashSet::new();
        let mut paths = Vec::new();
        // Items a held commit deleted have their path in the history before
        // it. Before the first commit, at genesis, the tree is empty.
        let before = read_held(self.metadata_path())?.pushed_seq;
        let mut trees = vec![self.build_committed_tree(true).await?];
        if before > 0 {
            trees.push(self.selected_tree_at(before).await?);
        }
        for tree in trees {
            for (path, node) in tree {
                if items.contains(&node.item_id) && found.insert(node.item_id.clone()) {
                    paths.push(path);
                }
            }
        }
        if paths.is_empty() {
            paths = items.iter().map(|item_id| item_id.to_string()).collect();
        }
        paths.sort();
        Ok(paths)
    }

    /// Replay the origin's newer commits into this held clone's history, or
    /// return the items of the first one it cannot take. The working files
    /// take them in afterwards, as in any pull.
    pub(super) async fn take_in_origin(&self) -> Result<std::result::Result<(), ReplayConflict>> {
        let mut held = read_held(self.metadata_path())?;
        let head = self.head_repo_seq()?;
        let last = match replay(
            &self.origin_storage(),
            self.storage(),
            self.repository_id(),
            held.origin_seq,
        )
        .await?
        {
            Ok(last) => last,
            Err(items) => return Ok(Err(items)),
        };
        // Sequenced but not yet in the working files: the pull writes them.
        if self.head_repo_seq()? != head {
            self.leave_head();
            self.recover_current().await?;
        }
        if last != held.origin_seq {
            held.origin_seq = last;
            write_held(self.metadata_path(), &held)?;
        }
        Ok(Ok(()))
    }

    // Keep the exact proposal guards before the commit can become pending.
    // They do not belong to the commit header or its history envelopes.
    pub(super) fn keep_remote_guards(
        &self,
        operation_id: &str,
        guards: &[SubtreeClosureGuard],
    ) -> Result<()> {
        if self.remote().is_none() {
            return Ok(());
        }
        let mut held = read_held(self.metadata_path())?;
        if (guards.is_empty() && !held.subtree_guards.contains_key(operation_id))
            || self.operation_commit_id(operation_id)?.is_some()
        {
            return Ok(());
        }
        if guards.is_empty() {
            held.subtree_guards.remove(operation_id);
        } else {
            held.subtree_guards
                .insert(operation_id.into(), guards.to_vec());
        }
        write_held(self.metadata_path(), &held)
    }

    /// Withdraw the conflicting held commit and its suffix until the origin's
    /// newer commits replay. Return the labels of the withdrawn saves.
    pub(super) async fn withdraw_held(&self, mut conflict: ReplayConflict) -> Result<Vec<String>> {
        let mut labels = Vec::new();
        loop {
            let commits = self.held_commits().await?.unwrap_or_default();
            if commits.is_empty() {
                return Err(LocalError::Integrity(
                    "the origin's history does not replay without held commits".into(),
                ));
            }
            let conflicting: HashSet<&ItemId> = conflict.items().iter().collect();
            let mut first_conflicting = None;
            for (index, commit_id) in commits.iter().enumerate() {
                let commit_id = CommitId::parse(commit_id)
                    .map_err(|error| LocalError::Integrity(error.to_string()))?;
                let mut found = false;
                let mut parent_live = None;
                self.storage().visit_commit_events(
                    self.repository_id(), &commit_id, 0, i64::MAX as usize, false,
                    |row| {
                        let CommitEventRow::Item(event) = row else {
                            return Ok::<_, LocalError>(true);
                        };
                        if !conflicting.contains(&event.item_id) {
                            return Ok(true);
                        }
                        if matches!(&conflict, ReplayConflict::Items(_)) {
                            found = true;
                            return Ok(false);
                        }
                        let proposal = decode_event_proposal(&event.payload)
                            .map_err(|error| LocalError::Integrity(error.to_string()))?;
                        if proposal.set_tombstoned == Some(true) {
                            parent_live = Some(false);
                            return Ok(false);
                        }
                        if let Some(in_trash) = proposal.set_in_trash {
                            parent_live = Some(!in_trash);
                        }
                        Ok(true)
                    },
                )?;
                if found {
                    first_conflicting = Some(index);
                    break;
                }
                // Only the deletion after the last restore still blocks replay.
                match parent_live {
                    Some(false) => {
                        first_conflicting.get_or_insert(index);
                    }
                    Some(true) => first_conflicting = None,
                    None => {}
                }
            }
            let keep = first_conflicting.unwrap_or(commits.len() - 1);
            labels.extend(self.unwind_held(&commits[keep..], keep > 0).await?);
            match self.take_in_items().await? {
                Ok(()) => return Ok(labels),
                Err(next) => conflict = next,
            }
        }
    }

    /// Record `withdrawn`, the last of the held commits, and take them out of
    /// this clone's history copy, leaving their changes in the working files,
    /// which are then based on the copy without them. `keeps` says whether
    /// held commits remain before them.
    pub(crate) async fn unwind_held(
        &self,
        withdrawn: &[String],
        keeps: bool,
    ) -> Result<Vec<String>> {
        let skip: HashSet<&str> = withdrawn.iter().map(String::as_str).collect();
        let held_ids: HashSet<String> = self
            .held_commits()
            .await?
            .unwrap_or_default()
            .into_iter()
            .collect();
        let saves = self.build_withdrawn(withdrawn).await?;
        let repo_id = self.repository_id();
        let directory = self
            .metadata_path()
            .join("tmp")
            .join(format!("unwind-{}", Uuid::new_v4()));
        std::fs::create_dir(&directory).at("create", &directory)?;
        let result = async {
            let storage = empty_history(directory.join("repository.sqlite3"), repo_id).await?;
            let old_baseline = self.baseline();
            let mut baseline = None;
            let mut from = 1;
            loop {
                let page = self
                    .core()
                    .list_commits_by_repo_seq(repo_id.clone(), from, None, PAGE)
                    .await?;
                let done = page.len() < PAGE;
                for commit in page {
                    let seq = commit.repo_seq.ok_or_else(|| {
                        LocalError::Integrity("unsequenced commit in history".into())
                    })?;
                    from = seq + 1;
                    if seq > old_baseline && baseline.is_none() {
                        baseline = Some(crate::repository::head_repo_seq(&storage, repo_id)?);
                    }
                    if skip.contains(commit.commit_id.as_str()) {
                        continue;
                    }
                    let operation_id = if held_ids.contains(commit.commit_id.as_str()) {
                        // Kept as made: an HTTPS clone tells a sent commit by
                        // an operation ID equal to its commit ID.
                        self.commit_operation_id(&commit.commit_id)?
                    } else {
                        commit.commit_id.to_string()
                    };
                    if crate::history_install::install(
                        &storage,
                        &commit,
                        Some(operation_id),
                        crate::history_install::stored_pages(self.storage(), &commit),
                    )
                    .await?
                    .is_err()
                    {
                        return Err(LocalError::Integrity(format!(
                            "commit {} does not replay without the withdrawn commits",
                            commit.commit_id
                        )));
                    }
                }
                if done {
                    break;
                }
            }
            let head = crate::repository::head_repo_seq(&storage, repo_id)?;
            let mut held = read_held(self.metadata_path())?;
            if keeps {
                if !held.subtree_guards.is_empty() {
                    for id in withdrawn {
                        let id = CommitId::parse(id)
                            .map_err(|err| LocalError::Integrity(err.to_string()))?;
                        held.subtree_guards.remove(&self.commit_operation_id(&id)?);
                    }
                }
            } else {
                held.pushed_seq = head;
                held.confirmed.clear();
                held.subtree_guards.clear();
            }
            let unwind = Unwind {
                commits: withdrawn.to_vec(),
                baseline: baseline.unwrap_or(head),
                held,
                reorder: None,
            };
            let labels = self.install_unwind(&storage, &unwind, saves)?;
            Ok((unwind, labels))
        }
        .await;
        let _ = std::fs::remove_dir_all(&directory);
        let (unwind, labels) = result?;
        self.finish_unwind(&unwind).await?;
        self.recover_current().await?;
        if self.remote().is_none() {
            self.pin_held_objects(&[]).await?;
        }
        Ok(labels)
    }

    pub(crate) async fn install_reordered_history(
        &self,
        storage: &SqliteStorage,
        held: Held,
        publication: CommitId,
        baseline: i64,
    ) -> Result<()> {
        let checkout_base = if self.baseline() == 0 {
            BTreeMap::new()
        } else {
            self.committed_tree().await?
        };
        let unwind = Unwind {
            commits: Vec::new(),
            baseline,
            held,
            reorder: Some(ReorderedHistory {
                publication,
                checkout_base,
            }),
        };
        self.install_unwind(storage, &unwind, Vec::new())?;
        self.finish_unwind(&unwind).await?;
        self.recover_current().await
    }

    fn install_unwind(
        &self,
        storage: &SqliteStorage,
        unwind: &Unwind,
        saves: Vec<WithdrawnSave>,
    ) -> Result<Vec<String>> {
        let source = rusqlite::Connection::open(storage.path())?;
        source.query_row("PRAGMA journal_mode=WAL", [], |_| Ok(()))?;
        self.write_json_intent(UNWIND_INTENT_NAME, "unwind", unwind)?;
        // Record the saves before replacing the copy. Recovery forgets them
        // if the original copy is still in place.
        let labels = if saves.is_empty() {
            Vec::new()
        } else {
            self.add_withdrawn(saves)?
        };
        // Connections held by this process see the replacement on their next query.
        let mut destination = rusqlite::Connection::open(self.storage().path())?;
        let step = rusqlite::backup::Backup::new(&source, &mut destination)?.step(-1)?;
        if step != rusqlite::backup::StepResult::Done {
            return Err(LocalError::Integrity(format!(
                "history copy was not replaced: {step:?}"
            )));
        }
        Ok(labels)
    }

    /// Base the working tree on the copy without the held commits. The file
    /// projection and the historical state index are rebuilt from the new copy
    /// at their next use: both still describe the withdrawn commits, whose
    /// sequences incoming commits now take.
    async fn finish_unwind(&self, unwind: &Unwind) -> Result<()> {
        write_held(self.metadata_path(), &unwind.held)?;
        // The intent is cleared after this, so the reset must reach disk.
        let projection = self.local_db().open_writable()?;
        projection.pragma_update(None, "synchronous", "FULL")?;
        projection.execute("DELETE FROM local_projection_state", [])?;
        self.storage()
            .state_index_store(self.repository_id().clone())
            .map_err(|error| LocalError::Integrity(error.to_string()))?
            .remove_head()
            .await
            .map_err(|error| LocalError::Integrity(error.to_string()))?;
        self.reset_baseline(unwind.baseline)?;
        if unwind.reorder.is_none() {
            return self.clear_intent(UNWIND_INTENT_NAME);
        }
        let intent = self.metadata_path().join(UNWIND_INTENT_NAME);
        let base = self.metadata_path().join(REORDERED_CHECKOUT_BASE);
        crate::repository::replace_file(&intent, &base).at("publish checkout base", &base)?;
        sync_directory(self.metadata_path())
    }

    /// Finish an unwind cut short, before anything reads the projection.
    /// While a held commit is still in the copy, the copy was not replaced.
    pub(crate) async fn recover_pending_unwind(&self) -> Result<()> {
        let Some(unwind) = self.read_json_intent::<Unwind>(UNWIND_INTENT_NAME, "unwind")? else {
            return Ok(());
        };
        if let Some(reorder) = &unwind.reorder
            && self
                .core()
                .get_commit(self.repository_id().clone(), reorder.publication.clone())
                .await?
                .is_none()
        {
            return self.clear_intent(UNWIND_INTENT_NAME);
        }
        for commit_id in &unwind.commits {
            let commit_id = CommitId::parse(commit_id)
                .map_err(|error| LocalError::Integrity(error.to_string()))?;
            if self
                .core()
                .get_commit(self.repository_id().clone(), commit_id)
                .await?
                .is_some()
            {
                self.forget_withdrawn(&unwind.commits)?;
                return self.clear_intent(UNWIND_INTENT_NAME);
            }
        }
        self.finish_unwind(&unwind).await
    }

    pub(crate) fn reordered_checkout_base(
        &self,
    ) -> Result<Option<BTreeMap<String, CommittedNode>>> {
        Ok(self
            .read_json_intent::<Unwind>(REORDERED_CHECKOUT_BASE, "checkout base")?
            .filter(|unwind| unwind.baseline == self.baseline())
            .and_then(|unwind| unwind.reorder)
            .map(|reorder| reorder.checkout_base))
    }

    pub(crate) fn has_reordered_checkout_base(&self) -> Result<bool> {
        let path = self.metadata_path().join(REORDERED_CHECKOUT_BASE);
        path.try_exists().at("inspect checkout base", &path)
    }

    pub(crate) fn clear_reordered_checkout_base(&self) -> Result<()> {
        if self.has_reordered_checkout_base()? {
            self.clear_intent(REORDERED_CHECKOUT_BASE)?;
        }
        Ok(())
    }

    /// A held clone's commits that the origin does not have, oldest first;
    /// `None` in any other working tree.
    pub async fn held_commits(&self) -> Result<Option<Vec<String>>> {
        if !self.held() {
            return Ok(None);
        }
        let held = read_held(self.metadata_path())?;
        let origin = self.origin_core();
        let repo_id = self.repository_id();
        let mut commits = Vec::new();
        let mut from = held.pushed_seq + 1;
        loop {
            let page = self
                .core()
                .list_commits_by_repo_seq(repo_id.clone(), from, None, PAGE)
                .await?;
            let done = page.len() < PAGE;
            for commit in page {
                from = commit.repo_seq.unwrap_or(from) + 1;
                let sent = if self.remote().is_some() {
                    // Commits taken in from the server were appended with
                    // their commit ID as operation ID; local ones never are.
                    held.confirmed.contains(&commit.commit_id)
                        || self
                            .core()
                            .get_commit_by_operation_id(repo_id.clone(), commit.commit_id.as_str())
                            .await?
                            .is_some_and(|replayed| replayed.commit_id == commit.commit_id)
                } else {
                    origin
                        .get_commit(repo_id.clone(), commit.commit_id.clone())
                        .await?
                        .is_some()
                };
                if !sent {
                    commits.push(commit.commit_id.to_string());
                }
            }
            if done {
                return Ok(Some(commits));
            }
        }
    }

    /// Send the held commits to the origin, oldest first, after taking in the
    /// origin's newer ones. Each keeps its commit ID.
    pub async fn push(&self) -> Result<PushOutcome> {
        if !self.held() {
            return Ok(PushOutcome::default());
        }
        if self.remote().is_some() {
            return self.push_remote().await;
        }
        let pulled = self.pull().await?;
        if !pulled.unwound.is_empty() {
            return Err(LocalError::HeldMerged {
                paths: pulled.unwound,
                withdrawn: pulled.withdrawn,
            });
        }
        let pushed = self.held_commits().await?.unwrap_or_default();
        // A reservation from any working tree refuses these commits as it
        // would have refused them unheld.
        let mut items = Vec::new();
        for commit_id in &pushed {
            let commit_id = CommitId::parse(commit_id)
                .map_err(|error| LocalError::Integrity(error.to_string()))?;
            for event in self
                .core()
                .list_events_for_commit(self.repository_id().clone(), commit_id, UNBOUNDED)
                .await?
            {
                items.push(event.item_id);
            }
        }
        if !items.is_empty() {
            let paths = self.item_paths(&items).await?;
            self.guard_agent_paths(&paths.iter().map(String::as_str).collect::<Vec<_>>())?;
        }
        let mut held = read_held(self.metadata_path())?;
        let origin = self.origin_storage();
        // The origin's lock is held, so nothing has reached it since the pull.
        if let Err(conflict) = replay(
            self.storage(),
            &origin,
            self.repository_id(),
            held.pushed_seq,
        )
        .await?
        {
            return Err(LocalError::HeldConflict {
                paths: self.item_paths(conflict.items()).await?,
            });
        }
        held.pushed_seq = self.head_repo_seq()?;
        held.origin_seq =
            crate::repository::head_repo_seq(&self.origin_storage(), self.repository_id())?;
        write_held(self.metadata_path(), &held)?;
        self.pin_held_objects(&[]).await?;
        Ok(PushOutcome { pushed })
    }

    /// Objects of held commits are in the origin's store, which `gc` empties
    /// of everything its own history does not reference. Pin them, and
    /// `extra` about to be committed, before the commit that uses them.
    pub(super) async fn pin_held_objects(&self, extra: &[&ObjectId]) -> Result<()> {
        let held = read_held(self.metadata_path())?;
        let mut objects: BTreeSet<String> = extra
            .iter()
            .map(|id| id.as_str()[7..].to_string())
            .collect();
        let mut cursor = Some(RepoEventCursor {
            repo_seq: held.pushed_seq,
            commit_event_idx: i32::MAX,
        });
        loop {
            let page = self
                .core()
                .list_repo_commit_events(self.repository_id().clone(), cursor.clone(), PAGE)
                .await?;
            let done = page.len() < PAGE;
            for row in &page {
                let references = synck_items::references::commit_event_references(row)
                    .map_err(|error| LocalError::Integrity(error.to_string()))?;
                objects.extend(
                    references
                        .objects
                        .iter()
                        .map(|id| id.as_str()[7..].to_string()),
                );
                cursor = Some(RepoEventCursor {
                    repo_seq: row.repo_seq().unwrap_or(i64::MAX),
                    commit_event_idx: row.commit_event_idx(),
                });
            }
            if done {
                break;
            }
        }
        if self
            .held_commits()
            .await?
            .is_none_or(|commits| commits.is_empty())
            && extra.is_empty()
        {
            objects.clear();
        }
        let withdrawn = self.withdrawn_pins()?;
        let path = pin_path(self.store_path(), self.root_path());
        if objects.is_empty() && withdrawn.is_empty() {
            return match std::fs::remove_file(&path) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(LocalError::Io {
                    action: "remove held-object pin",
                    path,
                    source: error,
                }),
                _ => Ok(()),
            };
        }
        let pins = self.store_path().join(PINS_DIRECTORY);
        match std::fs::create_dir(&pins) {
            Err(error) if error.kind() != std::io::ErrorKind::AlreadyExists => {
                return Err(LocalError::Io {
                    action: "create pins directory",
                    path: pins,
                    source: error,
                });
            }
            _ => {}
        }
        let pin = Pin {
            clone: self.root_path().to_path_buf(),
            objects,
            withdrawn,
        };
        let temporary = self
            .store_path()
            .join("tmp")
            .join(format!("pin-{}.tmp", Uuid::new_v4()));
        std::fs::write(&temporary, serde_json::to_vec(&pin)?).at("write", &temporary)?;
        crate::repository::sync_file(&temporary)?;
        crate::repository::replace_file(&temporary, &path).at("publish held-object pin", &path)?;
        sync_directory(&pins)
    }
}
