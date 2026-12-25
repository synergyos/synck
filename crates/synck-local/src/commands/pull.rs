//! `synck pull`: bring commits made from other working trees into this one.
//!
//! A working tree is based on one repository sequence, its baseline. Pull
//! compares three trees: the baseline's, HEAD's and the working files. An item
//! changed only in history is written; an item changed only here is left
//! alone. A file whose content changed on both sides is merged: text
//! three-way, with conflict markers where both sides changed the same lines;
//! anything else keeps this tree's version and writes the repository's beside
//! it as `<name>.~theirs.<ext>` (`crate::merge`). Then the baseline is HEAD,
//! and merged files are changes here like any other. Any other change on both
//! sides, such as a move against an edit, is reported and nothing is written.
//!
//! `conflicts.json` records each merge before its file is written, so a pull
//! repeated after an interruption keeps the merged file instead of merging it
//! again. Clean merges are dropped when the pull completes; conflicted ones
//! stay until `synck resolve`, and `commit` refuses to run while any do.

use super::*;
use crate::comparison::{FileBytes, TEXT_DIFF_MAX_BYTES};
use crate::history_install::ReplayConflict;
use crate::merge::{Decision, decide};

pub(super) const PULL_INTENT_VERSION: u32 = 1;
pub(super) const PULL_INTENT_NAME: &str = "pull.json";
pub(super) const PULL_STAGE_NAME: &str = "pull-stage";
pub(super) const CONFLICTS_FILE: &str = "conflicts.json";

/// A file a pull merged.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Merged {
    pub(crate) path: String,
    pub(crate) item_id: ItemId,
    /// The repository's head of the item that this merge took in.
    pub(crate) head_seq: i64,
    /// SHA-256 of the working file as the merge left it.
    pub(crate) digest: String,
    /// Where the repository's version was written, when the file is not text.
    pub(crate) theirs: Option<String>,
    /// Both sides changed the same lines, or the file is not text.
    pub(crate) conflicted: bool,
    /// With `theirs`: the version both sides changed, unless both added it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) base: Option<MergeBase>,
}

/// The content both sides of a merge started from.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MergeBase {
    pub(crate) blob_id: ObjectId,
    pub(crate) size: i64,
}

/// The version both sides of a file kept twice started from. While an earlier
/// conflict of the file is unresolved, the local version never took in what
/// that pull brought, so its base stays.
pub(crate) fn merge_base(
    records: &[Merged],
    item_id: &ItemId,
    base: Option<&CommittedNode>,
) -> Option<MergeBase> {
    match records
        .iter()
        .find(|record| record.item_id == *item_id && record.theirs.is_some())
    {
        Some(unresolved) => unresolved.base.clone(),
        None => base.and_then(|node| {
            Some(MergeBase {
                blob_id: node.blob_id.clone()?,
                size: node.size?,
            })
        }),
    }
}

/// The version both sides of the unresolved conflict at `path` started from.
pub(crate) fn conflict_base(metadata: &Path, path: &str) -> Result<MergeBase> {
    let record = read_conflicts(metadata)?
        .into_iter()
        .find(|record| record.path == path && record.theirs.is_some())
        .ok_or_else(|| {
            LocalError::Invalid(format!("no conflict at {path} that kept both versions"))
        })?;
    record.base.ok_or_else(|| {
        LocalError::Invalid(format!("{path} has no earlier version both sides changed"))
    })
}

/// An unresolved conflict, for `status`.
#[derive(Debug, Serialize)]
pub struct Conflict {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub theirs: Option<String>,
    /// With `theirs`: the content both sides changed, which `export --base`
    /// writes. Absent when both sides added the file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_blob_id: Option<ObjectId>,
}

impl From<Merged> for Conflict {
    fn from(record: Merged) -> Self {
        Self {
            path: record.path,
            theirs: record.theirs,
            base_blob_id: record.base.map(|base| base.blob_id),
        }
    }
}

enum Resolution {
    Text { bytes: Vec<u8>, conflicted: bool },
    Both { theirs: String },
}

pub(crate) struct PullPlan {
    pub(crate) items: Vec<RevertIntentItem>,
    pub(crate) merges: Vec<String>,
    pub(crate) conflicts: Vec<String>,
}

pub(crate) fn read_conflicts(metadata: &Path) -> Result<Vec<Merged>> {
    let path = metadata.join(CONFLICTS_FILE);
    match std::fs::read(&path) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(source) => Err(LocalError::Io {
            action: "read",
            path,
            source,
        }),
    }
}

pub(crate) fn write_conflicts(metadata: &Path, records: &[Merged]) -> Result<()> {
    let target = metadata.join(CONFLICTS_FILE);
    if records.is_empty() {
        return match std::fs::remove_file(&target) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(LocalError::Io {
                action: "remove",
                path: target,
                source: error,
            }),
            _ => sync_directory(metadata),
        };
    }
    let path = metadata
        .join("tmp")
        .join(format!("conflicts-{}.tmp", Uuid::new_v4()));
    std::fs::write(&path, serde_json::to_vec(records)?).at("write", &path)?;
    crate::repository::sync_file(&path)?;
    crate::repository::replace_file(&path, &target).at("publish conflicts", &target)?;
    sync_directory(metadata)
}

fn text(path: &str, bytes: FileBytes) -> Option<String> {
    match bytes {
        FileBytes::Bytes(bytes) => crate::merge::text(path, bytes),
        FileBytes::TooLarge => None,
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PullIntent {
    pub(super) version: u32,
    pub(super) baseline: i64,
    pub(super) target_repo_seq: i64,
    pub(super) items: Vec<RevertIntentItem>,
}

/// What a pull wrote.
#[derive(Debug, Default, Eq, PartialEq)]
pub struct PullOutcome {
    pub from_repo_seq: i64,
    pub to_repo_seq: i64,
    /// Working paths written, moved or merged; a file left with conflicts
    /// is only in `conflicts`.
    pub updated: Vec<String>,
    /// Working paths removed: deleted in the repository or, in a server
    /// checkout, no longer served.
    pub removed: Vec<String>,
    /// Files left with conflicts to resolve.
    pub conflicts: Vec<String>,
    /// Paths that held commits changed and the origin changed too: the held
    /// commits were taken back into the working files and merged.
    pub unwound: Vec<String>,
    /// Labels of the held commits this pull withdrew.
    pub withdrawn: Vec<String>,
    /// Server checkouts: working paths kept, as local additions, although
    /// the server no longer serves their items, because they hold local
    /// changes.
    pub kept: Vec<String>,
    /// Server checkouts: checked-out paths the server no longer serves,
    /// which the checkout stops following.
    pub lost: Vec<String>,
}

/// The working paths a pull's `items` and `merges` write, as `updated` and
/// `removed`: an item not live after the pull is removed. A file left with
/// conflicts is in neither.
pub(crate) fn pulled_paths(
    items: &[RevertIntentItem],
    merges: &[String],
    conflicts: &[String],
) -> (Vec<String>, Vec<String>) {
    let mut updated = BTreeSet::new();
    let mut removed = BTreeSet::new();
    for item in items {
        match item.before.as_ref().filter(|state| state.live) {
            Some(state) => updated.insert(state.path.clone()),
            None => removed.insert(item.after.path.clone()),
        };
    }
    updated.extend(merges.iter().cloned());
    updated.retain(|path| !conflicts.contains(path));
    (updated.into_iter().collect(), removed.into_iter().collect())
}

fn item_states(
    tree: &BTreeMap<String, CommittedNode>,
) -> Result<HashMap<ItemId, (&String, RevertItemState)>> {
    tree.iter()
        .map(|(path, node)| {
            Ok((
                node.item_id.clone(),
                (path, committed_restore_state(path, node, tree)?),
            ))
        })
        .collect()
}

fn same_state(left: Option<&RevertItemState>, right: Option<&RevertItemState>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => same_revert_value(left, right),
        _ => false,
    }
}

fn under(path: &str, ancestor: &str) -> bool {
    path.strip_prefix(ancestor)
        .is_some_and(|rest| rest.starts_with('/'))
}

/// The writes that take `working` from `base` to `head` without touching a
/// local change, the files to merge when `merge` is set, and every other path
/// changed on both sides. Items in `settled` were merged already.
pub(crate) fn plan_pull(
    base: &BTreeMap<String, CommittedNode>,
    head: &BTreeMap<String, CommittedNode>,
    working: &BTreeMap<String, WorkingNode>,
    working_ids: &HashMap<String, ItemId>,
    merge: bool,
    settled: &HashSet<ItemId>,
) -> Result<PullPlan> {
    let base_states = item_states(base)?;
    let head_states = item_states(head)?;
    let local = build_worktree_restore_items(base, working, working_ids)?;
    let local_ids: HashSet<&ItemId> = local
        .iter()
        .filter(|item| item.before.is_some())
        .map(|item| &item.item_id)
        .collect();
    // Working paths this pull must not move or remove: local changes and additions.
    let local_paths: Vec<&str> = local
        .iter()
        .filter(|item| item.after.live)
        .map(|item| item.after.path.as_str())
        .collect();
    let incoming: HashSet<&ItemId> = base_states
        .keys()
        .chain(head_states.keys())
        .filter(|item_id| {
            !same_state(
                base_states.get(*item_id).map(|(_, state)| state),
                head_states.get(*item_id).map(|(_, state)| state),
            )
        })
        .collect();

    let head_ids = target_working_ids(head, working_ids.clone());
    let mut conflicts = BTreeSet::new();
    let mut merges = Vec::new();
    let mut items = Vec::new();
    for item in build_worktree_restore_items(head, working, &head_ids)? {
        if item.before.is_some() {
            if !incoming.contains(&item.item_id) || settled.contains(&item.item_id) {
                continue;
            }
            let before = item.before.as_ref().expect("checked");
            let path = &before.path;
            let file = item.item_type == "FILE";
            if local_ids.contains(&item.item_id) {
                // Content changed on both sides, in place: merge it.
                let base_path = base_states
                    .get(&item.item_id)
                    .map(|(path, _)| path.as_str());
                if merge
                    && decide(
                        file,
                        base_path,
                        before.live.then_some(path.as_str()),
                        item.after.live.then_some(item.after.path.as_str()),
                    ) == Decision::Merge
                {
                    merges.push(path.clone());
                } else {
                    conflicts.insert(item.after.path.clone());
                }
                continue;
            }
            // Added here too: nothing to write if the same, else merge it.
            if !item.after.live
                && !working_ids.contains_key(path)
                && let Some(node) = working.get(path)
            {
                if !working_restore_state(path, node, before.head_seq, &head_ids)
                    .is_ok_and(|local| same_revert_value(&local, before))
                {
                    let file = file && node.kind == NodeKind::File;
                    if merge
                        && decide(file, None, Some(path.as_str()), Some(path.as_str()))
                            == Decision::Merge
                    {
                        merges.push(path.clone());
                    } else {
                        conflicts.insert(path.clone());
                    }
                }
                continue;
            }
            // Its new place must not hold or sit inside a local change.
            if let Some(local) = local_paths
                .iter()
                .find(|local| **local != item.after.path && (*local == path || under(path, local)))
            {
                conflicts.insert((*local).to_string());
                continue;
            }
            items.push(item);
            continue;
        }
        // A working path HEAD lacks: a local addition, or an item HEAD deleted.
        let Some(item_id) = working_ids.get(&item.after.path) else {
            continue;
        };
        if !incoming.contains(item_id) {
            continue;
        }
        if local_ids.contains(item_id) {
            conflicts.insert(item.after.path.clone());
            continue;
        }
        if let Some(local) = local_paths
            .iter()
            .find(|local| under(local, &item.after.path))
        {
            conflicts.insert((*local).to_string());
            continue;
        }
        items.push(item);
    }
    // Each written item needs its folder: in place already, or written too.
    // A folder moved or deleted here leaves history's addition no place.
    let targets: HashSet<&str> = items
        .iter()
        .filter_map(|item| item.before.as_ref().filter(|state| state.live))
        .map(|state| state.path.as_str())
        .collect();
    for state in items
        .iter()
        .filter_map(|item| item.before.as_ref().filter(|state| state.live))
    {
        if let Some((parent, _)) = state.path.rsplit_once('/')
            && !targets.contains(parent)
            && working_ids.get(parent) != head.get(parent).map(|node| &node.item_id)
        {
            // Name the folder deleted here: recreating it is the fix.
            conflicts.insert(if working.contains_key(parent) {
                state.path.clone()
            } else {
                parent.to_string()
            });
        }
    }
    items.sort_by(|left, right| left.item_id.cmp(&right.item_id));
    Ok(PullPlan {
        items,
        merges,
        conflicts: conflicts.into_iter().collect(),
    })
}

impl Repository {
    /// Bring this working tree to HEAD, keeping every local change and
    /// merging files changed on both sides.
    pub async fn pull(&self) -> Result<PullOutcome> {
        self.pull_with(true).await
    }

    /// Writers build on HEAD. A working tree that is behind takes in the other
    /// working trees' commits first, or stops at an item changed on both sides:
    /// merging is for `pull`, where the result is looked at before a commit.
    pub(crate) async fn pull_if_behind(&self) -> Result<()> {
        // An HTTPS clone that sends at once builds on the server's HEAD when
        // it can reach it, and on its own when it cannot.
        if self.sends_at_once() {
            if self.has_reordered_checkout_base()? {
                self.pull_with(false).await?;
            }
            match self.take_in_remote().await {
                Err(LocalError::Unreachable(_)) => {}
                result => result?,
            }
        }
        if !self.at_head() {
            self.pull_with(false).await?;
        }
        Ok(())
    }

    async fn pull_with(&self, merge: bool) -> Result<PullOutcome> {
        self.guard_agent_all()?;
        self.recover_pending_pull().await?;
        // Complete a reordered checkout before new history can withdraw more
        // pending work and change the base of an unfinished checkout.
        let checkout = if self.remote().is_some() && self.has_reordered_checkout_base()? {
            Some(self.pull_worktree(merge, Vec::new(), Vec::new()).await?)
        } else {
            None
        };
        let mut unwound = Vec::new();
        let mut withdrawn = Vec::new();
        // A writer's own fetch from a server is in `pull_if_behind`.
        if self.held() && (merge || self.remote().is_none()) {
            if let Err(conflict) = self.take_in_items().await? {
                if !merge {
                    return Err(LocalError::HeldConflict {
                        paths: self.item_paths(conflict.items()).await?,
                    });
                }
                if self.remote().is_some()
                    && let Some((paths, labels)) = self.repair_remote_order().await?
                {
                    unwound = paths;
                    withdrawn = labels;
                } else {
                    unwound = self.item_paths(conflict.items()).await?;
                    withdrawn = self.withdraw_held(conflict).await?;
                }
            }
        }
        let mut pulled = self.pull_worktree(merge, unwound, withdrawn).await?;
        if let Some(checkout) = checkout {
            pulled.from_repo_seq = checkout.from_repo_seq;
            for (paths, more) in [
                (&mut pulled.updated, checkout.updated),
                (&mut pulled.removed, checkout.removed),
            ] {
                paths.extend(more);
                paths.sort_unstable();
                paths.dedup();
            }
        }
        Ok(pulled)
    }

    async fn pull_worktree(
        &self,
        merge: bool,
        unwound: Vec<String>,
        withdrawn: Vec<String>,
    ) -> Result<PullOutcome> {
        let from = self.baseline();
        if self.at_head() {
            return Ok(PullOutcome {
                from_repo_seq: from,
                to_repo_seq: from,
                conflicts: self
                    .conflicts()?
                    .into_iter()
                    .map(|conflict| conflict.path)
                    .collect(),
                unwound,
                withdrawn,
                ..PullOutcome::default()
            });
        }
        let (base, working, _, working_ids) = self.changes().await?;
        let head = self.build_committed_tree(true).await?;
        let target = self.head_repo_seq()?;
        let mut records = read_conflicts(self.metadata_path())?;
        let settled: HashSet<ItemId> = records
            .iter()
            .filter(|record| {
                head.get(&record.path).is_some_and(|node| {
                    node.item_id == record.item_id && node.head_seq == record.head_seq
                }) && working
                    .get(&record.path)
                    .and_then(|node| node.digest_hex.as_deref())
                    == Some(record.digest.as_str())
            })
            .map(|record| record.item_id.clone())
            .collect();
        let plan = plan_pull(&base, &head, &working, &working_ids, merge, &settled)?;
        if !plan.conflicts.is_empty() {
            return Err(if merge {
                LocalError::CannotMerge {
                    paths: plan.conflicts,
                }
            } else {
                LocalError::ChangedOnBothSides {
                    paths: plan.conflicts,
                }
            });
        }
        let items = plan.items;
        self.ensure_content(plan.merges.iter().filter_map(|path| {
            Some((
                head[path].blob_id.as_ref()?,
                path.as_str(),
                head[path].size? as u64,
            ))
        }))?;
        reject_ignored_restore_descendants(self.root(), &head, &items, &working)?;
        self.validate_inverse_objects(&items)?;
        self.validate_inverse_destinations(&items)?;

        // Merge before anything else moves: a merged file is then a change
        // here, which the rest of the pull keeps.
        let mut resolutions = Vec::with_capacity(plan.merges.len());
        for path in &plan.merges {
            let theirs = &head[path];
            let resolution = self.resolve_both(path, base.get(path), theirs, &working[path])?;
            let (digest, theirs_path, conflicted) = match &resolution {
                Resolution::Text { bytes, conflicted } => {
                    (hex::encode(Sha256::digest(bytes)), None, *conflicted)
                }
                Resolution::Both { theirs } => (
                    working[path]
                        .digest_hex
                        .clone()
                        .expect("scanned FILE has digest"),
                    Some(theirs.clone()),
                    true,
                ),
            };
            let merge_base = theirs_path
                .is_some()
                .then(|| merge_base(&records, &theirs.item_id, base.get(path)))
                .flatten();
            records.retain(|record| record.path != *path);
            records.push(Merged {
                path: path.clone(),
                item_id: theirs.item_id.clone(),
                head_seq: theirs.head_seq,
                digest,
                theirs: theirs_path,
                conflicted,
                base: merge_base,
            });
            resolutions.push((path, theirs, resolution));
        }
        if !resolutions.is_empty() {
            write_conflicts(self.metadata_path(), &records)?;
        }
        for (path, theirs, resolution) in resolutions {
            match resolution {
                Resolution::Text { bytes, .. } => self.replace_working_bytes(path, &bytes)?,
                Resolution::Both { theirs: copy } => self.write_working_file(
                    &copy,
                    theirs.blob_id.as_ref().expect("FILE has an object"),
                    theirs.size.expect("FILE has a size"),
                    false,
                )?,
            }
        }

        let intent = PullIntent {
            version: PULL_INTENT_VERSION,
            baseline: from,
            target_repo_seq: target,
            items,
        };
        if !intent.items.is_empty() {
            self.write_json_intent(PULL_INTENT_NAME, "pull", &intent)?;
        }
        self.complete_pull(&intent).await?;
        let conflicts: Vec<String> = self
            .conflicts()?
            .into_iter()
            .map(|conflict| conflict.path)
            .collect();
        let (updated, removed) = pulled_paths(&intent.items, &plan.merges, &conflicts);
        Ok(PullOutcome {
            from_repo_seq: from,
            to_repo_seq: target,
            updated,
            removed,
            conflicts,
            unwound,
            withdrawn,
            ..PullOutcome::default()
        })
    }

    /// Take in the origin's or the server's newer commits, or return the
    /// first conflict that keeps this history from taking them.
    pub(super) async fn take_in_items(&self) -> Result<std::result::Result<(), ReplayConflict>> {
        if self.remote().is_some() {
            self.take_in_remote_items().await
        } else {
            self.take_in_origin().await
        }
    }

    /// Merge one file changed on both sides. `base` is absent when both sides
    /// added it.
    fn resolve_both(
        &self,
        path: &str,
        base: Option<&CommittedNode>,
        theirs: &CommittedNode,
        mine: &WorkingNode,
    ) -> Result<Resolution> {
        let small = |size: Option<i64>| size.is_some_and(|size| size as u64 <= TEXT_DIFF_MAX_BYTES);
        if small(theirs.size)
            && base.is_none_or(|node| small(node.size))
            && mine.size.is_some_and(|size| size <= TEXT_DIFF_MAX_BYTES)
        {
            let objects = self.blob_reader()?;
            let base_text = match base {
                Some(node) => text(path, self.read_object_bytes(&objects, path, node)?),
                None => Some(String::new()),
            };
            if let (Some(base), Some(mine), Some(theirs)) = (
                base_text,
                text(path, self.read_working_bytes(path, mine)?),
                text(path, self.read_object_bytes(&objects, path, theirs)?),
            ) {
                let merged = crate::merge::merge_text(&base, &mine, &theirs);
                return Ok(Resolution::Text {
                    bytes: merged.text.into_bytes(),
                    conflicted: merged.conflicted,
                });
            }
        }
        Ok(Resolution::Both {
            theirs: self.theirs_path(path)?,
        })
    }

    /// `<stem>.~theirs.<ext>` beside `path`, numbered when taken.
    fn theirs_path(&self, path: &str) -> Result<String> {
        crate::merge::theirs_path(path, |candidate| {
            std::fs::symlink_metadata(self.root_path().join(display_to_path(candidate))).is_ok()
        })
        .ok_or_else(|| {
            LocalError::Invalid(format!(
                "no free name beside {path} for the repository's version"
            ))
        })
    }

    /// Replace a working file with `bytes`, atomically.
    fn replace_working_bytes(&self, display: &str, bytes: &[u8]) -> Result<()> {
        let relative = display_to_path(display);
        let parent = match relative.parent() {
            Some(path) if !path.as_os_str().is_empty() => path,
            _ => Path::new("."),
        };
        let name = relative
            .file_name()
            .ok_or_else(|| LocalError::Invalid(format!("invalid merge path: {display}")))?;
        let parent_dir = self
            .root()
            .open_dir_nofollow(parent)
            .at("open merge parent", parent)?;
        let temporary = format!(".synck-tmp-{}", Uuid::new_v4());
        let mut options = OpenOptions::new();
        options
            .create_new(true)
            .write(true)
            .follow(FollowSymlinks::No);
        let mut file = parent_dir
            .open_with(&temporary, &options)
            .at("create temporary file", display)?;
        if let Err(error) = file
            .write_all(bytes)
            .and_then(|()| sync_ordered(&file))
            .at("write merged file", display)
        {
            parent_dir
                .remove_file(&temporary)
                .at("remove temporary file", display)?;
            return Err(error);
        }
        self.publish_temporary_file(
            &parent_dir,
            &self.root_path().join(parent),
            &temporary,
            name,
            Path::new(display),
            true,
        )
    }

    /// Files a pull merged with conflicts, or kept both versions of.
    pub fn conflicts(&self) -> Result<Vec<Conflict>> {
        Ok(read_conflicts(self.metadata_path())?
            .into_iter()
            .filter(|record| record.conflicted)
            .map(Conflict::from)
            .collect())
    }

    /// A commit waits until every conflict is resolved.
    pub(crate) fn reject_unresolved(&self) -> Result<()> {
        let paths: Vec<String> = self
            .conflicts()?
            .into_iter()
            .map(|conflict| conflict.path)
            .collect();
        if paths.is_empty() {
            Ok(())
        } else {
            Err(LocalError::Unresolved { paths })
        }
    }

    /// Mark conflicts resolved. A text file must no longer hold markers.
    pub fn resolve(&self, caller: &Path, inputs: &[PathBuf]) -> Result<Vec<String>> {
        let mut records = read_conflicts(self.metadata_path())?;
        let mut resolved = Vec::new();
        for input in inputs {
            let path = normalize_input_path(self.root_path(), caller, input)?;
            let Some(index) = records
                .iter()
                .position(|record| record.conflicted && record.path == path)
            else {
                return Err(LocalError::Invalid(format!(
                    "no unresolved conflict at {path}"
                )));
            };
            if records[index].theirs.is_none() {
                let file = self.root_path().join(display_to_path(&path));
                let content = std::fs::read(&file).at("read", &file)?;
                if crate::merge::has_conflict_markers(&content) {
                    return Err(LocalError::Invalid(format!(
                        "{path} still has conflict markers"
                    )));
                }
            }
            records.remove(index);
            resolved.push(path);
        }
        write_conflicts(self.metadata_path(), &records)?;
        Ok(resolved)
    }

    /// Forget merges of files the working tree no longer has as merged:
    /// after `restore` or `restore-tree`, there is nothing left to resolve.
    pub(crate) fn forget_conflicts(&self, path: Option<&str>) -> Result<()> {
        let mut records = read_conflicts(self.metadata_path())?;
        let before = records.len();
        records.retain(|record| path.is_some_and(|path| record.path != path));
        if records.len() != before {
            write_conflicts(self.metadata_path(), &records)?;
        }
        Ok(())
    }

    pub(crate) async fn recover_pending_pull(&self) -> Result<()> {
        let Some(intent) = self.read_json_intent::<PullIntent>(PULL_INTENT_NAME, "pull")? else {
            return Ok(());
        };
        if intent.version != PULL_INTENT_VERSION
            || intent.items.is_empty()
            || intent.target_repo_seq <= intent.baseline
            || intent.target_repo_seq > self.head_repo_seq()?
        {
            return Err(LocalError::Integrity(
                "pull intent has invalid fixed fields".into(),
            ));
        }
        self.complete_pull(&intent).await
    }

    /// Staging checks each entry against the state the plan saw, so a file
    /// changed since then stops the pull instead of being overwritten.
    async fn complete_pull(&self, intent: &PullIntent) -> Result<()> {
        if !intent.items.is_empty() {
            self.materialize_inverse_items(&intent.items, PULL_STAGE_NAME)?;
        }
        self.advance_baseline(intent.target_repo_seq)?;
        self.refresh_worktree_identities().await?;
        if !intent.items.is_empty() {
            self.remove_inverse_stage(PULL_STAGE_NAME)?;
            self.clear_intent(PULL_INTENT_NAME)?;
        }
        // A clean merge is an ordinary change here once the tree is at HEAD.
        let mut records = read_conflicts(self.metadata_path())?;
        let before = records.len();
        records.retain(|record| record.conflicted);
        if records.len() != before {
            write_conflicts(self.metadata_path(), &records)?;
        }
        Ok(())
    }
}
