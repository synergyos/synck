//! Install a verified publication or replay it onto an editable clone's tail.
use synck_vcs::storage::{SealedCommitInsert, StorageTxn as _};
use synck_vcs::types::{
    CommitEventRow, CommitPk, CommitRow, EventInsertRow, ItemId, LifecycleState, RefEventInsertRow,
};
use synck_vcs::verify::{SemanticVerifier, VerifyCommit};
use synck_vcs_sqlite::SqliteStorage;

use crate::error::{LocalError, Result};
use crate::portable::VerifyOwned;

pub(crate) enum ReplayConflict {
    Items(Vec<ItemId>),
    ParentNotLive(ItemId),
}

impl ReplayConflict {
    pub(crate) fn items(&self) -> &[ItemId] {
        match self {
            Self::Items(items) => items,
            Self::ParentNotLive(parent) => std::slice::from_ref(parent),
        }
    }
}

fn integrity(error: impl std::fmt::Display) -> LocalError {
    LocalError::Integrity(error.to_string())
}

/// The caller holds the repository lock. An operation ID selects editable
/// replay, where unsent commits may precede a server commit locally.
pub(crate) async fn install(
    storage: &SqliteStorage,
    commit: &CommitRow,
    operation_id: Option<String>,
    mut next_page: impl FnMut() -> Result<Option<Vec<CommitEventRow>>>,
) -> Result<std::result::Result<i64, ReplayConflict>> {
    let repo_id = &commit.repo_id;
    let editable = operation_id.is_some();
    let position = commit
        .repo_seq
        .ok_or_else(|| integrity("unsequenced commit"))?;
    let local_head = crate::repository::head_repo_seq(storage, repo_id)?;
    let local_position = local_head
        .checked_add(1)
        .ok_or_else(|| integrity("repository sequence exhausted"))?;
    if commit.event_count == 0 && position != local_position && editable {
        // The no-op identity depends on its original position.
        return Ok(Err(ReplayConflict::Items(Vec::new())));
    }
    if (!editable || commit.event_count == 0) && position != local_position {
        return Err(integrity("publication does not follow local history"));
    }

    let mut txn = storage.begin_sqlite_txn()?;
    let created_at = if editable && commit.event_count != 0 {
        txn.acceptance_timestamp(repo_id).await?
    } else {
        commit.created_at
    };
    let mut header = VerifyCommit::from(commit);
    header.repo_seq = Some(local_position);
    header.created_at = created_at;
    let mut verifier = SemanticVerifier::after(storage.encrypted(), local_head);
    let mut replay = verifier.begin_commit(&header);
    let commit_pk = CommitPk::new();
    txn.insert_commits_sealed(
        repo_id,
        &[SealedCommitInsert {
            repo_seq: Some(local_position),
            commit_pk: commit_pk.clone(),
            operation_id,
            author_id: commit.author_id.clone(),
            committer_id: commit.committer_id.clone(),
            message: commit.message.clone(),
            occurred_at: commit.occurred_at,
            created_at,
            commit_id: commit.commit_id.clone(),
            event_count: commit.event_count,
        }],
    )
    .await?;

    while let Some(page) = next_page()? {
        for mut row in page {
            let metadata = match &mut row {
                CommitEventRow::Item(row) => row.metadata.take(),
                CommitEventRow::Ref(row) => row.metadata.take(),
            };
            let stored = VerifyOwned::from(row);
            let event = stored.borrowed();
            // Pull can meet held work at a different base. Attribute the
            // conflict to that item so earlier unrelated work stays held.
            let parent = replay.push_with(event, |id| txn.replay_item(repo_id, id))?;
            if editable && let Some(id) = replay.stale_item() {
                return Ok(Err(ReplayConflict::Items(vec![id.clone()])));
            }
            if let Some(finding) = replay.finding() {
                return Err(integrity(finding));
            }
            match stored {
                VerifyOwned::Item(event) => {
                    txn.append_event(&EventInsertRow {
                        repo_id: repo_id.clone(),
                        commit_pk: commit_pk.clone(),
                        commit_event_idx: event.commit_event_idx,
                        item_id: event.item_id,
                        item_seq: event.item_seq,
                        event_type: event.event_type,
                        payload: event.payload,
                        metadata,
                        parent_folder_id: parent,
                    })
                    .await?;
                }
                VerifyOwned::Ref(event) => {
                    txn.append_ref_event(&RefEventInsertRow {
                        repo_id: repo_id.clone(),
                        commit_pk: commit_pk.clone(),
                        commit_event_idx: event.commit_event_idx,
                        owner_item_id: event.owner_item_id,
                        ref_seq: event.ref_seq,
                        event_type: event.event_type,
                        payload: event.payload,
                        metadata,
                    })
                    .await?;
                }
            }
        }
    }
    let (findings, changes) = replay.finish_events();
    if let Some(finding) = findings.into_iter().next() {
        return Err(integrity(finding));
    }
    let items = verifier.item_rows(repo_id);
    match synck_vcs::repo::check_replayed_items(
        &mut txn,
        repo_id,
        &items,
        &changes.set_links,
        &changes.changed_parents,
        editable,
    )
    .await
    {
        Err(synck_vcs::errors::CoreError::CycleDetected { item_id, .. }) if editable => {
            return Ok(Err(ReplayConflict::Items(vec![item_id])));
        }
        // A held commit removed the folder an incoming commit places an item in.
        Err(synck_vcs::errors::CoreError::ParentNotLive { parent_item_id, .. }) if editable => {
            return Ok(Err(ReplayConflict::ParentNotLive(parent_item_id)));
        }
        result => result?,
    }

    // Free previous unique slots before any final item claims one. This
    // allows swaps and is private to this transaction.
    for item in items.values() {
        let Some(mut before) = txn.replay_item(repo_id, &item.item_id)? else {
            continue;
        };
        let namespace_changed = before.lifecycle_state == LifecycleState::Live
            && (before.parent_folder_id != item.parent_folder_id
                || before.name_key != item.name_key
                || before.record_key != item.record_key
                || before.lifecycle_state != item.lifecycle_state);
        let stream_changed = before.federation_stream_id != item.federation_stream_id;
        if namespace_changed || stream_changed {
            if namespace_changed {
                before.lifecycle_state = LifecycleState::Trash;
            }
            if stream_changed {
                before.federation_stream_id = None;
            }
            txn.put_item(&before).await?;
        }
    }
    for item in items.values() {
        match txn.put_item(item).await {
            Err(synck_vcs::errors::StorageError::UniqueViolation { .. }) if editable => {
                return Ok(Err(ReplayConflict::Items(items.keys().cloned().collect())));
            }
            result => result?,
        }
    }
    // Check the final tree, including moves and lifecycle changes made by this commit.
    if editable
        && changes.removed.iter().any(|id| {
            items[id].item_type == "FOLDER" && items[id].lifecycle_state != LifecycleState::Live
        })
        && let Some(item) = txn.live_descendant_outside(repo_id, &changes.removed)?
    {
        return Ok(Err(ReplayConflict::Items(vec![item])));
    }
    Box::new(txn).commit().await?;
    Ok(Ok(local_position))
}

/// Read stored rows in order, including metadata to move between histories.
pub(crate) fn stored_pages<'a>(
    storage: &'a SqliteStorage,
    commit: &'a CommitRow,
) -> impl FnMut() -> Result<Option<Vec<CommitEventRow>>> + 'a {
    let mut next = 0;
    move || {
        let mut events = Vec::new();
        let mut bytes = 0;
        storage.visit_commit_events(
            &commit.repo_id,
            &commit.commit_id,
            next,
            synck_sync::MAX_PAGE_RECORDS,
            true,
            |row| {
                let metadata = match &row {
                    CommitEventRow::Item(event) => event.metadata.as_ref(),
                    CommitEventRow::Ref(event) => event.metadata.as_ref(),
                };
                let size =
                    synck_sync::event_len(&row) + metadata.map_or(0, |value| value.payload().len());
                if bytes + size > synck_sync::MAX_PAGE_BYTES && !events.is_empty() {
                    return Ok::<_, LocalError>(false);
                }
                bytes += size;
                next = usize::try_from(row.commit_event_idx()).map_err(integrity)? + 1;
                events.push(row);
                Ok(true)
            },
        )?;
        Ok((!events.is_empty()).then_some(events))
    }
}
