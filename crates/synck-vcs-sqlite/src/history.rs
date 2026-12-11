//! Published history for the sync protocol: positions, history pages, item
//! histories and the commit log.

use std::collections::BTreeMap;

use rusqlite::OptionalExtension as _;
use synck_sync::{
    COMMIT_SUMMARY_EVENTS, CommitLogPage, CommitLogRequest, CommitSummary, CommitSummaryEvent,
    Cursor, HistoryFragment, HistoryPage, HistoryRequest, ItemCommit, ItemHistoriesPage,
    ItemHistoriesRequest, ItemHistoryPage, ItemHistoryPosition, MAX_PAGE_BYTES, PublishedHeader,
    RepositoryIdentity, event_len, header_len,
};
use synck_vcs::errors::StorageError;
use synck_vcs::limits::MAX_ACTOR_ID_BYTES;
use synck_vcs::storage::StorageBackend as _;
use synck_vcs::types::{
    CommitEventRow, ItemId, RepoId, Sha256Digest, commit_id_from_digest_bytes,
    sha256_prefixed_hex_from_digest_bytes,
};
use uuid::Uuid;

use crate::storage::{SqliteStorage, map_sqlite_error, parse_timestamp};

/// Left for the page's `after` and list counts.
const PAGE_RESERVE: usize = 4096;
/// One row's position in its commit, and its commit's entry: a sequence, an
/// ID, an author and a committer of at most `MAX_ACTOR_ID_BYTES`, two times.
const ROW_RESERVE: usize = 96 + 2 * MAX_ACTOR_ID_BYTES;
/// An item page's ID, list counts and `has_more`.
const ITEM_RESERVE: usize = 64;

fn other(detail: impl std::fmt::Display) -> StorageError {
    StorageError::Other {
        detail: detail.to_string(),
    }
}

impl SqliteStorage {
    /// Fix the history generation of a repository with no history yet: a new
    /// one for a new repository, its source's for a copy. Refused once the
    /// repository has one.
    pub fn create_history(&self, identity: &RepositoryIdentity) -> Result<(), StorageError> {
        self.open_writable()?
            .execute(
                "INSERT INTO vcs_history_generations (repo_id,generation) VALUES (?1,?2)",
                rusqlite::params![identity.repo_id.as_str(), identity.generation.to_string()],
            )
            .map_err(map_sqlite_error)?;
        Ok(())
    }

    /// `None` until the repository's first publication fixes its generation.
    pub fn history_identity(
        &self,
        repo_id: &RepoId,
    ) -> Result<Option<RepositoryIdentity>, StorageError> {
        let conn = self.open_readonly()?;
        let generation: Option<String> = conn
            .query_row(
                "SELECT generation FROM vcs_history_generations WHERE repo_id=?1",
                [repo_id.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(map_sqlite_error)?;
        generation
            .map(|generation| {
                Ok(RepositoryIdentity {
                    repo_id: repo_id.clone(),
                    generation: Uuid::parse_str(&generation).map_err(other)?,
                })
            })
            .transpose()
    }

    /// The last published position, or genesis when nothing is published.
    pub fn history_head(&self, identity: &RepositoryIdentity) -> Result<Cursor, StorageError> {
        match self.checkpoint(identity, None)? {
            Some(cursor) => Ok(cursor),
            None => Cursor::genesis(identity.clone(), self.encrypted()).map_err(other),
        }
    }

    /// The published position at `repo_seq`, or `None` if it is not published.
    pub fn history_cursor(
        &self,
        identity: &RepositoryIdentity,
        repo_seq: i64,
    ) -> Result<Option<Cursor>, StorageError> {
        self.checkpoint(identity, Some(repo_seq))
    }

    fn checkpoint(
        &self,
        identity: &RepositoryIdentity,
        repo_seq: Option<i64>,
    ) -> Result<Option<Cursor>, StorageError> {
        let conn = self.open_readonly()?;
        let row: Option<(i64, Vec<u8>)> = conn
            .query_row(
                "SELECT repo_seq,checkpoint FROM vcs_commits WHERE repo_id=?1 \
                 AND checkpoint IS NOT NULL AND (?2 IS NULL OR repo_seq=?2) \
                 ORDER BY repo_seq DESC LIMIT 1",
                rusqlite::params![identity.repo_id.as_str(), repo_seq],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(map_sqlite_error)?;
        let Some((repo_seq, checkpoint)) = row else {
            return Ok(None);
        };
        let checkpoint: [u8; 32] = checkpoint
            .try_into()
            .map_err(|_| other("invalid checkpoint digest length"))?;
        Ok(Some(Cursor {
            repository: identity.clone(),
            repo_seq: u64::try_from(repo_seq).map_err(other)?,
            checkpoint: Sha256Digest::parse(sha256_prefixed_hex_from_digest_bytes(checkpoint))
                .map_err(other)?,
        }))
    }

    /// One page of published history after `request.after`, packed as
    /// protocol 2 requires; `None` when that position is not on this history.
    /// Published history is immutable, so the reads need no shared snapshot.
    pub async fn history_page(
        &self,
        request: &HistoryRequest,
    ) -> Result<Option<HistoryPage>, StorageError> {
        let after = &request.after;
        let cursor = &after.completed;
        let repo_id = &cursor.repository.repo_id;
        if self.history_identity(repo_id)?.as_ref() != Some(&cursor.repository) {
            return Ok(None);
        }
        let mut seq = i64::try_from(cursor.repo_seq).map_err(other)?;
        let known = match seq {
            0 => Some(Cursor::genesis(cursor.repository.clone(), self.encrypted()).map_err(other)?),
            _ => self.history_cursor(&cursor.repository, seq)?,
        };
        if known.as_ref().map(|known| &known.checkpoint) != Some(&cursor.checkpoint) {
            return Ok(None);
        }
        let head = self.history_head(&cursor.repository)?.repo_seq as i64;
        let mut skip = after
            .pending
            .as_ref()
            .map_or(0, |pending| pending.next_event_index as usize);
        let mut events_left = request.limit;
        let mut bytes_left = MAX_PAGE_BYTES - PAGE_RESERVE;
        let mut fragments: Vec<HistoryFragment> = Vec::new();
        let mut incomplete = false;
        while events_left > 0 && seq < head {
            let next = seq + 1;
            let commit = self
                .list_commits_by_repo_seq_readonly(repo_id, next, Some(next), 1)
                .await?
                .pop()
                .ok_or_else(|| other("published commit is missing"))?;
            let total = commit.event_count as usize;
            if let Some(pending) = after.pending.as_ref().filter(|_| fragments.is_empty())
                && (pending.commit_id != commit.commit_id || skip > total)
            {
                return Ok(None);
            }
            let checkpoint = self
                .history_cursor(&cursor.repository, next)?
                .ok_or_else(|| other("published commit has no checkpoint"))?
                .checkpoint;
            let header = PublishedHeader { commit, checkpoint };
            let header_size = header_len(&header).map_err(other)? + 4;
            if header_size >= bytes_left {
                break;
            }
            bytes_left -= header_size;
            let want = (total - skip).min(events_left);
            let mut events = Vec::with_capacity(want);
            let mut byte_limit = false;
            self.visit_commit_events(
                repo_id,
                &header.commit.commit_id,
                skip,
                want,
                false,
                |row| {
                    let event_size = event_len(&row);
                    if event_size > bytes_left {
                        byte_limit = true;
                        return Ok::<_, StorageError>(false);
                    }
                    bytes_left -= event_size;
                    events.push(row);
                    Ok(true)
                },
            )?;
            if !byte_limit && events.len() != want {
                return Err(other("published commit is missing events"));
            }
            let taken = events.len();
            if taken == 0 && want > 0 {
                break;
            }
            let done = skip + taken == total;
            events_left -= taken.max(1);
            fragments.push(HistoryFragment { header, events });
            if !done {
                incomplete = true;
                break;
            }
            seq = next;
            skip = 0;
        }
        Ok(Some(HistoryPage {
            after: after.clone(),
            fragments,
            has_more: incomplete || seq < head,
        }))
    }

    /// The pages of the request's items in order: each item's published
    /// events after `after_seq`, then the ref events it owns after
    /// `after_ref_seq`, with their commits. They share the request's row
    /// limit, an item with no rows counting one, and the page byte bound;
    /// every page but the last is complete. The caller checks the repository.
    pub async fn item_histories_page(
        &self,
        request: &ItemHistoriesRequest,
    ) -> Result<ItemHistoriesPage, StorageError> {
        let mut rows_left = request.limit;
        let mut bytes_left = MAX_PAGE_BYTES - PAGE_RESERVE;
        let mut pages = Vec::new();
        for item in &request.items {
            if rows_left == 0 || bytes_left < ITEM_RESERVE {
                break;
            }
            bytes_left -= ITEM_RESERVE;
            let page = self
                .item_history(
                    &request.repository.repo_id,
                    item,
                    rows_left,
                    &mut bytes_left,
                )
                .await?;
            let rows = page.events.len() + page.refs.len();
            // An item none of whose rows fit waits for the next request; the
            // first always fits, as any one event fits a page.
            if rows == 0 && page.has_more && !pages.is_empty() {
                break;
            }
            rows_left -= rows.max(1);
            let more = page.has_more;
            pages.push(page);
            if more {
                break;
            }
        }
        Ok(ItemHistoriesPage {
            repository: request.repository.clone(),
            pages,
        })
    }

    /// One item's published rows after `position`, within `limit` rows and
    /// `bytes_left`, which it spends.
    async fn item_history(
        &self,
        repo_id: &RepoId,
        position: &ItemHistoryPosition,
        limit: usize,
        bytes_left: &mut usize,
    ) -> Result<ItemHistoryPage, StorageError> {
        let item_id = &position.item_id;
        let mut has_more = false;
        let mut events = Vec::new();
        let rows = self
            .list_events_for_item_readonly(
                repo_id,
                item_id,
                position.after_seq as i64 + 1,
                limit + 1,
            )
            .await?;
        for row in rows.into_iter().filter(|row| row.repo_seq.is_some()) {
            let row = CommitEventRow::Item(row);
            let size = event_len(&row) + ROW_RESERVE;
            if events.len() == limit || size > *bytes_left {
                has_more = true;
                break;
            }
            *bytes_left -= size;
            events.push(row);
        }
        let mut refs = Vec::new();
        let room = limit - events.len();
        if !has_more {
            let rows = self
                .list_ref_events_for_owner_readonly(
                    repo_id,
                    item_id,
                    position.after_ref_seq as i64 + 1,
                    room + 1,
                )
                .await?;
            for row in rows.into_iter().filter(|row| row.repo_seq.is_some()) {
                let row = CommitEventRow::Ref(row);
                let size = event_len(&row) + ROW_RESERVE;
                if refs.len() == room || size > *bytes_left {
                    has_more = true;
                    break;
                }
                *bytes_left -= size;
                refs.push(row);
            }
        }
        let mut commits: BTreeMap<u64, ItemCommit> = BTreeMap::new();
        for row in events.iter().chain(&refs) {
            let repo_seq = row.repo_seq().expect("published rows") as u64;
            if commits.contains_key(&repo_seq) {
                continue;
            }
            let commit = self
                .get_commit_readonly(repo_id, row.commit_id())
                .await?
                .ok_or_else(|| other("an event's commit is missing"))?;
            commits.insert(
                repo_seq,
                ItemCommit {
                    repo_seq,
                    commit_id: commit.commit_id,
                    author_id: commit.author_id,
                    committer_id: Some(commit.committer_id),
                    occurred_at: commit.occurred_at.unwrap_or(commit.created_at),
                    created_at: commit.created_at,
                },
            );
        }
        Ok(ItemHistoryPage {
            item_id: item_id.clone(),
            events,
            refs,
            commits: commits.into_values().collect(),
            has_more,
        })
    }

    /// Published commits below `before_seq`, newest first, each with its
    /// first `COMMIT_SUMMARY_EVENTS` item events, within the request's limit
    /// and the page byte bound. The caller checks the repository.
    pub fn commit_log_page(
        &self,
        request: &CommitLogRequest,
    ) -> Result<CommitLogPage, StorageError> {
        let conn = self.open_readonly()?;
        let before = request.before_seq.map_or(i64::MAX, |seq| seq as i64);
        let mut commits = conn
            .prepare(
                "SELECT repo_seq, commit_id, author_id, occurred_at, created_at, event_count, \
                        commit_pk \
                 FROM vcs_commits \
                 WHERE repo_id = ?1 AND checkpoint IS NOT NULL AND repo_seq < ?2 \
                 ORDER BY repo_seq DESC LIMIT ?3",
            )
            .map_err(map_sqlite_error)?;
        let mut events = conn
            .prepare(
                "SELECT item_id, item_seq, commit_event_idx, event_type FROM vcs_events \
                 WHERE repo_id = ?1 AND commit_pk = ?2 ORDER BY commit_event_idx LIMIT ?3",
            )
            .map_err(map_sqlite_error)?;
        let repo_id = request.repository.repo_id.as_str();
        let rows = commits
            .query_map(
                rusqlite::params![repo_id, before, request.limit as i64 + 1],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, String>(6)?,
                    ))
                },
            )
            .map_err(map_sqlite_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_sqlite_error)?;
        let mut has_more = rows.len() > request.limit;
        let mut bytes_left = MAX_PAGE_BYTES - PAGE_RESERVE;
        let mut summaries = Vec::new();
        for (repo_seq, commit_id, author_id, occurred_at, created_at, event_count, commit_pk) in
            rows.into_iter().take(request.limit)
        {
            let created_at = parse_timestamp(&created_at)?;
            let summary = CommitSummary {
                repo_seq: repo_seq as u64,
                commit_id: commit_id_from_digest_bytes(&commit_id).map_err(other)?,
                author_id,
                occurred_at: occurred_at
                    .map(|value| parse_timestamp(&value))
                    .transpose()?
                    .unwrap_or(created_at),
                event_count: u32::try_from(event_count).map_err(other)?,
                events: events
                    .query_map(
                        rusqlite::params![repo_id, commit_pk, COMMIT_SUMMARY_EVENTS as i64],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, i64>(1)?,
                                row.get::<_, i32>(2)?,
                                row.get::<_, String>(3)?,
                            ))
                        },
                    )
                    .map_err(map_sqlite_error)?
                    .map(|row| {
                        let (item_id, item_seq, commit_event_idx, event_type) =
                            row.map_err(map_sqlite_error)?;
                        Ok(CommitSummaryEvent {
                            item_id: ItemId::parse(item_id).map_err(other)?,
                            item_seq,
                            commit_event_idx,
                            event_type,
                        })
                    })
                    .collect::<Result<_, StorageError>>()?,
            };
            let size = synck_sync::encode(&summary).map_err(other)?.len();
            if size > bytes_left {
                has_more = true;
                break;
            }
            bytes_left -= size;
            summaries.push(summary);
        }
        Ok(CommitLogPage {
            commits: summaries,
            has_more,
        })
    }
}
