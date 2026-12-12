//! The protocol 3 reads a served repository answers without its history
//! leaving the server: the state feed (`POST /state`), lookups by path
//! (`POST /paths`) and folder listings (`POST /children`), as
//! `docs/spec/protocol.md` ("State read", "Paths and children") defines them.
//!
//! `local_state_items` in the repository's local database holds, per item,
//! what its published events set beyond `vcs_items`: the commit that last
//! changed it, where it is filed (a tree item's parent, a record's folder),
//! the commit that last moved it there, its content role map and its metadata
//! IDs. It is a cache of history: each read first extends it with the commits
//! published since `local_state_position`, and rebuilds it when that position
//! is no longer on the history. The structural fields come from `vcs_items`,
//! which an authority publishes in the transaction that accepts a commit; one
//! local transaction reads both from one snapshot of history.

use rusqlite::{OptionalExtension as _, Transaction, params};
use synck_local::Result;
use synck_local::portable::{corrupt, invalid};
use synck_sync::{
    ChildrenPage, ChildrenRequest, Cursor, MAX_PAGE_BYTES, PathsPage, PathsRequest, StateDeparture,
    StateEntry, StatePage, StateRequest,
};
use synck_vcs::content::ContentRef;
use synck_vcs::types::{EventProposal, ItemId, LifecycleState, ObjectId};

use crate::ServedRepository;

/// Left for a page's position, `through`, counts and flags.
const PAGE_RESERVE: usize = 4096;

/// An item's entry; `changed_seq` from `local_state_items`, the rest from
/// `vcs_items` and the commit at `changed_seq`.
const ENTRY: &str = "
    SELECT s.changed_seq, s.content, s.metadata_id, s.name_metadata_id,
           i.item_type, i.parent_folder_id, i.name, i.record_key, i.link_folder_id,
           i.head_seq, i.ref_head_seq, i.lifecycle_state, i.federation_stream_id,
           i.created_at, i.created_by, c.author_id, c.occurred_at, c.created_at
    FROM local_state_items s
    JOIN history.vcs_items i ON i.repo_id = ?1 AND i.item_id = s.item_id
    JOIN history.vcs_commits c ON c.repo_id = ?1 AND c.repo_seq = s.changed_seq
    WHERE s.item_id = ?2";

/// What one item event sets in the state map.
struct Projected {
    location: Option<Option<String>>,
    moved: bool,
    content: Option<String>,
    metadata_id: Option<String>,
    named: bool,
}

fn project_event(event: &EventProposal) -> Projected {
    // A subitem event adds objects and metadata to its item's history, never
    // to the item's own state (format.md, "Metadata payloads").
    let item_event = event.event_type.matches("::").count() == 1;
    let created = event.create_item.as_ref();
    let location = match (created, &event.set_parent, &event.set_link) {
        (Some(create), _, _) => Some(
            create
                .parent_folder_id
                .as_ref()
                .or(create.link.as_ref())
                .map(|id| id.as_str().to_string()),
        ),
        (None, Some(parent), _) => Some(parent.as_ref().map(|id| id.as_str().to_string())),
        (None, None, Some(link)) => Some(link.as_ref().map(|id| id.as_str().to_string())),
        (None, None, None) => None,
    };
    Projected {
        moved: created.is_none() && location.is_some(),
        location,
        content: event
            .set_content
            .as_ref()
            .filter(|_| event.replaces_content())
            .map(|content| serde_json::json!(content.roles()).to_string()),
        metadata_id: item_event
            .then(|| {
                event
                    .set_metadata
                    .as_ref()
                    .map(|m| m.id().as_str().to_string())
            })
            .flatten(),
        named: event.set_name.is_some() || created.is_some_and(|c| c.name.is_some()),
    }
}

impl ServedRepository {
    /// Extend `local_state_items` to the published head and return it.
    fn catch_up_state(&self, tx: &Transaction) -> Result<Cursor> {
        let identity = self.identity()?;
        let repo_id = self.repository_id().as_str();
        let head: Option<(i64, Vec<u8>)> = tx
            .query_row(
                "SELECT repo_seq, checkpoint FROM history.vcs_commits
                 WHERE repo_id = ?1 AND checkpoint IS NOT NULL
                 ORDER BY repo_seq DESC LIMIT 1",
                [repo_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let through = match &head {
            None => Cursor::genesis(identity, self.encrypted()).map_err(corrupt)?,
            Some((seq, checkpoint)) => Cursor {
                repository: identity,
                repo_seq: *seq as u64,
                checkpoint: synck_vcs::types::sha256_digest_from_digest_bytes(checkpoint)
                    .map_err(corrupt)?,
            },
        };
        let (head_seq, head_checkpoint) = head.unwrap_or((0, Vec::new()));
        let applied: Option<(i64, Option<Vec<u8>>)> = tx
            .query_row(
                "SELECT repo_seq, checkpoint FROM local_state_position",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let mut from = match applied {
            Some((0, None)) => 0,
            Some((seq, Some(checkpoint))) if seq <= head_seq => {
                let held: Option<Vec<u8>> = tx
                    .query_row(
                        "SELECT checkpoint FROM history.vcs_commits
                         WHERE repo_id = ?1 AND repo_seq = ?2",
                        params![repo_id, seq],
                        |row| row.get(0),
                    )
                    .optional()?
                    .flatten();
                if held.as_ref() == Some(&checkpoint) {
                    seq
                } else {
                    -1
                }
            }
            _ => -1,
        };
        if from == head_seq {
            return Ok(through);
        }
        if from < 0 {
            tx.execute("DELETE FROM local_state_items", [])?;
            from = 0;
        }
        let mut events = tx.prepare(
            "SELECT c.repo_seq, e.item_id, e.payload, 0 AS is_ref, e.commit_event_idx
             FROM history.vcs_commits c
             JOIN history.vcs_events e ON e.repo_id = c.repo_id AND e.commit_pk = c.commit_pk
             WHERE c.repo_id = ?1 AND c.repo_seq > ?2 AND c.repo_seq <= ?3
             UNION ALL
             SELECT c.repo_seq, r.owner_item_id, NULL, 1, r.commit_event_idx
             FROM history.vcs_commits c
             JOIN history.vcs_ref_events r ON r.repo_id = c.repo_id AND r.commit_pk = c.commit_pk
             WHERE c.repo_id = ?1 AND c.repo_seq > ?2 AND c.repo_seq <= ?3
             ORDER BY 1, 5",
        )?;
        let mut rows = events.query(params![repo_id, from, head_seq])?;
        while let Some(row) = rows.next()? {
            let seq: i64 = row.get(0)?;
            let item_id: String = row.get(1)?;
            if row.get::<_, bool>(3)? {
                // A ref's owner exists before its first ref event.
                let updated = tx
                    .prepare_cached(
                        "UPDATE local_state_items SET changed_seq = ?2 WHERE item_id = ?1",
                    )?
                    .execute(params![item_id, seq])?;
                if updated != 1 {
                    return Err(corrupt(format!("ref event of unknown item {item_id}")));
                }
                continue;
            }
            let payload: Vec<u8> = row.get(2)?;
            let event = synck_vcs::codec::decode_event_proposal(&payload).map_err(corrupt)?;
            let projected = project_event(&event);
            if event.create_item.is_some() {
                tx.prepare_cached(
                    "INSERT INTO local_state_items
                     (item_id, location_id, changed_seq, moved_seq, content) VALUES (?1, ?2, ?3, 0, '{}')",
                )?
                .execute(params![item_id, projected.location.clone().flatten(), seq])?;
            }
            let updated = tx
                .prepare_cached(
                    "UPDATE local_state_items SET
                         changed_seq = ?2,
                         location_id = CASE WHEN ?3 THEN ?4 ELSE location_id END,
                         moved_seq = CASE WHEN ?5 THEN ?2 ELSE moved_seq END,
                         content = coalesce(?6, content),
                         metadata_id = coalesce(?7, metadata_id),
                         name_metadata_id = CASE WHEN ?8 THEN ?7 ELSE name_metadata_id END
                     WHERE item_id = ?1",
                )?
                .execute(params![
                    item_id,
                    seq,
                    projected.location.is_some(),
                    projected.location.flatten(),
                    projected.moved,
                    projected.content,
                    projected.metadata_id,
                    projected.named,
                ])?;
            if updated != 1 {
                return Err(corrupt(format!("event of unknown item {item_id}")));
            }
        }
        tx.execute(
            "INSERT INTO local_state_position (singleton, repo_seq, checkpoint) VALUES (1, ?1, ?2)
             ON CONFLICT (singleton) DO UPDATE SET
                 repo_seq = excluded.repo_seq, checkpoint = excluded.checkpoint",
            params![head_seq, (head_seq > 0).then_some(head_checkpoint)],
        )?;
        Ok(through)
    }

    /// Run `read` on one local transaction holding the state map at the
    /// published head, which it is given. Blocking.
    fn read_state<T>(&self, read: impl FnOnce(&Transaction, &Cursor) -> Result<T>) -> Result<T> {
        let mut connection = self.local.open_writable()?;
        let tx = connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let through = self.catch_up_state(&tx)?;
        let value = read(&tx, &through)?;
        tx.commit()?;
        Ok(value)
    }

    /// One page of the state feed, `POST /state`. Blocking.
    pub fn state(&self, request: &StateRequest) -> Result<StatePage> {
        self.read_state(|tx, through| {
            let after_seq = request.after.changed_seq as i64;
            let after_item = request.after.item_id.as_ref().map_or("", |id| id.as_str());
            let limit = request.limit as i64;
            // (key, item ID) of the entries and departures after the position.
            let (entries, departures): (Vec<(i64, String)>, Vec<(i64, String)>) =
                if request.roots.is_empty() {
                    let entries = tx
                        .prepare(
                            "SELECT changed_seq, item_id FROM local_state_items
                             WHERE (changed_seq, item_id) > (?1, ?2)
                             ORDER BY changed_seq, item_id LIMIT ?3",
                        )?
                        .query_map(params![after_seq, after_item, limit + 1], |row| {
                            Ok((row.get(0)?, row.get(1)?))
                        })?
                        .collect::<rusqlite::Result<_>>()?;
                    (entries, Vec::new())
                } else {
                    self.rooted(tx, request, after_seq, after_item, limit + 1)?
                };
            let mut entries = entries.into_iter().peekable();
            let mut departures = departures.into_iter().peekable();
            let mut page = StatePage {
                after: request.after.clone(),
                entries: Vec::new(),
                departed: Vec::new(),
                through: through.clone(),
                has_more: false,
                view: Vec::new(),
            };
            let mut bytes_left = MAX_PAGE_BYTES - PAGE_RESERVE;
            while page.entries.len() + page.departed.len() < request.limit {
                let departure_first = match (entries.peek(), departures.peek()) {
                    (None, None) => break,
                    (Some(_), None) => false,
                    (None, Some(_)) => true,
                    (Some(entry), Some(departure)) => departure < entry,
                };
                if departure_first {
                    let (seq, item_id) = departures.next().expect("peeked");
                    bytes_left = bytes_left.saturating_sub(24);
                    page.departed.push(StateDeparture {
                        item_id: ItemId::parse(item_id).map_err(corrupt)?,
                        changed_seq: seq as u64,
                    });
                    continue;
                }
                let (seq, item_id) = entries.peek().expect("peeked").clone();
                let mut entry = self
                    .entry(tx, &item_id)?
                    .ok_or_else(|| corrupt(format!("state item {item_id} is missing")))?;
                entry.changed_seq = seq as u64;
                let size = synck_sync::encode(&entry).map_err(corrupt)?.len();
                if size > bytes_left {
                    break;
                }
                bytes_left -= size;
                page.entries.push(entry);
                entries.next();
            }
            page.has_more = entries.peek().is_some() || departures.peek().is_some();
            Ok(page)
        })
    }

    /// The entries and departures of a rooted read after the position, at
    /// most `limit` of each, by (key, item ID).
    #[allow(clippy::type_complexity)]
    fn rooted(
        &self,
        tx: &Transaction,
        request: &StateRequest,
        after_seq: i64,
        after_item: &str,
        limit: i64,
    ) -> Result<(Vec<(i64, String)>, Vec<(i64, String)>)> {
        let roots = serde_json::to_string(&request.roots)?;
        // `inherited` is the latest move of a folder between an item and its
        // root, which serves the item again; a root's own move does not.
        tx.execute_batch(
            "DROP TABLE IF EXISTS temp.state_scope;
             CREATE TEMP TABLE state_scope (item_id TEXT PRIMARY KEY, key INTEGER NOT NULL)
             WITHOUT ROWID;",
        )?;
        tx.execute(
            "WITH RECURSIVE scope(item_id, inherited, pass) AS (
                 SELECT s.item_id, 0, 0 FROM local_state_items s
                 WHERE s.item_id IN (SELECT value FROM json_each(?1))
                 UNION ALL
                 SELECT c.item_id, p.pass, max(p.pass, c.moved_seq)
                 FROM scope p JOIN local_state_items c ON c.location_id = p.item_id
             )
             INSERT INTO temp.state_scope
             SELECT sc.item_id, max(max(s.changed_seq, sc.inherited))
             FROM scope sc JOIN local_state_items s ON s.item_id = sc.item_id
             GROUP BY sc.item_id",
            [roots],
        )?;
        let entries = tx
            .prepare(
                "SELECT key, item_id FROM temp.state_scope
                 WHERE (key, item_id) > (?1, ?2) ORDER BY key, item_id LIMIT ?3",
            )?
            .query_map(params![after_seq, after_item, limit], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        // A client at the bootstrap position holds nothing to drop.
        let departures = if after_seq == 0 && request.after.item_id.is_none() {
            Vec::new()
        } else {
            tx.prepare(
                "SELECT moved_seq, item_id FROM local_state_items
                 WHERE moved_seq > 0 AND (moved_seq, item_id) > (?1, ?2)
                   AND item_id NOT IN (SELECT item_id FROM temp.state_scope)
                 ORDER BY moved_seq, item_id LIMIT ?3",
            )?
            .query_map(params![after_seq, after_item, limit], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?
        };
        tx.execute_batch("DROP TABLE temp.state_scope")?;
        Ok((entries, departures))
    }

    /// The state entry of `item_id`, if it exists.
    fn entry(&self, tx: &Transaction, item_id: &str) -> Result<Option<StateEntry>> {
        let mut statement = tx.prepare_cached(ENTRY)?;
        let mut rows = statement.query(params![self.repository_id().as_str(), item_id])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let item = |value: Option<String>| -> Result<Option<ItemId>> {
            value
                .map(|id| ItemId::parse(id).map_err(corrupt))
                .transpose()
        };
        let object = |value: Option<String>| -> Result<Option<ObjectId>> {
            value
                .map(|id| ObjectId::parse(id).map_err(corrupt))
                .transpose()
        };
        let time = |value: String| synck_vcs_sqlite::parse_timestamp(&value).map_err(corrupt);
        let content: std::collections::BTreeMap<String, ContentRef> =
            serde_json::from_str(&row.get::<_, String>(1)?)?;
        let created_at: String = row.get(17)?;
        let changed_at = match row.get::<_, Option<String>>(16)? {
            Some(occurred) => time(occurred)?,
            None => time(created_at)?,
        };
        Ok(Some(StateEntry {
            item_id: ItemId::parse(item_id).map_err(corrupt)?,
            changed_seq: row.get::<_, i64>(0)? as u64,
            content,
            metadata_id: object(row.get(2)?)?,
            name_metadata_id: object(row.get(3)?)?,
            item_type: row.get(4)?,
            parent_folder_id: item(row.get(5)?)?,
            name: row.get(6)?,
            record_key: row.get(7)?,
            link_folder_id: item(row.get(8)?)?,
            head_seq: row.get(9)?,
            ref_head_seq: row.get(10)?,
            lifecycle_state: match row.get::<_, String>(11)?.as_str() {
                "LIVE" => LifecycleState::Live,
                "TRASH" => LifecycleState::Trash,
                "TOMBSTONED" => LifecycleState::Tombstoned,
                other => return Err(corrupt(format!("unknown lifecycle state {other}"))),
            },
            federation_stream_id: row.get(12)?,
            created_at: time(row.get(13)?)?,
            created_by: row.get(14)?,
            changed_by: row.get(15)?,
            changed_at,
        }))
    }

    /// The live items at repository paths, `POST /paths`. Blocking.
    pub fn paths(&self, request: &PathsRequest) -> Result<PathsPage> {
        self.read_state(|tx, through| {
            let mut child = tx.prepare(
                "SELECT item_id FROM history.vcs_items
                 WHERE repo_id = ?1 AND COALESCE(parent_folder_id, '') = ?2
                   AND name_key = ?3 AND lifecycle_state = 'LIVE'",
            )?;
            let mut entries = Vec::with_capacity(request.paths.len());
            'paths: for path in &request.paths {
                let mut item = String::new();
                for name in path.split('/') {
                    let Ok(key) = synck_vcs::naming::namespace_key(name) else {
                        entries.push(None);
                        continue 'paths;
                    };
                    match child
                        .query_row(params![self.repository_id().as_str(), item, key], |row| {
                            row.get(0)
                        })
                        .optional()?
                    {
                        Some(found) => item = found,
                        None => {
                            entries.push(None);
                            continue 'paths;
                        }
                    }
                }
                entries.push(self.entry(tx, &item)?);
            }
            let page = PathsPage {
                through: through.clone(),
                entries,
            };
            if synck_sync::encode(&page).map_err(corrupt)?.len() > MAX_PAGE_BYTES {
                return Err(invalid("the entries of these paths exceed a page"));
            }
            Ok(page)
        })
    }

    /// One page of a folder's live children, `POST /children`. Blocking.
    pub fn children(&self, request: &ChildrenRequest) -> Result<ChildrenPage> {
        self.read_state(|tx, through| {
            let parent = request.parent.as_ref().map_or("", |id| id.as_str());
            let repo_id = self.repository_id().as_str();
            let folder: bool = request.parent.is_none()
                || tx
                    .query_row(
                        "SELECT item_type = 'FOLDER' AND lifecycle_state = 'LIVE'
                         FROM history.vcs_items WHERE repo_id = ?1 AND item_id = ?2",
                        params![repo_id, parent],
                        |row| row.get(0),
                    )
                    .optional()?
                    .unwrap_or(false);
            let mut page = ChildrenPage {
                through: through.clone(),
                entries: Vec::new(),
                has_more: false,
            };
            if !folder {
                return Ok(page);
            }
            let after = request.after.as_deref().unwrap_or("");
            let sql = if request.records {
                "SELECT item_id FROM history.vcs_items
                 WHERE repo_id = ?1 AND name IS NULL AND COALESCE(link_folder_id, '') = ?2
                   AND lifecycle_state = 'LIVE' AND item_id > ?3
                 ORDER BY item_id LIMIT ?4"
            } else {
                "SELECT item_id FROM history.vcs_items
                 WHERE repo_id = ?1 AND COALESCE(parent_folder_id, '') = ?2
                   AND lifecycle_state = 'LIVE' AND name_key IS NOT NULL AND name_key > ?3
                 ORDER BY name_key LIMIT ?4"
            };
            let ids: Vec<String> = tx
                .prepare(sql)?
                .query_map(
                    params![repo_id, parent, after, request.limit as i64 + 1],
                    |row| row.get(0),
                )?
                .collect::<rusqlite::Result<_>>()?;
            page.has_more = ids.len() > request.limit;
            let mut bytes_left = MAX_PAGE_BYTES - PAGE_RESERVE;
            for item_id in ids.iter().take(request.limit) {
                let entry = self
                    .entry(tx, item_id)?
                    .ok_or_else(|| corrupt(format!("state item {item_id} is missing")))?;
                let size = synck_sync::encode(&entry).map_err(corrupt)?.len();
                if size > bytes_left {
                    page.has_more = true;
                    break;
                }
                bytes_left -= size;
                page.entries.push(entry);
            }
            Ok(page)
        })
    }
}
