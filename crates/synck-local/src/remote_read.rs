//! Reading a repository served by a sync server without cloning it: what
//! `synck ls`, `stat`, `cat`, `tree` and `find` show for
//! `https://HOST/v2/repositories/REPO_ID/PATH`.
//!
//! Protocol 3's `/paths` and `/children` give the current tree. A record
//! (an email, a chat) has no name: it is listed in the folder it is filed
//! in under its item ID, and `FOLDER/ITEM_ID` names it. A record's content is
//! rendered from its own history, as `synck item show` renders it. Encrypted
//! repositories are not read this way: their names and content need keys.

use std::collections::BTreeMap;
use std::io::Write;

use serde::Serialize;
use synck_items::reader::{ItemReader, ReadContext, RefReadContext};
use synck_sync::{
    ChildrenRequest, ItemCommit, ItemHistoriesRequest, ItemHistoryPosition, MAX_PAGE_RECORDS,
    PathsRequest, RepositoryIdentity, StateEntry,
};
use synck_vcs::metadata::{Metadata, MetadataRef};
use synck_vcs::object::{Object, VerifyingWriter};
use synck_vcs::types::{CommitEventRow, EventProposal, ItemId, ObjectId};

use crate::portable::{PortableItem, PortableRef};
use crate::remote::{Remote, parse_url};
use crate::{LocalError, Result};

const ID_LENGTH: usize = 36;

fn integrity(error: impl std::fmt::Display) -> LocalError {
    LocalError::Integrity(error.to_string())
}

/// An item and where it is in the current tree.
#[derive(Clone, Debug, Serialize)]
pub struct RemoteEntry {
    /// Slash-separated from the top level; a record's last segment is its ID.
    pub path: String,
    #[serde(flatten)]
    pub state: StateEntry,
}

impl RemoteEntry {
    pub fn is_folder(&self) -> bool {
        self.state.item_type == "FOLDER"
    }

    /// What `ls` names it by.
    pub fn name(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or(&self.path)
    }

    /// A file's size, or its content's.
    pub fn size(&self) -> Option<u64> {
        let content = &self.state.content;
        content
            .get("bytes")
            .map(|content| content.size)
            .or_else(|| (!content.is_empty()).then(|| content.values().map(|c| c.size).sum()))
    }
}

/// What `cat` reads.
pub enum Content {
    /// A file: its bytes went to the writer.
    Bytes(u64),
    /// A record, rendered from its history.
    Item(Box<PortableItem>),
}

/// `https://HOST/v2/repositories/REPO_ID/PATH` split into the repository URL
/// and the path in it, taken as written.
pub fn split_url(input: &str) -> Result<(String, String)> {
    const PREFIX: &str = "/v2/repositories/";
    let Some(start) = input.find(PREFIX).map(|at| at + PREFIX.len()) else {
        return parse_url(input).map(|(url, _)| (url, String::new()));
    };
    let end = input[start..]
        .find('/')
        .map_or(input.len(), |at| start + at);
    let path = input[end..].trim_matches('/').to_string();
    let (url, _) = parse_url(&input[..end])?;
    Ok((url, path))
}

/// One repository on a sync server, read over protocol 3.
pub struct RemoteRepository {
    remote: Remote,
    repository: RepositoryIdentity,
}

impl RemoteRepository {
    /// Connect to the repository at `url` with a read or write `token`.
    pub fn open(url: &str, token: &str) -> Result<Self> {
        let (url, repo_id) = parse_url(url)?;
        let remote = Remote::new(&url, token)?.speaking_3();
        let capabilities = remote.capabilities()?;
        if capabilities.latest.repository.repo_id != repo_id {
            return Err(integrity("the server answered for another repository"));
        }
        if capabilities.protocol_version < 3 {
            return Err(LocalError::Invalid(
                "the server does not serve protocol 3, which reading without a clone needs".into(),
            ));
        }
        if capabilities.encrypted {
            return Err(LocalError::Invalid(
                "an encrypted repository cannot be read without a clone".into(),
            ));
        }
        Ok(Self {
            remote,
            repository: capabilities.latest.repository,
        })
    }

    /// The live item at `path`, or None for the top level. Not found is an
    /// error.
    pub fn entry(&self, path: &str) -> Result<Option<RemoteEntry>> {
        if path.is_empty() {
            return Ok(None);
        }
        let missing = || LocalError::Invalid(format!("{path} is not in the repository"));
        let page = self.remote.paths(&PathsRequest {
            repository: self.repository.clone(),
            paths: vec![path.to_string()],
        })?;
        if let Some(Some(state)) = page.entries.into_iter().next() {
            return Ok(Some(RemoteEntry {
                path: path.to_string(),
                state,
            }));
        }
        // FOLDER/ITEM_ID names a record filed there.
        let (folder, last) = path.rsplit_once('/').unwrap_or(("", path));
        let id = ItemId::parse(last).map_err(|_| missing())?;
        let parent = match self.entry(folder)? {
            Some(entry) if entry.is_folder() => Some(entry.state.item_id),
            Some(_) => return Err(missing()),
            None => None,
        };
        // Every ID has the same length, so the first IDs after one cut short
        // start with the one asked for, if it is there.
        let page = self.remote.children(&ChildrenRequest {
            repository: self.repository.clone(),
            parent,
            records: true,
            after: Some(id.as_str()[..ID_LENGTH - 1].to_string()),
            limit: 16,
        })?;
        let state = page
            .entries
            .into_iter()
            .find(|state| state.item_id == id)
            .ok_or_else(missing)?;
        Ok(Some(RemoteEntry {
            path: path.to_string(),
            state,
        }))
    }

    /// The live items in the folder `entry`, None for the top level: tree
    /// items by name, then, with `records`, records by ID.
    pub fn children(&self, entry: Option<&RemoteEntry>, records: bool) -> Result<Vec<RemoteEntry>> {
        let kinds: &[bool] = if records { &[false, true] } else { &[false] };
        let parent = entry.map(|entry| entry.state.item_id.clone());
        let prefix = entry.map_or(String::new(), |entry| format!("{}/", entry.path));
        let mut children = Vec::new();
        for &records in kinds {
            let mut after = None;
            loop {
                let page = self.remote.children(&ChildrenRequest {
                    repository: self.repository.clone(),
                    parent: parent.clone(),
                    records,
                    after: after.clone(),
                    limit: MAX_PAGE_RECORDS,
                })?;
                let Some(last) = page.entries.last() else {
                    break;
                };
                after = Some(if records {
                    last.item_id.as_str().to_string()
                } else {
                    let name = last
                        .name
                        .as_deref()
                        .ok_or_else(|| integrity("a tree item has no name"))?;
                    synck_vcs::naming::compute_name_key(name).map_err(integrity)?
                });
                let has_more = page.has_more;
                for state in page.entries {
                    let name = match &state.name {
                        Some(name) if !records => name.clone(),
                        None if records => state.item_id.as_str().to_string(),
                        _ => return Err(integrity("a child is not what was listed")),
                    };
                    children.push(RemoteEntry {
                        path: format!("{prefix}{name}"),
                        state,
                    });
                }
                if !has_more {
                    break;
                }
            }
        }
        Ok(children)
    }

    /// Visit the files and folders under the folder `entry`, depth first,
    /// each with its depth below it, starting at 0. Records are not visited.
    pub fn walk(
        &self,
        entry: Option<&RemoteEntry>,
        visit: &mut impl FnMut(&RemoteEntry, usize),
    ) -> Result<()> {
        self.walk_at(entry, 0, visit)
    }

    fn walk_at(
        &self,
        entry: Option<&RemoteEntry>,
        depth: usize,
        visit: &mut impl FnMut(&RemoteEntry, usize),
    ) -> Result<()> {
        for child in self.children(entry, false)? {
            visit(&child, depth);
            if child.is_folder() {
                self.walk_at(Some(&child), depth + 1, visit)?;
            }
        }
        Ok(())
    }

    /// A file's bytes, verified as they are written to `out`, or a record
    /// rendered from its history.
    pub fn read(&self, entry: &RemoteEntry, out: &mut dyn Write) -> Result<Content> {
        let state = &entry.state;
        if state.item_type == "FOLDER" {
            return Err(LocalError::Invalid(format!("{} is a folder", entry.path)));
        }
        if state.item_type != "FILE" {
            return Ok(Content::Item(Box::new(self.render(&state.item_id)?)));
        }
        let Some(content) = state.content.get("bytes") else {
            return Err(integrity(format!("{} has no content", entry.path)));
        };
        let mut written = 0;
        self.remote
            .get_objects(std::slice::from_ref(&content.id), |id, _, bytes| {
                let mut verified = VerifyingWriter::new(id.clone(), &mut *out);
                written = std::io::copy(bytes, &mut verified)
                    .map_err(|error| LocalError::Unreachable(error.to_string()))?;
                verified
                    .finish()
                    .map_err(|error| integrity(format!("object {id}: {error}")))?;
                Ok(())
            })?;
        Ok(Content::Bytes(written))
    }

    /// An item rendered from its whole published history.
    fn render(&self, item_id: &ItemId) -> Result<PortableItem> {
        let mut position = ItemHistoryPosition {
            item_id: item_id.clone(),
            after_seq: 0,
            after_ref_seq: 0,
        };
        let mut events = Vec::new();
        let mut refs = Vec::new();
        let mut commits = BTreeMap::new();
        loop {
            let page = self.remote.item_histories(&ItemHistoriesRequest {
                repository: self.repository.clone(),
                items: vec![position.clone()],
                limit: MAX_PAGE_RECORDS,
            })?;
            let [history] = <[_; 1]>::try_from(page.pages)
                .map_err(|_| integrity("an item history page is not the item's"))?;
            for commit in history.commits {
                commits.insert(commit.repo_seq, commit);
            }
            for row in history.events {
                let CommitEventRow::Item(row) = row else {
                    return Err(integrity("an item event row is a ref's"));
                };
                position.after_seq = row.item_seq as u64;
                events.push(row);
            }
            for row in history.refs {
                let CommitEventRow::Ref(row) = row else {
                    return Err(integrity("a ref event row is an item's"));
                };
                position.after_ref_seq = row.ref_seq as u64;
                refs.push(row);
            }
            if !history.has_more {
                break;
            }
        }

        let mut decoded = events
            .iter()
            .map(|row| row.proposal().map_err(integrity))
            .collect::<Result<Vec<EventProposal>>>()?;
        let mut decoded_refs = refs
            .iter()
            .map(|row| row.proposal().map_err(integrity))
            .collect::<Result<Vec<_>>>()?;
        // Fetch every metadata and body object the history names, at once.
        let mut wanted = Vec::new();
        for event in &decoded {
            wanted.extend(event.set_metadata.as_ref().map(MetadataRef::id));
            wanted.extend(
                event
                    .set_content
                    .as_ref()
                    .and_then(|content| content.get("body"))
                    .cloned(),
            );
        }
        wanted.extend(
            decoded_refs
                .iter()
                .filter_map(|event| event.set_metadata.as_ref().map(MetadataRef::id)),
        );
        wanted.sort();
        wanted.dedup();
        let mut objects: BTreeMap<ObjectId, Vec<u8>> = BTreeMap::new();
        if !wanted.is_empty() {
            self.remote.get_objects(&wanted, |id, size, bytes| {
                let mut payload = Vec::with_capacity(size as usize);
                bytes
                    .read_to_end(&mut payload)
                    .map_err(|error| LocalError::Unreachable(error.to_string()))?;
                objects.insert(id.clone(), payload);
                Ok(())
            })?;
        }
        let metadata = |reference: &mut Option<MetadataRef>| -> Result<()> {
            let Some(reference) = reference else {
                return Ok(());
            };
            if matches!(reference, MetadataRef::Absent(_)) {
                let id = reference.id();
                let payload = objects
                    .get(&id)
                    .ok_or_else(|| integrity(format!("metadata {id} was not served")))?;
                let value = Metadata::verify(&id, payload.clone()).map_err(integrity)?;
                reference.resolve(value).map_err(integrity)?;
            }
            Ok(())
        };
        for event in &mut decoded {
            metadata(&mut event.set_metadata)?;
            let body = event
                .set_content
                .as_ref()
                .and_then(|content| content.get("body"))
                .cloned();
            if let Some(id) = body {
                let payload = objects
                    .get(&id)
                    .ok_or_else(|| integrity(format!("body {id} was not served")))?;
                let object = Object::verify(&id, payload.clone()).map_err(integrity)?;
                synck_items::body_events::restore(
                    std::slice::from_mut(event),
                    &BTreeMap::from([(id, object)]),
                )
                .map_err(integrity)?;
            }
        }
        for event in &mut decoded_refs {
            metadata(&mut event.set_metadata)?;
        }

        let commit = |seq: Option<i64>| -> Result<&ItemCommit> {
            seq.and_then(|seq| commits.get(&(seq as u64)))
                .ok_or_else(|| integrity("a history row has no commit"))
        };
        let committer = |commit: &ItemCommit| -> Result<String> {
            commit
                .committer_id
                .clone()
                .ok_or_else(|| integrity("a protocol 3 commit names no committer"))
        };
        let mut reader =
            ItemReader::for_repository(self.repository.repo_id.clone(), item_id.clone());
        for (row, event) in events.iter().zip(&decoded) {
            let commit = commit(row.repo_seq)?;
            let committer = committer(commit)?;
            reader
                .apply(
                    event,
                    ReadContext {
                        item_seq: row.item_seq,
                        created_at: row.created_at,
                        occurred_at: Some(commit.occurred_at),
                        author: &commit.author_id,
                        committer: &committer,
                    },
                )
                .map_err(integrity)?;
        }
        let mut portable_refs = Vec::new();
        for (row, event) in refs.into_iter().zip(decoded_refs) {
            let commit = commit(row.repo_seq)?;
            let committer = committer(commit)?;
            reader
                .apply_ref(
                    &event,
                    RefReadContext {
                        ref_seq: row.ref_seq,
                        created_at: row.created_at,
                        author: &commit.author_id,
                        committer: &committer,
                    },
                )
                .map_err(integrity)?;
            portable_refs.push(PortableRef {
                ref_seq: row.ref_seq,
                event_type: row.event_type,
                commit_id: row.commit_id,
                repo_seq: row.repo_seq,
                created_at: row.created_at,
                event,
            });
        }
        Ok(PortableItem {
            item: reader.snapshot().map_err(integrity)?,
            refs: portable_refs,
        })
    }
}

/// Whether `name` matches `pattern`, where `*` is any run of characters and
/// `?` any one, as `find -name` matches.
pub fn name_matches(pattern: &str, name: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let name: Vec<char> = name.chars().collect();
    let (mut p, mut n) = (0, 0);
    let mut star = None;
    while n < name.len() {
        match pattern.get(p) {
            Some('*') => {
                star = Some((p, n));
                p += 1;
            }
            Some(c) if *c == '?' || *c == name[n] => {
                p += 1;
                n += 1;
            }
            _ => match star {
                Some((star_p, star_n)) => {
                    p = star_p + 1;
                    n = star_n + 1;
                    star = Some((star_p, star_n + 1));
                }
                None => return false,
            },
        }
    }
    pattern[p..].iter().all(|c| *c == '*')
}
