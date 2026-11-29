//! Backend-independent semantic verification of VCS history and materialized items.

use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::content::EventContent;
use crate::envelope::{CommitEnvelopeValidator, EnvelopeItemState, EnvelopeRefState};
pub use crate::envelope::{VerifyCommit, VerifyEvent, VerifyRefEvent};
use crate::naming::namespace_key;
use crate::transition::{ItemState, apply_event as apply_item_event, check_source_revision};
use crate::types::{
    EventProposal, ItemId, ItemRow, LifecycleState, Timestamp, canonical_json_bytes,
    sha256_prefixed_hex_from_digest_bytes,
};

#[derive(Debug)]
pub struct VerifyItem {
    pub item_id: ItemId,
    pub item_type: String,
    pub parent_folder_id: Option<ItemId>,
    pub name: Option<String>,
    pub name_key: Option<String>,
    pub record_key: Option<String>,
    pub link_folder_id: Option<ItemId>,
    pub head_seq: i64,
    pub ref_head_seq: i64,
    pub lifecycle_state: LifecycleState,
    pub created_at: Timestamp,
    pub created_by: String,
    pub federation_stream_id: Option<String>,
}

#[derive(Clone)]
struct ReplayedItem {
    state: ItemState,
    head_seq: i64,
    content: Option<EventContent>,
    created_at: Timestamp,
    created_by: String,
}

pub struct SemanticVerifier {
    previous_repo_seq: Option<i64>,
    last_item_seq: HashMap<ItemId, i64>,
    last_ref_seq: HashMap<ItemId, i64>,
    tombstoned: HashSet<ItemId>,
    replayed_items: HashMap<ItemId, ReplayedItem>,
    encrypted: bool,
    live_names: HashMap<(Option<ItemId>, String), ItemId>,
    live_keys: HashMap<(String, String), ItemId>,
    linked_records: HashMap<ItemId, HashSet<ItemId>>,
    federation_streams: HashMap<String, ItemId>,
}

impl SemanticVerifier {
    pub fn new(encrypted: bool) -> Self {
        Self {
            previous_repo_seq: None,
            last_item_seq: HashMap::new(),
            last_ref_seq: HashMap::new(),
            tombstoned: HashSet::new(),
            replayed_items: HashMap::new(),
            encrypted,
            live_names: HashMap::new(),
            live_keys: HashMap::new(),
            linked_records: HashMap::new(),
            federation_streams: HashMap::new(),
        }
    }

    pub fn verify_commit(&mut self, commit: &VerifyCommit, events: &[VerifyEvent]) -> Vec<String> {
        self.verify_commit_events(commit, events.iter().map(VerifyCommitEvent::Item))
    }

    pub fn verify_commit_events<'a>(
        &mut self,
        commit: &VerifyCommit,
        events: impl IntoIterator<Item = VerifyCommitEvent<'a>>,
    ) -> Vec<String> {
        let mut replay = self.begin_commit(commit);
        for event in events {
            replay.push(event);
        }
        replay.finish()
    }

    pub fn begin_commit<'a>(&'a mut self, commit: &'a VerifyCommit) -> SemanticCommit<'a> {
        let label = commit
            .repo_seq
            .map(|seq| format!("repo sequence {seq}"))
            .unwrap_or_else(|| "unsequenced commit".to_string());
        let mut findings = Vec::new();
        if self.encrypted && commit.message.is_some() {
            findings.push(format!("{label}: an encrypted repository has no messages"));
        }
        let validator = CommitEnvelopeValidator::begin(commit, &mut self.previous_repo_seq);
        SemanticCommit {
            verifier: self,
            commit,
            validator,
            label,
            findings,
            heads: HashMap::new(),
            ref_heads: HashMap::new(),
            touched: HashMap::new(),
            set_links: HashSet::new(),
            changed_parents: HashSet::new(),
            removed: HashSet::new(),
            stale_item: None,
        }
    }

    /// Start local installation against an already materialized prefix.
    pub fn after(encrypted: bool, previous_repo_seq: i64) -> Self {
        let mut verifier = Self::new(encrypted);
        verifier.previous_repo_seq = (previous_repo_seq != 0).then_some(previous_repo_seq);
        verifier
    }

    /// Materialized rows after replaying against a transaction's prior state.
    pub fn item_rows(&self, repo_id: &crate::types::RepoId) -> HashMap<ItemId, ItemRow> {
        self.iter_replayed_heads()
            .map(|item| {
                let id = item.item_id.clone();
                (
                    id,
                    ItemRow {
                        repo_id: repo_id.clone(),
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
                    },
                )
            })
            .collect()
    }

    pub fn finish(self, items: &[VerifyItem]) -> Vec<String> {
        let mut findings = Vec::new();
        self.finish_with(items, |finding| findings.push(finding));
        findings
    }

    /// Finish verification against the exact item state reconstructed from
    /// the verified history itself.
    ///
    /// This is for history-only replicas that deliberately do not maintain
    /// the ordinary mutable `vcs_items` projection. It still checks global
    /// live-name uniqueness, parent validity, and folder acyclicity.
    pub fn finish_replayed(self) -> Vec<String> {
        let items = self.replayed_heads();
        self.finish(&items)
    }

    /// The structural head of every item, as replay of the verified commits
    /// leaves it.
    pub fn replayed_heads(&self) -> Vec<VerifyItem> {
        self.iter_replayed_heads().collect()
    }

    fn iter_replayed_heads(&self) -> impl Iterator<Item = VerifyItem> + '_ {
        self.replayed_items
            .iter()
            .map(|(item_id, replayed)| VerifyItem {
                item_id: item_id.clone(),
                item_type: replayed.state.item_type.clone(),
                parent_folder_id: replayed.state.parent_folder_id.clone(),
                name: replayed.state.name.clone(),
                name_key: replayed.state.name_key.clone(),
                record_key: replayed.state.record_key.clone(),
                link_folder_id: replayed.state.link_folder_id.clone(),
                head_seq: replayed.head_seq,
                ref_head_seq: self.last_ref_seq.get(item_id).copied().unwrap_or(0),
                lifecycle_state: replayed.state.lifecycle_state,
                created_at: replayed.created_at,
                created_by: replayed.created_by.clone(),
                federation_stream_id: replayed.state.federation_stream_id.clone(),
            })
    }

    pub fn finish_with(self, items: &[VerifyItem], mut push: impl FnMut(String)) {
        let materialized: HashMap<&ItemId, &VerifyItem> =
            items.iter().map(|item| (&item.item_id, item)).collect();
        for item_id in self.replayed_items.keys() {
            if !materialized.contains_key(item_id) {
                push(format!(
                    "item {item_id}: event history has no materialized item"
                ));
            }
        }
        for owner_item_id in self.last_ref_seq.keys() {
            if !materialized.contains_key(owner_item_id) {
                push(format!(
                    "item {owner_item_id}: ref history has no materialized owner"
                ));
            }
        }
        for item in items {
            let Some(replayed) = self.replayed_items.get(&item.item_id) else {
                push(format!(
                    "item {}: materialized item has no event history",
                    item.item_id
                ));
                continue;
            };
            if item.item_type != replayed.state.item_type
                || item.parent_folder_id != replayed.state.parent_folder_id
                || item.name != replayed.state.name
                || item.name_key != replayed.state.name_key
                || item.record_key != replayed.state.record_key
                || item.link_folder_id != replayed.state.link_folder_id
                || item.head_seq != replayed.head_seq
                || item.ref_head_seq != self.last_ref_seq.get(&item.item_id).copied().unwrap_or(0)
                || item.lifecycle_state != replayed.state.lifecycle_state
                || item.created_at != replayed.created_at
                || item.created_by != replayed.created_by
                || item.federation_stream_id != replayed.state.federation_stream_id
            {
                push(format!(
                    "item {}: materialized state does not match event history",
                    item.item_id
                ));
            }
            if self.last_item_seq.get(&item.item_id) != Some(&item.head_seq) {
                push(format!("item {}: head sequence mismatch", item.item_id));
            }
            if self.last_ref_seq.get(&item.item_id).copied().unwrap_or(0) != item.ref_head_seq {
                push(format!("item {}: ref head sequence mismatch", item.item_id));
            }
            match item.name.as_deref().map(namespace_key) {
                None if item.name_key.is_none() => {}
                Some(Ok(key)) if Some(&key) == item.name_key.as_ref() => {}
                None | Some(Ok(_)) => push(format!("item {}: name key mismatch", item.item_id)),
                Some(Err(error)) => push(format!(
                    "item {}: invalid name {:?}: {error}",
                    item.item_id, item.name
                )),
            }
            if item.federation_stream_id.as_deref() == Some("") {
                push(format!("item {}: empty federation stream ID", item.item_id));
            }
        }

        let mut live_names = HashSet::new();
        for item in items {
            if item.lifecycle_state == LifecycleState::Live
                && let Some(name_key) = &item.name_key
                && !live_names.insert((item.parent_folder_id.clone(), name_key.clone()))
            {
                push(format!(
                    "item {}: duplicate live portable name",
                    item.item_id
                ));
            }
            if let Some(parent_id) = item.parent_folder_id.as_ref() {
                match materialized.get(parent_id) {
                    None => push(format!(
                        "item {}: parent {parent_id} is absent",
                        item.item_id
                    )),
                    Some(parent) if parent.item_type != "FOLDER" => push(format!(
                        "item {}: parent {parent_id} is not a folder",
                        item.item_id
                    )),
                    Some(_) => {}
                }
            }
        }
        verify_acyclic(items, &materialized, &mut push);
    }

    /// The digest of the structural state after the commits verified so far.
    pub fn state_digest(&self) -> Result<String, crate::errors::CoreError> {
        let mut item_ids: Vec<&ItemId> = self.replayed_items.keys().collect();
        item_ids.sort_by_key(|item_id| item_id.as_str());
        let mut digest = Sha256::new();
        digest.update(b"synck-state-v2\n");
        for item_id in item_ids {
            let item = &self.replayed_items[item_id];
            let state = &item.state;
            let content: serde_json::Map<String, Value> = item
                .content
                .iter()
                .flat_map(|content| content.roles())
                .map(|(role, entry)| {
                    (
                        role.clone(),
                        json!({"id": entry.id, "size": entry.size.to_string()}),
                    )
                })
                .collect();
            let value: Value = json!({
                "item_id": item_id.as_str(),
                "item_type": state.item_type,
                "parent_folder_id": state.parent_folder_id.as_ref().map(ItemId::as_str),
                "name": state.name,
                "name_key": state.name_key,
                "record_key": state.record_key,
                "link_folder_id": state.link_folder_id.as_ref().map(ItemId::as_str),
                "content": content,
                "head_seq": item.head_seq.to_string(),
                "ref_head_seq": self.last_ref_seq.get(item_id).copied().unwrap_or(0).to_string(),
                "lifecycle_state": state.lifecycle_state,
                "federation_stream_id": state.federation_stream_id,
            });
            digest.update(canonical_json_bytes(&value)?);
            digest.update(b"\n");
        }
        Ok(sha256_prefixed_hex_from_digest_bytes(
            digest.finalize().into(),
        ))
    }

    /// Apply the rules on a commit's final state. `touched` maps each item the
    /// commit changed to its state before the commit, so atomic swaps pass.
    fn check_commit_end(
        &mut self,
        label: &str,
        touched: &HashMap<ItemId, Option<ItemState>>,
        set_links: &HashSet<ItemId>,
        findings: &mut Vec<String>,
    ) {
        for before in touched.values().flatten() {
            if before.lifecycle_state == LifecycleState::Live {
                if let Some(name_key) = &before.name_key {
                    self.live_names
                        .remove(&(before.parent_folder_id.clone(), name_key.clone()));
                }
                if let Some(key) = &before.record_key {
                    self.live_keys
                        .remove(&(before.item_type.clone(), key.clone()));
                }
            }
        }
        for before in touched.values().flatten() {
            if let Some(stream) = &before.federation_stream_id {
                self.federation_streams.remove(stream);
            }
        }
        for (item_id, before) in touched {
            if let Some(folder) = before
                .as_ref()
                .and_then(|state| state.link_folder_id.as_ref())
                && let Some(records) = self.linked_records.get_mut(folder)
            {
                records.remove(item_id);
            }
        }
        enum ParentCheck {
            Visiting,
            Done { cycle: bool },
        }
        let mut parent_checks = HashMap::new();
        let mut path = Vec::new();
        for (item_id, before) in touched {
            let Some(item) = self.replayed_items.get(item_id) else {
                continue;
            };
            let state = &item.state;
            let mut report = |rule: &str| findings.push(format!("{label}: item {item_id}: {rule}"));
            if state.lifecycle_state == LifecycleState::Live {
                if let Some(name_key) = &state.name_key {
                    let slot = (state.parent_folder_id.clone(), name_key.clone());
                    if self.live_names.insert(slot, item_id.clone()).is_some() {
                        report("duplicate live name");
                    }
                }
                if let Some(key) = &state.record_key {
                    let slot = (state.item_type.clone(), key.clone());
                    if self.live_keys.insert(slot, item_id.clone()).is_some() {
                        report("duplicate live record key");
                    }
                }
            }
            if let Some(stream) = &state.federation_stream_id
                && self
                    .federation_streams
                    .insert(stream.clone(), item_id.clone())
                    .is_some()
            {
                report("duplicate federation stream");
            }
            if let Some(parent) = &state.parent_folder_id {
                match self.replayed_items.get(parent) {
                    Some(parent) if parent.state.item_type == "FOLDER" => {}
                    _ => report("parent is not a folder in this repository"),
                }
                if before
                    .as_ref()
                    .and_then(|state| state.parent_folder_id.as_ref())
                    != Some(parent)
                {
                    let mut current = Some(item_id);
                    let cycle = loop {
                        let Some(ancestor) = current else {
                            break false;
                        };
                        match parent_checks.get(ancestor) {
                            Some(ParentCheck::Done { cycle }) => break *cycle,
                            Some(ParentCheck::Visiting) => break true,
                            None => {
                                parent_checks.insert(ancestor, ParentCheck::Visiting);
                                path.push(ancestor);
                            }
                        }
                        current = self
                            .replayed_items
                            .get(ancestor)
                            .and_then(|item| item.state.parent_folder_id.as_ref());
                    };
                    for ancestor in path.drain(..) {
                        parent_checks.insert(ancestor, ParentCheck::Done { cycle });
                    }
                    if cycle {
                        report("folder cycle");
                    }
                }
            }
            let Some(target) = &state.link_folder_id else {
                continue;
            };
            if state.lifecycle_state == LifecycleState::Tombstoned {
                continue;
            }
            self.linked_records
                .entry(target.clone())
                .or_default()
                .insert(item_id.clone());
            if state.federation_stream_id.is_some() {
                report("a federated item has a link");
            }
            let unchanged = before.is_some() && !set_links.contains(item_id);
            match self.replayed_items.get(target) {
                Some(folder) if folder.state.item_type == "FOLDER" => {
                    match folder.state.lifecycle_state {
                        LifecycleState::Live => {}
                        LifecycleState::Trash if unchanged => {}
                        LifecycleState::Trash => report("link set to a folder in the trash"),
                        LifecycleState::Tombstoned => report("link to a tombstoned folder"),
                    }
                }
                _ => report("link target is not a folder in this repository"),
            }
        }
        for item_id in touched.keys() {
            let Some(item) = self.replayed_items.get(item_id) else {
                continue;
            };
            if item.state.lifecycle_state == LifecycleState::Tombstoned
                && self
                    .linked_records
                    .get(item_id)
                    .is_some_and(|records| !records.is_empty())
            {
                findings.push(format!(
                    "{label}: item {item_id}: tombstoned with records still linked"
                ));
            }
        }
    }

    fn load_item<E>(
        &mut self,
        id: &ItemId,
        lookup: &mut impl FnMut(&ItemId) -> Result<Option<ItemRow>, E>,
    ) -> Result<(), E> {
        if !self.replayed_items.contains_key(id)
            && let Some(item) = lookup(id)?
        {
            self.last_item_seq.insert(id.clone(), item.head_seq);
            self.last_ref_seq.insert(id.clone(), item.ref_head_seq);
            if item.lifecycle_state == LifecycleState::Tombstoned {
                self.tombstoned.insert(id.clone());
            }
            self.replayed_items.insert(
                id.clone(),
                ReplayedItem {
                    state: ItemState::from(&item),
                    head_seq: item.head_seq,
                    content: None,
                    created_at: item.created_at,
                    created_by: item.created_by,
                },
            );
        }
        Ok(())
    }

    fn replay_event(
        &mut self,
        commit: &VerifyCommit,
        event: &VerifyEvent,
        proposal: &EventProposal,
        context: &str,
        findings: &mut Vec<String>,
    ) {
        let existed = self.replayed_items.contains_key(&event.item_id);
        if !existed {
            let Some(create) = proposal.create_item.as_ref() else {
                return;
            };
            let state = match ItemState::from_create(create, None) {
                Ok(state) => state,
                Err(error) => {
                    findings.push(format!("{context}: invalid created name: {error}"));
                    return;
                }
            };
            self.replayed_items.insert(
                event.item_id.clone(),
                ReplayedItem {
                    state,
                    head_seq: 0,
                    content: None,
                    created_at: commit.created_at,
                    created_by: commit.author_id.clone(),
                },
            );
        }
        let Some(item) = self.replayed_items.get_mut(&event.item_id) else {
            return;
        };
        if proposal.set_is_federated == Some(true)
            && matches!(item.state.item_type.as_str(), "FOLDER" | "LOCAL_COMPANION")
        {
            findings.push(format!("{context}: this item type is never federated"));
        }
        if let Err(error) = apply_item_event(&mut item.state, proposal) {
            findings.push(format!("{context}: {error}"));
            return;
        }
        item.head_seq = event.item_seq;
        if proposal.replaces_content() {
            item.content.clone_from(&proposal.set_content);
        }
    }
}

/// Incremental semantic replay of one commit.
pub struct SemanticCommit<'a> {
    verifier: &'a mut SemanticVerifier,
    commit: &'a VerifyCommit,
    validator: CommitEnvelopeValidator,
    label: String,
    findings: Vec<String>,
    heads: HashMap<ItemId, EnvelopeItemState>,
    ref_heads: HashMap<ItemId, EnvelopeRefState>,
    touched: HashMap<ItemId, Option<ItemState>>,
    set_links: HashSet<ItemId>,
    changed_parents: HashSet<ItemId>,
    removed: HashSet<ItemId>,
    stale_item: Option<ItemId>,
}

pub struct ReplayChanges {
    pub changed_parents: HashSet<ItemId>,
    pub set_links: HashSet<ItemId>,
    pub removed: HashSet<ItemId>,
}

impl SemanticCommit<'_> {
    /// Replay the row and return its parent after an item event.
    pub fn push(&mut self, event: VerifyCommitEvent<'_>) -> Option<ItemId> {
        match self.push_with(event, |_| Ok::<_, std::convert::Infallible>(None)) {
            Ok(parent) => parent,
            Err(never) => match never {},
        }
    }

    /// Replay against a materialized prefix, reading prior item state on demand.
    pub fn push_with<E>(
        &mut self,
        event: VerifyCommitEvent<'_>,
        mut lookup: impl FnMut(&ItemId) -> Result<Option<ItemRow>, E>,
    ) -> Result<Option<ItemId>, E> {
        let label = self.label.as_str();
        let commit = self.commit;
        match event {
            VerifyCommitEvent::Item(event) => {
                if !self.heads.contains_key(&event.item_id) {
                    self.verifier.load_item(&event.item_id, &mut lookup)?;
                }
                let item = self.heads.entry(event.item_id.clone()).or_insert_with(|| {
                    let replayed = self.verifier.replayed_items.get(&event.item_id);
                    EnvelopeItemState::from_head(
                        self.verifier.last_item_seq.get(&event.item_id).copied(),
                        self.verifier.tombstoned.contains(&event.item_id),
                        replayed.map(|item| item.state.sequencing_mode()),
                        replayed.and_then(|item| item.state.federation_stream_id.clone()),
                    )
                });
                if let Some(proposal) = self.validator.validate_event(event, item) {
                    if proposal.base_seq != item.commit_base_seq {
                        self.stale_item = Some(event.item_id.clone());
                    }
                    if proposal.create_item.is_some()
                        || proposal.set_parent.is_some()
                        || proposal.set_in_trash == Some(false)
                    {
                        self.changed_parents.insert(event.item_id.clone());
                    }
                    if proposal.set_in_trash == Some(true) || proposal.set_tombstoned == Some(true)
                    {
                        self.removed.insert(event.item_id.clone());
                    }
                    let context = format!("{label} event {}", event.commit_event_idx);
                    if let Err(error) =
                        crate::naming::check_name_form(&proposal, self.verifier.encrypted)
                    {
                        self.findings.push(format!("{context}: {error}"));
                    }
                    if let Some(source) = proposal.source_revision()
                        && let Err(error) = check_source_revision(
                            &event.item_id,
                            source,
                            match self.verifier.last_item_seq.get(&source.item_id) {
                                Some(seq) => Some(*seq),
                                None => lookup(&source.item_id)?.map(|item| item.head_seq),
                            },
                        )
                    {
                        self.findings.push(format!("{context}: {error}"));
                    }
                    self.touched
                        .entry(event.item_id.clone())
                        .or_insert_with(|| {
                            let replayed = self.verifier.replayed_items.get(&event.item_id);
                            replayed.map(|item| item.state.clone())
                        });
                    if proposal.set_link.is_some() {
                        self.set_links.insert(event.item_id.clone());
                    }
                    self.verifier.replay_event(
                        commit,
                        event,
                        &proposal,
                        &context,
                        &mut self.findings,
                    );
                }
                let parent = self
                    .verifier
                    .replayed_items
                    .get(&event.item_id)
                    .and_then(|item| item.state.parent_folder_id.clone());
                Ok(parent)
            }
            VerifyCommitEvent::Ref(event) => {
                if !self.ref_heads.contains_key(&event.owner_item_id) {
                    self.verifier.load_item(&event.owner_item_id, &mut lookup)?;
                }
                match self.verifier.replayed_items.get(&event.owner_item_id) {
                    None => self.findings.push(format!(
                        "{label} ref event {}: owner item is absent",
                        event.commit_event_idx
                    )),
                    Some(owner) if owner.state.lifecycle_state == LifecycleState::Tombstoned => {
                        self.findings.push(format!(
                            "{label} ref event {}: owner item is tombstoned",
                            event.commit_event_idx
                        ));
                    }
                    Some(_) => {}
                }
                let owner = self
                    .ref_heads
                    .entry(event.owner_item_id.clone())
                    .or_insert_with(|| EnvelopeRefState {
                        head_seq: self
                            .verifier
                            .last_ref_seq
                            .get(&event.owner_item_id)
                            .copied()
                            .unwrap_or(0),
                        ..EnvelopeRefState::default()
                    });
                if let Some(proposal) = self.validator.validate_ref_event(event, owner)
                    && Some(proposal.base_ref_seq) != owner.commit_base_seq
                {
                    self.stale_item = Some(event.owner_item_id.clone());
                }
                Ok(None)
            }
        }
    }

    pub fn stale_item(&self) -> Option<&ItemId> {
        self.stale_item.as_ref()
    }

    pub fn finding(&self) -> Option<&str> {
        self.validator
            .finding()
            .or_else(|| self.findings.first().map(String::as_str))
    }

    pub fn finish(self) -> Vec<String> {
        self.finish_inner(true)
    }

    /// Complete event validation. The caller checks final constraints using
    /// the transaction's indexes over both touched and untouched items.
    pub fn finish_events(mut self) -> (Vec<String>, ReplayChanges) {
        let changes = ReplayChanges {
            changed_parents: std::mem::take(&mut self.changed_parents),
            set_links: std::mem::take(&mut self.set_links),
            removed: std::mem::take(&mut self.removed),
        };
        (self.finish_inner(false), changes)
    }

    fn finish_inner(self, check_namespace: bool) -> Vec<String> {
        let mut findings = self.validator.finish();
        findings.extend(self.findings);
        if check_namespace {
            self.verifier.check_commit_end(
                &self.label,
                &self.touched,
                &self.set_links,
                &mut findings,
            );
        }
        for (item_id, item) in self.heads {
            if let Some(head_seq) = item.head_seq {
                self.verifier
                    .last_item_seq
                    .insert(item_id.clone(), head_seq);
            }
            if item.tombstoned {
                self.verifier.tombstoned.insert(item_id);
            }
        }
        for (owner_item_id, owner) in self.ref_heads {
            self.verifier
                .last_ref_seq
                .insert(owner_item_id, owner.head_seq);
        }
        findings
    }
}

#[derive(Clone, Copy)]
pub enum VerifyCommitEvent<'a> {
    Item(&'a VerifyEvent),
    Ref(&'a VerifyRefEvent),
}

fn verify_acyclic(
    items: &[VerifyItem],
    by_id: &HashMap<&ItemId, &VerifyItem>,
    push: &mut impl FnMut(String),
) {
    #[derive(Clone, Copy, Eq, PartialEq)]
    enum Mark {
        Unvisited,
        Visiting,
        Done,
    }
    let mut marks: HashMap<ItemId, Mark> = items
        .iter()
        .map(|item| (item.item_id.clone(), Mark::Unvisited))
        .collect();
    for start in items {
        if marks.get(&start.item_id) != Some(&Mark::Unvisited) {
            continue;
        }
        let mut path = Vec::new();
        let mut current = start.item_id.clone();
        loop {
            match marks.get(&current).copied().unwrap_or(Mark::Done) {
                Mark::Done => break,
                Mark::Visiting => {
                    push(format!("item {current}: folder cycle detected"));
                    break;
                }
                Mark::Unvisited => {
                    marks.insert(current.clone(), Mark::Visiting);
                    path.push(current.clone());
                    let Some(parent) = by_id
                        .get(&current)
                        .and_then(|item| item.parent_folder_id.clone())
                    else {
                        break;
                    };
                    current = parent;
                }
            }
        }
        for item_id in path {
            marks.insert(item_id, Mark::Done);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        CreateItem, EventsDigest, RefEventProposal, canonical_commit_bytes_for_hash,
        canonical_event_proposal_bytes, canonical_ref_event_proposal_bytes, compute_commit_id,
    };

    /// A commit by "author" over `envelopes`, in commit order.
    fn commit_over(repo_seq: i64, message: Option<&str>, envelopes: &[&[u8]]) -> VerifyCommit {
        let mut digest = EventsDigest::default();
        for envelope in envelopes {
            digest.push(envelope);
        }
        let events_digest = digest.finish(Some(repo_seq));
        let author = "author".to_string();
        let committer = "committer".to_string();
        let bytes = canonical_commit_bytes_for_hash(
            &author,
            &committer,
            None,
            message,
            envelopes.len(),
            &events_digest,
        )
        .unwrap();
        VerifyCommit {
            commit_id: Some(compute_commit_id(&bytes)),
            repo_seq: Some(repo_seq),
            committer_id: committer,
            occurred_at: None,
            created_at: Timestamp::from_timestamp(repo_seq, 0).unwrap(),
            author_id: author,
            message: message.map(str::to_string),
            event_count: Some(envelopes.len() as i32),
        }
    }

    fn valid_history() -> (VerifyCommit, Vec<VerifyEvent>, VerifyItem) {
        let item_id = ItemId::new();
        let proposal = EventProposal {
            set_link: None,
            merged_from: None,
            item_id: Some(item_id.clone()),
            event_type: "FILE::CREATE".to_string(),
            set_metadata: None,
            set_content: Some(crate::content::EventContent::bytes(
                crate::types::ObjectId::from_digest([7; 32]),
                7,
            )),
            create_item: Some(CreateItem {
                key: None,
                link: None,
                derived_from: None,
                item_type: "FILE".to_string(),
                parent_folder_id: None,
                name: Some("file.txt".to_string()),
            }),
            set_parent: None,
            set_name: None,
            set_tombstoned: None,
            set_in_trash: None,
            set_is_federated: None,
            set_federation_stream_id: None,
            base_seq: None,
        };
        let payload = canonical_event_proposal_bytes(&proposal).unwrap();
        let commit = commit_over(1, Some("message"), &[&payload]);
        let event = VerifyEvent {
            commit_event_idx: 0,
            item_id: item_id.clone(),
            item_seq: 1,
            event_type: "FILE::CREATE".to_string(),
            payload,
        };
        let item = VerifyItem {
            link_folder_id: None,
            record_key: None,
            item_id,
            item_type: "FILE".to_string(),
            parent_folder_id: None,
            name: Some("file.txt".to_string()),
            name_key: Some("file.txt".to_string()),
            head_seq: 1,
            ref_head_seq: 0,
            lifecycle_state: LifecycleState::Live,
            created_at: commit.created_at,
            created_by: commit.author_id.clone(),
            federation_stream_id: None,
        };
        (commit, vec![event], item)
    }

    #[test]
    fn valid_history_and_materialization_pass() {
        let (commit, events, mut item) = valid_history();
        let findings = |item: &VerifyItem| {
            let mut verifier = SemanticVerifier::new(false);
            assert!(verifier.verify_commit(&commit, &events).is_empty());
            verifier.finish(std::slice::from_ref(item))
        };
        assert!(findings(&item).is_empty());
        let mismatch = [format!(
            "item {}: materialized state does not match event history",
            item.item_id
        )];
        item.created_at = Timestamp::UNIX_EPOCH;
        assert_eq!(findings(&item), mismatch);
        item.created_at = commit.created_at;
        item.created_by.clone_from(&commit.committer_id);
        assert_eq!(findings(&item), mismatch);
    }

    #[test]
    fn payload_corruption_is_reported() {
        let (commit, mut events, _) = valid_history();
        let last = events[0].payload.len() - 1;
        events[0].payload[last] ^= 0xff;
        let findings = SemanticVerifier::new(false).verify_commit(&commit, &events);
        assert!(
            findings
                .iter()
                .any(|finding| finding.contains("commit ID mismatch"))
        );
    }

    fn ref_commit(
        repo_seq: i64,
        item_event: Option<&VerifyEvent>,
        ref_event: &VerifyRefEvent,
    ) -> VerifyCommit {
        match item_event {
            Some(event) => commit_over(repo_seq, None, &[&event.payload, &ref_event.payload]),
            None => commit_over(repo_seq, None, &[&ref_event.payload]),
        }
    }

    fn verify_ref_event(owner_item_id: ItemId, commit_event_idx: i32) -> VerifyRefEvent {
        let proposal = RefEventProposal {
            owner_item_id: owner_item_id.clone(),
            event_type: "FILE_VERSION::CREATE".to_string(),
            set_metadata: Some(
                crate::metadata::MetadataRef::new(
                    serde_json::json!({"file_item_id": owner_item_id.as_str()}),
                )
                .unwrap(),
            ),
            set_content: None,
            base_ref_seq: 0,
        };
        let payload = canonical_ref_event_proposal_bytes(&proposal).unwrap();
        VerifyRefEvent {
            commit_event_idx,
            owner_item_id,
            ref_seq: 1,
            event_type: proposal.event_type,
            payload,
        }
    }

    #[test]
    fn ref_before_owner_creation_is_rejected_at_event_position() {
        let item_id = ItemId::new();
        let ref_event = verify_ref_event(item_id, 0);
        let commit = ref_commit(1, None, &ref_event);
        let mut verifier = SemanticVerifier::new(false);
        let findings = verifier.verify_commit_events(&commit, [VerifyCommitEvent::Ref(&ref_event)]);
        assert!(
            findings
                .iter()
                .any(|finding| finding.contains("owner item is absent"))
        );
    }

    #[test]
    fn ref_after_owner_tombstone_is_rejected_at_event_position() {
        let (create_commit, create_events, _) = valid_history();
        let item_id = create_events[0].item_id.clone();
        let tombstone = EventProposal {
            set_link: None,
            merged_from: None,
            item_id: Some(item_id.clone()),
            event_type: "FILE::TOMBSTONE".to_string(),
            set_metadata: None,
            set_content: None,
            create_item: None,
            set_parent: None,
            set_name: None,
            set_tombstoned: Some(true),
            set_in_trash: None,
            set_is_federated: None,
            set_federation_stream_id: None,
            base_seq: Some(1),
        };
        let payload = canonical_event_proposal_bytes(&tombstone).unwrap();
        let item_event = VerifyEvent {
            commit_event_idx: 0,
            item_id: item_id.clone(),
            item_seq: 2,
            event_type: tombstone.event_type,
            payload,
        };
        let ref_event = verify_ref_event(item_id, 1);
        let commit = ref_commit(2, Some(&item_event), &ref_event);
        let mut verifier = SemanticVerifier::new(false);
        assert!(
            verifier
                .verify_commit(&create_commit, &create_events)
                .is_empty()
        );
        let findings = verifier.verify_commit_events(
            &commit,
            [
                VerifyCommitEvent::Item(&item_event),
                VerifyCommitEvent::Ref(&ref_event),
            ],
        );
        assert!(
            findings
                .iter()
                .any(|finding| finding.contains("owner item is tombstoned"))
        );
    }

    #[test]
    fn item_event_after_ref_event_is_rejected() {
        let (create_commit, create_events, _) = valid_history();
        let item_id = create_events[0].item_id.clone();
        let mut verifier = SemanticVerifier::new(false);
        assert!(
            verifier
                .verify_commit(&create_commit, &create_events)
                .is_empty()
        );

        let mut ref_event = verify_ref_event(item_id.clone(), 0);
        let item_proposal = EventProposal {
            set_link: None,
            merged_from: None,
            item_id: Some(item_id.clone()),
            event_type: "FILE::SET_METADATA".to_string(),
            set_metadata: Some(
                crate::metadata::MetadataRef::new(serde_json::json!({"key": "value"})).unwrap(),
            ),
            set_content: None,
            create_item: None,
            set_parent: None,
            set_name: None,
            set_tombstoned: None,
            set_in_trash: None,
            set_is_federated: None,
            set_federation_stream_id: None,
            base_seq: Some(1),
        };
        let item_payload = canonical_event_proposal_bytes(&item_proposal).unwrap();
        let item_event = VerifyEvent {
            commit_event_idx: 1,
            item_id,
            item_seq: 2,
            event_type: item_proposal.event_type,
            payload: item_payload,
        };
        ref_event.commit_event_idx = 0;
        let commit = commit_over(2, None, &[&ref_event.payload, &item_event.payload]);
        let findings = verifier.verify_commit_events(
            &commit,
            [
                VerifyCommitEvent::Ref(&ref_event),
                VerifyCommitEvent::Item(&item_event),
            ],
        );
        assert!(
            findings
                .iter()
                .any(|finding| finding.contains("item event follows a ref event"))
        );
    }

    #[test]
    fn the_same_commit_format_accepts_item_only_history() {
        let (_, events, _) = valid_history();
        let commit = commit_over(1, None, &[&events[0].payload]);
        let mut verifier = SemanticVerifier::new(false);
        let findings = verifier.verify_commit(&commit, &events);
        assert!(findings.is_empty(), "{findings:?}");
        let mut changed = commit.clone();
        changed.committer_id = "another committer".into();
        let findings = SemanticVerifier::new(false).verify_commit(&changed, &events);
        assert!(
            findings
                .iter()
                .any(|finding| finding.contains("commit ID mismatch"))
        );
        changed = commit;
        changed.occurred_at = Some("2026-10-28T12:00:00Z".parse().unwrap());
        let findings = SemanticVerifier::new(false).verify_commit(&changed, &events);
        assert!(
            findings
                .iter()
                .any(|finding| finding.contains("commit ID mismatch"))
        );
    }
}
