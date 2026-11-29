use std::collections::HashMap;

use synck_vcs::types::{
    EventProposal, EventsDigest, ItemId, RefEventProposal, canonical_commit_bytes_for_hash,
    canonical_event_proposal_bytes, canonical_ref_event_proposal_bytes, compute_commit_id,
};
use synck_vcs::verify::{
    SemanticVerifier, VerifyCommit, VerifyCommitEvent, VerifyEvent, VerifyRefEvent,
};

/// Replay each commit of `records.json`: core validity needs no family code.
#[test]
fn external_record_vectors() {
    let vectors: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("../../../docs/spec/vectors/records.json")).unwrap();
    for vector in &vectors {
        replay(vector, false);
    }
}

/// `name-tags.json`: tags under a given key, and histories that replay
/// them without it.
#[test]
fn external_name_tag_vectors() {
    let vectors: serde_json::Value =
        serde_json::from_str(include_str!("../../../docs/spec/vectors/name-tags.json")).unwrap();
    let key: [u8; 32] = hex::decode(vectors["key_hex"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    for case in vectors["tags"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let tag = synck_vcs::naming::name_tag(&key, name).ok();
        assert_eq!(tag.as_deref(), case["tag"].as_str(), "{name}");
        if let Some(tag) = tag {
            assert!(synck_vcs::naming::is_name_tag(&tag));
        }
    }
    for vector in vectors["histories"].as_array().unwrap() {
        replay(vector, vector["encrypted"].as_bool().unwrap());
    }
}

fn replay(vector: &serde_json::Value, encrypted: bool) {
    {
        let name = vector["name"].as_str().unwrap();
        let mut verifier = SemanticVerifier::new(encrypted);
        let mut item_seq: HashMap<ItemId, i64> = HashMap::new();
        let mut ref_seq: HashMap<ItemId, i64> = HashMap::new();
        let mut parents: HashMap<ItemId, Option<ItemId>> = HashMap::new();
        for (index, commit) in vector["commits"].as_array().unwrap().iter().enumerate() {
            let mut hasher = EventsDigest::default();
            let mut position = 0;
            let mut events = Vec::new();
            let mut event_parents = Vec::new();
            for event in commit["events"].as_array().unwrap() {
                let item_id = ItemId::parse(event["item_id"].as_str().unwrap()).unwrap();
                let proposal: EventProposal = serde_json::from_value(event.clone()).unwrap();
                // Some invalid events have no envelope: the encoder refuses them.
                let Ok(payload) = canonical_event_proposal_bytes(&proposal) else {
                    assert!(!commit["valid"].as_bool().unwrap(), "{name} commit {index}");
                    return;
                };
                hasher.push(&payload);
                let seq = item_seq.entry(item_id.clone()).or_default();
                *seq += 1;
                let previous = parents.get(&item_id).cloned().flatten();
                let after = match (event.get("create_item"), event.get("set_parent")) {
                    (Some(create), _) => create["parent_folder_id"]
                        .as_str()
                        .map(|id| ItemId::parse(id).unwrap()),
                    (None, Some(parent)) => parent.as_str().map(|id| ItemId::parse(id).unwrap()),
                    (None, None) => previous,
                };
                parents.insert(item_id.clone(), after.clone());
                event_parents.push(after);
                events.push(VerifyEvent {
                    commit_event_idx: position,
                    item_seq: *seq,
                    item_id,
                    event_type: event["event_type"].as_str().unwrap().to_string(),
                    payload,
                });
                position += 1;
            }
            let mut ref_events = Vec::new();
            for event in commit["ref_events"].as_array().into_iter().flatten() {
                let owner = ItemId::parse(event["owner_item_id"].as_str().unwrap()).unwrap();
                let proposal: RefEventProposal = serde_json::from_value(event.clone()).unwrap();
                let payload = canonical_ref_event_proposal_bytes(&proposal).unwrap();
                hasher.push(&payload);
                let seq = ref_seq.entry(owner.clone()).or_default();
                *seq += 1;
                ref_events.push(VerifyRefEvent {
                    commit_event_idx: position,
                    owner_item_id: owner,
                    ref_seq: *seq,
                    event_type: event["event_type"].as_str().unwrap().to_string(),
                    payload,
                });
                position += 1;
            }
            let events_digest = hasher.finish(Some(index as i64 + 1));
            let author = "author".to_string();
            let message = commit["message"].as_str().map(str::to_string);
            let commit_id = canonical_commit_bytes_for_hash(
                &author,
                &author,
                None,
                message.as_deref(),
                position as usize,
                &events_digest,
            )
            .ok()
            .map(|bytes| compute_commit_id(&bytes));
            let header = VerifyCommit {
                commit_id,
                repo_seq: Some(index as i64 + 1),
                author_id: author.clone(),
                committer_id: author,
                occurred_at: None,
                created_at: synck_vcs::types::Timestamp::UNIX_EPOCH,
                message,
                event_count: Some(position),
            };
            let mut replay = verifier.begin_commit(&header);
            let parents = events
                .iter()
                .map(|event| replay.push(VerifyCommitEvent::Item(event)))
                .collect::<Vec<_>>();
            for event in &ref_events {
                replay.push(VerifyCommitEvent::Ref(event));
            }
            let findings = replay.finish();
            let valid = commit["valid"].as_bool().unwrap();
            assert_eq!(
                findings.is_empty(),
                valid,
                "{name} commit {index}: {findings:?}"
            );
            if !valid {
                break;
            }
            assert_eq!(parents, event_parents, "{name} commit {index}");
            assert_eq!(
                verifier.state_digest().unwrap(),
                commit["state_digest"].as_str().unwrap(),
                "{name} commit {index}"
            );
        }
    }
}
