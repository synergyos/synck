use chrono::{TimeZone, Utc};
use synck_sync::*;
use synck_vcs::types::*;
use uuid::Uuid;

fn repository() -> RepositoryIdentity {
    RepositoryIdentity {
        repo_id: RepoId::parse("019a2900-0000-7000-8000-000000000001").unwrap(),
        generation: Uuid::parse_str("019a2900-0000-7000-8000-000000000002").unwrap(),
    }
}
fn genesis_value() -> [u8; 32] {
    let repository = repository();
    synck_vcs::checkpoint::genesis(
        &repository.repo_id,
        &repository.generation.to_string(),
        false,
    )
    .unwrap()
}
fn now() -> Timestamp {
    Utc.timestamp_opt(1_793_145_600, 123_456_789).unwrap()
}
fn digest(bytes: [u8; 32]) -> Sha256Digest {
    Sha256Digest::parse(sha256_prefixed_hex_from_digest_bytes(bytes)).unwrap()
}
fn vector() -> serde_json::Value {
    serde_json::from_str(include_str!("../../../docs/spec/vectors/sync.json")).unwrap()
}
fn bytes(value: &serde_json::Value) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn request() -> SubmitRequest {
    decode(&bytes(&vector()["request_hex"])).unwrap()
}
fn records() -> Vec<ProposalRecord> {
    decode::<ProposalPage>(&bytes(&vector()["page_hex"]))
        .unwrap()
        .records
}
/// A commit as a Hub publishes it at `repo_seq` 1.
#[derive(Clone)]
struct Published {
    commit: CommitRow,
    events: Vec<CommitEventRow>,
    checkpoint: Sha256Digest,
}
fn verifier(request: &SubmitRequest) -> ProposalVerifier {
    ProposalVerifier::new(
        request.repository.clone(),
        request.operation_id.clone(),
        now() + chrono::Duration::hours(1),
    )
    .unwrap()
}
fn upload(request: &SubmitRequest, records: &[ProposalRecord], size: usize) -> ProposalVerifier {
    let mut state = verifier(request);
    for records in records.chunks(size) {
        let page = ProposalPage {
            repository: request.repository.clone(),
            operation_id: request.operation_id.clone(),
            offset: state.next_offset(),
            records: records.to_vec(),
        };
        state.push(&page, now()).unwrap();
    }
    state
}
fn published(request: &SubmitRequest, records: &[ProposalRecord]) -> Published {
    let validated = validate_submit(request).unwrap();
    let events = records
        .iter()
        .enumerate()
        .filter_map(|(i, record)| match record {
            ProposalRecord::Item(event) => {
                let payload = canonical_event_proposal_bytes(event).unwrap();
                Some(CommitEventRow::Item(EventRow {
                    repo_id: request.repository.repo_id.clone(),
                    item_id: event.item_id.clone().unwrap(),
                    item_seq: 1,
                    event_type: event.event_type.clone(),
                    commit_id: validated.commit_id.clone(),
                    commit_event_idx: i as i32,
                    repo_seq: Some(1),
                    payload,
                    metadata: None,
                    created_at: now(),
                    parent_folder_id: None,
                }))
            }
            ProposalRecord::Ref(event) => {
                let payload = canonical_ref_event_proposal_bytes(event).unwrap();
                Some(CommitEventRow::Ref(RefEventRow {
                    repo_id: request.repository.repo_id.clone(),
                    owner_item_id: event.owner_item_id.clone(),
                    ref_seq: 1,
                    event_type: event.event_type.clone(),
                    commit_id: validated.commit_id.clone(),
                    commit_event_idx: i as i32,
                    repo_seq: Some(1),
                    payload,
                    metadata: None,
                    created_at: now(),
                }))
            }
            ProposalRecord::Guard(_)
            | ProposalRecord::SubtreeGuardStart { .. }
            | ProposalRecord::SubtreeGuardDescendant(_) => None,
        })
        .collect();
    let checkpoint = digest(
        synck_vcs::checkpoint::digest(&genesis_value(), 1, &validated.commit_id, now()).unwrap(),
    );
    Published {
        commit: CommitRow {
            repo_id: request.repository.repo_id.clone(),
            commit_id: validated.commit_id,
            repo_seq: Some(1),
            author_id: request.metadata.author_id.clone(),
            committer_id: request.metadata.committer_id.clone(),
            message: request.metadata.message.clone(),
            occurred_at: request.metadata.occurred_at,
            created_at: now(),
            event_count: request.event_count as i32,
        },
        events,
        checkpoint,
    }
}
fn page(
    published: &Published,
    after: HistoryPosition,
    events: Vec<CommitEventRow>,
    has_more: bool,
) -> HistoryPage {
    HistoryPage {
        after,
        fragments: vec![HistoryFragment {
            header: PublishedHeader {
                commit: published.commit.clone(),
                checkpoint: published.checkpoint.clone(),
            },
            events,
        }],
        has_more,
    }
}

#[test]
fn independent_wire_vector_and_page_boundaries_preserve_identity() {
    let v = vector();
    let request = request();
    let validated = upload(&request, &records(), 1)
        .finish(&request, now())
        .unwrap();
    assert_eq!(
        validated.commit_id.as_str(),
        v["commit_id"].as_str().unwrap()
    );
    assert_eq!(
        validated.events_digest.as_str(),
        v["events_digest"].as_str().unwrap()
    );
    assert_eq!(
        validated.request_digest.as_str(),
        v["request_digest"].as_str().unwrap()
    );
    if let ProposalRecord::Item(event) = &records()[0] {
        assert_eq!(
            canonical_event_proposal_bytes(event).unwrap(),
            bytes(&v["records"][0]["envelope_hex"])
        );
    } else {
        panic!();
    }
    assert_eq!(encode(&request).unwrap(), bytes(&v["request_hex"]));
    assert_eq!(submit_header(&request).unwrap(), bytes(&v["header_hex"]));
}

#[test]
fn large_import_vector_pages_more_than_ten_thousand_events_atomically() {
    let v: serde_json::Value =
        serde_json::from_str(include_str!("../../../docs/spec/vectors/sync-large.json")).unwrap();
    let request: SubmitRequest = decode(&bytes(&v["request_hex"])).unwrap();
    let records: Vec<ProposalRecord> = (0..10_001)
        .map(|i| {
            ProposalRecord::Item(
                serde_json::from_value(serde_json::json!({
        "item_id":format!("019a2900-0000-7000-8000-{:012x}",i+100),"event_type":"FOLDER::CREATE",
        "create_item":{"item_type":"FOLDER","name":format!("folder-{i:05}")}}))
                .unwrap(),
            )
        })
        .collect();
    for size in [MAX_PAGE_RECORDS, 317] {
        let state = upload(&request, &records, size);
        let actual = state.finish(&request, now()).unwrap();
        assert_eq!(actual.commit_id.as_str(), v["commit_id"].as_str().unwrap());
        assert_eq!(
            actual.events_digest.as_str(),
            v["events_digest"].as_str().unwrap()
        );
        assert_eq!(
            actual.request_digest.as_str(),
            v["request_digest"].as_str().unwrap()
        );
    }
    let published = published(&request, &records);
    let genesis = Cursor::genesis(repository(), false).unwrap();
    let mut state = HistoryVerifier::new(genesis.clone()).unwrap();
    let mut installed = 0;
    for (i, events) in published.events.chunks(317).enumerate() {
        let last = (i + 1) * 317 >= published.events.len();
        let p = page(&published, state.position().clone(), events.to_vec(), !last);
        let completed = state.push(&p).unwrap();
        if last {
            assert_eq!(completed.as_ref().unwrap().checkpoint, published.checkpoint);
            installed += 1;
        } else {
            assert!(completed.is_none());
            assert_eq!(state.position().completed, genesis);
            // Restart: reconstruct the private partial verifier from staged pages.
            if i == 2 {
                let mut resumed = HistoryVerifier::new(genesis.clone()).unwrap();
                for earlier in published.events[..(i + 1) * 317].chunks(317) {
                    let p = page(
                        &published,
                        resumed.position().clone(),
                        earlier.to_vec(),
                        true,
                    );
                    assert!(resumed.push(&p).unwrap().is_none());
                }
                assert_eq!(resumed.position(), state.position());
                state = resumed;
            }
        }
    }
    assert_eq!(installed, 1);
    assert!(state.position().pending.is_none());
}

#[test]
fn staged_upload_rejects_gaps_tampering_and_expiry_without_acceptance() {
    let request = request();
    let mut state = verifier(&request);
    let mut p = ProposalPage {
        repository: repository(),
        operation_id: request.operation_id.clone(),
        offset: 1,
        records: records(),
    };
    assert!(state.push(&p, now()).is_err());
    assert_eq!(state.next_offset(), 0);
    p.offset = 0;
    p.records.extend(records());
    if let ProposalRecord::Item(event) = &mut p.records[1] {
        event.item_id = None;
    }
    assert!(state.push(&p, now()).is_err());
    assert_eq!(state.next_offset(), 0);
    p.records = records();
    state.push(&p, now()).unwrap();
    assert!(state.push(&p, now()).is_err()); // Durable server handles exact-page retries before calling push.
    let mut bad = request.clone();
    bad.event_count += 1;
    assert!(state.finish(&bad, now()).is_err());
    bad = request.clone();
    bad.events_digest = digest([9; 32]);
    assert!(state.finish(&bad, now()).is_err());
    state.finish(&request, now()).unwrap();
    let expired = now() + chrono::Duration::hours(1);
    assert!(matches!(
        state.finish(&request, expired),
        Err(ProtocolError::UploadExpired)
    ));
    p.offset = state.next_offset();
    assert!(matches!(
        state.push(&p, expired),
        Err(ProtocolError::UploadExpired)
    ));
    // Reupload after expired staging is discarded preserves content identity.
    assert_eq!(
        upload(&request, &records(), 1)
            .finish(&request, now())
            .unwrap()
            .commit_id,
        validate_submit(&request).unwrap().commit_id
    );
}

#[test]
fn refs_and_guards_span_pages_and_bind_the_request() {
    let initial = request();
    let mut rec = records();
    rec.push(ProposalRecord::Ref(serde_json::from_value(serde_json::json!({
        "owner_item_id":"019a2900-0000-7000-8000-000000000003","event_type":"FILE_VERSION::CREATE","base_ref_seq":0})).unwrap()));
    for i in 0..1100 {
        rec.push(ProposalRecord::Guard(ItemHead {
            item_id: ItemId::parse(format!("019a2900-0000-7000-8000-{:012x}", i + 100)).unwrap(),
            head_seq: 1,
        }));
    }
    let state = upload(&initial, &rec, 256);
    let request = state.request(initial.metadata.clone()).unwrap();
    assert_eq!(request.event_count, 2);
    assert_eq!(request.guard_count, 1100);
    state.finish(&request, now()).unwrap();
    let no_guards = upload(&initial, &rec[..2], 1)
        .request(initial.metadata.clone())
        .unwrap();
    assert_eq!(
        validate_submit(&request).unwrap().commit_id,
        validate_submit(&no_guards).unwrap().commit_id
    );
    assert_ne!(
        validate_submit(&request).unwrap().request_digest,
        validate_submit(&no_guards).unwrap().request_digest
    );
    let mut state = verifier(&initial);
    rec.swap(0, 1);
    assert!(
        state
            .push(
                &ProposalPage {
                    repository: repository(),
                    operation_id: initial.operation_id,
                    offset: 0,
                    records: rec[..2].to_vec()
                },
                now()
            )
            .is_err()
    );
}

#[test]
fn history_tampering_replay_and_partial_terminal_pages_leave_cursor_unchanged() {
    let request = request();
    let published = published(&request, &records());
    let mut state = HistoryVerifier::new(Cursor::genesis(repository(), false).unwrap()).unwrap();
    let original = state.position().clone();
    let valid = page(
        &published,
        original.clone(),
        published.events.clone(),
        false,
    );
    let mut bad = valid.clone();
    bad.fragments[0].header.commit.created_at += chrono::Duration::seconds(1);
    assert!(state.push(&bad).is_err());
    assert_eq!(state.position(), &original);
    bad = valid.clone();
    if let CommitEventRow::Item(row) = &mut bad.fragments[0].events[0] {
        row.payload.push(b' ');
    }
    assert!(state.push(&bad).is_err());
    assert_eq!(state.position(), &original);
    bad = valid.clone();
    bad.fragments[0].events.clear();
    assert!(state.push(&bad).is_err());
    bad = valid.clone();
    bad.after.completed.repository.generation = Uuid::now_v7();
    assert!(state.push(&bad).is_err());
    assert!(state.push(&valid).unwrap().is_some());
    assert!(state.push(&valid).is_err());
    let terminal = HistoryPage {
        after: state.position().clone(),
        fragments: vec![],
        has_more: false,
    };
    assert!(state.push(&terminal).unwrap().is_none());
    let mut bad = terminal;
    bad.has_more = true;
    assert!(state.push(&bad).is_err());
}

#[test]
fn receipts_bind_generation_operation_guards_and_metadata() {
    let request = request();
    let result = validate_submit(&request).unwrap();
    let receipt = Receipt {
        operation_id: request.operation_id.clone(),
        request_digest: result.request_digest,
        commit_id: result.commit_id,
        accepted_at: now(),
        published: None,
    };
    receipt.validate_for(&request).unwrap();
    for changed in [
        {
            let mut r = request.clone();
            r.operation_id = "other".into();
            r
        },
        {
            let mut r = request.clone();
            r.repository.generation = Uuid::now_v7();
            r
        },
        {
            let mut r = request.clone();
            r.guards_digest = digest([2; 32]);
            r
        },
        {
            let mut r = request.clone();
            r.metadata.message = Some("other".into());
            r
        },
    ] {
        assert!(receipt.validate_for(&changed).is_err());
    }
}

#[test]
fn server_policy_is_nonretryable_and_does_not_restrict_history() {
    let mut request = request();
    let rec = records();
    let published = published(&request, &rec);
    let policy = ServerPolicy {
        max_events_per_commit: Some(0),
        max_object_bytes: Some(20),
        quota_bytes: Some(100),
    };
    let violations = policy.publication_violations([&published.commit, &published.commit]);
    assert_eq!(violations.len(), 2);
    assert_eq!(violations[0].commit_id, published.commit.commit_id);
    let response = SubmitResult::PolicyLimit {
        violation: policy.check_commit(1).unwrap_err(),
    };
    assert!(matches!(
        decode::<SubmitResult>(&encode(&response).unwrap()).unwrap(),
        SubmitResult::PolicyLimit { .. }
    ));
    assert!(policy.check_object(21).is_err());
    assert!(policy.check_quota(90, 11).is_err());
    let unrestricted = ServerPolicy::default();
    assert!(unrestricted.check_commit(2_000_000).is_ok());
    assert!(unrestricted.check_object(u64::MAX).is_ok());
    assert!(
        unrestricted
            .publication_violations([&published.commit])
            .is_empty()
    );
    request.metadata.message = Some("x".repeat(synck_vcs::limits::MAX_MESSAGE_BYTES));
    request.operation_id = "é".repeat(synck_vcs::limits::MAX_OPERATION_ID_BYTES / 2);
    validate_submit(&request).unwrap();
    request.operation_id.push('x');
    assert!(validate_submit(&request).is_err());
}

#[test]
fn transfer_bounds_and_unknown_fields_are_rejected() {
    let request = request();
    let mut state = verifier(&request);
    let oversized = ProposalPage {
        repository: repository(),
        operation_id: request.operation_id.clone(),
        offset: 0,
        records: vec![records()[0].clone(); MAX_PAGE_RECORDS + 1],
    };
    assert!(matches!(
        state.push(&oversized, now()),
        Err(ProtocolError::Limit(_))
    ));
    let mut wire = encode(&request).unwrap();
    wire.push(0);
    assert!(decode::<SubmitRequest>(&wire).is_err());
    let caps = Capabilities {
        encrypted: false,
        protocol_version: PROTOCOL_VERSION,
        latest: Cursor::genesis(repository(), false).unwrap(),
        policy: ServerPolicy::default(),
    };
    caps.validate().unwrap();
    let mut other = caps.clone();
    other.protocol_version = 1;
    assert!(other.validate().is_err());
    other = caps;
    other.latest.checkpoint = digest([3; 32]);
    assert!(other.validate().is_err());
}

#[test]
fn largest_event_fits_both_transfers() {
    let initial = request();
    let mut record = records().remove(0);
    if let ProposalRecord::Item(event) = &mut record {
        event.set_federation_stream_id = Some("X".repeat(u16::MAX as usize));
    }
    let state = upload(&initial, &[record.clone()], 1);
    let request = state.request(initial.metadata.clone()).unwrap();
    state.finish(&request, now()).unwrap();
    let published = published(&request, &[record]);
    let mut history = HistoryVerifier::new(Cursor::genesis(repository(), false).unwrap()).unwrap();
    let page = page(
        &published,
        history.position().clone(),
        published.events.clone(),
        false,
    );
    let page: HistoryPage = decode(&encode(&page).unwrap()).unwrap();
    assert!(history.push(&page).unwrap().is_some());
}

#[test]
fn history_continuation_keeps_partial_item_and_ref_events_private() {
    let initial = request();
    let mut records = records();
    records.push(ProposalRecord::Ref(
        serde_json::from_value(serde_json::json!({
            "owner_item_id":"019a2900-0000-7000-8000-000000000003",
            "event_type":"FILE_VERSION::CREATE","base_ref_seq":0
        }))
        .unwrap(),
    ));
    let request = upload(&initial, &records, 1)
        .request(initial.metadata)
        .unwrap();
    let published = published(&request, &records);
    let genesis = Cursor::genesis(repository(), false).unwrap();
    let mut state = HistoryVerifier::new(genesis.clone()).unwrap();
    let mut first = page(
        &published,
        state.position().clone(),
        published.events[..1].to_vec(),
        false,
    );
    assert!(state.push(&first).is_err());
    assert_eq!(state.position().completed, genesis);
    assert!(state.position().pending.is_none());
    first.has_more = true;
    assert!(state.push(&first).unwrap().is_none());
    assert_eq!(state.position().completed, genesis);
    let pending = state.position().clone();
    let last = page(
        &published,
        pending.clone(),
        published.events[1..].to_vec(),
        false,
    );
    let mut changed = last.clone();
    changed.fragments[0].header.commit.message = Some("different".into());
    assert!(state.push(&changed).is_err());
    assert_eq!(state.position(), &pending);
    changed = last.clone();
    if let CommitEventRow::Ref(row) = &mut changed.fragments[0].events[0] {
        row.payload.push(b' ');
    }
    assert!(state.push(&changed).is_err());
    assert_eq!(state.position(), &pending);
    let completed = state.push(&last).unwrap().unwrap();
    assert_eq!(completed.repo_seq, 1);
    assert_eq!(completed.checkpoint, published.checkpoint);
    assert!(state.position().pending.is_none());
}

fn history_vector(name: &str) -> (serde_json::Value, Vec<Published>) {
    let vector: serde_json::Value =
        serde_json::from_str(include_str!("../../../docs/spec/vectors/sync-history.json")).unwrap();
    assert_eq!(
        serde_json::to_value(repository()).unwrap(),
        vector["repository"]
    );
    assert_eq!(
        now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
        vector["accepted_at"]
    );
    let case = vector[name].clone();
    let mut previous = genesis_value();
    let mut ordinal = 0;
    let commits = case["event_counts"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(index, count)| {
            let mut initial = request();
            initial.metadata = serde_json::from_value(vector["metadata"].clone()).unwrap();
            initial.metadata.message = Some(
                case["message"]
                    .as_str()
                    .map_or_else(|| format!("commit-{index}"), str::to_owned),
            );
            let records: Vec<_> = (0..count.as_u64().unwrap())
                .map(|_| {
                    let event = serde_json::from_value(serde_json::json!({
                        "item_id": format!("019a2900-0000-7000-8000-{:012x}", ordinal + 100),
                        "event_type": "FOLDER::CREATE",
                        "create_item": {"item_type":"FOLDER", "name":format!("folder-{ordinal:05}")}
                    }))
                    .unwrap();
                    ordinal += 1;
                    ProposalRecord::Item(event)
                })
                .collect();
            let sequence = index as i64 + 1;
            let (mut commit, events_digest) = if records.is_empty() {
                let metadata = initial.metadata;
                let events_digest = EventsDigest::default().finish(Some(sequence));
                let header = canonical_commit_bytes_for_hash(
                    &metadata.author_id,
                    &metadata.committer_id,
                    metadata.occurred_at,
                    metadata.message.as_deref(),
                    0,
                    &events_digest,
                )
                .unwrap();
                (
                    Published {
                        commit: CommitRow {
                            repo_id: repository().repo_id,
                            commit_id: compute_commit_id(&header),
                            repo_seq: Some(sequence),
                            author_id: metadata.author_id,
                            committer_id: metadata.committer_id,
                            message: metadata.message,
                            occurred_at: metadata.occurred_at,
                            created_at: now(),
                            event_count: 0,
                        },
                        events: Vec::new(),
                        checkpoint: digest(previous),
                    },
                    events_digest,
                )
            } else {
                let request = upload(&initial, &records, MAX_PAGE_RECORDS)
                    .request(initial.metadata)
                    .unwrap();
                let events_digest = validate_submit(&request).unwrap().events_digest;
                (published(&request, &records), events_digest)
            };
            commit.commit.repo_seq = Some(sequence);
            for event in &mut commit.events {
                match event {
                    CommitEventRow::Item(row) => row.repo_seq = Some(sequence),
                    CommitEventRow::Ref(_) => unreachable!(),
                }
            }
            previous = synck_vcs::checkpoint::digest(
                &previous,
                sequence as u64,
                &commit.commit.commit_id,
                now(),
            )
            .unwrap();
            commit.checkpoint = digest(previous);
            let expected = &case["commits"][index];
            assert_eq!(commit.commit.commit_id.as_str(), expected["commit_id"]);
            assert_eq!(events_digest.as_str(), expected["events_digest"]);
            assert_eq!(commit.checkpoint.as_str(), expected["checkpoint"]);
            commit
        })
        .collect();
    (case, commits)
}

fn vector_history_page(
    spec: &serde_json::Value,
    commits: &[Published],
    after: HistoryPosition,
    has_more: bool,
) -> HistoryPage {
    HistoryPage {
        after,
        fragments: spec["fragments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|range| {
                let commit = &commits[range["commit_index"].as_u64().unwrap() as usize];
                let start = range["start_event"].as_u64().unwrap() as usize;
                let end = range["end_event"].as_u64().unwrap() as usize;
                HistoryFragment {
                    header: PublishedHeader {
                        commit: commit.commit.clone(),
                        checkpoint: commit.checkpoint.clone(),
                    },
                    events: commit.events[start..end].to_vec(),
                }
            })
            .collect(),
        has_more,
    }
}

#[test]
fn same_header_imported_noops_have_distinct_ids_and_checkpoints() {
    let (vector, commits) = history_vector("imported_noops");
    assert_eq!(commits[1].commit.message, commits[2].commit.message);
    assert_ne!(commits[1].commit.commit_id, commits[2].commit.commit_id);
    assert_ne!(commits[1].checkpoint, commits[2].checkpoint);
    let mut state = HistoryVerifier::new(Cursor::genesis(repository(), false).unwrap()).unwrap();
    let page = vector_history_page(
        &vector["pages"][0],
        &commits,
        state.position().clone(),
        false,
    );
    let end = state.push(&page).unwrap().unwrap();
    assert_eq!(end.repo_seq, 4);
    assert_eq!(end.checkpoint, commits[3].checkpoint);
}

#[test]
fn many_small_commits_share_one_page_and_roll_back_on_late_corruption() {
    let (vector, commits) = history_vector("many_small_commits");
    let mut state = HistoryVerifier::new(Cursor::genesis(repository(), false).unwrap()).unwrap();
    let original = state.position().clone();
    let page = vector_history_page(&vector["pages"][0], &commits, original.clone(), false);
    assert_eq!(page.fragments.len(), 128);
    assert!(encode(&page).unwrap().len() <= MAX_PAGE_BYTES);
    let mut bad = page.clone();
    bad.fragments.last_mut().unwrap().header.checkpoint = digest([9; 32]);
    assert!(state.push(&bad).is_err());
    assert_eq!(state.position(), &original);
    // Limits count all fragments, not just the largest commit in the page.
    bad = page.clone();
    bad.fragments
        .resize(MAX_PAGE_RECORDS + 1, page.fragments[0].clone());
    assert!(matches!(
        state.push(&bad),
        Err(ProtocolError::Limit("history page events"))
    ));
    assert_eq!(state.position(), &original);
    bad = page.clone();
    bad.fragments[1].events.clear();
    assert!(state.push(&bad).is_err());
    bad = page.clone();
    bad.fragments.swap(0, 1);
    assert!(state.push(&bad).is_err());
    assert_eq!(state.position(), &original);
    let completed = state.push(&page).unwrap().unwrap();
    assert_eq!(completed.repo_seq, 128);
    assert_eq!(completed.checkpoint, commits.last().unwrap().checkpoint);
    assert!(state.position().pending.is_none());
}

#[test]
fn history_page_can_start_and_end_mid_commit_with_complete_commits_between() {
    let (vector, commits) = history_vector("starts_and_ends_mid_commit");
    let mut state = HistoryVerifier::new(Cursor::genesis(repository(), false).unwrap()).unwrap();
    let pages = vector["pages"].as_array().unwrap();
    for (index, spec) in pages.iter().enumerate() {
        let page = vector_history_page(
            spec,
            &commits,
            state.position().clone(),
            index + 1 < pages.len(),
        );
        if index == 1 {
            let pending = state.position().clone();
            for variant in 0..4 {
                let mut bad = page.clone();
                match variant {
                    0 => bad.has_more = false,
                    1 => bad.fragments[1].header.commit.message = Some("changed".into()),
                    2 => {
                        bad.fragments[2].events.pop();
                    }
                    3 => bad.fragments[0].header.commit.created_at += chrono::Duration::seconds(1),
                    _ => unreachable!(),
                }
                assert!(state.push(&bad).is_err());
                assert_eq!(state.position(), &pending);
            }
        }
        let completed = state.push(&page).unwrap();
        let sequence = spec["completed_repo_seq"].as_u64().unwrap();
        assert_eq!(state.position().completed.repo_seq, sequence);
        if sequence == 0 {
            assert!(completed.is_none());
        } else {
            let completed = completed.unwrap();
            assert_eq!(completed.repo_seq, sequence);
            assert_eq!(
                completed.checkpoint,
                commits[sequence as usize - 1].checkpoint
            );
        }
        assert_eq!(
            state
                .position()
                .pending
                .as_ref()
                .map(|p| p.next_event_index),
            spec["pending_event_index"].as_u64()
        );
        if index == 1 {
            // Installing through commit 3 leaves only commit 4's prefix private.
            // A restart replays that prefix from the last completed cursor.
            let mut resumed = HistoryVerifier::new(state.position().completed.clone()).unwrap();
            let prefix = HistoryPage {
                after: resumed.position().clone(),
                fragments: vec![page.fragments.last().unwrap().clone()],
                has_more: true,
            };
            assert!(resumed.push(&prefix).unwrap().is_none());
            assert_eq!(resumed.position(), state.position());
            state = resumed;
        }
    }
}

#[test]
fn a_commit_with_no_events_is_a_fragment_of_none() {
    let (_, commits) = history_vector("many_small_commits");
    let mut state = HistoryVerifier::new(Cursor::genesis(repository(), false).unwrap()).unwrap();
    let after = state.position().clone();
    assert!(
        state
            .clone()
            .push(&page(&commits[0], after.clone(), Vec::new(), false))
            .is_err()
    );

    let mut empty = commits[0].clone();
    empty.events.clear();
    let commit = &mut empty.commit;
    commit.event_count = 0;
    commit.commit_id = compute_commit_id(
        &canonical_commit_bytes_for_hash(
            &commit.author_id,
            &commit.committer_id,
            commit.occurred_at,
            commit.message.as_deref(),
            0,
            &empty_commit_events_digest(1),
        )
        .unwrap(),
    );
    empty.checkpoint = digest(
        synck_vcs::checkpoint::digest(&genesis_value(), 1, &commit.commit_id, commit.created_at)
            .unwrap(),
    );
    let cursor = state
        .push(&page(&empty, after, Vec::new(), false))
        .unwrap()
        .unwrap();
    assert_eq!(cursor.repo_seq, 1);
}

#[test]
fn history_rejects_a_sequence_gap_even_with_a_matching_checkpoint() {
    let (vector, commits) = history_vector("many_small_commits");
    let mut state = HistoryVerifier::new(Cursor::genesis(repository(), false).unwrap()).unwrap();
    let original = state.position().clone();
    let mut page = vector_history_page(&vector["pages"][0], &commits, original.clone(), false);
    page.fragments.truncate(2);
    let previous = sha256_digest_to_digest_bytes(&page.fragments[0].header.checkpoint);
    let fragment = &mut page.fragments[1];
    fragment.header.commit.repo_seq = Some(3);
    if let CommitEventRow::Item(row) = &mut fragment.events[0] {
        row.repo_seq = Some(3);
    }
    fragment.header.checkpoint = digest(
        synck_vcs::checkpoint::digest(
            &previous,
            3,
            &fragment.header.commit.commit_id,
            fragment.header.commit.created_at,
        )
        .unwrap(),
    );
    assert!(state.push(&page).is_err());
    assert_eq!(state.position(), &original);
}

#[test]
fn guarded_vector_binds_events_guards_and_request() {
    let vector: serde_json::Value =
        serde_json::from_str(include_str!("../../../docs/spec/vectors/sync-wire.json")).unwrap();
    let guarded = &vector["guarded"];
    let request: SubmitRequest = decode(&bytes(&guarded["request_hex"])).unwrap();
    let records: Vec<ProposalRecord> = guarded["records_hex"]
        .as_array()
        .unwrap()
        .iter()
        .map(|record| decode(&bytes(record)).unwrap())
        .collect();
    let validated = upload(&request, &records, 1)
        .finish(&request, now())
        .unwrap();
    assert_eq!(validated.commit_id.as_str(), guarded["commit_id"]);
    assert_eq!(validated.request_digest.as_str(), guarded["request_digest"]);
}

#[test]
fn subtree_guards_bind_exact_closure_without_changing_legacy_commit_identity() {
    let initial = request();
    let mut rec = records();
    let guard = SubtreeClosureGuard {
        root_item_id: ItemId::parse("019a2900-0000-7000-8000-000000000003").unwrap(),
        expected_non_tombstoned_descendants: vec![(
            ItemId::parse("019a2900-0000-7000-8000-000000000004").unwrap(),
            7,
        )],
        require_empty_live_descendants: false,
    };
    rec.extend(ProposalRecord::subtree_guard(guard).unwrap());
    let state = upload(&initial, &rec, 1);
    let guarded = state.request(initial.metadata.clone()).unwrap();
    state.finish(&guarded, now()).unwrap();
    assert_eq!(guarded.guard_count, initial.guard_count + 1);
    assert_eq!(
        validate_submit(&guarded).unwrap().commit_id,
        validate_submit(&initial).unwrap().commit_id
    );
    assert_ne!(
        validate_submit(&guarded).unwrap().request_digest,
        validate_submit(&initial).unwrap().request_digest
    );
    let mut changed = rec.clone();
    let ProposalRecord::SubtreeGuardDescendant(changed_head) = changed.last_mut().unwrap() else {
        unreachable!()
    };
    changed_head.head_seq += 1;
    assert!(
        upload(&initial, &changed, 1)
            .finish(&guarded, now())
            .is_err()
    );
}

#[test]
fn subtree_guard_counts_and_order_survive_page_breaks() {
    let request = request();
    let id = |last| ItemId::parse(format!("019a2900-0000-7000-8000-0000000000{last:02x}")).unwrap();
    let start = |root, descendant_count, require_empty_live_descendants| {
        ProposalRecord::SubtreeGuardStart {
            root_item_id: id(root),
            require_empty_live_descendants,
            descendant_count,
        }
    };
    let descendant = |item, head_seq| {
        ProposalRecord::SubtreeGuardDescendant(ItemHead {
            item_id: id(item),
            head_seq,
        })
    };
    let head = ProposalRecord::Guard(ItemHead {
        item_id: id(3),
        head_seq: 1,
    });
    let mut prefix = records();
    let base = upload(&request, &prefix, MAX_PAGE_RECORDS);
    prefix.extend([start(3, 2, false), descendant(5, 1)]);
    let mut partial = upload(&request, &prefix, MAX_PAGE_RECORDS);
    assert!(partial.request(request.metadata.clone()).is_err());
    assert!(partial.finish(&request, now()).is_err());
    let offset = partial.next_offset();
    let page = |state: &ProposalVerifier, records| ProposalPage {
        repository: request.repository.clone(),
        operation_id: request.operation_id.clone(),
        offset: state.next_offset(),
        records,
    };
    for records in [
        vec![start(7, 0, true)],
        vec![head.clone()],
        vec![descendant(3, 1)], // root
        vec![descendant(5, 2)], // duplicate across the page break
        vec![descendant(4, 1)], // descending across the page break
        vec![descendant(6, 0)],
        vec![descendant(6, 1), descendant(7, 1)], // too many
    ] {
        assert!(partial.push(&page(&partial, records), now()).is_err());
        assert_eq!(partial.next_offset(), offset);
    }
    partial
        .push(&page(&partial, vec![descendant(6, 1)]), now())
        .unwrap();
    let complete = partial.request(request.metadata.clone()).unwrap();
    assert_eq!(complete.guard_count, request.guard_count + 1);
    partial.finish(&complete, now()).unwrap();
    for records in [
        vec![descendant(6, 1)], // no start
        vec![start(3, 1, true)],
        vec![start(3, 0, true), descendant(5, 1)],
        vec![start(3, 0, true), start(3, 0, false)],
        vec![start(4, 0, true), start(3, 0, false)],
        vec![start(3, 0, true), head],
    ] {
        assert!(base.clone().push(&page(&base, records), now()).is_err());
    }
    let empty = |live| {
        let mut state = base.clone();
        state
            .push(&page(&state, vec![start(3, 0, live)]), now())
            .unwrap();
        state
            .request(request.metadata.clone())
            .unwrap()
            .guards_digest
    };
    assert_ne!(empty(true), empty(false));
}

#[test]
fn large_subtree_guard_matches_independent_digest_across_page_breaks() {
    let vector: serde_json::Value =
        serde_json::from_str(include_str!("../../../docs/spec/vectors/sync-wire.json")).unwrap();
    let large = &vector["large_subtree_guard"];
    let request: SubmitRequest = decode(&bytes(&large["request_hex"])).unwrap();
    let start = bytes(&large["start_hex"]);
    let count = large["descendant_count"].as_u64().unwrap();
    let first = Uuid::parse_str(large["first_descendant_item_id"].as_str().unwrap())
        .unwrap()
        .as_u128();
    assert!(start.len() + count as usize * 24 > MAX_PAGE_BYTES);
    for page_size in [MAX_PAGE_RECORDS, MAX_PAGE_RECORDS - 3] {
        let events = large["event_records_hex"].as_array().unwrap();
        let mut records = events
            .iter()
            .map(|event| decode(&bytes(event)).unwrap())
            .chain(std::iter::once(decode(&start).unwrap()))
            .chain((0..count).map(|index| {
                ProposalRecord::SubtreeGuardDescendant(ItemHead {
                    item_id: ItemId::parse(Uuid::from_u128(first + u128::from(index)).to_string())
                        .unwrap(),
                    head_seq: index as i64 + 1,
                })
            }));
        let mut state = verifier(&request);
        loop {
            let page = ProposalPage {
                repository: request.repository.clone(),
                operation_id: request.operation_id.clone(),
                offset: state.next_offset(),
                records: records.by_ref().take(page_size).collect(),
            };
            if page.records.is_empty() {
                break;
            }
            let body = encode(&page).unwrap();
            assert!(body.len() <= MAX_PAGE_BYTES);
            state.push(&decode(&body).unwrap(), now()).unwrap();
        }
        assert_eq!(state.next_offset(), events.len() as u64 + 1 + count);
        let validated = state.finish(&request, now()).unwrap();
        assert_eq!(request.guard_count, 1);
        assert_eq!(request.guards_digest.as_str(), large["guards_digest"]);
        assert_eq!(validated.request_digest.as_str(), large["request_digest"]);
    }
}

#[test]
fn repository_head_is_optional_authenticated_and_separate_from_commit_identity() {
    let legacy = request();
    assert!(legacy.repository_head.is_none());
    let original = validate_submit(&legacy).unwrap();
    let mut guarded = legacy.clone();
    guarded.repository_head = Some(0);
    let checked = upload(&guarded, &records(), 1)
        .finish(&guarded, now())
        .unwrap();
    assert_ne!(checked.request_digest, original.request_digest);
    assert_eq!(checked.commit_id, original.commit_id);
    guarded.repository_head = Some(1);
    assert_ne!(
        validate_submit(&guarded).unwrap().request_digest,
        checked.request_digest
    );
    guarded.repository_head = Some(i64::MAX as u64 + 1);
    assert!(validate_submit(&guarded).is_err());
}

#[test]
fn batched_state_reads_bound_their_requests() {
    let item = |id: &str| ItemHistoryPosition {
        item_id: ItemId::parse(id).unwrap(),
        after_seq: 0,
        after_ref_seq: 0,
    };
    let a = "019a2900-0000-7000-8000-00000000000a";
    let b = "019a2900-0000-7000-8000-00000000000b";
    let histories = |items, limit| ItemHistoriesRequest {
        repository: repository(),
        items,
        limit,
    };
    histories(vec![item(a), item(b)], 512).validate().unwrap();
    for refused in [
        histories(vec![], 512),
        histories(vec![item(a), item(a)], 512),
        histories(vec![item(a)], 0),
        histories(vec![item(a)], 513),
        histories(vec![item(a); 513], 512),
    ] {
        assert!(refused.validate().is_err());
    }
    let log = |before_seq, limit| CommitLogRequest {
        repository: repository(),
        before_seq,
        limit,
    };
    log(None, 512).validate().unwrap();
    log(Some(1), 1).validate().unwrap();
    for refused in [log(Some(0), 1), log(Some(1 << 63), 1), log(None, 0)] {
        assert!(refused.validate().is_err());
    }
}

/// Protocol 3 adds roots and a view to `StateRequest` and the committer to
/// item histories; `Protocol2` keeps the old layouts for a protocol 2 peer, and the
/// new path reads round-trip.
#[test]
fn protocol_3_layouts_and_negotiation() {
    assert_eq!(negotiated_version(None).unwrap(), 2);
    assert_eq!(negotiated_version(Some("3")).unwrap(), 3);
    assert_eq!(negotiated_version(Some("9")).unwrap(), 3);
    assert!(negotiated_version(Some("1")).is_err());

    let root = ItemId::parse("019a2900-0000-7000-8000-00000000000a").unwrap();
    let position = StatePosition {
        repository: repository(),
        changed_seq: 0,
        item_id: None,
    };
    let rooted = StateRequest {
        after: position.clone(),
        limit: 10,
        roots: vec![root.clone()],
        view: b"v1".to_vec(),
    };
    rooted.validate().unwrap();
    let decoded: StateRequest = decode(&encode(&rooted).unwrap()).unwrap();
    assert_eq!(
        (decoded.roots, decoded.view),
        (vec![root.clone()], b"v1".to_vec())
    );
    assert!(encode(&Protocol2(rooted)).is_err());
    let plain = StateRequest {
        after: position,
        limit: 10,
        roots: Vec::new(),
        view: Vec::new(),
    };
    let old = encode(&Protocol2(plain.clone())).unwrap();
    assert!(decode::<StateRequest>(&old).is_err());
    assert_eq!(old.len() + 8, encode(&plain).unwrap().len());

    let commit = ItemCommit {
        repo_seq: 1,
        commit_id: commit_id_from_digest_bytes(&[7; 32]).unwrap(),
        author_id: "owner".into(),
        committer_id: Some("assistant:helper".into()),
        occurred_at: now(),
        created_at: now(),
    };
    let page = ItemHistoriesPage {
        repository: repository(),
        pages: vec![ItemHistoryPage {
            item_id: root.clone(),
            events: Vec::new(),
            refs: Vec::new(),
            commits: vec![commit.clone()],
            has_more: false,
        }],
    };
    let decoded: ItemHistoriesPage = decode(&encode(&page).unwrap()).unwrap();
    assert_eq!(decoded.pages[0].commits, [commit.clone()]);
    let old: Protocol2<ItemHistoriesPage> = decode(&encode(&Protocol2(page)).unwrap()).unwrap();
    assert_eq!(old.0.pages[0].commits[0].committer_id, None);
    assert!(encode(&old).is_ok());
    assert!(encode(&old.0).is_err());

    let paths = PathsRequest {
        repository: repository(),
        paths: vec!["Docs/a.txt".into()],
    };
    paths.validate().unwrap();
    assert_eq!(
        decode::<PathsRequest>(&encode(&paths).unwrap())
            .unwrap()
            .paths,
        paths.paths
    );
    for refused in ["", "/a", "a//b", "a/"] {
        let request = PathsRequest {
            repository: repository(),
            paths: vec![refused.into()],
        };
        assert!(request.validate().is_err(), "{refused:?}");
    }
    let through = Cursor::genesis(repository(), false).unwrap();
    let found: PathsPage = decode(
        &encode(&PathsPage {
            through: through.clone(),
            entries: vec![None],
        })
        .unwrap(),
    )
    .unwrap();
    assert_eq!(found.entries, [None]);
    let children = ChildrenRequest {
        repository: repository(),
        parent: Some(root),
        records: true,
        after: Some("a.txt".into()),
        limit: 512,
    };
    children.validate().unwrap();
    let decoded: ChildrenRequest = decode(&encode(&children).unwrap()).unwrap();
    assert_eq!(
        (decoded.parent, decoded.records, decoded.after),
        (children.parent, true, children.after)
    );
    let listed: ChildrenPage = decode(
        &encode(&ChildrenPage {
            through,
            entries: Vec::new(),
            has_more: true,
        })
        .unwrap(),
    )
    .unwrap();
    assert!(listed.has_more);
}
