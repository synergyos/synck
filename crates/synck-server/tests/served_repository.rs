use synck_local::portable::PortableRepository;
use synck_server::ServedRepository;

#[tokio::test]
async fn served_repository_reports_published_head_while_the_repository_is_locked() {
    let parent = tempfile::tempdir().unwrap();
    let origin = parent.path().join("origin");
    let repo_id = synck_local::init(&origin, "owner").await.unwrap();

    let locked = PortableRepository::open(&origin).unwrap();
    let served = ServedRepository::open(&origin).unwrap();
    let capabilities = served.capabilities(synck_sync::PROTOCOL_VERSION).unwrap();
    capabilities.validate().unwrap();
    assert_eq!(served.repository_id(), &repo_id);
    assert_eq!(capabilities.latest.repository.repo_id, repo_id);
    assert_eq!(capabilities.latest.repo_seq, 1);
    assert!(!capabilities.encrypted);
    drop(locked);

    let clone = parent.path().join("clone");
    synck_local::clone_repository(&origin, &clone, None, &[], false)
        .await
        .unwrap();
    assert!(ServedRepository::open(&clone).is_err());
}

#[tokio::test]
async fn pack_checks_presence_but_reads_metadata_only_within_the_budget() {
    use synck_vcs::metadata::Metadata;
    use synck_vcs::types::ObjectId;
    use synck_vcs_sqlite::SqliteStorage;

    let parent = tempfile::tempdir().unwrap();
    let origin = parent.path().join("origin");
    let repo = synck_local::init(&origin, "owner").await.unwrap();
    let object = Metadata::new(serde_json::json!({"note": "valid metadata"})).unwrap();
    let payload = object.payload();
    let tail = ObjectId::from_digest([1; 32]);
    let storage = SqliteStorage::new(origin.join(".synck/repository.sqlite3"));
    storage
        .put_metadata_objects(&repo, &[(object.id(), payload.to_vec())])
        .unwrap();
    let served = ServedRepository::open(&origin).unwrap();
    let ids = [object.id(), tail.clone()];
    assert!(served.pack_entries(&ids).unwrap().is_none());

    // Corruption in the tail must be caught when that object is streamed.
    // Preparing a prefix must read only its size.
    storage
        .open_writable()
        .unwrap()
        .execute(
            "INSERT INTO vcs_metadata_objects (repo_id, object_id, payload) VALUES (?1, ?2, ?3)",
            rusqlite::params![repo.as_str(), tail.as_bytes().as_slice(), payload],
        )
        .unwrap();
    let entries = served.pack_entries(&ids).unwrap().unwrap();
    let mut pack = Vec::new();
    served
        .write_pack(&ids, entries, payload.len() as u64, &mut pack)
        .unwrap();
    assert_eq!(pack.len(), 40 + payload.len());
    assert_eq!(&pack[40..], payload);

    let ids = [tail];
    let entries = served.pack_entries(&ids).unwrap().unwrap();
    assert!(
        served
            .write_pack(&ids, entries, 1, &mut Vec::new())
            .is_err()
    );
}
