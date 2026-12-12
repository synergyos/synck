//! Helpers shared by the route tests.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt as _;
use sha2::{Digest as _, Sha256};
use synck_file_folder::{BlobRef, Intent, IntentProposal, Location};
use synck_sync::{
    CommitMetadata, ProposalPage, ProposalRecord, ProposalVerifier, Refusal, RepositoryIdentity,
    SubmitRequest, SubmitResult, Wire,
};
use synck_vcs::metadata::MetadataRef;
use synck_vcs::types::{EventProposal, ItemId, ObjectId, RepoId};
use tower::ServiceExt as _;

/// The `synck` command-line client, built once by Cargo in this test's
/// profile. It is another package's binary, so Cargo does not build it for
/// this package's tests.
pub fn synck_binary() -> &'static Path {
    static BINARY: OnceLock<PathBuf> = OnceLock::new();
    BINARY.get_or_init(|| {
        // The test runs from <target>/<profile>/deps.
        let executable = std::env::current_exe().unwrap();
        let profile = executable
            .parent()
            .and_then(Path::parent)
            .and_then(Path::file_name)
            .and_then(|name| name.to_str())
            .unwrap();
        let profile = if profile == "debug" { "dev" } else { profile };
        let mut build = Command::new(env!("CARGO"));
        build.args(["build", "--locked", "--message-format=json", "--profile"]);
        build.arg(profile);
        // Cargo replaces <target>/<profile>/synck.exe on every build, which
        // Windows refuses while a monitor started by another test runs it.
        if cfg!(windows) {
            let target = executable.ancestors().nth(3).unwrap();
            build.arg("--target-dir").arg(target.join("synck-client"));
        }
        let output = build
            .arg("--manifest-path")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../synck-local/Cargo.toml"
            ))
            .args(["--bin", "synck"])
            .stderr(Stdio::inherit())
            .output()
            .unwrap();
        assert!(output.status.success(), "cargo could not build synck");
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|message| {
                message["reason"] == "compiler-artifact" && message["target"]["name"] == "synck"
            })
            .and_then(|message| message["executable"].as_str().map(PathBuf::from))
            .expect("cargo reported no synck executable")
    })
}

pub async fn send(
    router: &Router,
    method: Method,
    uri: &str,
    token: &str,
    body: Vec<u8>,
) -> (StatusCode, Vec<u8>) {
    send_with(router, method, uri, token, &[], body).await
}

pub async fn send_with(
    router: &Router,
    method: Method,
    uri: &str,
    token: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (StatusCode, Vec<u8>) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request.body(Body::from(body)).unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    (
        status,
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
}

pub fn wire<T: Wire>(value: &T) -> Vec<u8> {
    synck_sync::encode(value).unwrap()
}

pub fn refusal(body: &[u8]) -> Refusal {
    synck_sync::decode(body).unwrap()
}

pub fn submit_result(body: &[u8]) -> SubmitResult {
    synck_sync::decode(body).unwrap()
}

/// An object pack: per object, its raw digest, its size as a big-endian
/// `u64`, and its bytes.
pub fn pack(objects: &[(ObjectId, &[u8])]) -> Vec<u8> {
    let mut pack = Vec::new();
    for (id, bytes) in objects {
        pack.extend(id.as_bytes());
        pack.extend((bytes.len() as u64).to_be_bytes());
        pack.extend(*bytes);
    }
    pack
}

pub fn create_file(repo_id: &RepoId, name: &str, bytes: &[u8]) -> (ItemId, EventProposal) {
    let item_id = ItemId::new();
    let materialized = synck_file_folder::validate_and_materialize(
        repo_id,
        &IntentProposal {
            message: None,
            intents: vec![Intent::CreateFile {
                item_id: item_id.clone(),
                location: Location {
                    parent_item_id: None,
                    name: name.into(),
                },
                content: BlobRef {
                    blob_id: object_id(bytes),
                    size: bytes.len() as u64,
                },
            }],
        },
        &BTreeMap::new(),
    )
    .unwrap();
    let [event] = <[EventProposal; 1]>::try_from(materialized.events).unwrap();
    (item_id, event)
}

/// Give a file an item key, so its event carries a metadata object, which a
/// client uploads like content. A format 8 FILE event carries metadata only
/// when the item has keys besides its content.
pub fn with_metadata(event: &mut EventProposal) -> (ObjectId, Vec<u8>) {
    let metadata = MetadataRef::new(serde_json::json!({"note": "from a client"})).unwrap();
    let object = metadata.payload().unwrap();
    let found = (object.id(), object.payload().to_vec());
    event.set_metadata = Some(metadata);
    found
}

pub fn object_id(bytes: &[u8]) -> ObjectId {
    ObjectId::from_digest(Sha256::digest(bytes).into())
}

/// One record per page, and the request a client would build from them.
pub fn upload(
    repository: &RepositoryIdentity,
    operation_id: &str,
    records: Vec<ProposalRecord>,
) -> (Vec<ProposalPage>, SubmitRequest) {
    upload_as(repository, operation_id, records, "laptop")
}

/// As `upload`, committed by `committer`.
pub fn upload_as(
    repository: &RepositoryIdentity,
    operation_id: &str,
    records: Vec<ProposalRecord>,
    committer: &str,
) -> (Vec<ProposalPage>, SubmitRequest) {
    let expires = chrono::Utc::now() + chrono::TimeDelta::days(1);
    let mut verifier =
        ProposalVerifier::new(repository.clone(), operation_id.into(), expires).unwrap();
    let mut pages = Vec::new();
    for (offset, record) in records.into_iter().enumerate() {
        let page = ProposalPage {
            repository: repository.clone(),
            operation_id: operation_id.into(),
            offset: offset as u64,
            records: vec![record],
        };
        verifier.push(&page, chrono::Utc::now()).unwrap();
        pages.push(page);
    }
    let request = verifier
        .request(CommitMetadata {
            author_id: "owner".into(),
            committer_id: committer.into(),
            message: Some("from a client".into()),
            occurred_at: None,
        })
        .unwrap();
    (pages, request)
}
