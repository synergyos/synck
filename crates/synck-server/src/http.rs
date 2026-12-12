//! The served repositories and the protocol 2 and 3 routes under
//! `/v2/repositories/{repo_id}/sync` (`synck/docs/spec/protocol.md`). Each
//! request is answered in the protocol its `synck-protocol` header
//! negotiates; `/paths` and `/children` exist from protocol 3 on.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path as UrlPath, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use futures_util::TryStreamExt as _;
use rand::RngCore as _;
use sha2::{Digest as _, Sha256};
use synck_sync::{
    ChildrenRequest, CommitLogRequest, HistoryRequest, ItemHistoriesRequest, Lease, LeasePaths,
    LeaseRenewal, LeaseRequest, LeaseToken, LeasedPath, Leases, MAX_PACK_OBJECTS, MAX_PAGE_BYTES,
    ObjectRequest, PACK_BYTES, PACK_HEADER_BYTES, PROTOCOL_HEADER, PathsRequest, ProposalPage,
    ProposalRecord, Protocol2, ProtocolError, Receipt, Released, RepositoryIdentity, StateRequest,
    SubmitRequest, SubmitResult, Wire, validate_submit,
};
use synck_vcs::types::{ObjectId, RepoId};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::runtime::Handle;

use crate::{Acceptance, Proposal, ServedRepository, operation_key};

use crate::jobs::Jobs;
use crate::lock::LifetimeLock;
use crate::tokens::{self, Access};
use crate::uploads::Uploads;
use crate::{Error, Result};

/// Blocking jobs at once: repository reads and writes, token checks and
/// object downloads, which hold a slot while the client reads.
const JOBS: usize = 16;
/// A submission is a few small fields and a commit message; a history
/// request is smaller.
const MAX_SUBMIT_BYTES: usize = 64 * 1024;
/// A lease request lists paths, each at most a few kilobytes.
const MAX_LEASE_BYTES: usize = 1024 * 1024;
/// Reservation tokens a writer holds, one per header line.
const LOCK_TOKEN: &str = "synck-lock-token";
/// Object uploads are written here, checked, then stored in the repository.
const UPLOADS_DIRECTORY: &str = "tmp";

/// Create a private state root with its lock and state database.
pub fn init(state_root: &Path) -> Result<()> {
    let _lock = LifetimeLock::initialize(state_root)?;
    crate::state::create(state_root)
}

pub struct Server {
    state_root: PathBuf,
    repositories: HashMap<RepoId, Arc<ServedRepository>>,
    jobs: Jobs,
    uploads: Uploads,
    /// One submission at a time: its digest is recorded, checked and
    /// accepted together.
    submissions: Mutex<()>,
    _lock: LifetimeLock,
}

impl Server {
    pub fn open(state_root: &Path, repositories: &[PathBuf]) -> Result<Self> {
        let lock = LifetimeLock::acquire(state_root)?;
        tokens::list(state_root)?;
        let uploads = state_root.join(UPLOADS_DIRECTORY);
        match std::fs::remove_dir_all(&uploads) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(Error::filesystem("clear object uploads", &uploads, error));
            }
            _ => {}
        }
        std::fs::create_dir(&uploads)
            .map_err(|error| Error::filesystem("create object uploads", &uploads, error))?;
        let mut served = HashMap::new();
        for root in repositories {
            let root = root
                .canonicalize()
                .map_err(|error| Error::filesystem("resolve repository", root, error))?;
            let repository = ServedRepository::open(&root)?;
            let repo_id = repository.repository_id().clone();
            if let Some(other) = served.insert(repo_id.clone(), Arc::new(repository)) {
                return Err(Error::Invalid(format!(
                    "{} and {} are the same repository {repo_id}",
                    other.root().display(),
                    root.display()
                )));
            }
        }
        Ok(Self {
            state_root: state_root.to_path_buf(),
            repositories: served,
            jobs: Jobs::new(JOBS),
            uploads: Uploads::new(state_root.to_path_buf()),
            submissions: Mutex::new(()),
            _lock: lock,
        })
    }

    pub fn repositories(&self) -> impl Iterator<Item = &ServedRepository> {
        self.repositories.values().map(Arc::as_ref)
    }

    /// The repository and the token's name. Authenticate first: a request
    /// with a bad token learns nothing about which repositories exist.
    async fn authorize(
        &self,
        headers: &HeaderMap,
        repo_id: &str,
        need: Access,
    ) -> Result<(Arc<ServedRepository>, String)> {
        let presented = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or(Error::Unauthenticated)?
            .to_string();
        let repo_id = RepoId::parse(repo_id).ok();
        let state_root = self.state_root.clone();
        let checked = repo_id.clone();
        let writer = self
            .jobs
            .run(move || tokens::authorize(&state_root, &presented, checked.as_ref(), need))
            .await?;
        let repository = repo_id
            .and_then(|repo_id| self.repositories.get(&repo_id).cloned())
            .ok_or(Error::NotFound)?;
        Ok((repository, writer))
    }

    /// Accept `writer`'s verified upload, or return the receipt of its
    /// earlier acceptance. Blocking.
    fn submit(
        &self,
        repository: &ServedRepository,
        writer: &str,
        request: SubmitRequest,
        lock_tokens: Vec<String>,
    ) -> Result<SubmitResult> {
        let _one = self.submissions.lock().expect("submissions");
        if request.repository != repository.identity()? {
            return Err(synck_sync::ProtocolError::Generation.into());
        }
        let repo_id = repository.repository_id();
        let key = operation_key(
            &request.repository.generation,
            writer,
            &request.operation_id,
        );
        let validated = validate_submit(&request)?;
        let receipt = |accepted: crate::Accepted| Receipt {
            operation_id: request.operation_id.clone(),
            request_digest: validated.request_digest.clone(),
            commit_id: accepted.commit_id,
            accepted_at: accepted.accepted_at,
            published: Some(accepted.published),
        };
        if let Some(digest) = self.uploads.submitted(repo_id, &key)?
            && let Some(accepted) = Handle::current().block_on(repository.accepted(&key))?
        {
            if digest != validated.request_digest {
                return Err(Error::OperationReused);
            }
            return Ok(SubmitResult::Accepted {
                receipt: receipt(accepted),
            });
        }
        let mut proposal = Proposal {
            repository_head: request.repository_head,
            operation_key: key.clone(),
            commit_id: validated.commit_id.clone(),
            metadata: request.metadata.clone(),
            events: Vec::new(),
            ref_events: Vec::new(),
            guards: Vec::new(),
            subtree_guards: Vec::new(),
            lock_tokens,
        };
        self.uploads.staged(&request, &key, |records| {
            for record in records {
                match record {
                    ProposalRecord::Item(event) => proposal.events.push(event),
                    ProposalRecord::Ref(event) => proposal.ref_events.push(event),
                    ProposalRecord::Guard(guard) => proposal.guards.push(guard),
                    ProposalRecord::SubtreeGuardStart {
                        root_item_id,
                        require_empty_live_descendants,
                        ..
                    } => proposal
                        .subtree_guards
                        .push(synck_vcs::types::SubtreeClosureGuard {
                            root_item_id,
                            require_empty_live_descendants,
                            expected_non_tombstoned_descendants: Vec::new(),
                        }),
                    ProposalRecord::SubtreeGuardDescendant(head) => proposal
                        .subtree_guards
                        .last_mut()
                        .expect("verified subtree guard start")
                        .expected_non_tombstoned_descendants
                        .push((head.item_id, head.head_seq)),
                }
            }
        })?;
        self.uploads
            .submit(repo_id, &key, &validated.request_digest)?;
        match Handle::current().block_on(repository.accept(proposal))? {
            Acceptance::Accepted(accepted) => {
                self.uploads.remove(repo_id, &key)?;
                Ok(SubmitResult::Accepted {
                    receipt: receipt(accepted),
                })
            }
            Acceptance::Conflict(items) => Ok(SubmitResult::Conflict { items }),
            Acceptance::MissingObjects(objects) => Err(Error::ObjectsMissing(objects)),
        }
    }
}

pub fn router(server: Arc<Server>) -> Router {
    let sync = "/v2/repositories/{repo_id}/sync";
    Router::new()
        .route(&format!("{sync}/capabilities"), get(capabilities))
        .route(
            &format!("{sync}/uploads/{{operation_id}}/pages/{{offset}}"),
            put(upload_page).layer(DefaultBodyLimit::max(MAX_PAGE_BYTES)),
        )
        .route(
            &format!("{sync}/proposals"),
            post(submit).layer(DefaultBodyLimit::max(MAX_SUBMIT_BYTES)),
        )
        .route(&format!("{sync}/receipts/{{operation_id}}"), get(receipt))
        .route(
            &format!("{sync}/history"),
            post(history).layer(DefaultBodyLimit::max(MAX_SUBMIT_BYTES)),
        )
        .route(
            &format!("{sync}/state"),
            post(state).layer(DefaultBodyLimit::max(MAX_SUBMIT_BYTES)),
        )
        .route(
            &format!("{sync}/items/histories"),
            post(item_histories).layer(DefaultBodyLimit::max(MAX_SUBMIT_BYTES)),
        )
        .route(
            &format!("{sync}/commits"),
            post(commits).layer(DefaultBodyLimit::max(MAX_SUBMIT_BYTES)),
        )
        .route(
            &format!("{sync}/paths"),
            post(paths).layer(DefaultBodyLimit::max(MAX_PAGE_BYTES)),
        )
        .route(
            &format!("{sync}/children"),
            post(children).layer(DefaultBodyLimit::max(MAX_SUBMIT_BYTES)),
        )
        .route(
            &format!("{sync}/leases"),
            get(leases)
                .post(reserve)
                .layer(DefaultBodyLimit::max(MAX_LEASE_BYTES)),
        )
        .route(&format!("{sync}/leases/renew"), post(renew))
        .route(&format!("{sync}/leases/release"), post(release))
        .route(
            &format!("{sync}/leases/break"),
            post(break_leases).layer(DefaultBodyLimit::max(MAX_LEASE_BYTES)),
        )
        .route(
            &format!("{sync}/objects"),
            post(download_objects)
                .layer(DefaultBodyLimit::max(MAX_SUBMIT_BYTES))
                .put(upload_objects),
        )
        .fallback(|| async { Error::NotFound })
        .with_state(server)
}

fn message<T: Wire>(body: &[u8]) -> Result<T> {
    Ok(synck_sync::decode(body)?)
}

fn reply<T: Wire>(value: &T) -> Result<Response> {
    let body = synck_sync::encode(value)?;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], body).into_response())
}

/// The protocol this request is answered in.
fn version(headers: &HeaderMap) -> Result<u16> {
    let header = headers
        .get(PROTOCOL_HEADER)
        .map(|value| {
            value
                .to_str()
                .map_err(|_| Error::Invalid("the protocol header is not text".into()))
        })
        .transpose()?;
    Ok(synck_sync::negotiated_version(header)?)
}

fn same_history(asked: &RepositoryIdentity, repository: &ServedRepository) -> Result<()> {
    if *asked != repository.identity()? {
        return Err(ProtocolError::Generation.into());
    }
    Ok(())
}

async fn capabilities(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
) -> Result<Response> {
    let version = version(&headers)?;
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Read).await?;
    let capabilities = server
        .jobs
        .run(move || Ok(repository.capabilities(version)?))
        .await?;
    reply(&capabilities)
}

async fn state(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let version = version(&headers)?;
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Read).await?;
    let request = match version {
        2 => message::<Protocol2<StateRequest>>(&body)?.0,
        _ => message::<StateRequest>(&body)?,
    };
    request.validate()?;
    let page = server
        .jobs
        .run(move || {
            same_history(&request.after.repository, &repository)?;
            Ok(repository.state(&request)?)
        })
        .await?;
    // A token reads its whole repositories, so its view never changes and
    // no read is answered STATE_RESET.
    match version {
        2 => reply(&Protocol2(page)),
        _ => reply(&page),
    }
}

async fn item_histories(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let version = version(&headers)?;
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Read).await?;
    let request: ItemHistoriesRequest = message(&body)?;
    let page = server
        .jobs
        .run(move || {
            same_history(&request.repository, &repository)?;
            Ok(Handle::current().block_on(repository.item_histories(&request))?)
        })
        .await?;
    match version {
        2 => reply(&Protocol2(page)),
        _ => reply(&page),
    }
}

async fn commits(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Read).await?;
    let request: CommitLogRequest = message(&body)?;
    let page = server
        .jobs
        .run(move || {
            same_history(&request.repository, &repository)?;
            Ok(repository.commit_log(&request)?)
        })
        .await?;
    reply(&page)
}

async fn paths(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    if version(&headers)? < 3 {
        return Err(Error::NotFound);
    }
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Read).await?;
    let request: PathsRequest = message(&body)?;
    request.validate()?;
    let page = server
        .jobs
        .run(move || {
            same_history(&request.repository, &repository)?;
            Ok(repository.paths(&request)?)
        })
        .await?;
    reply(&page)
}

async fn children(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    if version(&headers)? < 3 {
        return Err(Error::NotFound);
    }
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Read).await?;
    let request: ChildrenRequest = message(&body)?;
    request.validate()?;
    let page = server
        .jobs
        .run(move || {
            same_history(&request.repository, &repository)?;
            Ok(repository.children(&request)?)
        })
        .await?;
    reply(&page)
}

async fn upload_page(
    State(server): State<Arc<Server>>,
    UrlPath((repo_id, operation_id, offset)): UrlPath<(String, String, u64)>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let (repository, writer) = server.authorize(&headers, &repo_id, Access::Write).await?;
    let page: ProposalPage = message(&body)?;
    if page.operation_id != operation_id || page.offset != offset {
        return Err(Error::Invalid(
            "the page names another operation or offset".into(),
        ));
    }
    let job = server.clone();
    let ack = server
        .jobs
        .run(move || {
            job.uploads
                .put_page(&repository.identity()?, &writer, &page)
        })
        .await?;
    reply(&ack)
}

async fn submit(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let (repository, writer) = server.authorize(&headers, &repo_id, Access::Write).await?;
    let request: SubmitRequest = message(&body)?;
    let lock_tokens = headers
        .get_all(LOCK_TOKEN)
        .iter()
        .map(|value| {
            value
                .to_str()
                .map(str::to_string)
                .map_err(|_| Error::Invalid("a lock token is not text".into()))
        })
        .collect::<Result<Vec<_>>>()?;
    let job = server.clone();
    let result = server
        .jobs
        .run(move || job.submit(&repository, &writer, request, lock_tokens))
        .await?;
    reply(&result)
}

async fn receipt(
    State(server): State<Arc<Server>>,
    UrlPath((repo_id, operation_id)): UrlPath<(String, String)>,
    headers: HeaderMap,
) -> Result<Response> {
    let (repository, writer) = server.authorize(&headers, &repo_id, Access::Read).await?;
    let job = server.clone();
    let receipt = server
        .jobs
        .run(move || {
            let key = operation_key(&repository.identity()?.generation, &writer, &operation_id);
            let digest = job
                .uploads
                .submitted(repository.repository_id(), &key)?
                .ok_or(Error::NotFound)?;
            let accepted = Handle::current()
                .block_on(repository.accepted(&key))?
                .ok_or(Error::NotFound)?;
            Ok(Receipt {
                operation_id,
                request_digest: digest,
                commit_id: accepted.commit_id,
                accepted_at: accepted.accepted_at,
                published: Some(accepted.published),
            })
        })
        .await?;
    reply(&receipt)
}

async fn history(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Read).await?;
    let request: HistoryRequest = message(&body)?;
    let page = server
        .jobs
        .run(move || {
            if request.after.completed.repository != repository.identity()? {
                return Err(ProtocolError::Generation.into());
            }
            Handle::current()
                .block_on(repository.history(&request))?
                .ok_or(Error::Protocol(ProtocolError::Checkpoint))
        })
        .await?;
    reply(&page)
}

fn leased(locks: Vec<synck_local::AgentLock>) -> Vec<LeasedPath> {
    locks
        .into_iter()
        .map(|lock| LeasedPath {
            path: lock.path,
            owner: lock.owner,
            expires_at: lock.expires_at,
        })
        .collect()
}

async fn leases(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
) -> Result<Response> {
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Read).await?;
    let locks = server
        .jobs
        .run(move || Ok(repository.reservations()?))
        .await?;
    reply(&Leases {
        locks: leased(locks),
    })
}

async fn reserve(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Write).await?;
    let request: LeaseRequest = message(&body)?;
    let lease = server
        .jobs
        .run(move || Ok(repository.reserve(request.paths, &request.owner, request.ttl.into())?))
        .await?;
    reply(&Lease {
        token: lease.token,
        locks: leased(lease.locks),
    })
}

async fn renew(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode> {
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Write).await?;
    let request: LeaseRenewal = message(&body)?;
    server
        .jobs
        .run(move || Ok(repository.renew_reservation(&request.token, request.ttl.into())?))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn release(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Write).await?;
    let request: LeaseToken = message(&body)?;
    let released = server
        .jobs
        .run(move || Ok(repository.release_reservation(&request.token)?))
        .await?;
    reply(&Released {
        released: released as u64,
    })
}

async fn break_leases(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Write).await?;
    let request: LeasePaths = message(&body)?;
    let released = server
        .jobs
        .run(move || Ok(repository.break_reservations(&request.paths)?))
        .await?;
    reply(&Released {
        released: released as u64,
    })
}

/// Removes an object upload however its request ends.
struct Staged(PathBuf);

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// The request body as one reader.
fn body_reader(body: Body) -> impl AsyncRead + Unpin {
    tokio_util::io::StreamReader::new(body.into_data_stream().map_err(std::io::Error::other))
}

/// Write the next `size` bytes of an upload to the state root's `tmp`,
/// refusing fewer bytes or bytes that do not hash to `id`.
async fn stage(
    server: &Server,
    bytes: impl AsyncRead + Unpin,
    id: &ObjectId,
    size: u64,
) -> Result<Staged> {
    let mut name = [0_u8; 16];
    rand::rng().fill_bytes(&mut name);
    let staged = Staged(
        server
            .state_root
            .join(UPLOADS_DIRECTORY)
            .join(format!("object-{}", hex(&name))),
    );
    let mut file = tokio::fs::File::create_new(&staged.0)
        .await
        .map_err(|error| Error::filesystem("create object upload", &staged.0, error))?;
    let mut bytes = bytes.take(size);
    let mut digest = Sha256::new();
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let count = bytes
            .read(&mut buffer)
            .await
            .map_err(|error| Error::Invalid(format!("object upload: {error}")))?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
        file.write_all(&buffer[..count])
            .await
            .map_err(|error| Error::filesystem("write object upload", &staged.0, error))?;
    }
    if bytes.limit() != 0 {
        return Err(Error::Invalid(format!(
            "object {id} ends before its {size} bytes"
        )));
    }
    // Read once and removed: durability comes from the repository store.
    file.flush()
        .await
        .map_err(|error| Error::filesystem("write object upload", &staged.0, error))?;
    if format!("sha256:{}", hex(&digest.finalize())) != id.as_str() {
        return Err(Error::Invalid("object bytes do not match its ID".into()));
    }
    Ok(staged)
}

/// An object pack: entries of `PACK_HEADER_BYTES` and the object's bytes.
/// All are checked before any is stored, then stored under one lock.
async fn upload_objects(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<StatusCode> {
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Write).await?;
    let mut body = body_reader(body);
    let mut staged = Vec::new();
    let mut header = [0_u8; PACK_HEADER_BYTES];
    loop {
        let read = body
            .read(&mut header)
            .await
            .map_err(|error| Error::Invalid(format!("object pack: {error}")))?;
        if read == 0 {
            break;
        }
        body.read_exact(&mut header[read..])
            .await
            .map_err(|error| Error::Invalid(format!("object pack: {error}")))?;
        if staged.len() == MAX_PACK_OBJECTS {
            return Err(Error::Invalid(format!(
                "an object pack holds at most {MAX_PACK_OBJECTS} objects"
            )));
        }
        let (id, size) = header.split_at(PACK_HEADER_BYTES - 8);
        let id = ObjectId::from_digest(id.try_into().expect("32 bytes"));
        let size = u64::from_be_bytes(size.try_into().expect("eight bytes"));
        if size > i64::MAX as u64 {
            return Err(Error::Invalid("an object size exceeds 2^63 - 1".into()));
        }
        let file = stage(&server, &mut body, &id, size).await?;
        staged.push((id, file));
    }
    if staged.is_empty() {
        return Err(Error::Invalid("an object pack holds no objects".into()));
    }
    server
        .jobs
        .run(move || {
            repository.install_objects(staged.iter().map(|(id, file)| (id, file.0.as_path())))?;
            drop(staged);
            Ok(())
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The requested objects as one pack, in order, ending after the object that
/// reaches `PACK_BYTES`. One missing object refuses the request.
async fn download_objects(
    State(server): State<Arc<Server>>,
    UrlPath(repo_id): UrlPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let (repository, _) = server.authorize(&headers, &repo_id, Access::Read).await?;
    let request: ObjectRequest = message(&body)?;
    let checked = repository.clone();
    let ids = request.objects;
    let (ids, entries) = server
        .jobs
        .run(move || match checked.pack_entries(&ids)? {
            Some(entries) => Ok((ids, entries)),
            None => Err(Error::ObjectMissing),
        })
        .await?;
    let body = server
        .jobs
        .stream(move |out| Ok(repository.write_pack(&ids, entries, PACK_BYTES, out)?))
        .await?;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], body).into_response())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Plain HTTP on loopback only: protocol 2 requires TLS on any network, so a
/// proxy on this host terminates it.
pub async fn serve(server: Server, listen: SocketAddr) -> Result<()> {
    if !listen.ip().is_loopback() {
        return Err(Error::Invalid(format!(
            "{listen} is not a loopback address; terminate TLS in a proxy on this host"
        )));
    }
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .map_err(|error| Error::filesystem("listen on", listen.to_string(), error))?;
    eprintln!("listening on http://{listen}");
    let server = Arc::new(server);
    let jobs = server.jobs.clone();
    axum::serve(listener, router(server))
        .with_graceful_shutdown(shutdown())
        .await
        .map_err(|error| Error::filesystem("serve on", listen.to_string(), error))?;
    jobs.close();
    jobs.wait().await;
    Ok(())
}

async fn shutdown() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install the SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
