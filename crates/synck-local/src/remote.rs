//! HTTPS clones: a held clone whose origin is a protocol 2 sync server
//! (`docs/spec/protocol.md`).
//!
//! The clone keeps its own history and content store. `pull` verifies the
//! server's history pages from the cursor in `held.json`, downloads the
//! content they name unless on demand, and replays each commit with its ID.
//! `push` uploads each held commit using its commit ID as the operation ID, so a
//! retry after a lost receipt finds the accepted commit. The token lives in
//! `.synck/remote-token`; it never appears in a URL.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::{ErrorKind, Read, Seek as _, Write as _};
use std::path::{Path, PathBuf};
use std::time::Duration;

use cap_fs_ext::DirExt as _;
use rusqlite::{Connection, OpenFlags, OptionalExtension as _};
use serde::{Deserialize, Serialize};
use synck_sync::{
    Capabilities, CommitMetadata, Cursor, HistoryFragment, HistoryPage, HistoryPosition,
    HistoryRequest, HistoryVerifier, Lease, LeasePaths, LeaseRenewal, LeaseRequest, LeaseToken,
    Leases, MAX_PACK_OBJECTS, MAX_PAGE_BYTES, MAX_PAGE_RECORDS, ObjectRequest, PACK_BYTES,
    PACK_HEADER_BYTES, PROTOCOL_HEADER, PageAck, PendingCommit, ProposalPage, ProposalRecord,
    ProposalVerifier, PublishedHeader, Receipt, Refusal, Released, RepositoryIdentity,
    SubmitRequest, SubmitResult, Wire,
};
use synck_vcs::object::{EncryptedFrameCheck, Form, SaltedFrame, VerifyingWriter, content_form};
use synck_vcs::storage::StorageBackend as _;
use synck_vcs::types::{
    CommitEventRow, CommitId, CommitRow, ItemId, ObjectId, RepoId, SubtreeClosureGuard,
    commit_id_from_digest_bytes,
};
use synck_vcs_sqlite::{SqliteStorage, open_connection, validate_database_family};
use ureq::http::{Response, StatusCode, Uri};
use ureq::tls::{RootCerts, TlsConfig};

use crate::chunk_store::{ChunkStore, OBJECT_STORE_FILE, StorageMode};
use crate::commands::{
    Held, PushOutcome, commit_operation_id, empty_history, read_held, stored_proposal, write_held,
};
use crate::error::{IoContext, LocalError, Result};
use crate::history_install::ReplayConflict;
use crate::repository::{Config, Repository};
use crate::{AgentLease, AgentLock};

/// In an HTTPS clone's `.synck`: the bearer token, mode 0600.
pub(crate) const TOKEN_FILE: &str = "remote-token";
/// Stays in place until the first working tree is materialized.
pub(crate) const CLONE_INTENT_FILE: &str = "clone.json";
const LOCK_TOKEN: &str = "synck-lock-token";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Acceptance waits for the served repository's lock.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(300);
/// Room for a page's envelope around its records.
const PAGE_RECORD_BYTES: usize = MAX_PAGE_BYTES - 64 * 1024;
/// Every reply but an object pack is a message the protocol bounds.
const MAX_REPLY_BYTES: u64 = MAX_PAGE_BYTES as u64;

fn refused(status: &str) -> LocalError {
    LocalError::Server {
        status: status.to_string(),
    }
}

fn unreachable(error: ureq::Error) -> LocalError {
    LocalError::Unreachable(error.to_string())
}

fn integrity(error: impl std::fmt::Display) -> LocalError {
    LocalError::Integrity(format!("sync server: {error}"))
}

fn check_content_size(id: &ObjectId, declared: Option<u64>, actual: u64) -> Result<()> {
    if let Some(declared) = declared
        && declared != actual
    {
        return Err(integrity(format!(
            "object {id} is {actual} bytes, not its declared size {declared}"
        )));
    }
    Ok(())
}

fn check_content_form(
    id: &ObjectId,
    form: Form,
    copy: impl FnOnce(&mut dyn std::io::Write) -> Result<u64>,
) -> Result<u64> {
    let invalid = |error| integrity(format!("object {id}: {error}"));
    match form {
        Form::Plain | Form::Opaque => copy(&mut std::io::sink()),
        Form::Salted => {
            let mut frame = SaltedFrame::default();
            let size = copy(&mut frame)?;
            frame.finish().map_err(invalid)?;
            Ok(size)
        }
        Form::Encrypted => {
            let mut frame = EncryptedFrameCheck::default();
            let size = copy(&mut frame)?;
            frame.finish().map_err(invalid)?;
            Ok(size)
        }
    }
}

/// `https://HOST/v2/repositories/REPO_ID`, or `http://` to a loopback host.
/// A base path may come before `/v2/repositories/` (a server behind a path
/// prefix). Returns the URL without a trailing slash and the repository ID it
/// names.
pub(crate) fn parse_url(url: &str) -> Result<(String, RepoId)> {
    let invalid = |reason: &str| {
        LocalError::Invalid(format!(
            "{url} is not a sync server repository URL: {reason}"
        ))
    };
    let url = url.trim_end_matches('/');
    let uri: Uri = url.parse().map_err(|_| invalid("it does not parse"))?;
    let host = uri.host().ok_or_else(|| invalid("it has no host"))?;
    match uri.scheme_str() {
        Some("https") => {}
        Some("http") if matches!(host, "localhost" | "127.0.0.1" | "[::1]") => {}
        Some("http") => return Err(invalid("protocol 2 needs https except to this machine")),
        _ => return Err(invalid("it is not https")),
    }
    if uri
        .authority()
        .is_some_and(|authority| authority.as_str().contains('@'))
        || uri.query().is_some()
    {
        return Err(invalid(
            "it carries credentials or a query; give the token in SYNCK_TOKEN",
        ));
    }
    let repo_id = uri
        .path()
        .rsplit_once("/v2/repositories/")
        .filter(|(base, id)| {
            !id.contains('/')
                && base
                    .split('/')
                    .skip(1)
                    .all(|segment| !matches!(segment, "" | "." | ".."))
        })
        .map(|(_, id)| id)
        .ok_or_else(|| invalid("its path is not [BASE]/v2/repositories/REPO_ID"))?;
    let repo_id = RepoId::parse(repo_id).map_err(|_| invalid("its repository ID is not valid"))?;
    Ok((url.to_string(), repo_id))
}

/// One repository on a sync server.
pub(crate) struct Remote {
    agent: ureq::Agent,
    sync: String,
    authorization: String,
    /// The protocol requests name in `synck-protocol`; none is protocol 2.
    protocol: Option<&'static str>,
}

/// An object pack read from staged files, one open at a time.
struct PackReader<'a> {
    objects: std::slice::Iter<'a, (ObjectId, PathBuf, u64)>,
    current: Option<Box<dyn Read + 'a>>,
}

impl Read for PackReader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        loop {
            if let Some(current) = &mut self.current {
                let count = current.read(buffer)?;
                if count > 0 {
                    return Ok(count);
                }
            }
            let Some((id, path, size)) = self.objects.next() else {
                return Ok(0);
            };
            let mut header = id.as_bytes().to_vec();
            header.extend(size.to_be_bytes());
            let file = std::fs::File::open(path)?.take(*size);
            self.current = Some(Box::new(std::io::Cursor::new(header).chain(file)));
        }
    }
}

/// What a page upload or submission met besides its answer.
pub(crate) enum Submitted {
    Result(SubmitResult),
    Missing(Vec<ObjectId>),
    Expired,
}

impl Remote {
    pub(crate) fn new(url: &str, token: &str) -> Result<Self> {
        let (url, _) = parse_url(url)?;
        let tls = TlsConfig::builder()
            .root_certs(RootCerts::PlatformVerifier)
            .build();
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .tls_config(tls)
            .timeout_connect(Some(CONNECT_TIMEOUT))
            .timeout_recv_response(Some(RESPONSE_TIMEOUT))
            .build()
            .new_agent();
        Ok(Self {
            agent,
            sync: format!("{url}/sync"),
            authorization: format!("Bearer {}", token.trim()),
            protocol: None,
        })
    }

    /// Ask for protocol 3 in every request.
    pub(crate) fn speaking_3(mut self) -> Self {
        self.protocol = Some("3");
        self
    }

    fn url(&self, path: &str) -> String {
        format!("{}/{path}", self.sync)
    }

    fn get(&self, path: &str) -> Result<Response<ureq::Body>> {
        let mut request = self
            .agent
            .get(self.url(path))
            .header("authorization", &self.authorization);
        if let Some(protocol) = self.protocol {
            request = request.header(PROTOCOL_HEADER, protocol);
        }
        request.call().map_err(unreachable)
    }

    fn post(
        &self,
        path: &str,
        body: &impl Wire,
        lock_tokens: &[String],
    ) -> Result<Response<ureq::Body>> {
        let mut request = self
            .agent
            .post(self.url(path))
            .header("authorization", &self.authorization)
            .header("content-type", "application/octet-stream");
        for token in lock_tokens {
            request = request.header(LOCK_TOKEN, token);
        }
        if let Some(protocol) = self.protocol {
            request = request.header(PROTOCOL_HEADER, protocol);
        }
        request
            .send(&synck_sync::encode(body).map_err(integrity)?[..])
            .map_err(unreachable)
    }

    fn put(&self, path: &str, body: ureq::SendBody) -> Result<Response<ureq::Body>> {
        self.agent
            .put(self.url(path))
            .header("authorization", &self.authorization)
            .send(body)
            .map_err(unreachable)
    }

    /// A success's message, or the refusal as an error.
    fn message<T: Wire>(response: Response<ureq::Body>) -> Result<T> {
        let (status, body) = Self::read(response)?;
        if !status.is_success() {
            return Err(Self::refusal(status, &body));
        }
        synck_sync::decode(&body).map_err(integrity)
    }

    fn read(response: Response<ureq::Body>) -> Result<(StatusCode, Vec<u8>)> {
        let status = response.status();
        let body = response
            .into_body()
            .into_with_config()
            .limit(MAX_REPLY_BYTES)
            .read_to_vec()
            .map_err(unreachable)?;
        Ok((status, body))
    }

    /// A refused request's body, if it is one.
    fn refused_with(body: &[u8]) -> Option<Refusal> {
        synck_sync::decode(body).ok()
    }

    fn refusal(status: StatusCode, body: &[u8]) -> LocalError {
        match Self::refused_with(body) {
            Some(Refusal::Locked { path, owner }) => LocalError::Locked { path, owner },
            Some(Refusal::LockLost) => LocalError::LockLost,
            Some(refusal) => refused(refusal.name()),
            None => refused(&status.to_string()),
        }
    }

    pub(crate) fn capabilities(&self) -> Result<Capabilities> {
        let capabilities: Capabilities = Self::message(self.get("capabilities")?)?;
        capabilities.validate().map_err(integrity)?;
        Ok(capabilities)
    }

    fn history(&self, request: &HistoryRequest) -> Result<HistoryPage> {
        Self::message(self.post("history", request, &[])?)
    }

    /// A state page, or None when the server answers `STATE_RESET`: what the
    /// credential may read changed, and the roots must be read again from
    /// the bootstrap position.
    pub(crate) fn state(
        &self,
        request: &synck_sync::StateRequest,
    ) -> Result<Option<synck_sync::StatePage>> {
        let (status, body) = Self::read(self.post("state", request, &[])?)?;
        if status.is_success() {
            return synck_sync::decode(&body).map(Some).map_err(integrity);
        }
        match Self::refused_with(&body) {
            Some(Refusal::StateReset) => Ok(None),
            _ => Err(Self::refusal(status, &body)),
        }
    }

    pub(crate) fn item_histories(
        &self,
        request: &synck_sync::ItemHistoriesRequest,
    ) -> Result<synck_sync::ItemHistoriesPage> {
        Self::message(self.post("items/histories", request, &[])?)
    }

    pub(crate) fn paths(
        &self,
        request: &synck_sync::PathsRequest,
    ) -> Result<synck_sync::PathsPage> {
        Self::message(self.post("paths", request, &[])?)
    }

    pub(crate) fn children(
        &self,
        request: &synck_sync::ChildrenRequest,
    ) -> Result<synck_sync::ChildrenPage> {
        Self::message(self.post("children", request, &[])?)
    }

    pub(crate) fn receipt(&self, operation_id: &str) -> Result<Option<Receipt>> {
        let response = self.get(&format!("receipts/{operation_id}"))?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Self::message(response).map(Some)
    }

    pub(crate) fn put_page(&self, page: &ProposalPage) -> Result<Option<PageAck>> {
        let body = synck_sync::encode(page).map_err(integrity)?;
        let response = self.put(
            &format!("uploads/{}/pages/{}", page.operation_id, page.offset),
            ureq::SendBody::from_reader(&mut &body[..]),
        )?;
        let (status, body) = Self::read(response)?;
        if status.is_success() {
            return synck_sync::decode(&body).map(Some).map_err(integrity);
        }
        match Self::refused_with(&body) {
            Some(Refusal::UploadExpired) => Ok(None),
            _ => Err(Self::refusal(status, &body)),
        }
    }

    pub(crate) fn submit(
        &self,
        request: &SubmitRequest,
        lock_tokens: &[String],
    ) -> Result<Submitted> {
        let (status, body) = Self::read(self.post("proposals", request, lock_tokens)?)?;
        if status.is_success() {
            return synck_sync::decode(&body)
                .map(Submitted::Result)
                .map_err(integrity);
        }
        match Self::refused_with(&body) {
            Some(Refusal::UploadExpired) => Ok(Submitted::Expired),
            Some(Refusal::ObjectsMissing(objects)) => Ok(Submitted::Missing(objects)),
            _ => Err(Self::refusal(status, &body)),
        }
    }

    /// Upload one object pack of staged files.
    pub(crate) fn put_objects(&self, objects: &[(ObjectId, PathBuf, u64)]) -> Result<()> {
        let mut reader = PackReader {
            objects: objects.iter(),
            current: None,
        };
        let (status, body) =
            Self::read(self.put("objects", ureq::SendBody::from_reader(&mut reader))?)?;
        if !status.is_success() {
            return Err(Self::refusal(status, &body));
        }
        Ok(())
    }

    /// Download `ids` in packs, handing each object's bytes to `each` in
    /// order. A pack may end early, at `PACK_BYTES`; the rest are asked for
    /// again.
    pub(crate) fn get_objects(
        &self,
        ids: &[ObjectId],
        mut each: impl FnMut(&ObjectId, u64, &mut dyn Read) -> Result<()>,
    ) -> Result<()> {
        let cut = |error: std::io::Error| LocalError::Unreachable(format!("object pack: {error}"));
        let mut rest = ids;
        while !rest.is_empty() {
            let request = ObjectRequest {
                objects: rest[..rest.len().min(MAX_PACK_OBJECTS)].to_vec(),
            };
            let response = self.post("objects", &request, &[])?;
            if !response.status().is_success() {
                let (status, body) = Self::read(response)?;
                return Err(Self::refusal(status, &body));
            }
            let mut reader = response.into_body().into_reader();
            let mut received = 0;
            let mut header = [0_u8; PACK_HEADER_BYTES];
            loop {
                let read = reader.read(&mut header).map_err(cut)?;
                if read == 0 {
                    break;
                }
                reader.read_exact(&mut header[read..]).map_err(cut)?;
                let (id, size) = header.split_at(PACK_HEADER_BYTES - 8);
                let id = request
                    .objects
                    .get(received)
                    .filter(|expected| expected.as_bytes() == id)
                    .ok_or_else(|| integrity("an object pack holds an object not asked for"))?;
                let size = u64::from_be_bytes(size.try_into().expect("eight bytes"));
                let mut object = (&mut reader).take(size);
                each(id, size, &mut object)?;
                if object.limit() != 0 {
                    return Err(LocalError::Unreachable("object pack cut short".into()));
                }
                received += 1;
            }
            if received == 0 {
                return Err(integrity("an object pack is empty"));
            }
            rest = &rest[received..];
        }
        Ok(())
    }

    fn leases(&self) -> Result<Leases> {
        Self::message(self.get("leases")?)
    }

    fn reserve(&self, request: &LeaseRequest) -> Result<Lease> {
        Self::message(self.post("leases", request, &[])?)
    }

    fn renew(&self, renewal: &LeaseRenewal) -> Result<()> {
        let (status, body) = Self::read(self.post("leases/renew", renewal, &[])?)?;
        if !status.is_success() {
            return Err(Self::refusal(status, &body));
        }
        Ok(())
    }

    fn release(&self, token: &LeaseToken) -> Result<Released> {
        Self::message(self.post("leases/release", token, &[])?)
    }

    fn break_paths(&self, paths: &LeasePaths) -> Result<Released> {
        Self::message(self.post("leases/break", paths, &[])?)
    }
}

/// Where a copy reads published history and objects: a sync server, a
/// repository on this machine read in place, or a server's own storage.
/// The copy verifies every page and every object against its ID, so a
/// source is trusted for nothing.
pub trait Source {
    /// One page of published history, as protocol 2 serves it.
    fn history(
        &self,
        request: &HistoryRequest,
    ) -> impl std::future::Future<Output = Result<HistoryPage>>;

    /// Each of `ids`' exact bytes, in order, handed to `each` with its size.
    /// A source that lacks one fails the call.
    fn get_objects(
        &self,
        ids: &[ObjectId],
        each: impl FnMut(&ObjectId, u64, &mut dyn Read) -> Result<()>,
    ) -> Result<()>;
}

impl Source for Remote {
    async fn history(&self, request: &HistoryRequest) -> Result<HistoryPage> {
        Remote::history(self, request)
    }

    fn get_objects(
        &self,
        ids: &[ObjectId],
        each: impl FnMut(&ObjectId, u64, &mut dyn Read) -> Result<()>,
    ) -> Result<()> {
        Remote::get_objects(self, ids, each)
    }
}

/// An HTTPS clone's own history and content store.
pub(crate) struct Store<'a> {
    root: &'a Path,
    storage: SqliteStorage,
    repo_id: &'a RepoId,
    chunks: Option<ChunkStore>,
    /// Each item role's last object in the history read so far. A new
    /// version is stored against its previous one, as a checkout stores it.
    previous: std::cell::RefCell<HashMap<(ItemId, String), ObjectId>>,
}

impl<'a> Store<'a> {
    pub(crate) fn new(
        root: &'a Path,
        storage: SqliteStorage,
        repo_id: &'a RepoId,
        mode: StorageMode,
    ) -> Self {
        Self {
            root,
            storage,
            repo_id,
            chunks: (mode == StorageMode::Chunked)
                .then(|| ChunkStore::new(root.join(".synck").join(OBJECT_STORE_FILE), repo_id)),
            previous: Default::default(),
        }
    }

    fn metadata(&self) -> PathBuf {
        self.root.join(".synck")
    }

    pub(crate) fn stored_size(&self, id: &ObjectId) -> Result<Option<u64>> {
        if let Some(store) = &self.chunks {
            return if store.holds_blob(id)? {
                store.blob_size(id).map(Some)
            } else {
                Ok(None)
            };
        }
        let path = self
            .metadata()
            .join("objects")
            .join(&id.as_str()["sha256:".len()..]);
        match std::fs::symlink_metadata(&path) {
            Ok(entry) => Ok(Some(entry.len())),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error).at("inspect object", &path),
        }
    }

    fn temporary(&self, kind: &str) -> Result<(PathBuf, std::fs::File)> {
        let path = self
            .metadata()
            .join("tmp")
            .join(format!("{kind}-{}.tmp", uuid::Uuid::new_v4()));
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .at("create", &path)?;
        Ok((path, file))
    }

    /// Verify each downloaded object's size, digest and form before caching it.
    fn download(
        &self,
        remote: &impl Source,
        ids: &[ObjectId],
        reference: impl Fn(&ObjectId) -> (Option<u64>, Form, Option<ObjectId>),
    ) -> Result<()> {
        let store = |id: &ObjectId, expected: u64, bytes: &mut dyn Read| {
            let (size, form, base) = reference(id);
            check_content_size(id, size, expected)?;
            let (path, mut file) = self.temporary("download")?;
            let result = (|| {
                let mut verified = VerifyingWriter::new(id.clone(), &mut file);
                let size = std::io::copy(bytes, &mut verified)
                    .map_err(|error| LocalError::Unreachable(error.to_string()))?;
                if size != expected {
                    return Err(LocalError::Unreachable("object pack cut short".into()));
                }
                verified
                    .finish()
                    .map_err(|error| integrity(format!("object {id}: {error}")))?;
                file.flush().at("write", &path)?;
                if matches!(form, Form::Salted | Form::Encrypted) {
                    file.rewind().at("rewind object", &path)?;
                    check_content_form(id, form, |writer| {
                        std::io::copy(&mut file, writer).at("verify object frame", &path)
                    })?;
                }
                let metadata = self.metadata();
                let objects = metadata.join("objects");
                if let Some(chunks) = &self.chunks {
                    drop(file);
                    let regions = crate::ooxml::detected_region_lengths(
                        &std::fs::File::open(&path).at("open", &path)?,
                        size,
                    );
                    let base = match base {
                        Some(base) if chunks.holds_blob(&base)? => Some(base),
                        _ => None,
                    };
                    let source = std::fs::File::open(&path).at("open", &path)?;
                    let captured = crate::raw_object::capture(
                        source,
                        size,
                        regions,
                        &objects,
                        &metadata.join("tmp"),
                        Some(chunks),
                        false,
                        base.as_ref(),
                    )?;
                    if captured.id != *id {
                        return Err(integrity(format!("object {id} arrived as {}", captured.id)));
                    }
                } else {
                    let file = cap_std::fs::File::from_std(file);
                    crate::repository::sync_ordered(&file).at("sync object", &path)?;
                    drop(file);
                    let destination = objects.join(&id.as_str()["sha256:".len()..]);
                    crate::repository::rename_noreplace(&path, &destination)
                        .at("publish object", &destination)?;
                }
                Ok(())
            })();
            let _ = std::fs::remove_file(&path);
            result
        };
        remote.get_objects(ids, store)
    }

    /// Resolve only absent content, before a caller publishes any working files.
    pub(crate) fn ensure_content<'b>(
        &self,
        url: &str,
        objects: impl IntoIterator<Item = (&'b ObjectId, &'b str, Option<u64>)>,
        form: Form,
    ) -> Result<()> {
        let mut missing = BTreeMap::new();
        for (id, path, size) in objects {
            if let Some(actual) = self.stored_size(id)? {
                check_content_size(id, size, actual)?;
                continue;
            }
            let (_, first) = missing.entry(id.clone()).or_insert((path, size));
            if size != *first {
                return Err(integrity(format!(
                    "object {id} has conflicting declared sizes"
                )));
            }
        }
        if missing.is_empty() {
            return Ok(());
        }

        let tmp = self.metadata().join("tmp");
        let staging = std::fs::symlink_metadata(&tmp).at("inspect download staging", &tmp)?;
        if !staging.is_dir() || crate::repository::is_link_or_reparse(&staging) {
            return Err(integrity("download staging is not a real directory"));
        }

        let contextual = |paths: &[&str], source| LocalError::OnDemandContent {
            paths: paths.join(", "),
            source: Box::new(source),
        };
        let remote = remote_client(&self.metadata(), url).map_err(|error| {
            contextual(
                &[missing.values().next().expect("missing content").0],
                error,
            )
        })?;
        let ids: Vec<_> = missing.keys().cloned().collect();
        let downloaded = ids.chunks(MAX_PACK_OBJECTS).try_for_each(|pack| {
            self.download(&remote, pack, |id| (missing[id].1, form, None))
                .map_err(|error| {
                    let paths = pack.iter().map(|id| missing[id].0).collect::<BTreeSet<_>>();
                    contextual(&paths.into_iter().collect::<Vec<_>>(), error)
                })
        });
        // A refused or truncated later pack can leave verified objects behind.
        let synced = self.sync_content();
        downloaded.and(synced)
    }

    pub(crate) fn sync_content(&self) -> Result<()> {
        match &self.chunks {
            Some(chunks) => {
                chunks.sync_wal()?;
                chunks.shrink_wal()
            }
            None => crate::repository::sync_directory(&self.metadata().join("objects")),
        }
    }

    /// Write `id`'s exact bytes to a staging file. Metadata lives in history,
    /// content in the object store.
    fn stage_upload(&self, id: &ObjectId, metadata: Option<Vec<u8>>) -> Result<(PathBuf, u64)> {
        let (path, mut file) = self.temporary("upload")?;
        let result = (|| {
            if let Some(bytes) = metadata {
                file.write_all(&bytes).at("write", &path)?;
                return Ok(bytes.len() as u64);
            }
            let metadata =
                cap_std::fs::Dir::open_ambient_dir(self.metadata(), cap_std::ambient_authority())
                    .at("open", self.metadata())?;
            let size = crate::portable::copy_stored(
                self.root,
                &metadata,
                self.chunks.as_ref(),
                id,
                &mut file,
            )?;
            file.flush().at("write", &path)?;
            Ok(size)
        })();
        match result {
            Ok(size) => Ok((path, size)),
            Err(error) => {
                let _ = std::fs::remove_file(&path);
                Err(error)
            }
        }
    }

    /// Upload `ids` in packs of at most `MAX_PACK_OBJECTS` and about
    /// `PACK_BYTES`.
    fn upload(&self, remote: &Remote, ids: &[ObjectId]) -> Result<()> {
        let metadata = self
            .storage
            .metadata_objects(self.repo_id, ids)
            .map_err(integrity)?;
        let mut pack: Vec<(ObjectId, PathBuf, u64)> = Vec::new();
        let result = (|| {
            let mut bytes = 0;
            for (index, (id, metadata)) in ids.iter().zip(metadata).enumerate() {
                let (path, size) = self.stage_upload(id, metadata)?;
                pack.push((id.clone(), path, size));
                bytes += size;
                let last = index + 1 == ids.len();
                if pack.len() < MAX_PACK_OBJECTS && bytes < PACK_BYTES && !last {
                    continue;
                }
                remote.put_objects(&pack)?;
                for (_, path, _) in pack.drain(..) {
                    let _ = std::fs::remove_file(path);
                }
                bytes = 0;
            }
            Ok(())
        })();
        for (_, path, _) in &pack {
            let _ = std::fs::remove_file(path);
        }
        result
    }

    // Objects become durable before any history can reference them. Flush
    // metadata as bytes accumulate: IDs in a small history page can name a
    // much larger pack of objects. An on-demand clone checks the content it
    // holds and fetches the rest when it reads it.
    /// The content `events` name, each with its declared size, the form its
    /// roles require and the previous version it is stored against, and the
    /// metadata objects they name.
    #[allow(clippy::type_complexity)]
    fn references(
        &self,
        events: &[CommitEventRow],
    ) -> Result<(
        BTreeMap<ObjectId, (u64, Form, Option<ObjectId>)>,
        BTreeSet<ObjectId>,
    )> {
        let mut metadata = BTreeSet::new();
        let mut references = BTreeMap::new();
        let mut previous = self.previous.borrow_mut();
        for row in events {
            let (item, content, meta) = match row {
                CommitEventRow::Item(row) => {
                    let proposal = row.proposal()?;
                    (
                        Some(&row.item_id),
                        proposal.set_content,
                        proposal.set_metadata,
                    )
                }
                CommitEventRow::Ref(row) => {
                    let proposal = row.proposal()?;
                    (None, proposal.set_content, proposal.set_metadata)
                }
            };
            metadata.extend(meta.map(|meta| meta.id()));
            if let Some(content) = content {
                for (role, entry) in content.roles() {
                    let form = content_form(self.storage.encrypted(), role);
                    let base = item.and_then(|item| {
                        previous.insert((item.clone(), role.to_string()), entry.id.clone())
                    });
                    let (size, required_form, _) = references.entry(entry.id.clone()).or_insert((
                        entry.size,
                        form,
                        base.filter(|base| *base != entry.id),
                    ));
                    check_content_size(&entry.id, Some(*size), entry.size)?;
                    // Within one repository only one framed form is possible.
                    if matches!(form, Form::Salted | Form::Encrypted) {
                        *required_form = form;
                    }
                }
            }
        }
        Ok((references, metadata))
    }

    /// Download the content `events` name that is not stored yet. Stored
    /// content was checked when it was stored. Returns how many objects came.
    pub(crate) fn copy_missing_content(
        &self,
        source: &impl Source,
        events: &[CommitEventRow],
    ) -> Result<usize> {
        let (references, _) = self.references(events)?;
        let mut missing = Vec::new();
        for (id, &(declared, ..)) in &references {
            match self.stored_size(id)? {
                Some(actual) => check_content_size(id, Some(declared), actual)?,
                None => missing.push(id.clone()),
            }
        }
        self.download(source, &missing, |id| {
            let (size, form, ref base) = references[id];
            (Some(size), form, base.clone())
        })?;
        Ok(missing.len())
    }

    fn take_objects(
        &self,
        remote: &impl Source,
        events: &[CommitEventRow],
        on_demand: bool,
    ) -> Result<bool> {
        let (references, metadata) = self.references(events)?;
        let mut downloads = Vec::new();
        if !references.is_empty() {
            let path = self.metadata();
            let metadata = cap_std::fs::Dir::open_ambient_dir(&path, cap_std::ambient_authority())
                .at("open", &path)?;
            for (id, &(declared, form, _)) in &references {
                if let Some(actual) = self.stored_size(id)? {
                    check_content_size(id, Some(declared), actual)?;
                    let checked = check_content_form(id, form, |writer| {
                        crate::portable::copy_stored(
                            self.root,
                            &metadata,
                            self.chunks.as_ref(),
                            id,
                            writer,
                        )
                    })?;
                    check_content_size(id, Some(declared), checked)?;
                } else if !on_demand {
                    downloads.push(id.clone());
                }
            }
        }
        self.download(remote, &downloads, |id| {
            let (size, form, ref base) = references[id];
            (Some(size), form, base.clone())
        })?;
        let missing = self
            .storage
            .missing_metadata(self.repo_id, metadata)
            .map_err(integrity)?;
        let mut downloaded = Vec::new();
        let mut size = 0;
        remote.get_objects(&missing, |id, expected, bytes| {
            let mut buffer = Vec::new();
            bytes
                .take(MAX_REPLY_BYTES)
                .read_to_end(&mut buffer)
                .map_err(|error| LocalError::Unreachable(error.to_string()))?;
            if buffer.len() as u64 != expected {
                return Err(integrity(format!(
                    "metadata object {id} is oversized or truncated"
                )));
            }
            if size + buffer.len() > MAX_PAGE_BYTES {
                self.storage
                    .put_metadata_objects(self.repo_id, &downloaded)
                    .map_err(integrity)?;
                downloaded.clear();
                size = 0;
            }
            size += buffer.len();
            downloaded.push((id.clone(), buffer));
            Ok(())
        })?;
        if !downloaded.is_empty() {
            self.storage
                .put_metadata_objects(self.repo_id, &downloaded)
                .map_err(integrity)?;
        }
        Ok(!on_demand && !references.is_empty())
    }

    /// Install one staged commit. For an editable clone, the local tail can
    /// include held commits and so has its own publication sequence and time.
    async fn install(
        &self,
        remote: &impl Source,
        stage: &RemoteHistory,
        commit: &CommitRow,
        editable: bool,
        on_demand: bool,
    ) -> Result<std::result::Result<(i64, bool), ReplayConflict>> {
        if let Some(existing) = self
            .storage
            .get_commit_readonly(self.repo_id, &commit.commit_id)
            .await?
        {
            if (!editable || commit.event_count == 0)
                && (existing.repo_seq != commit.repo_seq
                    || existing.event_count != commit.event_count
                    || existing.created_at != commit.created_at)
            {
                return Err(integrity("commit has a different local publication"));
            }
            let position = existing
                .repo_seq
                .ok_or_else(|| integrity("unsequenced local commit"))?;
            return Ok(Ok((position, true)));
        }
        let mut has_content = false;
        stage.visit(|events| {
            has_content |= self.take_objects(remote, &events, on_demand)?;
            Ok(())
        })?;
        if has_content {
            self.sync_content()?;
        }

        let operation_id = editable.then(|| commit.commit_id.to_string());
        let mut after = -1;
        crate::history_install::install(&self.storage, commit, operation_id, || {
            let Some((index, page)) = stage.page_after(after)? else {
                return Ok(None);
            };
            after = index;
            Ok(Some(page.events))
        })
        .await
        .map(|result| result.map(|position| (position, false)))
    }

    // A matching older publication can close a gap in the confirmed prefix.
    fn advance_confirmed_prefix(&self, held: &mut Held) -> Result<()> {
        let connection = self.storage.open_readonly().map_err(integrity)?;
        let mut scan = connection.prepare(
            "SELECT repo_seq, commit_id, operation_id FROM vcs_commits
             WHERE repo_id = ?1 AND repo_seq > ?2 ORDER BY repo_seq",
        )?;
        let mut rows = scan.query(rusqlite::params![self.repo_id.as_str(), held.pushed_seq])?;
        while let Some(row) = rows.next()? {
            let position = row.get(0)?;
            let digest: [u8; 32] = row.get(1)?;
            let id = commit_id_from_digest_bytes(&digest).map_err(integrity)?;
            let operation_id: Option<String> = row.get(2)?;
            if !held.confirmed.remove(&id) && operation_id.as_deref() != Some(id.as_str()) {
                break;
            }
            held.pushed_seq = position;
        }
        Ok(())
    }

    /// Take in the server's commits after the installed cursor.
    async fn fetch(
        &self,
        remote: &Remote,
        held: &mut Held,
    ) -> Result<std::result::Result<(), ReplayConflict>> {
        let start = held
            .remote
            .clone()
            .ok_or_else(|| integrity("held.json has no server cursor"))?;
        // Keep the WAL indexes warm across the page reads and transactions.
        let _history = self.storage.open_readonly().map_err(integrity)?;
        let _objects = self
            .chunks
            .as_ref()
            .map(ChunkStore::open_readonly)
            .transpose()?;
        let mut history = RemoteHistory::new(self.metadata(), start)?;
        while let Some(header) = history.next(remote).await? {
            let (local_position, existing) = match self
                .install(remote, &history, &header.commit, true, held.on_demand)
                .await?
            {
                Ok(position) => position,
                Err(items) => return Ok(Err(items)),
            };
            let id = &header.commit.commit_id;
            if existing && !held.subtree_guards.is_empty() {
                let operation_id = commit_operation_id(&self.storage, self.repo_id, id)?;
                held.subtree_guards.remove(&operation_id);
            }
            if held.pushed_seq.checked_add(1) == Some(local_position) {
                held.pushed_seq = local_position;
                held.confirmed.remove(id);
                if existing {
                    self.advance_confirmed_prefix(held)?;
                }
            } else if existing && local_position > held.pushed_seq {
                held.confirmed.insert(id.clone());
            }
            let cursor = history.cursor(header);
            held.origin_seq = cursor.repo_seq as i64;
            held.remote = Some(cursor.clone());
            write_held(&self.metadata(), held)?;
            history.installed(cursor)?;
        }
        history.finish()?;
        Ok(Ok(()))
    }

    async fn copy(
        &self,
        remote: &impl Source,
        mut history: RemoteHistory,
        through: Option<&Cursor>,
        on_demand: bool,
    ) -> Result<Cursor> {
        let _history = self.storage.open_readonly().map_err(integrity)?;
        let _objects = self
            .chunks
            .as_ref()
            .map(ChunkStore::open_readonly)
            .transpose()?;
        while !through.is_some_and(|end| history.installed.repo_seq == end.repo_seq) {
            let Some(header) = history.next(remote).await? else {
                break;
            };
            self.install(remote, &history, &header.commit, false, on_demand)
                .await?
                .map_err(|_| integrity("the server's history does not replay"))?;
            let cursor = history.cursor(header);
            history.installed(cursor)?;
        }
        let cursor = history.installed.clone();
        if through.is_some_and(|end| *end != cursor) {
            return Err(integrity("published history changed during replay"));
        }
        history.finish()?;
        Ok(cursor)
    }
}

/// A bounded wire page in memory and a private, restartable spool on disk.
/// Each spool row holds a single commit fragment so the installed cursor can
/// advance even when the wire page also starts the next commit.
struct RemoteHistory {
    verifier: HistoryVerifier,
    fragments: VecDeque<HistoryFragment>,
    installed: Cursor,
    staged: Option<PublishedHeader>,
    position: usize,
    more: bool,
    db: Connection,
    path: PathBuf,
}

impl RemoteHistory {
    fn new(metadata: PathBuf, installed: Cursor) -> Result<Self> {
        let path = metadata.join("remote-history.sqlite3");
        validate_database_family(&path, true).map_err(integrity)?;
        let db = open_connection(
            &path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS fragments (start INTEGER PRIMARY KEY, page BLOB NOT NULL) STRICT",
        )?;
        let mut history = Self {
            verifier: HistoryVerifier::new(installed.clone()).map_err(integrity)?,
            fragments: VecDeque::new(),
            installed,
            staged: None,
            position: 0,
            more: true,
            db,
            path,
        };
        let mut after = -1;
        while let Some((index, mut page)) = history.read_page(after)? {
            if after == -1 && page.after.completed != history.installed {
                // The history transaction finished before the spool was cleared.
                history.db.execute("DELETE FROM fragments", [])?;
                break;
            }
            if history.staged.is_some()
                || page.fragments.len() != 1
                || index != history.position as i64
            {
                return Err(integrity("invalid staged history fragment"));
            }
            let completed = history.verifier.push(&page).map_err(integrity)?;
            let fragment = page.fragments.pop().expect("one fragment");
            history.position += fragment.events.len();
            if completed.is_some() {
                history.staged = Some(fragment.header);
            }
            after = index;
        }
        Ok(history)
    }

    fn read_page(&self, after: i64) -> Result<Option<(i64, HistoryPage)>> {
        let row = self
            .db
            .prepare_cached(
                "SELECT start, page FROM fragments WHERE start > ?1 ORDER BY start LIMIT 1",
            )?
            .query_row([after], |row| Ok((row.get(0)?, row.get::<_, Vec<u8>>(1)?)))
            .optional()?;
        row.map(|(idx, bytes)| Ok((idx, synck_sync::decode(&bytes).map_err(integrity)?)))
            .transpose()
    }

    fn page_after(&self, after: i64) -> Result<Option<(i64, HistoryFragment)>> {
        self.read_page(after)?
            .map(|(idx, mut page)| {
                let fragment = page
                    .fragments
                    .pop()
                    .ok_or_else(|| integrity("empty staged page"))?;
                Ok((idx, fragment))
            })
            .transpose()
    }

    fn visit(&self, mut visit: impl FnMut(Vec<CommitEventRow>) -> Result<()>) -> Result<()> {
        let mut after = -1;
        while let Some((index, fragment)) = self.page_after(after)? {
            visit(fragment.events)?;
            after = index;
        }
        Ok(())
    }

    async fn next(&mut self, remote: &impl Source) -> Result<Option<PublishedHeader>> {
        if self.staged.is_some() {
            return Ok(self.staged.clone());
        }
        loop {
            if let Some(fragment) = self.fragments.pop_front() {
                let header = fragment.header.clone();
                let end = self.position + fragment.events.len();
                let complete = end == header.commit.event_count as usize;
                let page = HistoryPage {
                    after: HistoryPosition {
                        completed: self.installed.clone(),
                        pending: (self.position != 0).then(|| PendingCommit {
                            commit_id: header.commit.commit_id.clone(),
                            next_event_index: self.position as u64,
                        }),
                    },
                    fragments: vec![fragment],
                    has_more: !complete,
                };
                let bytes = synck_sync::encode(&page).map_err(integrity)?;
                self.db.execute(
                    "INSERT INTO fragments(start, page) VALUES (?1, ?2)",
                    rusqlite::params![self.position as i64, bytes],
                )?;
                self.position = end;
                if complete {
                    self.staged = Some(header.clone());
                    return Ok(Some(header));
                }
            } else if self.more {
                let page = remote
                    .history(&HistoryRequest {
                        after: self.verifier.position().clone(),
                        limit: MAX_PAGE_RECORDS,
                    })
                    .await?;
                self.verifier.push(&page).map_err(integrity)?;
                self.more = page.has_more;
                self.fragments = page.fragments.into();
            } else {
                return Ok(None);
            }
        }
    }

    fn cursor(&self, header: PublishedHeader) -> Cursor {
        Cursor {
            repository: self.installed.repository.clone(),
            repo_seq: header.commit.repo_seq.expect("verified publication") as u64,
            checkpoint: header.checkpoint,
        }
    }

    fn installed(&mut self, cursor: Cursor) -> Result<()> {
        self.db.execute("DELETE FROM fragments", [])?;
        self.installed = cursor;
        self.staged = None;
        self.position = 0;
        Ok(())
    }

    fn finish(self) -> Result<()> {
        drop(self.db);
        std::fs::remove_file(&self.path).at("remove history staging", &self.path)
    }
}

pub(crate) fn write_token(metadata: &Path, token: &str) -> Result<()> {
    let path = metadata.join("tmp").join(TOKEN_FILE);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&path).at("create", &path)?;
    file.write_all(token.trim().as_bytes()).at("write", &path)?;
    file.sync_all().at("sync", &path)?;
    drop(file);
    crate::repository::replace_file(&path, &metadata.join(TOKEN_FILE))
        .at("publish server token", &path)?;
    crate::repository::sync_directory(metadata)
}

/// The repository at `url` on its sync server, and what the server says of it.
pub(crate) fn connect(url: &str, token: &str) -> Result<(String, Remote, Capabilities)> {
    let (url, repo_id) = parse_url(url)?;
    let remote = Remote::new(&url, token)?;
    let capabilities = remote.capabilities()?;
    if capabilities.latest.repository.repo_id != repo_id {
        return Err(integrity("the server answered for another repository"));
    }
    Ok((url, remote, capabilities))
}

/// Copy the source's whole published history into the staged repository at
/// `root`, whose history already has the source's generation: every commit
/// at its position with its acceptance time, the metadata objects it names,
/// its content unless `content` is false, and the item heads its replay
/// gives. Nothing here needs a key.
pub(crate) async fn copy_history(
    source: &impl Source,
    identity: &RepositoryIdentity,
    root: &Path,
    storage: SqliteStorage,
    chunks: Option<ChunkStore>,
    content: bool,
) -> Result<()> {
    let store = Store {
        root,
        storage: storage.clone(),
        repo_id: &identity.repo_id,
        chunks,
        previous: Default::default(),
    };
    let start = storage.history_head(identity).map_err(integrity)?;
    let history = RemoteHistory::new(store.metadata(), start)?;
    let head = store.copy(source, history, None, !content).await?;
    // The same generation, positions, acceptance times and commits give the
    // same chain, so the copy ends at the source's own checkpoint.
    if storage.history_head(identity).map_err(integrity)? != head {
        return Err(integrity("the copy's checkpoints are not the source's"));
    }
    Ok(())
}

/// Make `destination` an HTTPS clone of the repository at `url`: its whole
/// history and content, verified. `token` is a read
/// or write token for that repository.
pub async fn clone_remote(
    url: &str,
    token: &str,
    destination: &Path,
    author: &str,
    include: &[String],
    hold: bool,
) -> Result<Repository> {
    clone_from_remote(url, token, destination, author, include, hold, false).await
}

/// Make an HTTPS clone with verified history that downloads content as needed.
pub async fn clone_remote_on_demand(
    url: &str,
    token: &str,
    destination: &Path,
    author: &str,
    include: &[String],
    hold: bool,
) -> Result<Repository> {
    clone_from_remote(url, token, destination, author, include, hold, true).await
}

#[derive(Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct CloneOptions {
    url: String,
    author: String,
    include: Vec<String>,
    hold: bool,
    on_demand: bool,
}

async fn clone_from_remote(
    url: &str,
    token: &str,
    destination: &Path,
    author: &str,
    include: &[String],
    hold: bool,
    on_demand: bool,
) -> Result<Repository> {
    let (url, _) = parse_url(url)?;
    if author.trim().is_empty() {
        return Err(LocalError::Invalid("an HTTPS clone needs --author".into()));
    }
    let options = CloneOptions {
        url,
        author: author.into(),
        include: crate::checkout::normalize_paths(include)?,
        hold,
        on_demand,
    };
    let nonempty = || {
        LocalError::Invalid(format!(
            "clone destination is not empty: {}",
            destination.display()
        ))
    };
    let metadata = destination.join(".synck");
    let intent = metadata.join(CLONE_INTENT_FILE);
    let resume = match std::fs::symlink_metadata(&metadata) {
        Ok(entry) => {
            if !entry.is_dir()
                || crate::repository::is_link_or_reparse(&entry)
                || !intent.try_exists().at("inspect clone intent", &intent)?
            {
                return Err(nonempty());
            }
            let lock = crate::repository::acquire_lock(&metadata, false)?;
            let file = crate::repository::open_regular_file_nofollow(&intent)?;
            let existing: CloneOptions = serde_json::from_reader(file)?;
            if existing != options {
                return Err(LocalError::Invalid(format!(
                    "{} holds an unfinished clone with a different server URL or clone options",
                    destination.display()
                )));
            }
            let path = metadata.join("config.json");
            let published = path.try_exists().at("inspect clone config", &path)?;
            if !published {
                for entry in std::fs::read_dir(destination).at("read", destination)? {
                    if entry.at("read", destination)?.file_name() != ".synck" {
                        return Err(nonempty());
                    }
                }
            }
            Some((lock, read_held(&metadata)?, published))
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            remove_clone_staging(destination, nonempty)?;
            None
        }
        Err(error) => return Err(error).at("inspect clone metadata", &metadata),
    };

    let (_, remote, capabilities) = connect(&options.url, token)?;
    if capabilities.encrypted {
        return Err(LocalError::Invalid(
            "an encrypted repository has no working tree here, since this client holds no key; copy it with synck repository import".into(),
        ));
    }
    if resume.is_none() {
        crate::clone::create_empty_directory(destination)?;
    }
    let destination = destination
        .canonicalize()
        .at("resolve clone destination", destination)?;
    let metadata = destination.join(".synck");
    let identity = capabilities.latest.repository;
    let storage_mode = StorageMode::default();
    let (lock, mut held, published) = if let Some(resume) = resume {
        resume
    } else {
        let lock = bootstrap_clone(&destination, &options, &identity, storage_mode).await?;
        let held = read_held(&metadata)?;
        let path = metadata.join("config.json");
        let published = path.try_exists().at("inspect clone config", &path)?;
        (lock, held, published)
    };
    if held.remote.as_ref().map(|cursor| &cursor.repository) != Some(&identity) {
        return Err(LocalError::Invalid(format!(
            "{} holds an unfinished clone of a different server repository generation",
            destination.display()
        )));
    }
    crate::repository::validate_store_layout(&metadata)?;
    crate::repository::cleanup_tmp(&metadata.join("tmp"))?;
    write_token(&metadata, token)?;
    if published {
        return Repository::open_clone_checkout(destination, lock).await;
    }
    let storage = SqliteStorage::new(metadata.join("repository.sqlite3"));
    let store = Store::new(
        &destination,
        storage.clone(),
        &identity.repo_id,
        storage_mode,
    );
    if store.fetch(&remote, &mut held).await?.is_err() {
        return Err(integrity("the server's history does not replay"));
    }
    let head = crate::repository::head_repo_seq(&storage, &identity.repo_id)?;
    held.pushed_seq = head;
    write_held(&metadata, &held)?;
    let checkout = crate::checkout::Checkout {
        paths: options.include,
        hidden_files: Default::default(),
        pending: Some(crate::checkout::Transition {
            previous_paths: None,
        }),
        baseline: Some(head),
        committing: None,
    };
    let source = metadata.join(crate::checkout::CHECKOUT_SOURCE_FILE);
    std::fs::write(&source, b"[]").at("write", &source)?;
    crate::checkout::write_checkout(&metadata, &checkout)?;
    // The config goes last: before it, the directory opens as nothing.
    let config = Config::remote_clone(
        options.url,
        identity.repo_id,
        options.author,
        checkout,
        storage_mode,
        hold,
    );
    let path = metadata.join("tmp").join("config.json");
    std::fs::write(&path, serde_json::to_vec_pretty(&config)?).at("write", &path)?;
    crate::repository::sync_file(&path)?;
    crate::repository::replace_file(&path, &metadata.join("config.json"))
        .at("publish clone config", &metadata)?;
    crate::repository::sync_directory(&metadata)?;
    Repository::open_clone_checkout(destination, lock).await
}

/// Where a clone builds its metadata before publishing it as `.synck`.
const CLONE_STAGING: &str = ".synck-clone";

/// A destination holding only the staging directory of a clone killed before
/// publication is empty: drop the staging so the clone starts again. A
/// directory that is not such a staging, or whose clone still runs, refuses.
fn remove_clone_staging(destination: &Path, nonempty: impl Fn() -> LocalError) -> Result<()> {
    let mut entries = match std::fs::read_dir(destination) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).at("read clone destination", destination),
    };
    let Some(first) = entries.next() else {
        return Ok(());
    };
    let first = first.at("read clone destination", destination)?;
    if first.file_name() != CLONE_STAGING || entries.next().is_some() {
        return Ok(());
    }
    let staging = first.path();
    let entry = std::fs::symlink_metadata(&staging).at("inspect clone staging", &staging)?;
    if !entry.is_dir() || crate::repository::is_link_or_reparse(&entry) {
        return Ok(());
    }
    // The building clone holds the staging lock until it publishes.
    let _lock = match crate::repository::acquire_lock(&staging, false) {
        Ok(lock) => lock,
        Err(LocalError::Busy) => return Err(nonempty()),
        // Killed before it created the lock: the staging is empty.
        Err(LocalError::Io { source, .. }) if source.kind() == ErrorKind::NotFound => {
            if std::fs::read_dir(&staging)
                .at("read clone staging", &staging)?
                .next()
                .is_some()
            {
                return Err(nonempty());
            }
            return std::fs::remove_dir(&staging).at("remove clone staging", &staging);
        }
        Err(error) => return Err(error),
    };
    for entry in std::fs::read_dir(&staging).at("read clone staging", &staging)? {
        let name = entry.at("read clone staging", &staging)?.file_name();
        if !is_clone_staging_entry(&name) {
            return Err(nonempty());
        }
    }
    std::fs::remove_dir_all(&staging).at("remove clone staging", &staging)
}

/// The names `bootstrap_clone` creates, SQLite's side files included.
fn is_clone_staging_entry(name: &std::ffi::OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    let database = |base: &str| {
        name.strip_prefix(base)
            .is_some_and(|rest| ["", "-journal", "-wal", "-shm"].contains(&rest))
    };
    [
        "lock",
        crate::repository::MONITOR_LOCK_FILE,
        "objects",
        "tmp",
        crate::commands::HELD_FILE,
        CLONE_INTENT_FILE,
    ]
    .contains(&name)
        || database("repository.sqlite3")
        || database(OBJECT_STORE_FILE)
}

// Build inside the destination under another name so that a kill before
// publication leaves nothing a retry cannot remove. The staging lock, taken
// first, tells a concurrent clone that this staging is not abandoned.
// Credentials are installed only after publication.
async fn bootstrap_clone(
    destination: &Path,
    options: &CloneOptions,
    identity: &RepositoryIdentity,
    storage_mode: StorageMode,
) -> Result<std::sync::Arc<crate::repository::RepositoryLock>> {
    let staging = destination.join(CLONE_STAGING);
    crate::portable::private_directory(&staging)?;
    let path = staging.join("lock");
    std::fs::write(&path, b"").at("create", &path)?;
    let lock = crate::repository::acquire_lock(&staging, false)?;
    let result = async {
        let path = staging.join(crate::repository::MONITOR_LOCK_FILE);
        std::fs::write(&path, b"").at("create", &path)?;
        for name in ["objects", "tmp"] {
            let path = staging.join(name);
            std::fs::create_dir(&path).at("create", &path)?;
        }
        empty_history(staging.join("repository.sqlite3"), &identity.repo_id).await?;
        if storage_mode == StorageMode::Chunked {
            ChunkStore::create(&staging.join(OBJECT_STORE_FILE), &identity.repo_id)?;
        }
        let held = Held {
            origin_seq: 0,
            pushed_seq: 0,
            confirmed: Default::default(),
            subtree_guards: Default::default(),
            on_demand: options.on_demand,
            remote: Some(Cursor::genesis(identity.clone(), false).map_err(integrity)?),
        };
        write_held(&staging, &held)?;
        let intent = staging.join(CLONE_INTENT_FILE);
        std::fs::write(&intent, serde_json::to_vec(options)?).at("write clone intent", &intent)?;
        crate::repository::sync_file(&intent)?;
        crate::repository::sync_directory(&staging)
    }
    .await;
    if result.is_err() {
        let _ = std::fs::remove_dir_all(&staging);
    }
    result?;
    // Windows cannot rename a directory with an open file inside, so it
    // publishes unlocked; a clone that takes the staging lock meanwhile makes
    // the rename fail.
    #[cfg(windows)]
    drop(lock);
    let metadata = destination.join(".synck");
    crate::repository::rename_noreplace(&staging, &metadata)
        .at("publish clone metadata", &metadata)?;
    crate::repository::sync_directory(destination)?;
    #[cfg(windows)]
    let lock = crate::repository::acquire_lock(&metadata, false)?;
    Ok(lock)
}

/// A retry after publication can find files from the initial checkout.
pub(crate) async fn validate_clone_worktree(repository: &Repository) -> Result<()> {
    use crate::worktree::NodeKind;

    let root = repository.root();
    let mut pending = Vec::new();
    for entry in root
        .entries()
        .at("read clone destination", repository.root_path())?
    {
        let name = entry
            .at("read clone destination", repository.root_path())?
            .file_name();
        if name != ".synck" {
            pending.push(PathBuf::from(name));
        }
    }
    if pending.is_empty() {
        return Ok(());
    }
    let expected: BTreeMap<_, _> = repository
        .build_committed_tree(true)
        .await?
        .into_iter()
        .map(|(path, node)| (crate::commands::display_to_path(&path), node.kind))
        .collect();
    while let Some(path) = pending.pop() {
        let metadata = root
            .symlink_metadata(&path)
            .at("inspect clone checkout", &path)?;
        let temporary = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix(".synck-tmp-"))
            .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok());
        if !crate::repository::is_cap_link_or_reparse(&metadata) {
            if metadata.is_dir() && expected.get(&path) == Some(&NodeKind::Folder) {
                let directory = root
                    .open_dir_nofollow(&path)
                    .at("open clone checkout", &path)?;
                for entry in directory.entries().at("read clone checkout", &path)? {
                    pending.push(path.join(entry.at("read clone checkout", &path)?.file_name()));
                }
                continue;
            }
            if metadata.is_file() && (temporary || expected.get(&path) == Some(&NodeKind::File)) {
                continue;
            }
        }
        return Err(LocalError::Invalid(format!(
            "clone destination contains an unrelated entry: {}",
            path.display()
        )));
    }
    Ok(())
}

/// A held commit as one proposal: pages of at most `MAX_PAGE_RECORDS`
/// records and `MAX_PAGE_BYTES`, and the request that names them.
pub(crate) fn proposal_pages(
    repository: &RepositoryIdentity,
    operation_id: &str,
    records: &[ProposalRecord],
    metadata: CommitMetadata,
) -> Result<(Vec<ProposalPage>, SubmitRequest)> {
    // The server sets the real expiry; this one only satisfies the verifier.
    let expires_at = chrono::Utc::now() + chrono::TimeDelta::days(1);
    let mut verifier =
        ProposalVerifier::new(repository.clone(), operation_id.to_string(), expires_at)
            .map_err(integrity)?;
    let mut pages = Vec::new();
    let mut page: Vec<ProposalRecord> = Vec::new();
    let mut bytes = 0;
    let mut finish = |page: Vec<ProposalRecord>, verifier: &mut ProposalVerifier| -> Result<()> {
        let page = ProposalPage {
            repository: repository.clone(),
            operation_id: operation_id.to_string(),
            offset: verifier.next_offset(),
            records: page,
        };
        verifier
            .push(&page, chrono::Utc::now())
            .map_err(integrity)?;
        pages.push(page);
        Ok(())
    };
    for record in records {
        let size = synck_sync::encode(record).map_err(integrity)?.len();
        if !page.is_empty() && (page.len() == MAX_PAGE_RECORDS || bytes + size > PAGE_RECORD_BYTES)
        {
            finish(std::mem::take(&mut page), &mut verifier)?;
            bytes = 0;
        }
        page.push(record.clone());
        bytes += size;
    }
    if !page.is_empty() {
        finish(page, &mut verifier)?;
    }
    let request = verifier.request(metadata).map_err(integrity)?;
    Ok((pages, request))
}

pub(crate) fn remote_client(metadata: &Path, url: &str) -> Result<Remote> {
    let path = metadata.join(TOKEN_FILE);
    let mut token = String::new();
    crate::repository::open_regular_file_nofollow(&path)?
        .read_to_string(&mut token)
        .at("read", &path)?;
    Remote::new(url, &token)
}

impl Repository {
    fn remote_client(&self) -> Result<Remote> {
        let url = self
            .remote()
            .ok_or_else(|| LocalError::Invalid("this working tree is not an HTTPS clone".into()))?;
        remote_client(self.metadata_path(), url)
    }

    fn store(&self) -> Store<'_> {
        Store::new(
            self.root_path(),
            self.origin_storage(),
            self.repository_id(),
            self.storage_mode(),
        )
    }

    pub(crate) fn ensure_content<'a>(
        &self,
        objects: impl IntoIterator<Item = (&'a ObjectId, &'a str, u64)>,
    ) -> Result<()> {
        if self.on_demand {
            let url = self.remote().expect("on-demand clones have a server URL");
            self.store().ensure_content(
                url,
                objects
                    .into_iter()
                    .map(|(id, path, size)| (id, path, Some(size))),
                Form::Plain,
            )?;
        }
        Ok(())
    }

    /// Take in the server's newer commits. The working files take them in
    /// afterwards, as in any pull.
    pub(crate) async fn take_in_remote(&self) -> Result<()> {
        match self.take_in_remote_items().await? {
            Ok(()) => Ok(()),
            Err(conflict) => Err(LocalError::HeldConflict {
                paths: self.item_paths(conflict.items()).await?,
            }),
        }
    }

    /// Take in the server's newer commits, or report the first replay conflict.
    pub(crate) async fn take_in_remote_items(
        &self,
    ) -> Result<std::result::Result<(), ReplayConflict>> {
        let remote = self.remote_client()?;
        let mut held = read_held(self.metadata_path())?;
        let head = self.head_repo_seq()?;
        let fetched = self.store().fetch(&remote, &mut held).await;
        if self.head_repo_seq()? != head {
            self.leave_head();
            self.recover_current().await?;
        }
        fetched
    }

    /// A publication can conflict with a local copy of a commit the server
    /// accepted later. Look through verified history before withdrawing work.
    pub(crate) async fn repair_remote_order(&self) -> Result<Option<(Vec<String>, Vec<String>)>> {
        let remote = self.remote_client()?;
        let mut held = read_held(self.metadata_path())?;
        let start = held
            .remote
            .clone()
            .ok_or_else(|| integrity("held.json has no server cursor"))?;
        let mut verifier = HistoryVerifier::new(start.clone()).map_err(integrity)?;
        let mut publication = None;
        let mut matched = false;
        loop {
            let page = remote.history(&HistoryRequest {
                after: verifier.position().clone(),
                limit: MAX_PAGE_RECORDS,
            })?;
            if let Some(cursor) = verifier.push(&page).map_err(integrity)? {
                for fragment in &page.fragments {
                    let commit = &fragment.header.commit;
                    if commit.repo_seq.expect("verified publication") as u64 > cursor.repo_seq {
                        break;
                    }
                    publication.get_or_insert_with(|| commit.commit_id.clone());
                    if !matched {
                        matched = self
                            .storage()
                            .get_commit_readonly(self.repository_id(), &commit.commit_id)
                            .await?
                            .is_some();
                    }
                }
            }
            if !page.has_more {
                break;
            }
        }
        let Some(publication) = publication.filter(|_| matched) else {
            return Ok(None);
        };
        let end = verifier.position().completed.clone();

        let directory = self
            .metadata_path()
            .join("tmp")
            .join(format!("reorder-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).at("create", &directory)?;
        let result = async {
            let storage =
                empty_history(directory.join("repository.sqlite3"), self.repository_id()).await?;
            let store = Store::new(
                self.root_path(),
                storage.clone(),
                self.repository_id(),
                self.storage_mode(),
            );
            let genesis = Cursor::genesis(start.repository.clone(), false).map_err(integrity)?;
            let history = RemoteHistory::new(directory.clone(), genesis)?;
            // An older installed prefix can itself be interleaved. The end
            // checkpoint also verifies that prefix against the installed cursor.
            store
                .copy(&remote, history, Some(&end), held.on_demand)
                .await?;

            let pending: BTreeSet<_> = self
                .held_commits()
                .await?
                .unwrap_or_default()
                .into_iter()
                .collect();
            let mut guards = BTreeMap::new();
            let mut withdrawn = Vec::new();
            let mut conflict = None;
            let mut from = 1;
            loop {
                let commits = self
                    .storage()
                    .list_commits_by_repo_seq_readonly(self.repository_id(), from, None, 256)
                    .await?;
                if commits.is_empty() {
                    break;
                }
                for commit in commits {
                    from = commit
                        .repo_seq
                        .ok_or_else(|| integrity("unsequenced local commit"))?
                        + 1;
                    if storage
                        .get_commit_readonly(self.repository_id(), &commit.commit_id)
                        .await?
                        .is_some()
                    {
                        continue;
                    }
                    if !pending.contains(commit.commit_id.as_str()) {
                        // A receipt can confirm an acceptance before it is published.
                        return Err(integrity(
                            "an accepted local commit is missing from published history",
                        ));
                    }
                    let operation_id = self.commit_operation_id(&commit.commit_id)?;
                    if conflict.is_none() {
                        match crate::history_install::install(
                            &storage,
                            &commit,
                            Some(operation_id.clone()),
                            crate::history_install::stored_pages(self.storage(), &commit),
                        )
                        .await?
                        {
                            Ok(_) => {
                                if let Some(guard) = held.subtree_guards.remove(&operation_id) {
                                    guards.insert(operation_id, guard);
                                }
                                continue;
                            }
                            Err(items) => conflict = Some(items),
                        }
                    }
                    withdrawn.push(commit.commit_id.to_string());
                }
            }
            let (paths, labels) = if let Some(conflict) = conflict {
                let paths = self.item_paths(conflict.items()).await?;
                let labels = self
                    .unwind_held(&withdrawn, pending.len() > withdrawn.len())
                    .await?;
                (paths, labels)
            } else {
                (Vec::new(), Vec::new())
            };
            held.origin_seq = end.repo_seq as i64;
            held.pushed_seq = held.origin_seq;
            held.confirmed.clear();
            held.subtree_guards = guards;
            held.remote = Some(end);
            self.install_reordered_history(&storage, held, publication, start.repo_seq as i64)
                .await?;
            Ok(Some((paths, labels)))
        }
        .await;
        let _ = std::fs::remove_dir_all(&directory);
        result
    }

    /// Send the held commits to the server, oldest first, after taking in
    /// its newer ones. Each keeps its commit ID.
    pub(crate) async fn push_remote(&self) -> Result<PushOutcome> {
        let pulled = self.pull().await?;
        if !pulled.withdrawn.is_empty() {
            return Err(LocalError::HeldMerged {
                paths: pulled.unwound,
                withdrawn: pulled.withdrawn,
            });
        }
        let pushed = self.held_commits().await?.unwrap_or_default();
        if pushed.is_empty() {
            return Ok(PushOutcome::default());
        }
        let remote = self.remote_client()?;
        let mut held = read_held(self.metadata_path())?;
        let repository = held
            .remote
            .as_ref()
            .ok_or_else(|| integrity("held.json has no server cursor"))?
            .repository
            .clone();
        for (index, commit_id) in pushed.iter().enumerate() {
            let commit_id = CommitId::parse(commit_id)
                .map_err(|error| LocalError::Integrity(error.to_string()))?;
            let guards = if held.subtree_guards.is_empty() {
                Vec::new()
            } else {
                let operation_id = self.commit_operation_id(&commit_id)?;
                held.subtree_guards
                    .remove(&operation_id)
                    .unwrap_or_default()
            };
            let guarded = !guards.is_empty();
            match self
                .send_commit(&remote, &repository, commit_id.clone(), guards)
                .await
            {
                Err(LocalError::HeldConflict { paths }) if guarded => {
                    // A stale guard can reject a commit that pulled history
                    // can replay. The server rejected this exact proposal.
                    let withdrawn = self.unwind_held(&pushed[index..], false).await?;
                    self.pull().await?;
                    return Err(LocalError::HeldMerged { paths, withdrawn });
                }
                result => result?,
            }
            if index + 1 == pushed.len() {
                held.pushed_seq = self.head_repo_seq()?;
                held.confirmed.clear();
                held.subtree_guards.clear();
            } else {
                held.confirmed.insert(commit_id);
            }
            write_held(self.metadata_path(), &held)?;
        }
        Ok(PushOutcome { pushed })
    }

    async fn send_commit(
        &self,
        remote: &Remote,
        repository: &RepositoryIdentity,
        commit_id: CommitId,
        mut guards: Vec<SubtreeClosureGuard>,
    ) -> Result<()> {
        let commit = self
            .core()
            .get_commit(self.repository_id().clone(), commit_id.clone())
            .await?
            .ok_or_else(|| LocalError::Integrity(format!("held commit {commit_id} is missing")))?;
        let operation_id = commit_id.to_string();
        let (proposal, ref_events) =
            stored_proposal(self.core(), self.repository_id(), &commit).await?;
        let mut records: Vec<ProposalRecord> = proposal
            .events
            .into_iter()
            .map(ProposalRecord::Item)
            .chain(ref_events.into_iter().map(ProposalRecord::Ref))
            .collect();
        guards.sort_unstable_by(|left, right| left.root_item_id.cmp(&right.root_item_id));
        for guard in guards {
            records.extend(ProposalRecord::subtree_guard(guard).map_err(integrity)?);
        }
        let metadata = CommitMetadata {
            author_id: commit.author_id.clone(),
            committer_id: commit.committer_id.clone(),
            message: commit.message.clone(),
            occurred_at: commit.occurred_at,
        };
        let (pages, request) = proposal_pages(repository, &operation_id, &records, metadata)?;
        if synck_sync::validate_submit(&request)
            .map_err(integrity)?
            .commit_id
            != commit_id
        {
            return Err(LocalError::Integrity(format!(
                "held commit {commit_id} does not rebuild its ID"
            )));
        }
        if let Some(receipt) = remote.receipt(&operation_id)? {
            receipt.validate_for(&request).map_err(integrity)?;
            return Ok(());
        }
        let store = self.store();
        // Pages expire a day after the first; one expiry starts them over.
        'upload: for _ in 0..2 {
            for page in &pages {
                if remote.put_page(page)?.is_none() {
                    continue 'upload;
                }
            }
            let mut uploaded = false;
            loop {
                match remote.submit(&request, &self.agent_lock_tokens)? {
                    Submitted::Result(SubmitResult::Accepted { receipt }) => {
                        receipt.validate_for(&request).map_err(integrity)?;
                        return Ok(());
                    }
                    Submitted::Result(SubmitResult::Conflict { items }) => {
                        let items: Vec<ItemId> =
                            items.into_iter().map(|head| head.item_id).collect();
                        return Err(LocalError::HeldConflict {
                            paths: self.item_paths(&items).await?,
                        });
                    }
                    Submitted::Result(SubmitResult::PolicyLimit { .. }) => {
                        return Err(refused("POLICY_LIMIT"));
                    }
                    Submitted::Missing(objects) if !uploaded => {
                        store.upload(remote, &objects)?;
                        uploaded = true;
                    }
                    Submitted::Missing(_) => {
                        return Err(integrity("objects stay missing after upload"));
                    }
                    Submitted::Expired => continue 'upload,
                }
            }
        }
        Err(refused("UPLOAD_EXPIRED"))
    }

    pub(crate) fn remote_locks(&self) -> Result<Vec<AgentLock>> {
        Ok(self
            .remote_client()?
            .leases()?
            .locks
            .into_iter()
            .map(agent_lock)
            .collect())
    }

    pub(crate) fn remote_reserve(
        &self,
        paths: Vec<String>,
        owner: &str,
        ttl: u64,
    ) -> Result<AgentLease> {
        let lease = self.remote_client()?.reserve(&LeaseRequest {
            paths,
            owner: owner.to_string(),
            ttl: lease_ttl(ttl)?,
        })?;
        Ok(AgentLease {
            token: lease.token,
            locks: lease.locks.into_iter().map(agent_lock).collect(),
        })
    }

    pub(crate) fn remote_renew(&self, token: &str, ttl: u64) -> Result<()> {
        self.remote_client()?.renew(&LeaseRenewal {
            token: token.to_string(),
            ttl: lease_ttl(ttl)?,
        })
    }

    pub(crate) fn remote_release(&self, token: &str) -> Result<usize> {
        Ok(self
            .remote_client()?
            .release(&LeaseToken {
                token: token.to_string(),
            })?
            .released as usize)
    }

    pub(crate) fn remote_break(&self, paths: Vec<String>) -> Result<usize> {
        Ok(self
            .remote_client()?
            .break_paths(&LeasePaths { paths })?
            .released as usize)
    }
}

fn agent_lock(leased: synck_sync::LeasedPath) -> AgentLock {
    AgentLock {
        path: leased.path,
        owner: leased.owner,
        expires_at: leased.expires_at,
    }
}

fn lease_ttl(ttl: u64) -> Result<u32> {
    u32::try_from(ttl).map_err(|_| LocalError::Invalid(format!("lease ttl {ttl} is too long")))
}
