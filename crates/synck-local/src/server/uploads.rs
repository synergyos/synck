//! Proposal staging (`synck/docs/spec/protocol.md`, "Paged proposal upload"
//! and "Expiry, receipts and restart"). Pages stay in `state.sqlite3` until
//! their commit is accepted or the upload expires. Each upload's streaming
//! summary is kept in memory and rebuilt from its pages after a restart; the
//! submission is verified again from the pages themselves. Expiry is set when
//! an upload starts and never extended. Uploads and submissions are keyed by
//! `portable::operation_key`, which scopes an operation ID to its writer and
//! history generation; the `operation_id` columns hold that key.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex;

use chrono::{TimeDelta, Utc};
use rusqlite::{Connection, OptionalExtension as _, params};
use synck_sync::{
    PageAck, ProposalPage, ProposalRecord, ProposalVerifier, ProtocolError, RepositoryIdentity,
    SubmitRequest, Wire as _,
};
use synck_vcs::codec::Decoder;
use synck_vcs::types::{RepoId, Sha256Digest, Timestamp};

use crate::portable::operation_key;

use super::state::open_existing;
use super::{Error, Result};

const LIFETIME: TimeDelta = TimeDelta::hours(24);

/// A repository and an operation key.
type Key = (RepoId, String);

pub(crate) struct Uploads {
    state_root: PathBuf,
    /// Held while a page is checked and installed, so pages of one upload
    /// arrive in order.
    verifiers: Mutex<HashMap<Key, (ProposalVerifier, Timestamp)>>,
}

/// A page's records as stored: each record's encoding, one after another.
fn encoded(records: &[ProposalRecord]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for record in records {
        record.put(&mut out)?;
    }
    Ok(out)
}

fn decoded(bytes: &[u8]) -> Result<Vec<ProposalRecord>> {
    let mut decoder = Decoder::new(bytes);
    let mut records = Vec::new();
    while !decoder.is_empty() {
        records.push(
            ProposalRecord::get(&mut decoder)
                .map_err(|error| Error::State(format!("staged page: {error}")))?,
        );
    }
    Ok(records)
}

fn timestamp(seconds: i64) -> Result<Timestamp> {
    Timestamp::from_timestamp(seconds, 0)
        .ok_or_else(|| Error::State("upload expiry out of range".into()))
}

/// Every page of the upload under `key` in order, checked by a fresh
/// verifier.
fn replay(
    conn: &Connection,
    repository: &RepositoryIdentity,
    key: &str,
    operation_id: &str,
    expires_at: Timestamp,
    now: Timestamp,
    mut each: impl FnMut(Vec<ProposalRecord>),
) -> Result<ProposalVerifier> {
    let mut verifier =
        ProposalVerifier::new(repository.clone(), operation_id.to_string(), expires_at)?;
    let mut pages = conn.prepare(
        "SELECT first, records FROM upload_pages WHERE repo_id = ?1 AND operation_id = ?2 ORDER BY first",
    )?;
    let rows = pages.query_map(params![repository.repo_id.as_str(), key], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
    })?;
    for row in rows {
        let (first, records) = row?;
        let page = ProposalPage {
            repository: repository.clone(),
            operation_id: operation_id.to_string(),
            offset: first as u64,
            records: decoded(&records)?,
        };
        verifier.push(&page, now)?;
        each(page.records);
    }
    Ok(verifier)
}

impl Uploads {
    pub(crate) fn new(state_root: PathBuf) -> Self {
        Self {
            state_root,
            verifiers: Mutex::new(HashMap::new()),
        }
    }

    /// Install one of `writer`'s pages durably before acknowledging it. A
    /// retry of an installed page gets its original acknowledgement only if
    /// identical.
    pub(crate) fn put_page(
        &self,
        repository: &RepositoryIdentity,
        writer: &str,
        page: &ProposalPage,
    ) -> Result<PageAck> {
        if page.repository != *repository {
            return Err(ProtocolError::Generation.into());
        }
        let records = encoded(&page.records)?;
        let now = Utc::now();
        let mut verifiers = self.verifiers.lock().expect("upload verifiers");
        let mut conn = open_existing(&self.state_root)?;
        conn.execute(
            "DELETE FROM uploads WHERE expires_at <= ?1",
            [now.timestamp()],
        )?;
        verifiers.retain(|_, (_, expires_at)| *expires_at > now);
        let key = (
            repository.repo_id.clone(),
            operation_key(&repository.generation, writer, &page.operation_id),
        );
        let upload: Option<i64> = conn
            .query_row(
                "SELECT expires_at FROM uploads WHERE repo_id = ?1 AND operation_id = ?2",
                params![key.0.as_str(), key.1],
                |row| row.get(0),
            )
            .optional()?;
        let (verifier, expires_at, started) = match upload {
            None if page.offset != 0 => return Err(ProtocolError::UploadExpired.into()),
            None => {
                let expires_at = timestamp((now + LIFETIME).timestamp())?;
                let verifier = ProposalVerifier::new(
                    repository.clone(),
                    page.operation_id.clone(),
                    expires_at,
                )?;
                (verifier, expires_at, false)
            }
            Some(expires_at) => {
                let expires_at = timestamp(expires_at)?;
                let verifier = match verifiers.get(&key) {
                    Some((verifier, _)) => verifier.clone(),
                    None => replay(
                        &conn,
                        repository,
                        &key.1,
                        &page.operation_id,
                        expires_at,
                        now,
                        |_| {},
                    )?,
                };
                (verifier, expires_at, true)
            }
        };
        if page.offset < verifier.next_offset() {
            let installed: Option<(i64, Vec<u8>)> = conn
                .query_row(
                    "SELECT next, records FROM upload_pages \
                     WHERE repo_id = ?1 AND operation_id = ?2 AND first = ?3",
                    params![key.0.as_str(), key.1, page.offset as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            return match installed {
                Some((next, installed)) if installed == records => Ok(PageAck {
                    next_offset: next as u64,
                    expires_at,
                }),
                _ => Err(Error::Invalid(
                    "a different page is installed at this offset".into(),
                )),
            };
        }
        let mut next = verifier;
        next.push(page, now)?;
        let txn = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if !started {
            txn.execute(
                "INSERT INTO uploads (repo_id, operation_id, generation, expires_at) VALUES (?1, ?2, ?3, ?4)",
                params![key.0.as_str(), key.1, repository.generation.to_string(), expires_at.timestamp()],
            )?;
        }
        txn.execute(
            "INSERT INTO upload_pages (repo_id, operation_id, first, next, records) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![key.0.as_str(), key.1, page.offset as i64, next.next_offset() as i64, records],
        )?;
        txn.commit()?;
        let ack = PageAck {
            next_offset: next.next_offset(),
            expires_at,
        };
        verifiers.insert(key, (next, expires_at));
        Ok(ack)
    }

    /// Replay the records staged under `key` for `request`, then verify the
    /// request.
    pub(crate) fn staged(
        &self,
        request: &SubmitRequest,
        key: &str,
        each: impl FnMut(Vec<ProposalRecord>),
    ) -> Result<()> {
        let now = Utc::now();
        let conn = open_existing(&self.state_root)?;
        let expires_at: i64 = conn
            .query_row(
                "SELECT expires_at FROM uploads WHERE repo_id = ?1 AND operation_id = ?2",
                params![request.repository.repo_id.as_str(), key],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(ProtocolError::UploadExpired)?;
        let verifier = replay(
            &conn,
            &request.repository,
            key,
            &request.operation_id,
            timestamp(expires_at)?,
            now,
            each,
        )?;
        verifier.finish(request, now)?;
        Ok(())
    }

    /// Drop an accepted upload's pages.
    pub(crate) fn remove(&self, repo_id: &RepoId, key: &str) -> Result<()> {
        let mut verifiers = self.verifiers.lock().expect("upload verifiers");
        open_existing(&self.state_root)?.execute(
            "DELETE FROM uploads WHERE repo_id = ?1 AND operation_id = ?2",
            params![repo_id.as_str(), key],
        )?;
        verifiers.remove(&(repo_id.clone(), key.to_string()));
        Ok(())
    }

    /// Record the digest of the request about to be accepted under `key`,
    /// before acceptance, so a receipt always has its digest. The caller
    /// holds the one submission lock and has found no commit for `key`, so
    /// a digest recorded for an earlier, unaccepted request is replaced:
    /// only acceptance reserves an operation.
    pub(crate) fn submit(
        &self,
        repo_id: &RepoId,
        key: &str,
        request_digest: &Sha256Digest,
    ) -> Result<()> {
        open_existing(&self.state_root)?.execute(
            "INSERT INTO submissions (repo_id, operation_id, request_digest) VALUES (?1, ?2, ?3) \
             ON CONFLICT (repo_id, operation_id) DO UPDATE SET request_digest = excluded.request_digest",
            params![repo_id.as_str(), key, request_digest.as_str()],
        )?;
        Ok(())
    }

    pub(crate) fn submitted(&self, repo_id: &RepoId, key: &str) -> Result<Option<Sha256Digest>> {
        let digest: Option<String> = open_existing(&self.state_root)?
            .query_row(
                "SELECT request_digest FROM submissions WHERE repo_id = ?1 AND operation_id = ?2",
                params![repo_id.as_str(), key],
                |row| row.get(0),
            )
            .optional()?;
        digest
            .map(|digest| {
                Sha256Digest::parse(digest).map_err(|error| Error::State(error.to_string()))
            })
            .transpose()
    }
}
