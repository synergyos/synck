//! Checkout state is local to this filesystem, never part of portable history.
use std::path::PathBuf;
use std::time::Duration;

use rusqlite::{Connection, OpenFlags};
use synck_vcs_sqlite::{
    SqliteStorage, keep_wal_on_close, open_connection, validate_database_family,
};

use crate::error::{LocalError, Result};

/// One working tree's database. It attaches the history it is based on
/// read-only: beside it in a repository, the origin's in a clone. A server
/// checkout keeps no history, so its database attaches none.
#[derive(Clone)]
pub struct LocalDatabase {
    history: Option<SqliteStorage>,
    path: PathBuf,
}

impl LocalDatabase {
    /// The database beside a repository's history, `repository.local.sqlite3`.
    pub fn beside(history: &SqliteStorage) -> Self {
        Self::new(
            history.clone(),
            history.path().with_extension("local.sqlite3"),
        )
    }

    pub(crate) fn new(history: SqliteStorage, path: PathBuf) -> Self {
        Self {
            history: Some(history),
            path,
        }
    }

    /// A server checkout's database, with no history to attach.
    pub(crate) fn without_history(path: PathBuf) -> Self {
        Self {
            history: None,
            path,
        }
    }

    #[cfg(test)]
    pub(crate) fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// A read-only connection, with the history attached as `history`.
    pub fn open_readonly(&self) -> Result<Connection> {
        self.open(false, false)
    }

    /// A writable connection, with the history attached read-only as `history`.
    pub fn open_writable(&self) -> Result<Connection> {
        self.open(true, false)
    }

    pub(crate) fn create(&self) -> Result<Connection> {
        self.open(true, true)
    }

    fn open(&self, writable: bool, create: bool) -> Result<Connection> {
        // Validate history independently. Local transactions can read it through the
        // attachment, but cannot write it or couple acceptance to a cache update.
        if let Some(history) = &self.history {
            drop(
                history
                    .open_readonly()
                    .map_err(|e| LocalError::Integrity(e.to_string()))?,
            );
        }
        let path = &self.path;
        if create {
            remove_stale_sidecars(path)?;
        }
        validate_database_family(path, create).map_err(|e| LocalError::Integrity(e.to_string()))?;
        let parent = path.parent().unwrap().canonicalize().map_err(|e| {
            LocalError::Invalid(format!("cannot resolve local database directory: {e}"))
        })?;
        let path = parent.join(path.file_name().unwrap());
        let mut flags = OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW
            | OpenFlags::SQLITE_OPEN_URI;
        flags |= if writable {
            OpenFlags::SQLITE_OPEN_READ_WRITE
        } else {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        };
        if create {
            flags |= OpenFlags::SQLITE_OPEN_CREATE;
        }
        let connection = open_connection(&path, flags)?;
        connection.busy_timeout(Duration::from_secs(5))?;
        connection.pragma_update(None, "foreign_keys", "ON")?;
        if writable {
            connection.pragma_update(None, "journal_mode", "WAL")?;
            // Disposable: power loss may drop its last transactions, never corrupt
            // it, and a command catches it up from history.
            connection.pragma_update(None, "synchronous", "NORMAL")?;
            keep_wal_on_close(&connection)?;
        }
        let Some(history) = &self.history else {
            return Ok(connection);
        };
        let history = history
            .path()
            .canonicalize()
            .map_err(|e| LocalError::Invalid(format!("cannot resolve history path: {e}")))?;
        let history = history
            .to_str()
            .ok_or_else(|| LocalError::Invalid("SQLite path is not UTF-8".into()))?;
        #[cfg(windows)]
        let history = windows_uri_path(history);
        // URI syntax must not interpret characters from an ordinary filesystem path.
        let history = history
            .replace('%', "%25")
            .replace('?', "%3F")
            .replace('#', "%23");
        connection.execute(
            "ATTACH DATABASE ?1 AS history",
            [format!("file://{history}?mode=ro")],
        )?;
        Ok(connection)
    }
}

/// The database is disposable and keeps its WAL between commands, so deleting
/// only its main file leaves a WAL that belongs to no database. Drop it.
fn remove_stale_sidecars(path: &std::path::Path) -> Result<()> {
    if path.symlink_metadata().is_ok() {
        return Ok(());
    }
    for suffix in ["-wal", "-shm"] {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        let sidecar = PathBuf::from(name);
        match std::fs::remove_file(&sidecar) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(LocalError::Io {
                    action: "remove stale local database sidecar",
                    path: sidecar,
                    source: error,
                });
            }
            _ => {}
        }
    }
    Ok(())
}

/// Map a canonical Windows path to a SQLite URI path with an empty authority.
/// `canonicalize` returns verbatim paths (`\\?\C:\...`, `\\?\UNC\host\...`);
/// SQLite drops the slash before a drive letter and keeps `//host` as UNC.
#[cfg_attr(not(windows), allow(dead_code))]
fn windows_uri_path(path: &str) -> String {
    let path = if let Some(rest) = path.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{rest}")
    } else {
        path.strip_prefix(r"\\?\").unwrap_or(path).to_string()
    };
    let path = path.replace('\\', "/");
    if path.starts_with("//") {
        path
    } else {
        format!("/{path}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use synck_vcs::storage::StorageBackend;

    #[test]
    fn windows_paths_become_uri_paths_without_authority() {
        assert_eq!(
            windows_uri_path(r"\\?\D:\a\repo\x.sqlite3"),
            "/D:/a/repo/x.sqlite3"
        );
        assert_eq!(windows_uri_path(r"C:\repo"), "/C:/repo");
        assert_eq!(
            windows_uri_path(r"\\?\UNC\host\share\repo"),
            "//host/share/repo"
        );
    }

    #[tokio::test]
    async fn local_transactions_cannot_write_attached_history() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("repo % # ü");
        std::fs::create_dir(&root).unwrap();
        let storage = SqliteStorage::new(root.join("repository.sqlite3"));
        storage.init_schema().await.unwrap();
        let database = LocalDatabase::beside(&storage);
        crate::repository::initialize_checkout_schema(&database).unwrap();
        let local = database.open_writable().unwrap();
        local
            .execute("DELETE FROM local_worktree_entries", [])
            .unwrap();
        let error = local
            .execute("DELETE FROM history.vcs_commits", [])
            .unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ReadOnly)
        );
        let canonical = storage.open_readonly().unwrap();
        let local_tables: i64 = canonical
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name GLOB 'local_*'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(local_tables, 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn linked_local_database_is_rejected_without_writing_the_target() {
        let directory = tempfile::tempdir().unwrap();
        let storage = SqliteStorage::new(directory.path().join("repository.sqlite3"));
        storage.init_schema().await.unwrap();
        let target = directory.path().join("target");
        std::fs::write(&target, b"untouched").unwrap();
        let database = LocalDatabase::beside(&storage);
        std::os::unix::fs::symlink(&target, database.path()).unwrap();
        assert!(database.create().is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"untouched");
    }
}
