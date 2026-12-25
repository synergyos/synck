//! Standalone, permanently local Synck VCS.

pub mod agent_locks;
mod archive;
pub use agent_locks::{AgentLease, AgentLock};
pub use clone::clone_repository;
pub use remote::{Source, clone_remote, clone_remote_on_demand};
mod checkout;
mod chunk_store;
mod clone;
mod commands;
mod comparison;
mod email_import;
mod error;
mod event_profile;
mod folio_text;
mod history_install;
mod inspection;
mod integrity;
mod local_database;
pub mod merge;
mod monitor;
mod name_repair_journal;
mod name_repairs;
mod objects;
mod office_text;
mod ooxml;
mod path_warnings;
mod pdf_text;
pub mod portable;
mod raw_object;
mod remote;
pub mod remote_read;
mod repository;
pub mod server_checkout;
mod tree_materialization;
mod versions;
mod working_tree_edit;
mod worktree;

pub use commands::{
    CommitEvent, CommitEventPage, CommitOutcome, Conflict, DeletedEntry, DetailedEventLogEntry,
    DetailedLogEntry, EventHistoryCommit, HistoryCommit, LogEntry, PullOutcome, PushOutcome,
    VersionEntry, WITHDRAWN_DAYS, WithdrawnFileVersion, WithdrawnSave,
};
pub use comparison::{
    ComparedRevision, StructuralComparison, TEXT_DIFF_MAX_BYTES, TextDiffEntry, TextDiffKind,
};
pub use error::{LocalError, Result, WorkingTreeEditError};
pub use inspection::{
    HistoricalCursor, HistoricalFile, HistoricalItem, HistoricalItemKind, HistoricalPage,
    HistoricalView, LogPage, RepositoryInfo, TrackedItem, TrackedItemKind,
    cleanup_historical_cache,
};
pub use integrity::FsckReport;
pub use monitor::{MonitorStatus, run_monitor_server};
pub use name_repairs::NameRepair;
pub use objects::{GcReport, StorageReport};
pub use repository::{HiddenFilesMode, Repository, create_default_synckignore};
pub use versions::NamedVersionEntry;
pub use working_tree_edit::{WorkingTreeEntry, WorkingTreeEntryKind, WorkingTreeSnapshot};
pub use worktree::{Change, ChangeKind};

pub use chunk_store::StorageMode;

/// What a sync server needs beyond the repository API: the repository lock,
/// the local database, object capture and storage, and the write path's
/// checks. SynckHub Core is built on it, and any other server may be.
pub mod server_support {
    pub use crate::chunk_store::{ChunkReader, ChunkStore, OBJECT_STORE_FILE};
    pub use crate::commands::is_conflict;
    pub use crate::error::IoContext;
    pub use crate::local_database::LocalDatabase;
    pub use crate::raw_object::{Captured, capture};
    pub use crate::repository::{
        RepositoryLock, acquire_lock, initialize_checkout_schema, open_regular_file_nofollow,
        reject_unfinished_origin_operation, sync_directory,
    };
}

/// Create a complete format-8 repository with chunked storage and a checkout.
pub use portable::init_repository as init;

/// The text of an Office document (`.docx`, `.xlsx`, `.pptx`), a PDF or a
/// folio, by `path`'s extension, as `synck diff` compares it. None when it is
/// none of them or cannot be read.
pub fn document_text(path: &str, bytes: &[u8]) -> Option<String> {
    comparison::document_text(Some(path), bytes).map(|(text, _)| text)
}

/// Entry points for `synck-fuzz`. Not a supported API.
#[doc(hidden)]
pub mod fuzz_entry {
    pub fn decode_chunk(codec: &str, raw_size: i64, payload: &[u8]) {
        let _ = crate::chunk_store::decode_chunk(codec, raw_size, payload, None);
    }

    pub fn ooxml_regions(file: std::fs::File, size: u64) {
        let _ = crate::ooxml::chunk_region_lengths(file, size, crate::ooxml::OoxmlKind::Docx);
    }

    pub fn pdf_text(data: &[u8]) {
        let _ = crate::pdf_text::document_text(data);
    }
}
