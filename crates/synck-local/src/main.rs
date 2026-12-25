use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anstyle::{AnsiColor, Color, Style};
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::{Value, json};
use synck_local::{
    Change, ChangeKind, CommitEvent, CommitOutcome, DetailedEventLogEntry, DetailedLogEntry,
    EventHistoryCommit, HiddenFilesMode, HistoryCommit, LocalError, LogEntry, MonitorStatus,
    Repository, RepositoryInfo, TEXT_DIFF_MAX_BYTES, TextDiffEntry, TextDiffKind,
};

const CLEAN_STATUS_MESSAGE: &str = "nothing to commit, working tree clean";

mod cli_json;
mod server_checkout_cli;

const CONTEXT_CHANGE_LIMIT: usize = 100;
/// Each command holds the repository lock for its whole run, so commands
/// started together, as agents do, queue for it instead of failing at once.
const LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
const LOCK_POLL: std::time::Duration = std::time::Duration::from_millis(10);

/// Open a repository, waiting up to `LOCK_WAIT` while another command holds it.
fn open_waiting<T>(mut open: impl FnMut() -> synck_local::Result<T>) -> synck_local::Result<T> {
    let deadline = std::time::Instant::now() + LOCK_WAIT;
    loop {
        match open() {
            Err(LocalError::Busy) if std::time::Instant::now() < deadline => {
                std::thread::sleep(LOCK_POLL);
            }
            result => return result,
        }
    }
}

async fn open_waiting_async<T, F>(mut open: impl FnMut() -> F) -> synck_local::Result<T>
where
    F: std::future::Future<Output = synck_local::Result<T>>,
{
    let deadline = std::time::Instant::now() + LOCK_WAIT;
    loop {
        match open().await {
            Err(LocalError::Busy) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(LOCK_POLL).await;
            }
            result => return result,
        }
    }
}
const CONTEXT_COMMIT_LIMIT: usize = 5;
const INSTRUCTIONS: &str = include_str!("instructions.txt");
const ADDED_STYLE: Style = Style::new()
    .fg_color(Some(Color::Ansi(AnsiColor::BrightBlue)))
    .bold();
const MODIFIED_STYLE: Style = Style::new()
    .fg_color(Some(Color::Ansi(AnsiColor::BrightYellow)))
    .bold();
const DELETED_STYLE: Style = Style::new()
    .fg_color(Some(Color::Ansi(AnsiColor::BrightRed)))
    .bold();
const HEALTHY_STYLE: Style = Style::new()
    .fg_color(Some(Color::Ansi(AnsiColor::BrightGreen)))
    .bold();
const COMMIT_STYLE: Style = Style::new().bold();

/// `synck log | head` closes stdout early. Rust ignores SIGPIPE, so the next
/// print panics with a broken pipe. Treat that like other command-line tools:
/// stop quietly with the conventional SIGPIPE status. Only stdout/stderr
/// writes are affected; every repository write has already finished or will
/// be recovered by the next command.
fn exit_quietly_when_output_is_closed() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let payload = info.payload();
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or_default();
        let closed_pipe = message.contains("os error 32") || message.contains("os error 232");
        if message.starts_with("failed printing to std") && closed_pipe {
            std::process::exit(141);
        }
        previous(info);
    }));
}

#[derive(Debug, Parser)]
#[command(
    name = "synck",
    version,
    about = "Version control for knowledge work: files, email and chats with complete, verifiable history"
)]
struct Cli {
    /// Emit one versioned JSON document.
    #[arg(long, global = true)]
    json: bool,
    /// Ownership token returned by lock acquire; repeat for multiple reservations.
    #[arg(long, global = true)]
    lock_token: Vec<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum LockCommand {
    /// Reserve clean existing paths or absent paths atomically.
    Acquire {
        #[arg(required = true)]
        paths: Vec<PathBuf>,
        /// Agent/session label for diagnostics; ownership is proved by the token.
        #[arg(long)]
        owner: String,
        #[arg(long, default_value_t = 600)]
        ttl: u64,
    },
    /// Extend an unexpired lease with the exact token returned by acquire.
    Renew {
        token: String,
        #[arg(long, default_value_t = 600)]
        ttl: u64,
    },
    /// Release exactly this token's reservations, preserving all working files.
    Release { token: String },
    /// List reservations, including expired ones; never reveals ownership tokens.
    List,
    /// Explicitly remove overlapping reservations after inspecting abandoned work.
    Break {
        #[arg(required = true)]
        paths: Vec<PathBuf>,
    },
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Reserve local paths for cooperating agents, including new files.
    Lock {
        #[command(subcommand)]
        command: LockCommand,
    },
    /// Copy, verify, check out or write to a repository by its directory.
    Repository {
        #[command(subcommand)]
        command: PortableCommand,
    },
    /// Read files, email, chats and other items, at any point in history.
    Item {
        #[command(subcommand)]
        command: ItemCommand,
    },
    #[command(name = "__monitor-server", hide = true)]
    MonitorServer {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        repo_id: String,
    },
    /// List a folder of a served repository without cloning it.
    ///
    /// URL is https://HOST/v2/repositories/REPO_ID, then the path, with the
    /// token in SYNCK_TOKEN. Records (email, chats) are listed by item ID
    /// after the folder's files and folders; FOLDER/ITEM_ID names one.
    Ls {
        url: String,
        /// Show type, size, last change and who made it.
        #[arg(short = 'l')]
        long: bool,
    },
    /// Show what a served repository holds at a path, without cloning it.
    Stat { url: String },
    /// Print a served file's bytes, or render a served email or chat from
    /// its history as `synck item show` does, without cloning.
    Cat { url: String },
    /// List everything under a folder of a served repository, without its records.
    Tree { url: String },
    /// Find files and folders by name under a folder of a served repository.
    Find {
        url: String,
        /// Name pattern: `*` is any run of characters, `?` any one.
        #[arg(long = "name", short = 'n')]
        name: String,
    },
    /// Explain local Synck workflows.
    Instructions,
    /// Create a complete repository in a directory and commit its default .synckignore.
    Init {
        /// Directory to track; existing files stay uncommitted.
        #[arg(default_value = ".")]
        directory: PathBuf,
        /// Name recorded on your commits.
        #[arg(long)]
        author: String,
        /// Accepted for 0.2.0 scripts: non-portable names are always renamed.
        #[arg(long, hide = true)]
        _fix_names: bool,
        /// CHUNKED (compact, the default) or WHOLE_FILE (one plain file per version).
        #[arg(long, default_value = "CHUNKED", value_parser = parse_storage_mode)]
        storage_mode: synck_local::StorageMode,
    },
    /// Make another working tree of a repository, on this machine or from a
    /// sync server.
    ///
    /// The clone reads the origin's history and stored content in place, so it
    /// costs only its working files. Commits from every working tree go into
    /// the same history; `pull` brings in the others'.
    ///
    /// An https:// origin is a repository on a sync server. The clone
    /// keeps its own verified copy of that history, sends each commit at once
    /// and holds it while the server cannot be reached; `push` sends held
    /// commits. It needs `--author`. To resume an interrupted server clone,
    /// repeat the same command.
    Clone {
        /// Repository directory on a local disk, or a sync server's
        /// https://HOST/v2/repositories/REPO_ID with the token in SYNCK_TOKEN
        /// (http:// only to this machine).
        origin: PathBuf,
        /// New or empty directory, or the destination of the interrupted clone.
        destination: PathBuf,
        /// Check out only this file or folder; repeat for more.
        #[arg(long = "include")]
        include: Vec<String>,
        /// Name recorded on commits from the clone; the origin's by default.
        /// Required for an https:// origin.
        #[arg(long)]
        author: Option<String>,
        /// Keep commits in the clone until `push` sends them.
        #[arg(long)]
        hold: bool,
        /// For a sync server clone, fetch file content only when needed.
        #[arg(long)]
        on_demand: bool,
    },
    /// Write the working files of a repository a sync server holds, without
    /// its history; or, in a working tree, check out more of it.
    ///
    /// `checkout URL [DIR]`: URL is https://HOST/v2/repositories/REPO_ID,
    /// with the token in SYNCK_TOKEN; DIR is a new or empty directory, the
    /// current one by default. A server checkout keeps only the state it last
    /// read and trusts the server: status, diff, fetch, pull, commit,
    /// resolve, restore, versions and history work; commands that need the
    /// whole history refuse. `synck clone URL` makes a complete copy instead.
    /// Each commit is sent at once. To resume an interrupted checkout, repeat
    /// the command.
    ///
    /// `checkout PATH...` in a working tree writes those repository paths as
    /// well, keeping local changes.
    Checkout {
        /// URL [DIR], or repository paths.
        #[arg(required = true, value_name = "URL [DIR] | PATH")]
        targets: Vec<PathBuf>,
        /// Check out only this file or folder; repeat for more.
        #[arg(long = "include")]
        include: Vec<String>,
        /// Name recorded on commits from a new checkout.
        #[arg(long)]
        author: Option<String>,
    },
    /// In a server checkout, list what changed on the server under PATH since
    /// the last pull, without changing any file.
    ///
    /// PATH is a file or folder, from the current directory, which is the
    /// default. Changes are listed as changed on the server only, changed
    /// here too, and added or removed on the server; `status` then says the
    /// server is ahead until a pull takes them in.
    Fetch { path: Option<PathBuf> },
    /// Replace exact text in a working file, checking it out first if needed.
    ///
    /// `--old` must occur exactly once, or with `--all` at least once. The
    /// file is replaced in one step: it holds the old text or the new.
    Edit {
        path: PathBuf,
        /// Text to replace, exactly as in the file.
        #[arg(long, allow_hyphen_values = true)]
        old: String,
        /// Replacement text.
        #[arg(long, allow_hyphen_values = true)]
        new: String,
        /// Replace every occurrence.
        #[arg(long)]
        all: bool,
    },
    /// Bring in commits from other working trees or the sync server, keeping local changes.
    Pull {
        /// Then check out only these files and folders; repeat for more.
        #[arg(long = "include")]
        include: Vec<String>,
    },
    /// Send a clone's held commits to its origin or sync server, after pulling.
    Push {
        /// List what would be sent, and send nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Copy a committed file or folder as an alternative in the same history.
    ///
    /// Each copy records the revision it began as. Work on the alternative,
    /// compare it, and take it back with `adopt`.
    Duplicate {
        source: PathBuf,
        destination: PathBuf,
        #[arg(short, long)]
        message: Option<String>,
    },
    /// Make a file or folder match an alternative of it, keeping its history.
    ///
    /// Files at the same relative path take the alternative's content as a new
    /// version recording where it came from; files only in the alternative are
    /// created and files only in the original are deleted.
    Adopt {
        alternative: PathBuf,
        original: PathBuf,
        #[arg(short, long)]
        message: Option<String>,
    },
    /// Mark files a pull merged with conflicts as resolved.
    ///
    /// Remove the conflict markers from a text file first. For any other file
    /// the repository's version is beside it as `<name>.~theirs.<ext>`: keep
    /// the version you want, then delete that copy or keep it as a new file.
    Resolve {
        #[arg(required = true)]
        paths: Vec<PathBuf>,
    },
    /// Show repository identity, format, author, and current head.
    Info,
    /// Summarize repository identity, current changes, and recent commits.
    Context,
    /// Read or update local repository configuration.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Show the complete working-tree delta.
    Status,
    /// Manage the optional per-repository filesystem monitor.
    Monitor {
        #[command(subcommand)]
        command: MonitorCommand,
    },
    /// Commit the complete delta or only the selected paths.
    Commit {
        /// Accepted for 0.2.0 scripts: non-portable names are always renamed.
        #[arg(long, hide = true)]
        _fix_names: bool,
        /// Commit message.
        #[arg(short = 'm', long)]
        message: Option<String>,
        /// In a server checkout, list what the commit would send, and send
        /// nothing.
        #[arg(long)]
        dry_run: bool,
        /// Commit only changes under these paths.
        paths: Vec<PathBuf>,
    },
    /// Append a new commit that reverses one accepted commit.
    Revert {
        /// Commit to reverse: HEAD, HEAD~N, a sequence number or a full commit ID.
        revision: String,
        /// Commit message.
        #[arg(short = 'm', long)]
        message: String,
    },
    /// Move a tracked item and preserve its identity.
    Mv {
        /// Tracked file or folder to move.
        source: PathBuf,
        /// New path; its parent folder must already be tracked.
        destination: PathBuf,
        /// Commit message.
        #[arg(short = 'm', long)]
        message: String,
    },
    /// Show sequenced commits newest first.
    Log {
        /// Number of commits to show.
        #[arg(short = 'n', long)]
        limit: Option<usize>,
        /// Print each commit on one line.
        #[arg(long)]
        oneline: bool,
        /// Show exact authoritative events instead of semantic change rows.
        #[arg(long, conflicts_with = "oneline")]
        events: bool,
    },
    /// Show one commit and its knowledge-work delta.
    Show {
        /// HEAD, HEAD~N, a sequence number or a full commit ID.
        revision: String,
        /// Show exact authoritative events instead of semantic change rows.
        #[arg(long)]
        events: bool,
    },
    /// Print one event's exact envelope in hexadecimal and its decoded form.
    CatEvent {
        /// HEAD, HEAD~N, a sequence number or a full commit ID.
        revision: String,
        /// The event's index in its commit, from 0.
        index: i32,
    },
    /// Follow one live item across its committed history.
    History { path: PathBuf },
    /// Compare the repository structure at two accepted revisions.
    Compare { from: String, to: String },
    /// Show unified UTF-8 text differences for the worktree or two revisions.
    Diff {
        #[arg(value_name = "REVISION", num_args = 0..=2)]
        revisions: Vec<String>,
    },
    /// List items currently in the repository trash.
    Deleted,
    /// List withdrawn saves: held commits a pull took back out of the history.
    ///
    /// Each is kept for 90 days after it was withdrawn, with its commit ID, a
    /// label such as w2, and the bytes it saved.
    Withdrawn {
        #[command(subcommand)]
        command: Option<WithdrawnCommand>,
    },
    /// Recover a trashed item while preserving its identity and history.
    Recover {
        /// Path the item had when it was deleted, or its item ID from `deleted`.
        #[arg(value_name = "PATH_OR_ID")]
        item_id: String,
        /// Commit message.
        #[arg(short = 'm', long)]
        message: String,
    },
    /// Show committed content versions of a live file.
    Versions { path: PathBuf },
    /// Manage named checkpoints on a live file.
    Version {
        #[command(subcommand)]
        command: VersionCommand,
    },
    /// Replace a live file with committed bytes.
    Restore {
        path: PathBuf,
        /// Version to restore, as listed by `versions`; the latest by default.
        #[arg(long)]
        item_seq: Option<i64>,
    },
    /// Discard every working-tree change: match HEAD, or an earlier commit's tree.
    ///
    /// An earlier tree shows in `status` as changes against HEAD. Run
    /// `restore-tree` again to return to HEAD, or commit to roll back to it.
    /// Ignored entries are never touched.
    RestoreTree {
        /// HEAD, HEAD~N, a sequence number or a full commit ID; HEAD by default.
        revision: Option<String>,
    },
    /// Copy committed file bytes to a new destination.
    Export {
        path: PathBuf,
        /// New file to write; it must not exist.
        destination: PathBuf,
        /// Version to export, as listed by `versions`; the latest by default.
        #[arg(long)]
        item_seq: Option<i64>,
        /// Export the version both sides of an unresolved conflict changed.
        #[arg(long, conflicts_with = "item_seq")]
        base: bool,
    },
    /// Export a folder or complete repository tree at an accepted commit.
    ExportTree {
        /// HEAD, HEAD~N, a sequence number or a full commit ID.
        revision: String,
        /// New directory to write; it must not exist.
        destination: PathBuf,
        /// Export only this folder, by its path at that revision.
        #[arg(long)]
        folder: Option<PathBuf>,
    },
    /// Verify history, current state and every stored byte.
    Fsck {
        /// Rebuild the disposable historical state index before verification.
        #[arg(long)]
        rebuild_state_index: bool,
    },
    /// Report referenced and unreachable stored content.
    Storage {
        #[command(subcommand)]
        command: Option<StorageCommand>,
    },
    /// Remove stored content that no commit refers to.
    Gc,
}

#[derive(Debug, Subcommand)]
enum PortableCommand {
    /// Same as `synck init`.
    Init {
        /// Directory to track; existing files stay uncommitted.
        #[arg(default_value = ".")]
        destination: PathBuf,
        /// Name recorded on your commits.
        #[arg(long)]
        author: String,
        /// Accepted for 0.2.0 scripts: non-portable names are always renamed.
        #[arg(long, hide = true)]
        _fix_names: bool,
        /// CHUNKED (compact, the default) or WHOLE_FILE (one plain file per version).
        #[arg(long, default_value = "CHUNKED", value_parser = parse_storage_mode)]
        storage_mode: synck_local::StorageMode,
    },
    /// Write a copy's files and folders to disk so you can edit and commit them.
    Checkout {
        /// Repository directory; it must contain nothing but .synck.
        #[arg(default_value = ".")]
        path: PathBuf,
        /// Name recorded on your commits.
        #[arg(long)]
        author: String,
        /// Literal repository-relative subtree; repeat for several. Omit for all.
        #[arg(long = "include")]
        paths: Vec<String>,
    },
    /// Change which paths a checkout has on disk; commit your changes first.
    CheckoutSelection {
        /// Repository directory.
        #[arg(default_value = ".")]
        path: PathBuf,
        /// Literal repository-relative subtree; repeat for several.
        #[arg(
            long = "include",
            required_unless_present = "all",
            conflicts_with = "all"
        )]
        paths: Vec<String>,
        /// Put every file and folder on disk.
        #[arg(long)]
        all: bool,
    },
    /// Make a verified copy of a repository in a new directory, as a follower.
    ///
    /// The source may be a sync server's repository URL, with a read token in
    /// SYNCK_TOKEN; an encrypted repository is copied as stored, without keys.
    /// An interrupted copy resumes when run again.
    /// Write a verified copy of a repository to a new directory, as a follower.
    Export {
        /// New directory to write; it must not exist, except with
        /// `--only objects`.
        destination: PathBuf,
        /// Repository to copy; it is never changed.
        #[arg(long, default_value = ".")]
        path: PathBuf,
        /// Storage layout of the copy; the repository's own by default.
        #[arg(long, value_parser = parse_storage_mode)]
        storage_mode: Option<synck_local::StorageMode>,
        /// `history`: history and metadata without file content.
        /// `objects`: the content an existing copy lacks, into it.
        #[arg(long, value_parser = parse_copy_part)]
        only: Option<synck_local::portable::CopyPart>,
    },
    Import {
        /// Repository directory to copy, or a sync server's
        /// https://HOST/v2/repositories/REPO_ID (http:// only to this
        /// machine); it is never changed.
        source: PathBuf,
        /// New directory to write; it must not exist, except with
        /// `--only objects`.
        destination: PathBuf,
        /// Storage layout of the copy; the source's own by default, or
        /// WHOLE_FILE from a sync server.
        #[arg(long, value_parser = parse_storage_mode)]
        storage_mode: Option<synck_local::StorageMode>,
        /// `history`: history and metadata without file content.
        /// `objects`: the content an existing copy lacks, into it.
        #[arg(long, value_parser = parse_copy_part)]
        only: Option<synck_local::portable::CopyPart>,
    },
    /// Verify history, current state and every stored byte.
    Verify {
        /// Repository directory.
        #[arg(default_value = ".")]
        path: PathBuf,
    },
    /// List sealed commits newest first, with each commit's events.
    Log {
        /// Repository directory.
        #[arg(default_value = ".")]
        path: PathBuf,
        /// Commits per page, from 1 to 512.
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Show commits before this repository sequence; use next_before.
        #[arg(long)]
        before: Option<i64>,
    },
    /// Make this copy the writer that succeeds a retired source.
    Activate {
        /// Repository directory.
        #[arg(default_value = ".")]
        path: PathBuf,
        /// Name recorded on your commits.
        #[arg(long)]
        author: String,
        /// Acknowledge that the former writer has been retired; this does not fence it.
        #[arg(long, required = true)]
        source_retired: bool,
    },
    /// Complete an accepted write that reported pending recovery; never repeat the write.
    Finalize {
        /// Repository directory.
        #[arg(default_value = ".")]
        path: PathBuf,
    },
    /// Create a FILE item from a local file's bytes.
    CreateFile {
        /// Name of the new file in the repository.
        name: String,
        /// Local file to read.
        source: PathBuf,
        /// Folder to create it in, as a path or item ID; the top level by default.
        #[arg(long)]
        parent: Option<String>,
        #[command(flatten)]
        write: WriteArgs,
        /// Repository directory.
        #[arg(long, default_value = ".")]
        path: PathBuf,
    },
    /// Copy a FILE's current content into a new FILE that records its origin.
    Duplicate {
        /// FILE to duplicate, as a repository path or item ID.
        item_id: String,
        /// Name of the new file.
        name: String,
        /// Folder to create it in, as a path or item ID; the top level by default.
        #[arg(long)]
        parent: Option<String>,
        #[command(flatten)]
        write: WriteArgs,
        /// Repository directory.
        #[arg(long, default_value = ".")]
        path: PathBuf,
    },
    /// Import an .eml or .msg file as an EMAIL record; the file itself is left alone.
    ImportEmail {
        /// Local .eml or .msg file to read.
        source: PathBuf,
        /// Folder to link it to, as a path or item ID; none by default.
        #[arg(long)]
        link: Option<String>,
        /// Title; the message subject by default.
        #[arg(long)]
        title: Option<String>,
        #[command(flatten)]
        write: WriteArgs,
        /// Repository directory.
        #[arg(long, default_value = ".")]
        path: PathBuf,
    },
    /// Record new content for an existing FILE item, keeping its identity.
    SaveFile {
        /// FILE to save into, as a repository path or item ID.
        item_id: String,
        /// Local file to read.
        source: PathBuf,
        /// Refuse with CONFLICT unless the current content is this blob ID.
        #[arg(long)]
        base_content: Option<String>,
        /// Record that this content takes in another item's revision, as <path or item ID>@<seq>.
        #[arg(long)]
        merged_from: Option<String>,
        #[command(flatten)]
        write: WriteArgs,
        /// Repository directory.
        #[arg(long, default_value = ".")]
        path: PathBuf,
    },
    /// Create a chat with a title.
    CreateChat {
        /// Title people see; it does not need to be unique.
        title: String,
        /// Repository directory.
        #[arg(long, default_value = ".")]
        path: PathBuf,
    },
    /// Add a message to a chat.
    AppendChat {
        /// CHAT item ID.
        item_id: String,
        /// UTF-8 text file holding the message.
        body_file: PathBuf,
        /// File to attach; repeat for several.
        #[arg(long = "attachment")]
        attachments: Vec<PathBuf>,
        /// Repository directory.
        #[arg(long, default_value = ".")]
        path: PathBuf,
    },
}

/// Attribution and idempotency for direct FILE writes.
#[derive(Debug, clap::Args)]
struct WriteArgs {
    /// Commit message.
    #[arg(short = 'm', long)]
    message: Option<String>,
    /// Author of this revision; the repository author stays the committer.
    #[arg(long)]
    author: Option<String>,
    /// When the change happened, as an RFC 3339 timestamp.
    #[arg(long)]
    occurred_at: Option<String>,
    /// Canonical UUID naming this write; a repeat returns the original commit.
    #[arg(long)]
    operation_id: Option<String>,
}

impl WriteArgs {
    fn options(&self) -> Result<synck_local::portable::WriteOptions, LocalError> {
        let occurred_at = self
            .occurred_at
            .as_deref()
            .map(|value| {
                chrono::DateTime::parse_from_rfc3339(value)
                    .map(|time| time.with_timezone(&chrono::Utc))
                    .map_err(|error| {
                        LocalError::Invalid(format!("--occurred-at must be RFC 3339: {error}"))
                    })
            })
            .transpose()?;
        let operation_id = self
            .operation_id
            .as_deref()
            .map(|value| match uuid::Uuid::parse_str(value) {
                Ok(id) if id.to_string() == value => Ok(id),
                _ => Err(LocalError::Invalid(
                    "--operation-id must be a canonical lowercase UUID".to_string(),
                )),
            })
            .transpose()?;
        Ok(synck_local::portable::WriteOptions {
            message: self.message.clone(),
            author: self.author.clone(),
            occurred_at,
            operation_id,
            ..Default::default()
        })
    }
}

#[derive(Debug, Subcommand)]
enum ItemCommand {
    /// Write a file's content, or an email's original message, to a new file.
    Export {
        /// FILE as a repository path or item ID, or EMAIL item ID.
        item_id: String,
        /// New file to write; it must not exist.
        destination: PathBuf,
        /// Read as of this sealed repository sequence.
        #[arg(long)]
        through: Option<i64>,
        /// Repository directory.
        #[arg(long, default_value = ".")]
        path: PathBuf,
    },
    /// Read one item as JSON, including messages, attachments and refs.
    Show {
        /// Repository path of a file or folder, or any item ID.
        item_id: String,
        /// Read as of this sealed repository sequence.
        #[arg(long)]
        through: Option<i64>,
        /// Repository directory.
        #[arg(long, default_value = ".")]
        path: PathBuf,
    },
    /// List live items at the top level or in one folder, as JSON.
    List {
        /// Folder as a path or item ID; the top level by default.
        #[arg(long)]
        parent: Option<String>,
        /// The next_cursor value from the previous page.
        #[arg(long)]
        after: Option<String>,
        /// Read as of this sealed repository sequence.
        #[arg(long)]
        through: Option<i64>,
        /// List records instead: all of them, or those filed in --parent.
        #[arg(long, conflicts_with = "through")]
        records: bool,
        /// Items per page, from 1 to 512.
        #[arg(long, default_value_t = 100)]
        limit: usize,
        /// Repository directory.
        #[arg(long, default_value = ".")]
        path: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum ConfigCommand {
    /// Show the author used for future commits.
    Author,
    /// Set the author used for future commits.
    SetAuthor { author: String },
    /// Show whether untracked hidden files are ignored or tracked.
    HiddenFiles,
    /// Choose whether untracked hidden files are ignored or tracked.
    SetHiddenFiles { mode: HiddenFilesArgument },
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum HiddenFilesArgument {
    Ignore,
    Track,
}

impl From<HiddenFilesArgument> for HiddenFilesMode {
    fn from(value: HiddenFilesArgument) -> Self {
        match value {
            HiddenFilesArgument::Ignore => Self::Ignore,
            HiddenFilesArgument::Track => Self::Track,
        }
    }
}

#[derive(Debug, Subcommand)]
enum MonitorCommand {
    /// Start the repository monitor if it is not running.
    Start,
    /// Show whether the repository monitor is running.
    Status,
    /// Stop the repository monitor if it is running.
    Stop,
}

#[derive(Debug, Subcommand)]
enum WithdrawnCommand {
    /// Show what a withdrawn save changed.
    Show {
        /// Its label, such as w2, or its complete commit ID.
        save: String,
    },
    /// Copy the bytes a withdrawn save gave a file to a new destination.
    Export {
        /// Its label, such as w2, or its complete commit ID.
        save: String,
        /// The file, by its path in the save.
        path: PathBuf,
        /// New file to write; it must not exist.
        destination: PathBuf,
    },
    /// Remove withdrawn saves and release their content.
    Discard {
        /// Labels or complete commit IDs.
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        saves: Vec<String>,
        /// Remove every withdrawn save.
        #[arg(long)]
        all: bool,
    },
}

#[derive(Debug, Subcommand)]
enum StorageCommand {
    /// Convert whole-file storage to compact chunked storage in place.
    Optimize,
}

#[derive(Debug, Subcommand)]
enum VersionCommand {
    /// List live named versions in display order.
    List {
        path: PathBuf,
        /// Include permanently tombstoned labels.
        /// Include removed (tombstoned) versions.
        #[arg(long)]
        all: bool,
    },
    /// Name the current or selected FILE content revision.
    Create {
        path: PathBuf,
        /// File version to name, as listed by `versions`; the latest by default.
        #[arg(long)]
        item_seq: Option<i64>,
        /// Create a major checkpoint; the default is minor.
        /// Make it a major version; minor by default.
        #[arg(long)]
        major: bool,
        /// Optional description.
        #[arg(long)]
        description: Option<String>,
        /// Commit message.
        #[arg(short = 'm', long)]
        message: String,
    },
    /// Replace a named version's description; an empty value clears it.
    SetDescription {
        path: PathBuf,
        version_id: String,
        /// New description; an empty value clears it.
        #[arg(long)]
        description: String,
        /// Commit message.
        #[arg(short = 'm', long)]
        message: String,
    },
    /// Make a named version a major checkpoint.
    Promote {
        path: PathBuf,
        version_id: String,
        /// Commit message.
        #[arg(short = 'm', long)]
        message: String,
    },
    /// Make a named version a minor checkpoint.
    Demote {
        path: PathBuf,
        version_id: String,
        /// Commit message.
        #[arg(short = 'm', long)]
        message: String,
    },
    /// Permanently remove a named label without deleting FILE history.
    Tombstone {
        path: PathBuf,
        version_id: String,
        /// Commit message.
        #[arg(short = 'm', long)]
        message: String,
    },
    /// Restore a live named version's bytes into the working tree.
    Restore { path: PathBuf, version_id: String },
}

/// Stack for the thread that runs a command: Linux's and macOS's default main
/// stack. Windows gives its main thread 1 MiB, which debug builds' async
/// frames outgrow on every command.
const CLI_STACK_BYTES: usize = 8 * 1024 * 1024;

fn main() -> ExitCode {
    let cli = std::thread::Builder::new()
        .name("main".into())
        .stack_size(CLI_STACK_BYTES)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("start the async runtime")
                .block_on(cli_main())
        })
        .expect("start the command thread");
    // A panic was reported by the hook; exit as a panicking main would.
    cli.join().unwrap_or_else(|_| std::process::exit(101))
}

async fn cli_main() -> ExitCode {
    exit_quietly_when_output_is_closed();
    let json_requested = std::env::args_os().any(|argument| argument == "--json");
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            let code = error.exit_code();
            if json_requested && code != 0 {
                eprintln!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "error": {
                            "kind": "USAGE",
                            "message": error.to_string(),
                        }
                    })
                );
            } else {
                let _ = error.print();
            }
            return ExitCode::from(u8::try_from(code).unwrap_or(1));
        }
    };
    let json = cli.json;
    match run(cli).await {
        Ok(code) => code,
        Err((error, integrity_command)) => {
            if json {
                eprintln!("{}", cli_json::error(&error));
            } else {
                eprintln!("synck: {}", visible_lines(&error.to_string()));
            }
            if integrity_command && matches!(error, LocalError::Integrity(_)) {
                ExitCode::from(2)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode, (LocalError, bool)> {
    if let Command::Repository { command } = &cli.command {
        run_portable(command, &cli.lock_token)
            .await
            .map_err(|error| (error, matches!(command, PortableCommand::Verify { .. })))?;
        return Ok(ExitCode::SUCCESS);
    }
    if let Command::Item { command } = &cli.command {
        run_portable_item(command, &cli.lock_token)
            .await
            .map_err(|error| (error, false))?;
        return Ok(ExitCode::SUCCESS);
    }
    if matches!(&cli.command, Command::Instructions) {
        if cli.json {
            print_outcome(
                true,
                json!({"instructions": INSTRUCTIONS}),
                format_args!(""),
            );
        } else {
            print!("{INSTRUCTIONS}");
        }
        return Ok(ExitCode::SUCCESS);
    }
    let align_change_markers = terminal_presentation_enabled();
    let current = std::env::current_dir().map_err(|source| {
        (
            LocalError::Io {
                action: "read current directory",
                path: PathBuf::from("."),
                source,
            },
            false,
        )
    })?;
    if let Command::MonitorServer { root, repo_id } = &cli.command {
        synck_local::run_monitor_server(root, repo_id).map_err(|error| (error, false))?;
        return Ok(ExitCode::SUCCESS);
    }
    if let Command::Init {
        directory,
        author,
        storage_mode,
        ..
    } = &cli.command
    {
        let (repo_id, repairs) = synck_local::portable::init_repository_with_name_repair(
            directory,
            author,
            *storage_mode,
        )
        .await
        .map_err(|error| (error, false))?;
        if !cli.json {
            print_name_repairs(&repairs);
        }
        print_outcome(
            cli.json,
            json!({"repo_id": repo_id, "renamed": repairs}),
            format_args!("initialized Synck repository {repo_id}"),
        );
        return Ok(ExitCode::SUCCESS);
    }
    if matches!(
        &cli.command,
        Command::Ls { .. }
            | Command::Stat { .. }
            | Command::Cat { .. }
            | Command::Tree { .. }
            | Command::Find { .. }
    ) {
        run_remote_read(&cli.command, cli.json).map_err(|error| (error, false))?;
        return Ok(ExitCode::SUCCESS);
    }
    if let Command::Checkout {
        targets,
        include,
        author,
    } = &cli.command
    {
        let invalid = |message: &str| (LocalError::Invalid(message.into()), false);
        let url = targets[0]
            .to_str()
            .filter(|text| text.starts_with("https://") || text.starts_with("http://"));
        if let Some(url) = url {
            let author = author
                .as_deref()
                .ok_or_else(|| invalid("a new checkout needs --author"))?;
            let directory = match &targets[1..] {
                [] => Path::new("."),
                [directory] => directory.as_path(),
                _ => return Err(invalid("checkout URL takes one directory")),
            };
            return server_checkout_cli::checkout(cli.json, url, directory, include, author);
        }
        if !include.is_empty() || author.is_some() {
            return Err(invalid(
                "checkout PATH adds paths to this working tree; --include and --author are for checkout URL",
            ));
        }
    }
    if let Some(root) =
        synck_local::server_checkout::discover(&current).map_err(|error| (error, false))?
    {
        return server_checkout_cli::run(
            cli.command,
            cli.json,
            &root,
            current,
            align_change_markers,
        );
    }
    if let Command::Clone {
        origin,
        destination,
        include,
        author,
        hold,
        on_demand,
    } = &cli.command
    {
        let url = origin
            .to_str()
            .filter(|text| text.starts_with("https://") || text.starts_with("http://"));
        let repository = match url {
            Some(url) => {
                let token = std::env::var("SYNCK_TOKEN").map_err(|_| {
                    (
                        LocalError::Invalid("give the server token in SYNCK_TOKEN".into()),
                        false,
                    )
                })?;
                let author = author.as_deref().ok_or_else(|| {
                    (
                        LocalError::Invalid("an HTTPS clone needs --author".into()),
                        false,
                    )
                })?;
                if *on_demand {
                    synck_local::clone_remote_on_demand(
                        url,
                        &token,
                        destination,
                        author,
                        include,
                        *hold,
                    )
                    .await
                } else {
                    synck_local::clone_remote(url, &token, destination, author, include, *hold)
                        .await
                }
            }
            None if *on_demand => Err(LocalError::Invalid(
                "--on-demand requires a sync server URL".into(),
            )),
            None => {
                synck_local::clone_repository(
                    origin,
                    destination,
                    author.as_deref(),
                    include,
                    *hold,
                )
                .await
            }
        }
        .map_err(|error| (error, false))?;
        print_outcome(
            cli.json,
            json!({
                "repo_id": repository.repository_id(),
                "path": repository.repository_root(),
                "checkout_paths": repository.checkout_paths(),
                "hold": hold,
            }),
            format_args!(
                "cloned {} into {}",
                origin.display(),
                plain_path(repository.repository_root())
            ),
        );
        return Ok(ExitCode::SUCCESS);
    }
    if matches!(
        cli.command,
        Command::Storage {
            command: Some(StorageCommand::Optimize)
        }
    ) && let Some(changed) = synck_local::portable::optimize_complete_repository(&current)
        .await
        .map_err(|error| (error, false))?
    {
        print_optimized(cli.json, changed);
        return Ok(ExitCode::SUCCESS);
    }
    if matches!(
        cli.command,
        Command::Fsck {
            rebuild_state_index: false
        }
    ) && let Some(report) =
        open_waiting_async(|| synck_local::portable::verify_complete_repository(&current))
            .await
            .map_err(|error| (error, true))?
    {
        print_verification(cli.json, &report).map_err(|error| (error, true))?;
        return Ok(ExitCode::SUCCESS);
    }
    let integrity_command = matches!(cli.command, Command::Fsck { .. });
    let mut repository = open_waiting_async(|| Repository::discover_complete(&current))
        .await
        .map_err(|error| (error, integrity_command))?;
    repository
        .set_agent_lock_tokens(&cli.lock_token)
        .map_err(|e| (e, false))?;
    if uses_worktree(&cli.command)
        && let Ok(executable) = std::env::current_exe()
    {
        let _ = repository.start_monitor(&executable);
    }
    let sends = repository.sends_at_once() && makes_commits(&cli.command);
    let code = run_checkout(cli, &mut repository, current, align_change_markers).await?;
    if sends
        && repository
            .held_commits()
            .await
            .map_err(|error| (error, false))?
            .is_some_and(|held| !held.is_empty())
    {
        // The commit stands here either way; what was not sent stays held.
        if let Err(error) = repository.push().await {
            eprintln!(
                "synck: held here, not sent: {}",
                visible_lines(&error.to_string())
            );
        }
    }
    Ok(code)
}

/// Commands that may add commits, which an HTTPS clone sends at once.
fn makes_commits(command: &Command) -> bool {
    matches!(
        command,
        Command::Commit { .. }
            | Command::Revert { .. }
            | Command::Mv { .. }
            | Command::Recover { .. }
            | Command::Duplicate { .. }
            | Command::Adopt { .. }
            | Command::Version { .. }
    )
}

async fn run_checkout(
    cli: Cli,
    repository: &mut Repository,
    current: PathBuf,
    align_change_markers: bool,
) -> Result<ExitCode, (LocalError, bool)> {
    let json = cli.json;
    // Separate poll frames keep handler temporaries off the dispatcher's stack.
    // A single large async match overflows the Windows main stack in debug builds.
    match cli.command {
        Command::Lock { command } => async {
            let value = match command {
                LockCommand::Acquire { paths, owner, ttl } => {
                    let lease = repository.acquire_agent_locks(&current, &paths, &owner, ttl).await?;
                    json!({"token":lease.token,"locks":lease.locks})
                }
                LockCommand::Renew { token, ttl } => {
                    repository.renew_agent_locks(&token, ttl)?;
                    json!({"renewed":true})
                }
                LockCommand::Release { token } => json!({"released":repository.release_agent_locks(&token)?}),
                LockCommand::List => json!({"locks":repository.agent_locks()?}),
                LockCommand::Break { paths } => json!({"released":repository.break_agent_locks(&current, &paths)?}),
            };
            println!("{}", json!({"schema_version":cli_json::SCHEMA_VERSION,"result":value}));
            Ok::<_, LocalError>(ExitCode::SUCCESS)
        }
        .await.map_err(|error| (error, false)),
        Command::Repository { .. } | Command::Item { .. } => unreachable!(),
        Command::MonitorServer { .. } => unreachable!(),
        Command::Instructions => unreachable!(),
        Command::Init { .. } | Command::Clone { .. } => unreachable!(),
        Command::Ls { .. }
        | Command::Stat { .. }
        | Command::Cat { .. }
        | Command::Tree { .. }
        | Command::Find { .. } => unreachable!(),
        Command::Info => async {
            let info = repository.info();
            let held = repository.held_commits().await.map_err(|error| (error, false))?;
            let head = repository
                .log(Some(1))
                .await
                .map_err(|error| (error, false))?
                .into_iter()
                .next();
            if json {
                let mut value = json!({
                    "schema_version": cli_json::SCHEMA_VERSION,
                    "root": info.root.display().to_string(),
                    "format_version": info.format_version,
                    "repo_id": info.repo_id,
                    "author": info.author,
                    "head": head.as_ref().map(|commit| json!({
                        "repo_seq": commit.repo_seq,
                        "commit_id": commit.commit_id,
                    })),
                });
                if let Some(origin) = &info.origin {
                    value["origin"] = json!(origin);
                }
                if let Some(held) = &held {
                    value["held_commits"] = json!(held);
                }
                println!("{value}");
            } else {
                println!("{}", role(&info, held.as_deref()));
                println!("root {}", info.root.display());
                println!("format_version {}", info.format_version);
                println!("repo_id {}", info.repo_id);
                println!("author {}", visible(&info.author));
                if let Some(commit) = head {
                    println!("head_repo_seq {}", commit.repo_seq);
                    println!("head_commit_id {}", commit.commit_id);
                } else {
                    println!("head none");
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Context => async {
            let info = repository.info();
            let recent_commits = repository
                .log(Some(CONTEXT_COMMIT_LIMIT))
                .await
                .map_err(|error| (error, false))?;
            let mut changes = repository.status().await.map_err(|error| (error, false))?;
            let changes_total = changes.len();
            changes.truncate(CONTEXT_CHANGE_LIMIT);
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "repository": {
                            "root": info.root.display().to_string(),
                            "format_version": info.format_version,
                            "repo_id": info.repo_id,
                            "author": info.author,
                            "head": recent_commits.first().map(|commit| json!({
                                "repo_seq": commit.repo_seq,
                                "commit_id": commit.commit_id,
                            })),
                        },
                        "working_tree": {
                            "clean": changes_total == 0,
                            "changes": changes.iter().map(cli_json::change).collect::<Vec<_>>(),
                            "changes_total": changes_total,
                            "changes_shown": changes.len(),
                            "changes_truncated": changes.len() < changes_total,
                        },
                        "recent_commits": recent_commits
                            .iter()
                            .map(cli_json::log_metadata)
                            .collect::<Vec<_>>(),
                    })
                );
            } else {
                print_context(
                    &info,
                    &recent_commits,
                    &changes,
                    changes_total,
                    align_change_markers,
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Config { command } => async {
            match command {
                ConfigCommand::Author => {
                    let author = repository.info().author;
                    if json {
                        println!(
                            "{}",
                            json!({
                                "schema_version": cli_json::SCHEMA_VERSION,
                                "author": author,
                            })
                        );
                    } else {
                        println!("author {}", visible(&author));
                    }
                }
                ConfigCommand::SetAuthor { author } => {
                    repository
                        .set_author(&author)
                        .map_err(|error| (error, false))?;
                    if json {
                        println!(
                            "{}",
                            json!({
                                "schema_version": cli_json::SCHEMA_VERSION,
                                "author": author,
                            })
                        );
                    } else {
                        println!("author {}", visible(&author));
                    }
                }
                ConfigCommand::HiddenFiles => {
                    let mode = repository.hidden_files_mode().as_str();
                    if json {
                        println!(
                            "{}",
                            json!({
                                "schema_version": cli_json::SCHEMA_VERSION,
                                "hidden_files": mode,
                            })
                        );
                    } else {
                        println!("hidden-files {mode}");
                    }
                }
                ConfigCommand::SetHiddenFiles { mode } => {
                    let mode = HiddenFilesMode::from(mode);
                    repository
                        .set_hidden_files_mode(mode)
                        .map_err(|error| (error, false))?;
                    if json {
                        println!(
                            "{}",
                            json!({
                                "schema_version": cli_json::SCHEMA_VERSION,
                                "hidden_files": mode.as_str(),
                            })
                        );
                    } else {
                        println!("hidden-files {}", mode.as_str());
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Status => async {
            let (changes, warnings) = repository.status_with_path_warnings().await.map_err(|error| (error, false))?;
            let held = repository.held_commits().await.map_err(|error| (error, false))?;
            let info = repository.info();
            // An HTTPS clone's leases are on the server; status works offline.
            let reservations = match repository.agent_locks() {
                Err(LocalError::Unreachable(_)) => Vec::new(),
                result => result.map_err(|error| (error, false))?,
            };
            let conflicts = repository.conflicts().map_err(|error| (error, false))?;
            let skipped = repository.skipped_entries().map_err(|error| (error, false))?;
            let withdrawn = repository.withdrawn().map_err(|error| (error, false))?.len();
            print_path_warnings(&warnings);
            if json {
                let mut status = status_json(&changes);
                if !skipped.is_empty() {
                    status["skipped"] = json!(skipped);
                }
                if let Some(origin) = &info.origin {
                    status["origin"] = json!(origin);
                }
                if let Some(held) = held {
                    status["held_commits"] = json!(held);
                }
                if !reservations.is_empty() {
                    status["reservations"] = json!(reservations);
                }
                if !conflicts.is_empty() {
                    status["conflicts"] = json!(conflicts);
                }
                if withdrawn != 0 {
                    status["withdrawn"] = json!(withdrawn);
                }
                println!("{status}");
            } else {
                if info.origin.is_some() {
                    println!("{}", role(&info, held.as_deref()));
                }
                print_status(&changes, align_change_markers);
                print_skipped(&skipped);
                for conflict in &conflicts {
                    match &conflict.theirs {
                        Some(theirs) => println!(
                            "conflict: {} (the repository's version is {}); synck resolve when done",
                            visible(&conflict.path),
                            visible(theirs)
                        ),
                        None => println!("conflict: {}; synck resolve when done", visible(&conflict.path)),
                    }
                }
                match withdrawn {
                    0 => {}
                    1 => println!("1 withdrawn save; synck withdrawn lists it"),
                    count => println!("{count} withdrawn saves; synck withdrawn lists them"),
                }
                let now = chrono::Utc::now().timestamp();
                for lock in &reservations {
                    let until = chrono::DateTime::from_timestamp(lock.expires_at, 0)
                        .map(|time| time.to_rfc3339())
                        .unwrap_or_default();
                    if lock.expires_at > now {
                        println!("reserved by {} until {until}: {}", visible(&lock.owner), visible(&lock.path));
                    } else {
                        println!("reservation by {} expired {until}: {}", visible(&lock.owner), visible(&lock.path));
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Monitor { command } => async {
            let status = match command {
                MonitorCommand::Start => {
                    let executable = std::env::current_exe().map_err(|source| {
                        (
                            LocalError::Io {
                                action: "resolve synck executable",
                                path: PathBuf::from("synck"),
                                source,
                            },
                            false,
                        )
                    })?;
                    repository
                        .start_monitor(&executable)
                        .map_err(|error| (error, false))?
                }
                MonitorCommand::Status => repository.monitor_status(),
                MonitorCommand::Stop => {
                    repository.stop_monitor().map_err(|error| (error, false))?
                }
            };
            print_monitor_status(&status, json);
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Commit { dry_run: true, .. } => Err((
            LocalError::Invalid("--dry-run is for server checkouts; synck status shows what a commit takes".into()),
            false,
        )),
        Command::Commit { message, paths, .. } => async {
                // Non-portable names are renamed and the commit retried. Checking
                // first would scan the checkout twice on every commit.
                let mut repairs = Vec::new();
                let outcome = match repository
                    .commit_selected(&current, &paths, message.as_deref())
                    .await
                {
                    Err(LocalError::NonPortableNames(_)) => {
                        let remapped;
                        (repairs, remapped) = repository
                            .fix_names_and_remap_paths(&current, &paths)
                            .await
                            .map_err(|error| (error, false))?;
                        if !json {
                            print_name_repairs(&repairs);
                        }
                        repository
                            .commit_selected(repository.repository_root(), &remapped, message.as_deref())
                            .await
                    }
                    outcome => outcome,
                }
                .map_err(|error| (error, false))?;
                let skipped = repository.skipped_entries().map_err(|error| (error, false))?;
                if json {
                    let commit_id = match &outcome {
                        CommitOutcome::Clean => None,
                        CommitOutcome::Committed(commit_id) => Some(commit_id),
                    };
                    let mut result = json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "commit_id": commit_id,
                    });
                    if !repairs.is_empty() { result["renamed"] = json!(repairs); }
                    if !skipped.is_empty() { result["skipped"] = json!(skipped); }
                    println!("{result}");
                } else {
                    print_skipped(&skipped);
                    match outcome {
                        CommitOutcome::Clean => println!("nothing to commit"),
                        CommitOutcome::Committed(commit_id) => println!("committed {commit_id}"),
                    }
                }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Revert { revision, message } => async {
            let commit_id = repository
                .revert(&revision, &message)
                .await
                .map_err(|error| (error, false))?;
            print_committed(json, &commit_id);
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Mv {
            source,
            destination,
            message,
        } => async {
            let commit_id = repository
                .move_path(&current, &source, &destination, &message)
                .await
                .map_err(|error| (error, false))?;
            print_committed(json, &commit_id);
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Log {
            limit,
            oneline,
            events,
        } => async {
            // Held commits are proposals: their place in the history is not settled.
            let held: std::collections::HashSet<String> = repository
                .held_commits()
                .await
                .map_err(|error| (error, false))?
                .unwrap_or_default()
                .into_iter()
                .collect();
            let mark = |mut value: serde_json::Value, commit_id: &str| {
                if held.contains(commit_id) {
                    value["held"] = json!(true);
                }
                value
            };
            if events {
                let commits = repository
                    .detailed_event_log(limit)
                    .await
                    .map_err(|error| (error, false))?;
                if json {
                    println!(
                        "{}",
                        json!({
                            "schema_version": cli_json::SCHEMA_VERSION,
                            "commits": commits
                                .iter()
                                .map(|entry| mark(cli_json::detailed_event_log_entry(entry), &entry.entry.commit.commit_id))
                                .collect::<Vec<_>>(),
                        })
                    );
                } else {
                    for (index, entry) in commits.iter().enumerate() {
                        if index != 0 {
                            println!();
                        }
                        print_detailed_event_log_entry(entry, held.contains(&entry.entry.commit.commit_id));
                    }
                }
            } else if oneline {
                let commits = repository
                    .log(limit)
                    .await
                    .map_err(|error| (error, false))?;
                if json {
                    println!(
                        "{}",
                        json!({
                            "schema_version": cli_json::SCHEMA_VERSION,
                            "commits": commits
                                .iter()
                                .map(|commit| mark(cli_json::log_metadata(commit), &commit.commit_id))
                                .collect::<Vec<_>>(),
                        })
                    );
                    return Ok(ExitCode::SUCCESS);
                }
                for commit in commits {
                    let created_at = commit
                        .created_at
                        .with_timezone(&chrono::Local)
                        .format("%Y-%m-%d %H:%M %:z")
                        .to_string();
                    let sequence = styled(COMMIT_STYLE, &sequence_label(&commit, held.contains(&commit.commit_id)));
                    let mut header = format!("{sequence} | {created_at} | {}", visible(&commit.author));
                    if let Some(message) = commit.message.as_deref() {
                        header.push_str(" | ");
                        header.push_str(&one_line_message(message));
                    }
                    anstream::println!("{header}");
                }
            } else {
                let commits = repository
                    .detailed_log(limit)
                    .await
                    .map_err(|error| (error, false))?;
                if json {
                    println!(
                        "{}",
                        json!({
                            "schema_version": cli_json::SCHEMA_VERSION,
                            "commits": commits
                                .iter()
                                .map(|entry| mark(cli_json::detailed_log_entry(entry), &entry.commit.commit_id))
                                .collect::<Vec<_>>(),
                        })
                    );
                } else {
                    for (index, entry) in commits.iter().enumerate() {
                        if index != 0 {
                            println!();
                        }
                        print_detailed_log_entry(entry, align_change_markers, held.contains(&entry.commit.commit_id));
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Show { revision, events } => async {
            if events {
                let commit = repository
                    .show_events(&revision)
                    .await
                    .map_err(|error| (error, false))?;
                if json {
                    println!(
                        "{}",
                        json!({
                            "schema_version": cli_json::SCHEMA_VERSION,
                            "commit": cli_json::event_history_commit(&commit),
                        })
                    );
                } else {
                    print_event_history_commit(&commit);
                }
            } else {
                let commit = repository
                    .show(&revision)
                    .await
                    .map_err(|error| (error, false))?;
                if json {
                    println!(
                        "{}",
                        json!({
                            "schema_version": cli_json::SCHEMA_VERSION,
                            "commit": cli_json::history_commit(&commit),
                        })
                    );
                } else {
                    print_history_commit(&commit, align_change_markers);
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::CatEvent { revision, index } => async {
            let (envelope, event) = repository
                .cat_event(&revision, index)
                .await
                .map_err(|error| (error, false))?;
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "envelope_hex": hex::encode(&envelope),
                        "event": event,
                    })
                );
            } else {
                println!("{}", hex::encode(&envelope));
                println!("{event:#}");
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::History { path } => async {
            let commits = repository
                .history(&current, &path)
                .await
                .map_err(|error| (error, false))?;
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "commits": commits.iter().map(cli_json::history_commit).collect::<Vec<_>>(),
                    })
                );
            } else {
                for commit in commits {
                    print_history_commit(&commit, align_change_markers);
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Compare { from, to } => async {
            let comparison = repository
                .compare(&from, &to)
                .await
                .map_err(|error| (error, false))?;
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "from": {
                            "repo_seq": comparison.from.repo_seq,
                            "commit_id": comparison.from.commit_id,
                        },
                        "to": {
                            "repo_seq": comparison.to.repo_seq,
                            "commit_id": comparison.to.commit_id,
                        },
                        "changes": comparison
                            .changes
                            .iter()
                            .map(cli_json::change)
                            .collect::<Vec<_>>(),
                    })
                );
            } else {
                print_changes(&comparison.changes, align_change_markers);
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Diff { revisions } => async {
            let entries = match revisions.as_slice() {
                [] => repository.diff_worktree().await,
                [from, to] => repository.diff_revisions(from, to).await,
                [_] => Err(LocalError::Invalid(
                    "synck diff requires either zero or two revisions".to_string(),
                )),
                _ => unreachable!("clap limits diff to two revisions"),
            }
            .map_err(|error| (error, false))?;
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "entries": entries.iter().map(cli_json::text_diff_entry).collect::<Vec<_>>(),
                    })
                );
            } else {
                for entry in &entries {
                    print_text_diff(entry);
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Deleted => async {
            let items = repository.deleted().await.map_err(|error| (error, false))?;
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "items": items.iter().map(cli_json::deleted_entry).collect::<Vec<_>>(),
                    })
                );
            } else {
                for item in items {
                    println!(
                        "{} {} {} {} {} {}",
                        item.item_id,
                        item.item_type,
                        item.repo_seq,
                        item.commit_id,
                        item.deleted_at.to_rfc3339(),
                        visible(&item.path)
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Withdrawn { command } => async {
            match command {
                None => {
                    let saves = repository.withdrawn()?;
                    if json {
                        println!(
                            "{}",
                            json!({
                                "schema_version": cli_json::SCHEMA_VERSION,
                                "withdrawn": saves.iter().map(cli_json::withdrawn_save).collect::<Vec<_>>(),
                            })
                        );
                    }
                    for save in saves.iter().filter(|_| !json) {
                        let saved_at = save.saved_at.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M %:z");
                        let mut line = format!(
                            "{} | {saved_at} | {}",
                            styled(COMMIT_STYLE, &save.name()),
                            visible(&save.metadata.author_id)
                        );
                        if let Some(message) = save.metadata.message.as_deref() {
                            line.push_str(" | ");
                            line.push_str(&one_line_message(message));
                        }
                        let paths: Vec<&str> = save.changes.iter().map(|change| change.path.as_str()).collect();
                        line.push_str(&format!(
                            " | {} | expires {}",
                            visible(&paths.join(", ")),
                            save.expires_at().with_timezone(&chrono::Local).format("%Y-%m-%d")
                        ));
                        anstream::println!("{line}");
                    }
                }
                Some(WithdrawnCommand::Show { save }) => {
                    let save = repository.withdrawn_save(&save)?;
                    if json {
                        println!(
                            "{}",
                            json!({"schema_version": cli_json::SCHEMA_VERSION, "withdrawn": cli_json::withdrawn_save(&save)})
                        );
                    } else {
                        println!(
                            "{} {} {} {} {}",
                            save.name(),
                            save.commit_id,
                            save.saved_at.to_rfc3339(),
                            visible(&save.metadata.author_id),
                            visible_lines(save.metadata.message.as_deref().unwrap_or(""))
                        );
                        println!(
                            "withdrawn {}, kept until {}",
                            save.withdrawn_at.to_rfc3339(),
                            save.expires_at().to_rfc3339()
                        );
                        print_changes(&save.changes, align_change_markers);
                    }
                }
                Some(WithdrawnCommand::Export { save, path, destination }) => {
                    repository.export_withdrawn(&current, &save, &path, &destination).await?;
                    print_outcome(
                        json,
                        json!({"exported": path, "withdrawn": save, "destination": destination}),
                        format_args!("exported {} from {save} to {}", path.display(), destination.display()),
                    );
                }
                Some(WithdrawnCommand::Discard { saves, all }) => {
                    let discarded = repository.discard_withdrawn(&saves, all).await?;
                    print_outcome(
                        json,
                        json!({"discarded": discarded}),
                        format_args!(
                            "{}",
                            if discarded.is_empty() {
                                "nothing to discard".to_string()
                            } else {
                                format!("discarded {}", discarded.join(", "))
                            }
                        ),
                    );
                }
            }
            Ok::<_, LocalError>(ExitCode::SUCCESS)
        }
        .await
        .map_err(|error| (error, false)),
        Command::Recover { item_id, message } => async {
            let commit_id = repository
                .recover_item(&item_id, &message)
                .await
                .map_err(|error| (error, false))?;
            print_committed(json, &commit_id);
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Versions { path } => async {
            let versions = repository
                .versions(&current, &path)
                .await
                .map_err(|error| (error, false))?;
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "versions": versions.iter().map(cli_json::version_entry).collect::<Vec<_>>(),
                    })
                );
            } else {
                for version in versions {
                    println!(
                        "{} {} {} {} {}",
                        version.item_seq,
                        version.commit_id,
                        version.created_at.to_rfc3339(),
                        version.blob_id,
                        version.size
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Version { command } => async {
            match command {
                VersionCommand::List { path, all } => {
                    let versions = repository
                        .named_versions(&current, &path, all)
                        .await
                        .map_err(|error| (error, false))?;
                    if json {
                        println!(
                            "{}",
                            json!({
                                "schema_version": cli_json::SCHEMA_VERSION,
                                "versions": versions
                                    .iter()
                                    .map(cli_json::named_version_entry)
                                    .collect::<Vec<_>>(),
                            })
                        );
                    } else {
                        for version in versions {
                            println!(
                                "{} {} {} {} {} {} {} {} {} {} {}",
                                visible(version.label.as_deref().unwrap_or("-")),
                                version.version_id,
                                version.lifecycle_state,
                                version.kind,
                                version.label_source,
                                version.source_item_seq,
                                version.version_set_seq,
                                version.created_at.to_rfc3339(),
                                version.blob_id,
                                version.size,
                                visible(version.description.as_deref().unwrap_or("-"))
                            );
                        }
                    }
                }
                VersionCommand::Create {
                    path,
                    item_seq,
                    major,
                    description,
                    message,
                } => {
                    let commit_id = repository
                        .create_named_version(
                            &current,
                            &path,
                            item_seq,
                            if major { "MAJOR" } else { "MINOR" },
                            description.as_deref(),
                            &message,
                        )
                        .await
                        .map_err(|error| (error, false))?;
                    print_committed(json, &commit_id);
                }
                VersionCommand::SetDescription {
                    path,
                    version_id,
                    description,
                    message,
                } => {
                    let commit_id = repository
                        .set_named_version_description(
                            &current,
                            &path,
                            &version_id,
                            &description,
                            &message,
                        )
                        .await
                        .map_err(|error| (error, false))?;
                    print_committed(json, &commit_id);
                }
                VersionCommand::Promote {
                    path,
                    version_id,
                    message,
                } => {
                    let commit_id = repository
                        .set_named_version_kind(&current, &path, &version_id, "MAJOR", &message)
                        .await
                        .map_err(|error| (error, false))?;
                    print_committed(json, &commit_id);
                }
                VersionCommand::Demote {
                    path,
                    version_id,
                    message,
                } => {
                    let commit_id = repository
                        .set_named_version_kind(&current, &path, &version_id, "MINOR", &message)
                        .await
                        .map_err(|error| (error, false))?;
                    print_committed(json, &commit_id);
                }
                VersionCommand::Tombstone {
                    path,
                    version_id,
                    message,
                } => {
                    let commit_id = repository
                        .tombstone_named_version(&current, &path, &version_id, &message)
                        .await
                        .map_err(|error| (error, false))?;
                    print_committed(json, &commit_id);
                }
                VersionCommand::Restore { path, version_id } => {
                    repository
                        .restore_named_version(&current, &path, &version_id)
                        .await
                        .map_err(|error| (error, false))?;
                    print_outcome(
                        json,
                        json!({"restored": path, "version_id": version_id}),
                        format_args!("restored {} from named version {version_id}", path.display()),
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Restore { path, item_seq } => async {
            repository
                .restore(&current, &path, item_seq)
                .await
                .map_err(|error| (error, false))?;
            print_outcome(
                json,
                json!({"restored": path, "item_seq": item_seq}),
                format_args!("restored {}", path.display()),
            );
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Pull { include } => async {
            let outcome = repository.pull().await.map_err(|error| (error, false))?;
            if !include.is_empty() {
                repository
                    .set_checkout_paths(&include)
                    .await
                    .map_err(|error| (error, false))?;
            }
            print_outcome(
                json,
                json!({
                    "from_repo_seq": outcome.from_repo_seq,
                    "to_repo_seq": outcome.to_repo_seq,
                    "updated": outcome.updated,
                    "removed": outcome.removed,
                    "conflicts": outcome.conflicts,
                    "unwound": outcome.unwound,
                    "withdrawn": outcome.withdrawn,
                    "checkout_paths": repository.checkout_paths(),
                }),
                format_args!(
                    "{}",
                    if outcome.from_repo_seq == outcome.to_repo_seq {
                        "already up to date".to_string()
                    } else {
                        format!(
                            "updated {} and removed {} paths to sequence {}",
                            outcome.updated.len(),
                            outcome.removed.len(),
                            outcome.to_repo_seq
                        )
                    }
                ),
            );
            if !json && !outcome.withdrawn.is_empty() && outcome.unwound.is_empty() {
                println!(
                    "withdrawn as {} (synck withdrawn lists them) to install imported no-op history. Their changes are back in the working files",
                    outcome.withdrawn.join(", ")
                );
            } else if !json && !outcome.unwound.is_empty() {
                println!(
                    "held commits changed {}, which the repository changed too; withdrawn as {} (synck withdrawn lists them) and their changes are back in the working files, merged with the repository's: check them, then commit and push",
                    visible(&outcome.unwound.join(", ")),
                    outcome.withdrawn.join(", ")
                );
            }
            if !json && !outcome.conflicts.is_empty() {
                println!(
                    "conflicts in {}; edit them, then run synck resolve with their paths",
                    visible(&outcome.conflicts.join(", "))
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Resolve { paths } => async {
            let resolved = repository
                .resolve(&current, &paths)
                .map_err(|error| (error, false))?;
            print_outcome(
                json,
                json!({"resolved": resolved}),
                format_args!("resolved {}", visible(&resolved.join(", "))),
            );
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Duplicate { source, destination, message } => async {
            let outcome = repository
                .duplicate_path(&current, &source, &destination, message.as_deref())
                .await
                .map_err(|error| (error, false))?;
            match outcome {
                CommitOutcome::Committed(commit_id) => print_committed(json, &commit_id),
                CommitOutcome::Clean => print_outcome(
                    json,
                    json!({"commit_id": null}),
                    format_args!("nothing to commit: the copies are ignored"),
                ),
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Adopt { alternative, original, message } => async {
            let outcome = repository
                .adopt(&current, &alternative, &original, message.as_deref())
                .await
                .map_err(|error| (error, false))?;
            match outcome {
                CommitOutcome::Committed(commit_id) => print_committed(json, &commit_id),
                CommitOutcome::Clean => print_outcome(
                    json,
                    json!({"commit_id": null}),
                    format_args!("the original already matches the alternative"),
                ),
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Push { dry_run: true } => async {
            let held = repository.held_commits().await.map_err(|error| (error, false))?.unwrap_or_default();
            print_outcome(
                json,
                json!({"held_commits": held}),
                format_args!("would push {} commits{}{}", held.len(), if held.is_empty() { "" } else { ": " }, held.join(", ")),
            );
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Edit { path, old, new, all } => async {
            let root = repository.repository_root().to_path_buf();
            let display = synck_local::server_checkout::repository_path(&root, &current, &path)
                .map_err(|error| (error, false))?;
            if let Some(paths) = repository.checkout_paths()
                && !paths.iter().any(|root| display == *root || display.starts_with(&format!("{root}/")))
            {
                let paths = paths.iter().cloned().chain([display.clone()]).collect::<Vec<_>>();
                repository
                    .set_checkout_paths(&paths)
                    .await
                    .map_err(|error| (error, false))?;
            }
            let replaced = synck_local::server_checkout::edit_text(&root, &display, &old, &new, all)
                .map_err(|error| (error, false))?;
            print_outcome(
                json,
                json!({"edited": path, "replaced": replaced}),
                format_args!("edited {} ({replaced} replaced)", path.display()),
            );
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Checkout { targets, .. } => async {
            let added = repository_paths(&targets).map_err(|error| (error, false))?;
            if let Some(paths) = repository.checkout_paths() {
                let paths = paths.iter().chain(&added).cloned().collect::<Vec<_>>();
                repository
                    .set_checkout_paths(&paths)
                    .await
                    .map_err(|error| (error, false))?;
            }
            print_outcome(
                json,
                json!({"checkout_paths": repository.checkout_paths()}),
                format_args!("checked out {}", visible(&added.join(", "))),
            );
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Fetch { .. } => Err((
            LocalError::Invalid(
                "synck fetch runs in a server checkout; in a clone, synck pull brings in the server's commits"
                    .into(),
            ),
            false,
        )),
        Command::Push { .. } => async {
            let outcome = repository.push().await.map_err(|error| (error, false))?;
            print_outcome(
                json,
                json!({"pushed": outcome.pushed}),
                format_args!("pushed {} commits", outcome.pushed.len()),
            );
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::RestoreTree { revision } => async {
            let restored = repository
                .restore_worktree(revision.as_deref())
                .await
                .map_err(|error| (error, false))?;
            print_outcome(
                json,
                json!({"restored": restored}),
                format_args!(
                    "{}",
                    if restored {
                        "restored working tree"
                    } else {
                        "nothing to restore"
                    }
                ),
            );
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Export {
            path,
            destination,
            item_seq,
            base,
        } => async {
            if base {
                repository.export_base(&current, &path, &destination).await
            } else {
                repository
                    .export(&current, &path, &destination, item_seq)
                    .await
            }
            .map_err(|error| (error, false))?;
            print_outcome(
                json,
                json!({"exported": path, "item_seq": item_seq, "destination": destination}),
                format_args!("exported {} to {}", path.display(), destination.display()),
            );
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::ExportTree {
            revision,
            destination,
            folder,
        } => async {
            repository
                .export_tree(&current, &revision, folder.as_deref(), &destination)
                .await
                .map_err(|error| (error, false))?;
            print_outcome(
                json,
                json!({"revision": revision, "folder": folder, "destination": destination}),
                format_args!("exported {revision} to {}", destination.display()),
            );
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Fsck {
            rebuild_state_index,
        } => async {
            if rebuild_state_index {
                repository
                    .rebuild_state_index()
                    .await
                    .map_err(|error| (error, true))?;
            }
            if repository.checkout_paths().is_some() {
                let report = repository
                    .verify_complete()
                    .await
                    .map_err(|error| (error, true))?;
                print_verification(json, &report).map_err(|error| (error, true))?;
                return Ok(ExitCode::SUCCESS);
            }
            let report = repository.fsck().await.map_err(|error| (error, true))?;
            for notice in &report.notices {
                eprintln!("fsck: notice: {}", visible_lines(&notice.to_string()));
            }
            let finding_count = report.len();
            let findings_omitted = report.findings_omitted;
            let findings = report.findings;
            if json {
                println!(
                    "{}",
                    json!({
                        "schema_version": cli_json::SCHEMA_VERSION,
                        "ok": finding_count == 0,
                        "findings": findings,
                        "findings_omitted": findings_omitted,
                    })
                );
                if finding_count != 0 {
                    return Ok(ExitCode::from(2));
                }
            } else if findings.is_empty() {
                println!("fsck ok");
            } else {
                for finding in &findings {
                    eprintln!("fsck: {}", visible_lines(&finding.to_string()));
                }
                if findings_omitted != 0 {
                    eprintln!("fsck: {findings_omitted} additional finding(s) omitted");
                }
                eprintln!("fsck: {finding_count} finding(s)");
                return Ok(ExitCode::from(2));
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Storage { command } => async {
            match command {
                None => {
                    let report = repository
                        .storage_report()
                        .await
                        .map_err(|error| (error, false))?;
                    if json {
                        println!(
                            "{}",
                            json!({
                                "schema_version": cli_json::SCHEMA_VERSION,
                                "referenced_objects": report.referenced_objects,
                                "referenced_bytes": report.referenced_bytes,
                                "unreachable_objects": report.unreachable_objects,
                                "unreachable_bytes": report.unreachable_bytes,
                            })
                        );
                    } else {
                        println!("referenced_objects {}", report.referenced_objects);
                        println!("referenced_bytes {}", report.referenced_bytes);
                        println!("unreachable_objects {}", report.unreachable_objects);
                        println!("unreachable_bytes {}", report.unreachable_bytes);
                    }
                }
                Some(StorageCommand::Optimize) => {
                    let changed = repository
                        .optimize_storage()
                        .await
                        .map_err(|error| (error, false))?;
                    print_optimized(json, changed);
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
        Command::Gc => async {
            let report = repository.gc().await.map_err(|error| (error, false))?;
            print_outcome(
                json,
                json!({
                    "removed_objects": report.removed_objects,
                    "removed_bytes": report.removed_bytes,
                    "expired_withdrawn": report.expired_withdrawn,
                }),
                format_args!(
                    "removed_objects {}\nremoved_bytes {}",
                    report.removed_objects, report.removed_bytes
                ),
            );
            if !json && !report.expired_withdrawn.is_empty() {
                println!("expired withdrawn saves {}", report.expired_withdrawn.join(", "));
            }
            Ok(ExitCode::SUCCESS)
        }
        .await,
    }
}

fn parse_copy_part(value: &str) -> Result<synck_local::portable::CopyPart, String> {
    match value {
        "history" => Ok(synck_local::portable::CopyPart::History),
        "objects" => Ok(synck_local::portable::CopyPart::Objects),
        _ => Err("expected history or objects".into()),
    }
}

fn parse_storage_mode(value: &str) -> Result<synck_local::StorageMode, String> {
    match value {
        "WHOLE_FILE" => Ok(synck_local::StorageMode::WholeFile),
        "CHUNKED" => Ok(synck_local::StorageMode::Chunked),
        _ => Err("storage mode must be WHOLE_FILE or CHUNKED".into()),
    }
}

/// Prints a command's outcome: under `--json` one versioned document holding
/// `fields`, otherwise `text`.
/// `ls`, `stat`, `cat`, `tree` and `find` against a sync server.
fn run_remote_read(command: &Command, json: bool) -> synck_local::Result<()> {
    use synck_local::remote_read::{Content, RemoteEntry, RemoteRepository, split_url};
    let url = match command {
        Command::Ls { url, .. }
        | Command::Stat { url }
        | Command::Cat { url }
        | Command::Tree { url }
        | Command::Find { url, .. } => url,
        _ => unreachable!("not a remote read"),
    };
    let token = std::env::var("SYNCK_TOKEN")
        .map_err(|_| LocalError::Invalid("give the server token in SYNCK_TOKEN".into()))?;
    let (repository_url, path) = split_url(url)?;
    let repository = RemoteRepository::open(&repository_url, &token)?;
    let entry = repository.entry(&path)?;
    let folder = |entry: &Option<RemoteEntry>| -> synck_local::Result<()> {
        match entry {
            Some(entry) if !entry.is_folder() => Err(LocalError::Invalid(format!(
                "{} is not a folder",
                entry.path
            ))),
            _ => Ok(()),
        }
    };
    let long_line = |entry: &RemoteEntry| {
        format!(
            "{:<8} {:>12} {} {:<16} {}{}",
            entry.state.item_type,
            entry
                .size()
                .map_or("-".to_string(), |size| size.to_string()),
            entry.state.changed_at.format("%Y-%m-%d %H:%M"),
            entry.state.changed_by,
            entry.name(),
            if entry.is_folder() { "/" } else { "" }
        )
    };
    let short = |entry: &RemoteEntry| {
        format!(
            "{}{}",
            entry.name(),
            if entry.is_folder() { "/" } else { "" }
        )
    };
    match command {
        Command::Ls { long, .. } => {
            let entries = match &entry {
                Some(entry) if !entry.is_folder() => vec![entry.clone()],
                _ => repository.children(entry.as_ref(), true)?,
            };
            let lines: Vec<String> = entries
                .iter()
                .map(|entry| {
                    if *long {
                        long_line(entry)
                    } else {
                        short(entry)
                    }
                })
                .collect();
            print_outcome(
                json,
                json!({"path": path, "entries": entries}),
                format_args!("{}", lines.join("\n")),
            );
        }
        Command::Stat { .. } => {
            let Some(entry) = entry else {
                return Err(LocalError::Invalid("give a path in the repository".into()));
            };
            let state = &entry.state;
            print_outcome(
                json,
                json!({"entry": entry}),
                format_args!(
                    "path: {}\nitem_id: {}\ntype: {}\nsize: {}\nstate: {:?}\ncreated: {} by {}\nchanged: {} by {}{}",
                    entry.path,
                    state.item_id,
                    state.item_type,
                    entry
                        .size()
                        .map_or("-".to_string(), |size| size.to_string()),
                    state.lifecycle_state,
                    state.created_at.to_rfc3339(),
                    state.created_by,
                    state.changed_at.to_rfc3339(),
                    state.changed_by,
                    state
                        .content
                        .get("bytes")
                        .map_or(String::new(), |content| format!(
                            "\ncontent: {}",
                            content.id
                        )),
                ),
            );
        }
        Command::Cat { .. } => {
            let Some(entry) = entry else {
                return Err(LocalError::Invalid("give a path in the repository".into()));
            };
            let mut out = std::io::stdout().lock();
            match repository.read(&entry, &mut out)? {
                Content::Bytes(_) => {}
                Content::Item(item) => {
                    use std::io::Write as _;
                    writeln!(out, "{}", serde_json::to_string(&item)?).map_err(|source| {
                        LocalError::Io {
                            action: "write",
                            path: PathBuf::from("<stdout>"),
                            source,
                        }
                    })?;
                }
            }
        }
        Command::Tree { .. } | Command::Find { .. } => {
            folder(&entry)?;
            let pattern = match command {
                Command::Find { name, .. } => Some(name.as_str()),
                _ => None,
            };
            let mut entries = Vec::new();
            let mut lines = Vec::new();
            repository.walk(entry.as_ref(), &mut |child, depth| match pattern {
                Some(pattern) => {
                    if synck_local::remote_read::name_matches(pattern, child.name()) {
                        lines.push(child.path.clone());
                        entries.push(child.clone());
                    }
                }
                None => {
                    lines.push(format!("{}{}", "  ".repeat(depth), short(child)));
                    entries.push(child.clone());
                }
            })?;
            print_outcome(
                json,
                json!({"path": path, "entries": entries}),
                format_args!("{}", lines.join("\n")),
            );
        }
        _ => unreachable!("not a remote read"),
    }
    Ok(())
}

/// A canonical path for people to read. Windows `canonicalize` returns
/// verbatim paths (`\\?\D:\x`, `\\?\UNC\host\share`); print the usual form.
fn plain_path(path: &Path) -> String {
    let path = path.display().to_string();
    if let Some(rest) = path.strip_prefix(r"\\?\UNC\") {
        return format!(r"\\{rest}");
    }
    if let Some(rest) = path.strip_prefix(r"\\?\") {
        return rest.to_string();
    }
    path
}

fn print_outcome(json: bool, fields: Value, text: std::fmt::Arguments<'_>) {
    if json {
        let Value::Object(mut document) = fields else {
            unreachable!("outcome fields are an object")
        };
        document.insert("schema_version".into(), cli_json::SCHEMA_VERSION.into());
        println!("{}", Value::Object(document));
    } else {
        println!("{text}");
    }
}

/// `fsck` of a complete repository. The JSON keeps the report's own shape,
/// which predates `--json` here; text summarizes it.
fn print_verification(
    json: bool,
    report: &synck_local::portable::VerificationReport,
) -> synck_local::Result<()> {
    if json {
        println!("{}", serde_json::to_string(report)?);
        return Ok(());
    }
    let mut line = format!(
        "fsck ok: {} commits, {} items, {} objects, {} metadata objects",
        report.commits, report.items, report.objects, report.metadata
    );
    let absent = report.missing_objects.len() + report.missing_metadata.len();
    if absent != 0 {
        line.push_str(&format!(", {absent} absent"));
    }
    if !report.remote_backed_objects.is_empty() {
        line.push_str(&format!(
            ", {} on the server",
            report.remote_backed_objects.len()
        ));
    }
    println!("{line}");
    Ok(())
}

fn print_committed(json: bool, commit_id: &str) {
    print_outcome(
        json,
        json!({"commit_id": commit_id}),
        format_args!("committed {commit_id}"),
    );
}

fn print_optimized(json: bool, changed: bool) {
    print_outcome(
        json,
        json!({"optimized": changed}),
        format_args!(
            "{}",
            if changed {
                "storage optimized"
            } else {
                "storage already optimized"
            }
        ),
    );
}

fn print_name_repairs(repairs: &[synck_local::NameRepair]) {
    for repair in repairs {
        eprintln!("renamed {:?} -> {:?}", repair.from, repair.to);
    }
}

fn item_revision(
    repository: &synck_local::portable::PortableRepository,
    value: &str,
) -> Result<synck_vcs::types::ItemRevision, LocalError> {
    let invalid = || LocalError::Invalid("--merged-from must be <item>@<seq>".to_string());
    let (item, item_seq) = value.rsplit_once('@').ok_or_else(invalid)?;
    Ok(synck_vcs::types::ItemRevision {
        item_id: portable_item(repository, item)?,
        item_seq: item_seq.parse().map_err(|_| invalid())?,
    })
}

fn portable_item_id(value: &str) -> synck_local::Result<synck_vcs::types::ItemId> {
    synck_vcs::types::ItemId::parse(value).map_err(|error| LocalError::Invalid(error.to_string()))
}

/// A canonical item ID, or else the repository path of a live item, as `recover` reads it.
fn portable_item(
    repository: &synck_local::portable::PortableRepository,
    value: &str,
) -> synck_local::Result<synck_vcs::types::ItemId> {
    match synck_vcs::types::ItemId::parse(value) {
        Ok(id) if id.as_str() == value => Ok(id),
        _ => repository.item_at_path(value),
    }
}

async fn run_portable(command: &PortableCommand, tokens: &[String]) -> synck_local::Result<()> {
    use synck_local::portable::PortableRepository;
    let open = |path: &Path| -> synck_local::Result<PortableRepository> {
        let mut repository = open_waiting(|| PortableRepository::open(path))?;
        repository.set_agent_lock_tokens(tokens)?;
        Ok(repository)
    };
    // Keep command temporaries in separate poll frames, as in run_checkout().
    match command {
        PortableCommand::Init {
            destination,
            author,
            storage_mode,
            ..
        } => async {
            let (repo_id, repairs) = synck_local::portable::init_repository_with_name_repair(
                destination,
                author,
                *storage_mode,
            )
            .await?;
            print_name_repairs(&repairs);
            println!(
                "{}",
                json!({"schema_version":1,"repo_id":repo_id,"path":destination,"renamed":repairs})
            );
            Ok(())
        }
        .await,
        PortableCommand::Checkout {
            path,
            author,
            paths,
        } => async {
            let mut repository = open(path)?;
            repository.enable_checkout(author, paths).await?;
            print_path_warnings(&repository.checkout_path_warnings().await?);
            println!(
                "{}",
                json!({"schema_version":1,"repo_id":repository.repo_id(),"checkout_paths":repository.checkout_paths(),"authority":repository.authority()})
            );
            Ok(())
        }
        .await,
        PortableCommand::CheckoutSelection { path, paths, .. } => async {
            let mut repository = open_waiting_async(|| Repository::discover(path)).await?;
            repository.set_agent_lock_tokens(tokens)?;
            repository.set_checkout_paths(paths).await?;
            print_path_warnings(&repository.checkout_path_warnings().await?);
            println!(
                "{}",
                json!({"schema_version":1,"repo_id":repository.repository_id(),"checkout_paths":repository.checkout_paths()})
            );
            Ok(())
        }
        .await,
        PortableCommand::Export {
            destination,
            path,
            storage_mode,
            only,
        } => async {
            let part = only.unwrap_or_default();
            // A working repository finishes an interrupted checkout first, and
            // a local clone's history lives in its origin.
            if path.join(".synck/checkout.json").exists() {
                let mut repository = open_waiting_async(|| Repository::discover(path)).await?;
                repository.set_agent_lock_tokens(tokens)?;
                repository.copy_to(destination, *storage_mode, part).await?;
            } else {
                let mut repository = open_waiting(|| PortableRepository::open_for_read(path))?;
                repository.set_agent_lock_tokens(tokens)?;
                repository
                    .copy_to(
                        destination,
                        storage_mode.unwrap_or(repository.storage_mode()),
                        part,
                    )
                    .await?;
            }
            println!("{}", json!({"schema_version":1,"exported":destination}));
            Ok(())
        }
        .await,
        PortableCommand::Import {
            source,
            destination,
            storage_mode,
            only,
        } => async {
            let part = only.unwrap_or_default();
            let url = source
                .to_str()
                .filter(|text| text.starts_with("https://") || text.starts_with("http://"));
            if let Some(url) = url {
                let token = std::env::var("SYNCK_TOKEN").map_err(|_| {
                    LocalError::Invalid("give the server token in SYNCK_TOKEN".into())
                })?;
                synck_local::portable::copy_remote_repository(
                    url,
                    &token,
                    destination,
                    storage_mode.unwrap_or_default(),
                    part,
                )
                .await?;
            } else {
                let mut repository = open_waiting(|| PortableRepository::open_for_read(source))?;
                repository.set_agent_lock_tokens(tokens)?;
                repository
                    .copy_to(
                        destination,
                        storage_mode.unwrap_or(repository.storage_mode()),
                        part,
                    )
                    .await?;
            }
            println!("{}", json!({"schema_version":1,"imported":destination}));
            Ok(())
        }
        .await,
        PortableCommand::Verify { path } => async {
            let report = match open_waiting_async(|| {
                synck_local::portable::verify_complete_repository(path)
            })
            .await?
            {
                Some(report) => report,
                None => open_waiting(|| PortableRepository::open_for_read(path))?.verify().await?,
            };
            println!("{}", serde_json::to_string(&report)?);
            Ok(())
        }
        .await,
        PortableCommand::Log {
            path,
            limit,
            before,
        } => async {
            println!(
                "{}",
                serde_json::to_string(&open(path)?.log(*before, *limit).await?)?
            );
            Ok(())
        }
        .await,
        PortableCommand::Activate {
            path,
            author,
            source_retired,
        } => async {
            let mut repository = open(path)?;
            repository.activate(author, *source_retired).await?;
            println!(
                "{}",
                json!({"schema_version":1,"repo_id":repository.repo_id(),"authority":repository.authority()})
            );
            Ok(())
        }
        .await,
        PortableCommand::Finalize { path } => async {
            open(path)?.finalize().await?;
            println!("{}", json!({"schema_version":1,"finalized":path}));
            Ok(())
        }
        .await,
        PortableCommand::CreateFile {
            path,
            parent,
            name,
            source,
            write,
        } => async {
            let options = write.options()?;
            let mut repository = open(path)?;
            let parent = parent
                .as_deref()
                .map(|parent| portable_item(&repository, parent))
                .transpose()?;
            let outcome = repository
                .create_file_with(
                    parent,
                    name,
                    source,
                    &options,
                )
                .await?;
            println!(
                "{}",
                json!({"schema_version":1,"item_id":outcome.0,"commit_id":outcome.1})
            );
            Ok(())
        }
        .await,
        PortableCommand::Duplicate {
            path,
            item_id,
            name,
            parent,
            write,
        } => async {
            let options = write.options()?;
            let mut repository = open(path)?;
            let source = portable_item(&repository, item_id)?;
            let parent = parent
                .as_deref()
                .map(|parent| portable_item(&repository, parent))
                .transpose()?;
            let outcome = repository
                .duplicate_file_with(
                    &source,
                    parent,
                    name,
                    &options,
                )
                .await?;
            println!(
                "{}",
                json!({"schema_version":1,"item_id":outcome.0,"commit_id":outcome.1})
            );
            Ok(())
        }
        .await,
        PortableCommand::ImportEmail {
            path,
            source,
            link,
            title,
            write,
        } => async {
            let options = write.options()?;
            let mut repository = open(path)?;
            let link = link
                .as_deref()
                .map(|link| portable_item(&repository, link))
                .transpose()?;
            let outcome = repository
                .import_email_with(
                    link,
                    source,
                    title.as_deref(),
                    &options,
                )
                .await?;
            println!(
                "{}",
                json!({"schema_version":1,"item_id":outcome.0,"commit_id":outcome.1})
            );
            Ok(())
        }
        .await,
        PortableCommand::SaveFile {
            path,
            item_id,
            source,
            base_content,
            merged_from,
            write,
        } => async {
            let mut options = write.options()?;
            let mut repository = open(path)?;
            let item = portable_item(&repository, item_id)?;
            options.merged_from = merged_from
                .as_deref()
                .map(|source| item_revision(&repository, source))
                .transpose()?;
            let base_content = base_content
                .as_deref()
                .map(|value| {
                    synck_vcs::types::ObjectId::parse(value).map_err(|error| {
                        LocalError::Invalid(format!("--base-content must be a blob ID: {error}"))
                    })
                })
                .transpose()?;
            let commit = repository
                .save_file_with(
                    &item,
                    source,
                    base_content.as_ref(),
                    &options,
                )
                .await?;
            println!("{}", json!({"schema_version":1,"commit_id":commit}));
            Ok(())
        }
        .await,
        PortableCommand::CreateChat { path, title } => async {
            let (id, commit_id) = open(path)?.create_chat(title).await?;
            println!(
                "{}",
                json!({"schema_version":1,"item_id":id,"commit_id":commit_id})
            );
            Ok(())
        }
        .await,
        PortableCommand::AppendChat {
            path,
            item_id,
            body_file,
            attachments,
        } => async {
            let body = std::fs::read_to_string(body_file).map_err(|source| LocalError::Io {
                action: "read chat body",
                path: body_file.clone(),
                source,
            })?;
            let commit = open(path)?
                .append_chat_message_with_attachments(
                    &portable_item_id(item_id)?,
                    &body,
                    attachments,
                )
                .await?;
            println!("{}", json!({"schema_version":1,"commit_id":commit}));
            Ok(())
        }
        .await,
    }
}

async fn run_portable_item(command: &ItemCommand, tokens: &[String]) -> synck_local::Result<()> {
    use synck_local::portable::{NamespaceCursor, PortableRepository};
    // Keep command temporaries in separate poll frames, as in run_checkout().
    match command {
        ItemCommand::Export {
            path,
            item_id,
            destination,
            through,
        } => async {
            let mut repository = open_waiting(|| PortableRepository::open_for_read(path))?;
            repository.set_agent_lock_tokens(tokens)?;
            let item = portable_item(&repository, item_id)?;
            let bytes = repository
                .export_file(&item, destination, *through)
                .await?;
            println!(
                "{}",
                json!({"schema_version":1,"item_id":item,"destination":destination,"bytes":bytes})
            );
            Ok(())
        }
        .await,
        ItemCommand::Show {
            path,
            item_id,
            through,
        } => async {
            let repository = open_waiting(|| PortableRepository::open_for_read(path))?;
            let item = portable_item(&repository, item_id)?;
            println!(
                "{}",
                serde_json::to_string(&repository.show_item(&item, *through).await?)?
            );
            Ok(())
        }
        .await,
        ItemCommand::List {
            path,
            parent,
            after,
            through,
            records,
            limit,
        } => async {
            let repository = open_waiting(|| PortableRepository::open_for_read(path))?;
            let parent = parent
                .as_deref()
                .map(|parent| portable_item(&repository, parent))
                .transpose()?;
            if *records {
                let after = after.as_deref().map(portable_item_id).transpose()?;
                let items = repository
                    .list_records(parent.as_ref(), after.as_ref(), *limit)
                    .await?;
                let next_cursor = (items.len() == *limit)
                    .then(|| items.last().map(|item| item.item_id.clone()))
                    .flatten();
                println!(
                    "{}",
                    serde_json::json!({"items": items, "next_cursor": next_cursor})
                );
                return Ok(());
            }
            let after = after
                .as_deref()
                .map(|cursor| {
                    serde_json::from_str::<NamespaceCursor>(cursor).map_err(|error| {
                        LocalError::Invalid(format!(
                            "--after must be the exact next_cursor JSON from a previous page: {error}"
                        ))
                    })
                })
                .transpose()?;
            let page = match through {
                Some(seq) => {
                    repository
                        .list_historical_items(*seq, parent.as_ref(), after.as_ref(), *limit)
                        .await?
                }
                None => {
                    repository
                        .list_items(parent.as_ref(), after.as_ref(), *limit)
                        .await?
                }
            };
            println!("{}", serde_json::to_string(&page)?);
            Ok(())
        }
        .await,
    }
}

/// The repository paths `checkout PATH...` names.
fn repository_paths(targets: &[PathBuf]) -> synck_local::Result<Vec<String>> {
    targets
        .iter()
        .map(|target| {
            target
                .to_str()
                .map(str::to_owned)
                .ok_or_else(|| LocalError::Invalid("path is not valid Unicode".into()))
        })
        .collect()
}

fn uses_worktree(command: &Command) -> bool {
    matches!(command, Command::Diff { revisions } if revisions.is_empty())
        || matches!(
            command,
            Command::Context
                | Command::Status
                | Command::Commit { .. }
                | Command::Revert { .. }
                | Command::Mv { .. }
        )
        || matches!(
            command,
            Command::Recover { .. }
                | Command::Restore { .. }
                | Command::RestoreTree { .. }
                | Command::Pull { .. }
                | Command::Push { .. }
                | Command::Checkout { .. }
                | Command::Edit { .. }
                | Command::Duplicate { .. }
                | Command::Adopt { .. }
                | Command::Version {
                    command: VersionCommand::Restore { .. },
                }
        )
}

fn print_skipped(skipped: &[String]) {
    for path in skipped {
        println!("skipped, not a file or folder: {}", visible(path));
    }
}

fn print_monitor_status(status: &MonitorStatus, json_output: bool) {
    let (name, instance_id, detail) = match status {
        MonitorStatus::Running { instance_id } => ("running", Some(instance_id.to_string()), None),
        MonitorStatus::Stopped => ("stopped", None, None),
        MonitorStatus::Unavailable { detail } => ("unavailable", None, Some(detail.clone())),
    };
    if json_output {
        println!(
            "{}",
            json!({
                "schema_version": cli_json::SCHEMA_VERSION,
                "status": name,
                "instance_id": instance_id,
                "detail": detail,
            })
        );
    } else if let Some(detail) = detail {
        println!("monitor {name}: {}", visible_lines(&detail));
    } else {
        println!("monitor {name}");
    }
}

fn print_context(
    info: &RepositoryInfo,
    recent_commits: &[LogEntry],
    changes: &[Change],
    changes_total: usize,
    align_change_markers: bool,
) {
    println!("root {}", info.root.display());
    println!("format_version {}", info.format_version);
    println!("repo_id {}", info.repo_id);
    println!("author {}", visible(&info.author));
    if let Some(head) = recent_commits.first() {
        println!("head_repo_seq {}", head.repo_seq);
        println!("head_commit_id {}", head.commit_id);
    } else {
        println!("head none");
    }

    println!();
    let working_tree = if changes_total == 0 {
        styled(HEALTHY_STYLE, "clean")
    } else {
        "dirty".to_string()
    };
    anstream::println!("working_tree {working_tree}");
    print_changes(changes, align_change_markers);
    println!("changes_total {changes_total}");
    println!("changes_shown {}", changes.len());
    println!("changes_truncated {}", changes.len() < changes_total);

    println!();
    println!("recent_commits {}", recent_commits.len());
    for commit in recent_commits {
        let created_at = commit
            .created_at
            .with_timezone(&chrono::Local)
            .format("%Y-%m-%d %H:%M %:z");
        print!(
            "{} | {} | {}",
            commit.repo_seq,
            created_at,
            visible(&commit.author)
        );
        if let Some(message) = commit.message.as_deref() {
            println!(" | {}", one_line_message(message));
        } else {
            println!();
        }
    }
}

fn print_text_diff(entry: &TextDiffEntry) {
    match &entry.kind {
        // A pipe gets the exact patch.
        TextDiffKind::Patch(patch) | TextDiffKind::Document(patch)
            if std::io::stdout().is_terminal() =>
        {
            print!("{}", visible_lines(patch));
        }
        TextDiffKind::Patch(patch) | TextDiffKind::Document(patch) => print!("{patch}"),
        TextDiffKind::Binary => println!(
            "Binary files {} and {} differ",
            diff_path(entry.old_path.as_deref()),
            diff_path(entry.new_path.as_deref())
        ),
        TextDiffKind::TooLarge => println!(
            "Text diff skipped for {} and {}: file exceeds {TEXT_DIFF_MAX_BYTES} bytes",
            diff_path(entry.old_path.as_deref()),
            diff_path(entry.new_path.as_deref())
        ),
    }
}

fn diff_path(path: Option<&str>) -> String {
    path.map_or_else(|| "/dev/null".to_string(), visible)
}

fn one_line_message(message: &str) -> String {
    visible(&message.replace(['\r', '\n'], " "))
}

/// Text from a repository may come from anyone. Escape what would drive the
/// terminal or reorder what is read: controls and bidirectional overrides.
fn visible(text: &str) -> String {
    escape_terminal_text(text, |_| false)
}

fn visible_lines(text: &str) -> String {
    escape_terminal_text(text, |c| matches!(c, '\n' | '\t'))
}

fn escape_terminal_text(text: &str, keep: impl Fn(char) -> bool) -> String {
    let mut escaped = String::with_capacity(text.len());
    for c in text.chars() {
        let hostile = c.is_control()
            || matches!(c, '\u{200E}' | '\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}');
        if hostile && !keep(c) {
            escaped.extend(c.escape_unicode());
        } else {
            escaped.push(c);
        }
    }
    escaped
}

fn print_detailed_log_entry(entry: &DetailedLogEntry, align_change_markers: bool, held: bool) {
    print_log_header(entry, Some(entry.changes.len()), None, held);
    let marker_width = change_marker_width(&entry.changes, align_change_markers);
    for change in &entry.changes {
        anstream::println!("    {}", format_change(change, marker_width));
    }
    if entry.changes.len() < entry.changes_total {
        println!(
            "    Run `synck show {}` for the complete change list.",
            entry.commit.repo_seq
        );
    }
}

fn print_detailed_event_log_entry(entry: &DetailedEventLogEntry, held: bool) {
    print_log_header(&entry.entry, None, Some(entry.events.len()), held);
    print_commit_events(&entry.events);
}

fn print_log_header(
    entry: &DetailedLogEntry,
    changes_shown: Option<usize>,
    event_count: Option<usize>,
    held: bool,
) {
    let commit = &entry.commit;
    let created_at = commit
        .created_at
        .with_timezone(&chrono::Local)
        .format("%Y-%m-%d %H:%M %:z");
    let sequence = styled(COMMIT_STYLE, &sequence_label(commit, held));
    let mut header = format!(
        "{sequence} | {created_at} | {} | {}",
        visible(&commit.author),
        change_summary(entry.changes_total, changes_shown)
    );
    if let Some(event_count) = event_count {
        header.push_str(" | ");
        header.push_str(&counted(event_count, "event", "events"));
    }
    if let Some(message) = commit.message.as_deref() {
        header.push_str(" | ");
        header.push_str(&one_line_message(message));
    }
    anstream::println!("{header}");
}

fn change_summary(total: usize, shown: Option<usize>) -> String {
    let mut summary = counted(total, "change", "changes");
    if let Some(shown) = shown
        && shown < total
    {
        summary.push_str(&format!(" ({shown} shown)"));
    }
    summary
}

/// A commit's place in the history, or `held` for a proposal not yet sent.
fn sequence_label(commit: &LogEntry, held: bool) -> String {
    if held {
        "held".to_string()
    } else {
        commit.repo_seq.to_string()
    }
}

/// `origin`, or what a clone was made from and what it has not sent yet.
fn role(info: &RepositoryInfo, held: Option<&[String]>) -> String {
    let Some(origin) = &info.origin else {
        return "origin".to_string();
    };
    let mut line = format!("clone of {}", visible(origin));
    match held {
        Some(held) if !held.is_empty() => {
            line.push_str(&format!(
                ", {} waiting to be sent; push sends them",
                counted(held.len(), "commit", "commits")
            ));
        }
        _ if info.hold => line.push_str(", holding commits until push"),
        _ => {}
    }
    line
}

fn counted(count: usize, singular: &str, plural: &str) -> String {
    let noun = if count == 1 { singular } else { plural };
    format!("{count} {noun}")
}

fn print_event_history_commit(value: &EventHistoryCommit) {
    let commit = &value.commit;
    let sequence = styled(COMMIT_STYLE, &commit.repo_seq.to_string());
    let mut header = format!(
        "{sequence} | {} | {} | {} | {}",
        commit.created_at.to_rfc3339(),
        visible(&commit.author),
        counted(commit.changes.len(), "change", "changes"),
        counted(value.events.len(), "event", "events")
    );
    if let Some(message) = commit.message.as_deref() {
        header.push_str(" | ");
        header.push_str(&one_line_message(message));
    }
    anstream::println!("{header}");
    println!("    commit {}", commit.commit_id);
    print_commit_events(&value.events);
}

fn print_commit_events(events: &[CommitEvent]) {
    for event in events {
        println!(
            "    {} | {} | item {} | item-seq {}",
            event.commit_event_idx,
            visible(&event.event_type),
            event.item_id,
            event.item_seq
        );
        println!("        {}", visible(&event.payload.to_string()));
    }
}

fn print_history_commit(commit: &HistoryCommit, align_change_markers: bool) {
    println!(
        "{} {} {} {} {}",
        commit.repo_seq,
        commit.commit_id,
        commit.created_at.to_rfc3339(),
        visible(&commit.author),
        visible_lines(commit.message.as_deref().unwrap_or(""))
    );
    print_changes(&commit.changes, align_change_markers);
}

fn print_changes(changes: &[Change], align_change_markers: bool) {
    let marker_width = change_marker_width(changes, align_change_markers);
    for change in changes {
        anstream::println!("{}", format_change(change, marker_width));
    }
}

fn print_status(changes: &[Change], align_change_markers: bool) {
    if changes.is_empty() {
        anstream::println!("{}", styled(HEALTHY_STYLE, CLEAN_STATUS_MESSAGE));
    } else {
        print_changes(changes, align_change_markers);
    }
}

fn change_marker_width(changes: &[Change], align_change_markers: bool) -> Option<usize> {
    if !align_change_markers {
        return None;
    }
    changes.iter().map(|change| change.marker().len()).max()
}

fn format_change(change: &Change, marker_width: Option<usize>) -> String {
    let marker = format_marker(change);
    let separator_width = marker_width.map_or(1, |width| width - change.marker().len() + 1);
    let separator = " ".repeat(separator_width);
    if change.kind.is_relocation() {
        format!(
            "{}{}{} -> {}",
            marker,
            separator,
            visible(
                change
                    .source_path
                    .as_deref()
                    .expect("relocation has a source path")
            ),
            visible(&change.path)
        )
    } else {
        format!("{marker}{separator}{}", visible(&change.path))
    }
}

fn format_marker(change: &synck_local::Change) -> String {
    let marker = change.marker();
    let style = match change.kind {
        ChangeKind::Add => ADDED_STYLE,
        ChangeKind::Modify => MODIFIED_STYLE,
        ChangeKind::Delete => DELETED_STYLE,
        ChangeKind::Rename | ChangeKind::Move | ChangeKind::MoveRename
            if change.content_changed =>
        {
            MODIFIED_STYLE
        }
        ChangeKind::Rename | ChangeKind::Move | ChangeKind::MoveRename => HEALTHY_STYLE,
    };
    styled(style, marker)
}

fn styled(style: Style, text: &str) -> String {
    format!("{}{text}{}", style.render(), style.render_reset())
}

fn terminal_presentation_enabled() -> bool {
    let stdout = std::io::stdout();
    stdout.is_terminal() || anstream::AutoStream::choice(&stdout) != anstream::ColorChoice::Never
}

fn status_json(changes: &[synck_local::Change]) -> Value {
    json!({
        "schema_version": cli_json::SCHEMA_VERSION,
        "changes": changes.iter().map(cli_json::change).collect::<Vec<_>>(),
    })
}

fn print_path_warnings(paths: &[PathBuf]) {
    for path in paths {
        eprintln!(
            "warning: path exceeds 260 UTF-16 units; other Windows applications may reject it: {:?}",
            path
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use synck_local::{Change, ChangeKind};

    #[test]
    fn status_rendering_uses_kind_for_arrows_and_schema_five_json() {
        let changes = vec![
            Change {
                kind: ChangeKind::Rename,
                item_type: "FOLDER".to_string(),
                path: "Renamed".to_string(),
                source_path: Some("Folder".to_string()),
                content_changed: false,
            },
            Change {
                kind: ChangeKind::Modify,
                item_type: "FILE".to_string(),
                path: "Renamed/file.txt".to_string(),
                source_path: Some("Folder/file.txt".to_string()),
                content_changed: true,
            },
        ];
        let marker_width = change_marker_width(&changes, true);

        assert_eq!(
            format_change(&changes[0], marker_width),
            format!("{} Folder -> Renamed", styled(HEALTHY_STYLE, "RN"))
        );
        assert_eq!(
            format_change(&changes[1], marker_width),
            format!("{}  Renamed/file.txt", styled(MODIFIED_STYLE, "M"))
        );
        assert_eq!(
            format_change(&changes[0], None),
            format!("{} Folder -> Renamed", styled(HEALTHY_STYLE, "RN"))
        );
        assert_eq!(status_json(&changes)["schema_version"], 5);
        assert_eq!(status_json(&changes)["changes"][1]["kind"], "MODIFY");
    }

    #[test]
    fn marker_colors_use_one_dominant_meaning() {
        let change = |kind, content_changed| Change {
            kind,
            item_type: "FILE".to_string(),
            path: "Folder/file.txt".to_string(),
            source_path: kind.is_relocation().then(|| "Source/file.txt".to_string()),
            content_changed,
        };

        assert_eq!(
            format_marker(&change(ChangeKind::Add, false)),
            styled(ADDED_STYLE, "A")
        );
        assert_eq!(
            format_marker(&change(ChangeKind::Modify, true)),
            styled(MODIFIED_STYLE, "M")
        );
        assert_eq!(
            format_marker(&change(ChangeKind::Delete, false)),
            styled(DELETED_STYLE, "D")
        );
        assert_eq!(
            format_marker(&change(ChangeKind::MoveRename, false)),
            styled(HEALTHY_STYLE, "MV+RN")
        );
        assert_eq!(
            format_marker(&change(ChangeKind::Move, true)),
            styled(MODIFIED_STYLE, "M+MV")
        );
    }
}
