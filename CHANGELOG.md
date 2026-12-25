# Changelog

Format numbers are listed with each release that changes one. Before 1.0 a release
reads only its own repository format; see [Format and compatibility](docs/formats.md).

## Unreleased

- The sync server left Synck: `synck-server` is now SynckHub Community
  (`synckhub-community`), in its own AGPL-3.0 repository,
  [synergyos/synckhub](https://github.com/synergyos/synckhub). Tokens there carry a role, `read-only` or
  `member`, instead of `--access read|write`. Synck is Apache-2.0 throughout;
  releases no longer include a server.
- `synck fsck` in a working tree or complete repository prints a one-line
  summary unless `--json` is given; before, it printed the JSON report
  either way. Scripts that read that report must now pass `--json`; the
  report itself is unchanged.
- `clone` and `checkout` print Windows destinations as `D:\...` instead of
  `\\?\D:\...`.
- `synck checkout PATH...` inside a working tree checks out those paths as
  well, keeping local changes; `synck checkout URL [DIR]` still makes a new
  server checkout. `pull --add` is removed: use `checkout PATH...`.
  `pull --include` stays, since it replaces the checked-out paths.
- `synck fetch [PATH]` in a server checkout lists what changed on the server
  under a file or folder since the last pull, from a state read rooted
  there, and changes no file: changed on the server only, changed here too,
  and added or removed. `status` then reports the server ahead under that
  path (`server_ahead` in `--json`) until a pull. What it found is kept in
  `.synck/fetched.json`; the local database schema is unchanged.
- A server checkout no longer runs `synck edit`, and
  `ServerCheckout::edit` is removed; agents edit the files with their own
  tools. `ServerCheckout::pull` takes only `include`; `ServerCheckout::add`
  and `ServerCheckout::fetch` are new. `synck edit` still works in a clone.
- `pull` lists removed paths in `removed` (`PullOutcome::removed`) instead
  of `updated`, and a file it leaves with conflicts only in `conflicts`.
  Programs that read `updated` as every path a pull touched must add
  `removed`.
- A server checkout's `pull` names a checked-out path the server no longer
  serves in `lost_paths` (`PullOutcome::lost`) and follows instead the
  folders under it the server still serves, read again: a narrower view
  keeps what it still reads, with the folders between kept above it, and
  their local changes. Files under it that belong to no remaining path are
  removed when unchanged and kept, named in `kept`, when changed; they are
  no longer part of the checkout. Only when nothing is left does the lost
  path stay. Folders above no remaining path leave the checkout instead of
  showing as deleted or blocking a later `checkout PATH`.
- A server checkout's `fetch` refused with `STATE_RESET` names on stderr
  the checked-out paths the server no longer serves there, counting a
  folder it answers with a bare entry (`changed_seq` 0) as no longer served
  (`ServerCheckout::missing_paths`). A `fetch` that finds nothing says
  there is nothing new since the last pull.
- Repository copies take one path from a folder or a sync server:
  `synck repository export DEST [--path SOURCE]` and `synck repository
  import SOURCE DEST`, each with `--only history|objects`. `synck archive`
  and `synck repository archive` are removed; use `repository export`.
  `Repository::archive_complete` is now `Repository::copy_to` with a
  `CopyPart`. A program copies from its own storage with
  `portable::copy_repository` and a `Source`. A copy no longer carries
  federation domain cursors, which no local repository writes.
- `pull` no longer merges Folio sheets and presentations (`.fsheet`,
  `.fslides`) by line. A formula names rows by number, so a merge with an
  inserted row changed its result without a conflict. Like any file that is
  not text, both versions are kept.
- `export PATH DESTINATION --base` writes the version both sides of an
  unresolved conflict changed, for a program that merges the file, also in a
  server checkout. `status --json` gives its `base_blob_id`
  (`Conflict::base_blob_id`). An earlier release refuses a working tree's
  `conflicts.json` while it holds such a conflict.
- `diff` and `document_text` read folios (`.folio`): their documents, sheets
  and presentations under a line with each name, their fields and a line per
  asset.
- `synck_local::merge::text` takes the file's path.

## 0.6.0

Repository format 8, Core SQLite schema 8 and object scheme 2, as in 0.5.0:
0.5.0 repositories open unchanged. Sync protocol 3 is added; protocol 2 is
still served and spoken. A working tree's local database moves to schema 18
when 0.6.0 opens it, after which 0.5.0 refuses that working tree.

### Licence split and history rewrite

- The sync server is its own crate and binary, `synck-server`, licensed
  AGPL-3.0-only (`crates/synck-server/LICENSE`). Everything else (engine,
  items, protocol, client libraries and the `synck` CLI) stays Apache-2.0.
  Contributions to `crates/synck-server` are under AGPL-3.0-only, with no
  contributor licence agreement.
- `synck serve` is gone from the `synck` CLI; it became `synck-server`, with
  the same arguments: `synck-server init`, `synck-server token
  add|list|revoke` and `synck-server STATE --listen ADDRESS REPOSITORY...`.
  Protocol, wire formats, storage and refusals are unchanged by the move.
- The repository history was rewritten so that no Apache-2.0 commit carries
  the server code: it first appears in this release, under AGPL-3.0-only.
  Every commit hash changed and the tags `v0.3.0`, `v0.4.0` and `v0.5.0` were
  moved to the rewritten commits, which hold no server; re-clone, or fetch
  with `--force` and reset, rather than merge the old history. The GitHub
  releases of 0.3.0, 0.4.0 and 0.5.0 are withdrawn because their executables
  included the server under Apache-2.0; their tags remain.

### CLI

- `synck checkout URL [DIR] --include PATH --author NAME` writes the working
  files of a served repository, or only the paths given, without its history,
  over protocol 3. `status`, `diff`, `pull` (three-way text merge, `~theirs`
  copies, `CONFLICT` for a move or delete against an edit), `pull --add`,
  `resolve`, `restore`, `versions` and `history` work; `commit` sends one
  proposal at once and is refused with `CONFLICT` when the server has a newer
  version of an item it changes. History commands refuse and point to
  `synck clone`. An interrupted pull or commit is finished by the next
  command under the same operation.
- When what the token may read changes, a server checkout's `pull` reads its
  paths again: items no longer served leave, newly readable ones are written,
  and a changed file that is no longer served stays as a local addition.
- `synck ls [-l]`, `stat`, `cat`, `tree` and `find --name` read a served
  repository's current tree without a clone:
  `https://HOST/v2/repositories/REPO_ID/PATH`, token in `SYNCK_TOKEN`.
  `cat FOLDER/ITEM_ID` renders a record from its own history.
- `synck edit PATH --old TEXT --new TEXT [--all]` replaces exact text in one
  atomic step in any working tree.
- Repository URLs may carry a base path before `/v2/repositories/REPO_ID`.
- A portable name over 255 bytes keeps its extension: the stem is truncated
  instead, so a long accented filename no longer loses its `.pdf`.
- `synck repository import` from a sync server no longer fails on Windows
  with "Access is denied" when it publishes the copy.

### Sync server

- `synck-server` answers the state reads (`POST /state`, `/items/histories`,
  `/commits`) in protocols 2 and 3, and `POST /paths` and `/children` in
  protocol 3, in the protocol the request negotiates. It keeps its state map
  in the repository's local database.
- `synck_local::server` and `synck_local::portable::ServedRepository` moved to
  `synck_server`. `synck-local` makes public what a server builds on:
  `synck_local::server_support`, `synck_local::agent_locks` and the repository
  helpers in `synck_local::portable`.
- The deploy files moved to `crates/synck-server/deploy/`; the systemd unit runs
  `synck-server`. Releases add a Linux `synck-server` executable and archive.

### Sync protocol 3

- A client names its newest protocol in the `synck-protocol` header; without
  it a request is protocol 2, which is unchanged.
- `StateRequest` takes roots (0 to 512) and reports departures from them;
  `ItemCommit` names the committer; `POST /paths` and `POST /children` read the
  current tree by path.
- A state page carries the server's view of what the credential may read. When
  access under the roots changed since the request's view, the read is refused
  with `STATE_RESET` (409, code 14). The wire vectors' invalid refusal code is
  now 15.
- Consumers that decode `ItemHistoriesPage` from a protocol 2 server must now
  decode `Protocol2<ItemHistoriesPage>`.

### Formats

- CHAT gains `AGENT` chats (people and one AI, the required `assistant_id`,
  the principal key of the identity the AI acts as), chat settings
  (`approval_mode`, `provider`, `model`, `reasoning_effort`, `skills`,
  `access`), AI turn details in a message's revision, and the
  `CHAT::TOOL_CALL` subitem. A FOLDER may hold `access`. Additive to CHAT
  family version 1; no core, schema or vector change.
- The portable name rule keeps a final extension of 1 to 16 ASCII letters or
  digits when truncating; the names vectors state it.
- Local database schema 18 (`repository.local.sqlite3`): state map tables for
  serving and server checkout tables. Working trees at schema 14 to 17 migrate
  on open; older binaries refuse schema 18.

### Libraries

- `synck_local::merge` holds pull's merge rules (three-way text merge,
  `~theirs` naming, leftover-marker check) without touching a repository;
  `synck_local::document_text` exposes the Office and PDF text extraction.
- `synck_local::remote_read` reads a served repository over protocol 3.
- The SQLite adapter gains `item_histories_page` and `commit_log_page`.
- `synck-vcs` no longer depends on ring or, outside tests, tokio: name tags use
  `hmac` and object salts `getrandom`, byte-identical to before. It builds for
  `wasm32-unknown-unknown` with `getrandom/wasm_js` and `uuid/js` enabled.

## 0.5.0

Repository format 8, Core SQLite schema 8, object scheme 2 and sync protocol 2.
This release refuses 0.4.0 (format 7) repositories, and 0.4.0 refuses its
repositories. The CLI has no conversion command; the `synck-convert` library
converts an unencrypted format 7 history for a storage driver
([rules](docs/format-7-conversion.md)). The history bundle format is gone:
SQLite is the only container and protocol 2 the only transfer.

### CLI

- `synck repository import` also copies from a sync server:
  `https://HOST/v2/repositories/REPO_ID`, with a read token in `SYNCK_TOKEN`.
  The copy is verified against the server's history before it is published; an
  encrypted repository is copied as stored, without keys.
- `synck clone --on-demand` keeps verified sync-server history and fetches
  file content for checkout and historical reads when needed.
- Sync clones, imports and pulls stage large commits on disk and resume
  interrupted transfers. Repeat the same clone command to reuse verified
  history pages and objects already downloaded.
- `synck serve init` creates a missing state directory on Windows.
- Withdrawal durably resets the history index so `log` and `show` use the
  rebuilt history after a restart.
- `synck repository verify` accepts full and on-demand server clones. Full
  verification streams events and checks parents as it replays.
- Pull preserves accepted commits after an interrupted push, even when server
  commits are interleaved with them.
- Pull replays conflicting server publications in order when they precede
  a commit already accepted from the clone, even if its receipt was lost.
- Full sync transfers validate historical content sizes and frames before
  installing history. On-demand clones validate the content they already
  hold before installing history, and the rest as they fetch it.
- Clone and pull replay commits that move children out of a folder and trash it
  together.
- Pull withdraws a held folder deletion when an incoming file goes into that
  folder and keeps earlier held changes such as a rename. Recreating the
  deleted folder at its current path lets the file in.
- Pull withdraws held work that would leave a live item under a folder the
  server permanently deleted. Its changes remain in the working tree.
- Pull withdraws a held folder move when replaying the server's move would
  create a cycle.
- An interrupted clone can restart during initial setup, before it has
  downloaded history. Setup is built in `.synck-clone` inside the
  destination; a retry removes it unless a clone is still building it, and
  nothing is left beside it.
- Held-commit conflicts name the paths involved, including folders a held
  commit deleted, instead of item IDs.
- Push uses the generation installed by pull and verifies recovered receipts
  against the exact submission.
- Push carries the original subtree guards for held folder changes,
  folder recoveries included.
- When the server rejects a guarded commit with a conflict, push withdraws
  that commit and its pending suffix into the working tree.
- Outlook `.msg` import reads identity and thread from MAPI properties and
  decodes
  RTF bodies with each font's charset.

### Sync server

- `synck serve` checks a content object in every form its roles select, on
  item and attached-ref events alike, so it no longer accepts a commit that
  `synck repository verify` then refuses.
- Trashing a folder in which another writer has since added a file is a
  conflict; the file no longer stays live inside the trashed folder. The
  check reads the commit's final tree: a folder trashed and restored in one
  commit is accepted, and an item created in a folder the same commit trashes
  is a conflict.
- Uploads, request digests and receipts are kept per token name and history
  generation, so two tokens can use one operation ID, and a submission that
  was not accepted no longer blocks its operation ID.
- An object download reads each object only as it sends it, so a request for
  many large metadata objects no longer holds them all in memory.
- An object upload that ends before its declared size is refused.

### Sync protocol 2

- A state read for application servers: a changes feed of every item's
  current state, so a client can follow a repository without replaying its
  history, plus batched item histories and a commit log. `synck serve` answers
  these routes `NOT_FOUND`; the CLI does not use them.
- Paged proposals with head and exact subtree guards; a stale base is a
  conflict listing the items, never a merge.

### Libraries

- A federated FILE content change and its ref changes apply in one commit,
  under both sequence guards; an exact retry resolves to the first result.
- `synck-convert` saves its conversion state compressed (zstd), so very large
  histories can resume.
- A FILE's `source_modified_at`, the modified date of its bytes, is its item
  date (`SOURCE_MODIFIED`); new content without one clears it, so an edit
  never shows the older file's date.

## 0.4.0

Repository format 7, commit format 6, object frame V1, history bundle format 5,
Core SQLite schema 7 and object store version 2, as in 0.3.0: 0.3.0
repositories open unchanged, and 0.3.0 opens those 0.4.0 writes.

### CLI

- `diff` compares PDFs by their text: one line per paragraph under `Page N`,
  with wrapped lines joined, so a word added to a paragraph changes one line.
  An encrypted PDF, or one that cannot be read, is still a binary difference.
- Hunk headers of PDF, slide and sheet diffs name the page, slide or sheet the
  hunk starts in, such as `@@ -5,5 +5,5 @@ Page 2`.

## 0.3.0

Repository format 7, commit format 6, object frame V1, history bundle format 5,
Core SQLite schema 7, as in 0.2.0: 0.2.0 repositories open unchanged. Object
store version 2: 0.3.0 upgrades a version 1 store when it opens one, after which
0.2.0 refuses it, as it refuses the stores 0.3.0 creates.

### CLI

- `init` and `commit` rename files and folders whose names break the portable
  rules,
  NFD names included, and report each rename; they no longer refuse them.
  `--fix-names` is no longer needed, and is accepted and ignored.
- `--json` works with every command. `restore`, `restore-tree`, `export`,
  `export-tree`, `recover`, `mv`, `gc`, `archive`, `init`, `storage optimize`,
  `instructions` and the `version` writes refused it before, although every
  command's help listed it.
- `repository save-file` and `duplicate`, `item show`, `export` and `list`, and
  every `--parent`, `--link` and `--merged-from` accept a repository path such as
  `Matters/brief.docx` as well as an item ID. Names match by their canonical key,
  so case and Unicode normalization do not matter.
- `synck clone <repository> <directory>` makes another working tree of a local
  repository, reading its history and stored content in place; `--include`
  checks out part of the tree. Commits from every working tree go into the
  origin's history. `synck pull` brings in the others' commits and keeps local
  changes; `commit`, `revert`, `mv`, `recover` and `version restore` pull first.
  A file changed on both sides is a `CONFLICT` with its `paths`, and nothing is
  written. `checkout.json` records each working tree's `baseline` commit, and
  `committing`, the operation of a commit made at HEAD, until the commit is
  its baseline: a working tree killed in between is based on its own commit
  at the next command, not left behind it.
- `synck duplicate <source> <destination>` copies a committed file or folder as
  an alternative in the same history, each copy recording `derived_from`.
  `synck adopt <alternative> <original>` makes the original match it in one
  commit, keeping the original's items: changed files record `merged_from`.
- `synck pull` merges files changed both here and in history: text three-way
  with conflict markers, anything else kept as yours with the repository's
  version beside it as `<name>.~theirs.<ext>`. `status` lists conflicts
  (`conflicts` in JSON when present), `commit` refuses until `synck resolve`
  marks each fixed, and `pull` reports them. A commit that meets such a file
  still stops with `CONFLICT`, writing nothing. Non-content changes on both
  sides fail with `CONFLICT` as before.
- Reservations (`synck lock`) live in the origin and hold in every clone: a
  commit touching a reserved path from any working tree needs its token, while
  `pull` and other working-file rewrites answer only to their own tree's
  reservations. `status` lists each holder and expiry (`reservations` in JSON
  when any exist). The reservation database migrates to schema 2.
- `synck clone --hold` keeps commits in the clone until `synck push`, which
  pulls and then sends them in order, each with the commit ID it was given;
  `status` lists them. A held clone keeps its own copy of the history; the
  origin's `gc` keeps the content of unpushed commits. Held commits are
  proposals: the held commits before the first one that changes an item the
  origin changed too stay held with their IDs; `pull` withdraws that one and
  every later one, and their changes go back into the working files, merged
  with the origin's, to be committed again (`unwound` and `withdrawn` in
  `pull --json`); `push` does the same and stops with `CONFLICT`. `log` shows
  `held` in place of a held commit's sequence (`"held": true` in JSON).
- A withdrawn commit is kept as a withdrawn save with its commit ID, labelled
  `w1`, `w2`, …, in a held or HTTPS clone's `.synck/withdrawn.json`.
  `synck withdrawn` lists them, and `show`, `export` and `discard` (or `--all`)
  take a label or a commit ID. They are kept for 90 days, protected from `gc`
  (through an optional `withdrawn` array in the origin's pins, or the HTTPS
  clone's own store) and checked by `fsck`; `gc` then removes them and names
  them (`expired_withdrawn`). `status` counts them and `show` of a withdrawn
  commit ID names its label.
- `info` starts with `origin` or `clone of <origin>`, and a clone's `status`
  with the same line and the commits waiting to be sent. A clone's `info` and
  `status` JSON carry `origin`, and `held_commits` when it can hold commits.
- `synck diff` compares Word, Excel and PowerPoint files by their text:
  paragraphs, slide text and sheet cells with formulas, instead of reporting
  a binary difference. JSON marks these entries `DOCUMENT`.
- `restore-tree <revision>` writes an earlier commit's tree into the working
  tree. `status` shows it as changes against HEAD; `restore-tree` returns, and
  `commit` records a rollback that keeps every moved and edited item's identity.
- The filesystem monitor answers at once on macOS and Linux. Its server checked
  for a connection only every 25 ms and both sides polled the socket every 2 ms;
  `status` takes about 35 ms instead of 70.
- With the filesystem monitor running, `status` and `commit` missed a change
  inside a folder that has a sibling sorting between the folder and its
  contents, such as `Matter` beside `Matter.pdf` or `Matter-old`: a deleted
  file stayed out of `status` and was left out of the commit.
- A commit can move files or folders out of a folder it deletes. It failed
  with `CONFLICTING_INTENT`; now the moved items stay live and only the rest
  goes to the trash.
- `log`, `show`, `history` and `diff` between revisions look up file contents
  by index. SQLite scanned every event of the repository for each batch of 256
  files, so their time grew with history length.
- `fsck` checks metadata objects over one database connection instead of
  opening and validating one per object. `diff`, `export-tree` and
  `restore-tree` read stored files over one connection instead of one per file.
- `--json log --oneline` returns commit metadata without change lists, as
  `--oneline` does without `--json`.
- Commands started together queue for the repository instead of failing: the
  CLI waits up to 30 seconds for the lock before returning `BUSY`. Agents running
  `status`, `diff` or `log` side by side got `BUSY` at once. The library still
  returns `BUSY` without waiting.
- The filesystem monitor runs in checkouts deeper than a Unix socket address
  (about 104 bytes): its socket moves to the user's private temporary directory
  on macOS, or `XDG_RUNTIME_DIR` on Linux. Without it every `status` scanned the
  whole tree. A monitor whose socket is removed now exits, and the next command
  starts another.
- A symbolic link, or another entry that is neither a file nor a folder, no
  longer stops `init`, `status` and `commit` for the whole tree. Untracked ones
  are skipped and listed (`skipped` in JSON); a tracked path that becomes one is
  still refused. The local database records them in schema 16; a version 15
  database gains the table when the repository opens.

### Storage

- The local database (`repository.local.sqlite3`) is about 45% smaller: rows no
  longer repeat the repository ID, keyed tables are `WITHOUT ROWID`, and the
  unused object digest table is gone. Local schema 15; a version 14 database is
  migrated in place when the repository opens, keeping every row.
- A commit flushes the drive about 6 times instead of 39, and importing 200
  files
  about 55 times instead of 1063. Repository databases keep their WAL between
  commands instead of checkpointing on every close; object staging and the
  disposable local database no longer flush each transaction, and one checkpoint
  before the history transaction makes a commit's objects durable.
- Importing 906 MB of files takes 2.9 s instead of 24.9 s. A commit captures
  files
  on two threads, compresses chunks at zstd level 1 instead of 6, and lets the
  object store's WAL reach 1 GiB before an automatic checkpoint. New object stores
  use 32 KiB pages, which 0.2.0 refuses to open; 4 KiB stores still open.
- `export-tree` of 906 MB takes 1.7 s instead of 3.6 s. It hashes each byte
  while
  copying instead of again from disk afterwards, and on macOS flushes the drive
  twice instead of once per file and folder.
- The historical-state cache uses WAL without a flush per transaction, so
  catching
  it up after 20 commits flushes the drive about 20 times instead of 280.
- A command keeps an idle connection to the history and local databases, as it
  already did to the object store. A connection opened alone rebuilt the WAL index
  from the whole WAL and forgot what had been checkpointed, so past 1000 pages
  every transaction copied the whole WAL again and the WAL never restarted. A small
  commit flushes the drive 6 times instead of 14.
- On macOS, `repository checkout`, `restore-tree`, `revert` and `recover` order
  each
  working file and folder they write with a barrier instead of a full flush, and
  the operation's last full flush makes them durable. Checking out 300 files
  flushes the drive 22 times instead of 789. `restore`, `export` and version
  restores end with one full flush.
- A FILE's plaintext digest is its object ID. Checkout and status no longer
  reread
  and hash every object to learn it, and capture no longer writes it to the local
  database. The table that cached it is unused.
- Office files are chunked per ZIP member, with a large member's local header
  apart
  from its payload, so an edit stores only the members it changed.
- A commit stores a changed chunk as a Zstd delta against the chunk in the same
  place in the file's previous version, with chains of at most 24 deltas.
  Object store version 2 records each delta's base in `chunk_bases`, and `gc`
  keeps a base while a delta needs it. Replaying git.git's 311 release tags, the
  object store holds 26.7 MB instead of 135.7 MB; a commit takes about 17% longer
  and `fsck` 4.0 s instead of 2.2 s.

### Format

- Encryption scheme 2 is XChaCha20-Poly1305 in 64 KiB segments, so a large
  encrypted file is written and read a segment at a time instead of whole. Its
  frame is checked without a key from the header and length alone;
  `EncryptedFrameCheck` does that as bytes stream past. Vectors:
  `encrypted.json` and `encrypted-segments.json`.

### Sync server

- `synck serve` serves repositories to other devices and agents over protocol 1,
  with named read and write tokens (`synck serve init`, `synck serve token`). It
  listens on loopback; `deploy/Caddyfile` and `deploy/synck-serve.service` put
  Caddy in front for TLS with an automatic certificate. See
  [the sync server](docs/sync-server.md).
- `synck clone https://HOST/v1/repositories/REPO_ID` makes an HTTPS clone with
  the token in `SYNCK_TOKEN`: the server's verified history and content, kept
  locally. Commits are sent at once, or held while the server cannot be
  reached and sent by `push`; `--hold` keeps them until `push`. `lock` uses
  the server's leases. New error kinds `UNREACHABLE` and `SERVER`. See
  [HTTPS clones](docs/local-repository.md).
- Metadata objects travel through the object routes: a proposal needs every
  one it names, and `GET /objects` serves them from history.
  `SqliteStorage` gains `metadata_object` and `put_metadata_objects`.
- Object packs: `PUT /objects` uploads up to 512 objects in one request and
  `POST /objects` downloads them, up to 64 MiB per answer. `Capabilities`
  gains `object_packs` (absent means false); HTTPS clones use packs where it
  is true and one request per object elsewhere. `ObjectRequest` is new, and
  `SqliteStorage` gains `metadata_objects`. A clone of 3,100 small files fell
  from 47 s to 11–16 s and a push of 600 from 15 s to about 7 s (debug
  build, macOS, loopback): objects written for a later checkpoint are ordered
  with a barrier instead of each fully flushed, a pack is read through one
  connection per database, and an object store checks its schema at its
  first connection, not at each.
- `portable::ServedRepository` opens a repository for a sync server without
  taking its lock and reports its protocol-1 `Capabilities`. `SqliteStorage`
  gains `history_identity`, `history_head` and `history_cursor`.
- `ServedRepository` stores and streams objects and accepts a verified
  protocol-1 proposal with the checks a local commit gets, waiting for the
  repository lock as a clone does. A retry returns the original commit; stale
  heads come back as a conflict, absent content as missing objects.
- `ServedRepository` serves packed history pages
  (`SqliteStorage::history_page`) and takes, renews, releases and breaks
  reservations for remote writers in the repository's own reservation table.
  A proposal that writes a reserved path needs the lease's token. Lease wire
  values are in `synck-sync`.

## 0.2.0

Repository format 7, commit format 6, object frame V1, history bundle format 5,
Core SQLite schema 7. Repositories from 0.1 are refused. Copy files across with
`export-tree`; history does not transfer.

### Format

- Items are tree items or records. Tree items have a name and a parent; records
  have
  neither, and may have a key and a link to a folder. EMAIL and CHAT are records.
- Linear history with no parent links: a checkpoint chain gives the order and
  binds
  the commit, its position and its acceptance time.
- `create_item.derived_from` and `merged_from` record the item revision an item
  came
  from or took in.
- Metadata and content objects have PLAIN, SALTED and ENCRYPTED forms, and bytes
  can
  be erased without changing a hash.
- Names are NFC, case folded and checked against Unicode 18.0.0, whatever the
  language's own tables say. `unicode-tables.json` ships the data.
- Hashed JSON is a strict subset of RFC 8785, with a fixed integer range and
  depth.
- History bundles end with a record count, tip and digest, so a truncated bundle
  is
  refused.
- History may hold a commit with no events, which changes nothing and keeps its
  position. Its digest hashes that position, so two of them never share a commit ID.
  No writer adds one.
- A FOLDER never federates. A link set in a commit must target a LIVE folder,
  even if
  it names the folder the record already had.
- A replica following a federation domain files through the domain: append
  refuses to
  set a link there, so a local write adds no link that refuses a partner's tombstone.
- Language-neutral vectors now cover names, JSON, objects, encryption, metadata,
  events, replay, state digests, checkpoints, bundles, labels, the sync wire and a
  whole repository, and an independent generator computes all of them.

### Engine

- `item show` prints a ref's payload as `payload_json`, a string, not a byte
  array.
- `RESERVED_WORKTREE_PATH` is gone. `.synck` is a reserved name, so it reports
  `INVALID_NAME`.
- Every write path goes through one set of admission rules.
- macOS writes flush the drive cache. Every SQLite connection refuses schema
  tricks
  from a repository it opens.
- Repository text is escaped before it reaches a terminal.
- A monitor exits when its repository disappears.

### Testing

- A crash matrix kills a real `synck` at each filesystem mutation it makes
  through
  libc, which on macOS is all of them.
- Every format read from untrusted input has a fuzz target and a mutation test.

## 0.1.1

Repository format 6.

## 0.1.0

First release.
