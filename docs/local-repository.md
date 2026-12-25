# Local repositories and the CLI

The [format specification](spec/format.md) defines canonical storage. This guide
covers working-tree behavior; `synck instructions` and command `--help` provide
the executable's current command/argument reference.

## Initialize and record

```sh
synck init ./work --author "Alex"
synck status
synck commit -m "Record the documents"
```

Run working-tree commands inside the initialized directory. Initialization
records the default `.synckignore`; existing files remain uncommitted. Commit
records all visible changes or the selected paths atomically. There is no staging
area, batch command or fixed event-count limit. Renames/moves preserve item
identity where detected; a case-only rename follows the same namespace rules.

Names follow one portable rule set on every OS: NFC, at most 255 UTF-8 bytes,
Unicode case-folded sibling uniqueness, no reserved device stems or forbidden
characters, no code point unassigned in Unicode 18.0.0, and no trailing space/dot.
A repository and every checkout of it use one spelling for each name. `init` and
`commit` rename a file or folder whose name breaks these rules, NFD names included,
to its deterministic portable spelling, and report every rename. Repair journals
recover interrupted renames without overwriting a newly occupied destination.
Non-UTF-8 names are refused rather than guessed.

Hidden files are ignored by default except explicit control policy. The chosen
hidden-file setting lives in `.synck/checkout.json`, not scan cache. Ignore
rules and subtree selection are visibility policy, not erasure of history.
The `.synck` control directory and its aliases cannot be recorded as items, in
any folder.

History holds files and folders only. Scans skip an untracked symbolic link,
Windows reparse point or other entry that is neither, without following it;
`status` and `commit` list each one as skipped (`skipped` in JSON when any
exist). A tracked path that becomes such an entry is refused, so it never reads
as a deletion. Finder aliases and Windows shortcuts are ordinary files.

Whole-path length is not a repository rule, because checkout locations vary by
machine. The Windows MSVC CLI embeds a `longPathAware` manifest and uses extended
absolute paths. Windows status and checkout commands warn on stderr for each path
whose ordinary absolute spelling exceeds 260 UTF-16 code units, excluding the
`\\?\` prefix. These warnings do not reject history or change names. Other
applications can have shorter limits.

## Name diagnostics and repair

Filesystem discovery applies ignore rules before name validation. It collects all
violations into one diagnostic, with original and proposed paths quoted so control
characters remain visible. Valid sibling names are reserved before invalid
spellings are repaired; equal valid case-fold keys keep the lexicographically first
spelling. Remaining conflicts receive ` (2)`, ` (3)`, and so on, with UTF-8
truncation before the suffix when needed. Suggestions also avoid existing ignored
entries, and a renamed ancestor is reflected in every reported descendant
destination.

`init` initializes repository metadata and then repairs non-portable names; as with
ordinary initialization, existing files remain uncommitted. A `commit` whose scan
finds non-portable names repairs them throughout the observed checkout, remaps any
selected paths, and records the selected changes in one ordinary commit. Both report
every rename on stderr, and their JSON results include `renamed`. Ignored entries
are never renamed or overwritten. `--fix-names`, which 0.2.0 required, is still
accepted and changes nothing.

Repairs are local filesystem operations, not history rewrites. A local journal
records file and parent identities before mutation. Descendants move before
ancestors, through temporary sibling names, using no-replace renames. Each completed
rename is directory-synced before its progress record is synced. Interrupted repairs
resume on the next locked checkout open, checking identities and refusing an occupied
destination. Initialization publishes its metadata before repair, so an interruption
leaves recoverable state. A complete repository import preserves canonical names and
hashes; it does not repair or rewrite imported history.

## Local agents sharing a checkout

Reserve paths before editing or creating them. No server is required:

```sh
synck --json lock acquire src/existing.rs src/new.rs --owner agent-a --ttl 600
# Save result.token from the JSON response as TOKEN, then edit the reserved files.
synck --lock-token "$TOKEN" commit -m "Implement the change" src/existing.rs src/new.rs
synck lock release "$TOKEN"
```

Reservations cover files or entire folders, including paths that do not exist
and children of folders that do not exist. Names use the VCS's portable case
folding; parent and child reservations conflict. Multiple paths in one acquire
succeed or fail together. Acquisition requires clean tracked paths or absent
paths; existing untracked files, including ignored files under a requested
folder, must be resolved first. The owner is a diagnostic label. Only the random
token proves ownership; keep it private. Listing never reveals tokens.

Pass `--lock-token TOKEN` to every mutation during the edit, including
`repository create-file` and `repository save-file`. Repeat the flag for multiple
tokens. Credentialed writes require coverage for every affected path: a folder
reservation covers its descendants, but a child reservation does not authorize
moving or deleting its parent. Reserve both source and destination before a
move; reservations remain on their original paths until released. Use selected commits so an agent does not collect another
agent's unfinished changes. Agents may independently reserve and commit sibling
new files under the same new folder, including after another agent creates it.

`synck lock renew TOKEN --ttl 600` extends a live lease. TTL is 1–86400 seconds;
expiry is a UTC Unix timestamp. Renew before expiry. Expired reservations still
block writes: another agent can acquire a fresh token only after the path is
clean. Takeover must cover the entire old reservation: acquiring one child
cannot release its expired parent's protection of other children.
Old tokens cannot write, renew, or release a newer reservation. A write
with an expired, released or replaced token returns `LOCK_LOST`; a conflicting
reservation returns `LOCKED`. Neither error discards working files.

`lock list` includes expired reservations. To recover abandoned work, inspect
and preserve its files first, then explicitly `lock break PATH...` or release
its exact token. These commands remove reservations, never working files.
Do not automate breaking another agent's reservation. Revert, item recovery,
restore-tree, checkout selection and name repair conservatively require ownership
of all reservations because they can affect an entire tree.

These are cooperative locks enforced by Synck's checkout mutation APIs, including
exports into the same checkout. Ordinary editors, shell writes, other repositories
exporting into this checkout, and direct database access can bypass them. Every
agent must acquire before reading/editing and stop editing when its lease is lost.
For saves submitted through Synck, retain the `--base-content` check as well.
The short repository OS lock serializes commands; it is not held during editing.
Concurrent commands queue for it; one returns `BUSY` only after waiting 30
seconds, and can then be retried.

Reservations live in the origin's `.synck/agent-locks.sqlite3`, separate from
disposable projection caches and canonical history, so they hold in every clone:
a commit, move, revert, recovery, version restore or push from any working tree
that touches a reserved path needs its token. Each reservation records the
working tree that took it, and commands that only rewrite working files —
`pull`, `restore`, `restore-tree`, checkout selection, name repair and exports
into the tree — answer only to their own tree's reservations, so one agent's
lease never stops another clone from pulling the holder's commits. `status`
lists every reservation with its holder and expiry. Cache rebuilding preserves
them; archives and repository imports omit them. Do not delete this database to
clear locks. Leases are not history. A sync server serving the repository takes
and enforces remote leases in this same table, so `lock list` shows them too.

## Clones: one working tree per agent or person

`synck clone <repository> <directory>` makes another working tree of a
repository on this machine. It reads the origin's history and stored content in
place, so it costs only its working files; `--include PATH` (repeatable) checks
out only those files and folders, and `--author NAME` names its commits.

```sh
synck clone /work/matter /work/matter-agent-a --author agent-a --include Drafts
cd /work/matter-agent-a
synck commit -m "Revise the brief"   # lands in the origin's history at once
synck pull                           # bring in everyone else's commits
```

Every working tree, the origin's included, is based on one commit, recorded in
`checkout.json` as its baseline. `status` and `diff` compare with the baseline,
so commits made from other working trees never look like local edits. `pull`
writes what changed since the baseline to every file without a local change,
keeps local changes, and then bases the tree on HEAD. `commit`, `revert`, `mv`,
`recover` and `version restore` pull first, so commits that touch different
files land from every working tree with no extra step; one that meets a file
changed both here and in history stops with `CONFLICT` and the paths, having
written nothing. `pull --include PATH` then changes the checked-out paths;
`checkout PATH...` checks out more paths, keeping local changes.
`edit PATH --old TEXT --new TEXT [--all]` replaces exact text in one step,
checking the file out first if needed; `--old` must occur once, or with
`--all` at least once. A server checkout has no `edit`.

### Changed on both sides

`synck pull` merges a file whose content changed both here and in history:

- Text is merged three-way from the baseline's version. Where both sides
  changed the same lines, the file gets markers:

  ```text
  <<<<<<< ours
  this working tree's lines
  =======
  the repository's lines
  >>>>>>> theirs
  ```

- Anything else keeps this tree's version and writes the repository's beside
  it as `<name>.~theirs.<ext>`, for example `plan.~theirs.docx`. Folio sheets
  and presentations (`.fsheet`, `.fslides`) are text but are kept this way
  too: their lines depend on each other, so a formula would point to another
  row after a merge with an inserted one.

A clean merge is an ordinary change; review it and commit. The others are
conflicts: `status` lists them and `commit` refuses until each is resolved.
Edit the file (remove every marker, or keep the version you want), delete the
`~theirs` copy or keep it as a new file, then run `synck resolve PATH...`.
A program that merges a file kept twice also needs the version both sides
changed: `synck export PATH DESTINATION --base` writes it, and `status --json`
gives its `base_blob_id` with the conflict. It is the same version until the
conflict is resolved, also after more pulls, and absent when both sides added
the file. A server checkout has `export` only with `--base`.
`restore` and `restore-tree` drop a conflict along with the merged file.
Changes that are not content, such as a move against an edit or a deletion
against an edit, are not merged: `pull` fails with `CONFLICT`, writes nothing,
and the change has to be made the same way here or undone with `restore`.
Prevent conflicts in files that cannot merge with a reservation.

A clone holds the origin's repository lock for each command, waiting for the
other working trees' commands rather than returning `BUSY`. The origin must be on
a local disk: `clone` refuses SMB, NFS, AFP and WebDAV, where SQLite cannot lock
safely. Item and `repository` commands take the origin's path; `fsck` in a clone
verifies the origin's history, its stored content and the clone's files, and
`storage optimize` runs only in the origin. Moving or deleting the origin breaks
its clones. `info` starts with `origin` or `clone of /work/matter`; `status` in
a clone starts with the same line, counting the commits waiting to be sent
(`origin` and `held_commits` in JSON).

### Held clones: private until pushed

`synck clone --hold` makes a clone whose commits stay in it until `synck push`:
a draft of the real files, for instance one folder with `--include`, that
nobody else sees until it is ready. The clone keeps its own copy of the
origin's history (about 1.5 MB for a 900 MB repository) and stores content in
the origin, so `status`, `log`, `diff`, `restore` and `revert` work as in any
clone. `status` counts the held commits and `log` shows `held` in place of
their sequence (`"held": true` in JSON).

```sh
synck clone /work/matter /work/matter-draft --hold --include Drafts
cd /work/matter-draft
synck commit -m "First pass"       # held here
synck commit -m "Second pass"      # held here
synck push                         # both land in the origin, in order
```

`pull` takes in the origin's newer commits. `push` pulls, then appends the
held commits to the origin in order. A commit's ID does not depend on where it
lands, so each keeps the ID it was given when committed.

Held commits are proposals: the origin decides. A held commit names the item
heads it was made from, and its ID hashes them, so once the origin has changed
one of its items it can never be accepted there. `pull` then **withdraws** it:
the held commits before the first such one stay held with their IDs, and that
one and every later one leave the clone's history. Their changes stay in the
working files, merged with the origin's as
[above](#changed-on-both-sides): text three-way with
markers, any other file kept with the clone's version and the origin's beside
it. `pull` names the paths and the withdrawn saves (`unwound` and `withdrawn`
in JSON). Check the files, `synck resolve` any conflicts and commit; `push`
sends the held commits and the new one. `push` makes the same pull, then stops
with `CONFLICT`, the paths and the withdrawn saves, sending nothing. A move or
deletion against an edit stops the pull as in any clone, with the held changes
already in the working files. Held commits are not backed up and nobody else
sees them until pushed. `gc` in the origin keeps their content; delete a held
clone only after pushing it.

### Withdrawn saves

A withdrawn commit is kept in the clone with its commit ID, exactly as it would
be proposed to a server, and a label, `w1`, `w2`, …, that is never reused.

```sh
synck withdrawn                                # list them, newest first
synck withdrawn show w2                        # what it changed
synck withdrawn export w2 brief.docx ../w2.docx   # the bytes it saved
synck withdrawn discard w2                     # or --all
```

`status` counts them (`withdrawn` in JSON), and `show` of a withdrawn commit ID
names its label. Each accepts a label or the complete commit ID. A withdrawn
save is kept for 90 days after it was withdrawn: until then its content is
protected from `gc` (in the origin's store for a local clone, in the clone's
own for an HTTPS clone), and `fsck` checks that it hashes to its ID and that its
saved bytes are intact. Then `withdrawn` stops listing it and `gc` removes it
and names it (`expired_withdrawn` in JSON). `discard` removes one at once.
Withdrawn saves are this clone's: nobody else sees them, and deleting the clone
deletes them.

### HTTPS clones: a sync server as the origin

`synck clone https://HOST/v2/repositories/REPO_ID DIRECTORY --author NAME`
clones a repository from a [sync server](https://github.com/synergyos/synckhub/blob/dev/docs/community-server.md), with a read or write
token in `SYNCK_TOKEN`; `http://` is accepted only to this machine. The clone
verifies the server's whole history from its first commit, page by page, and
keeps it and the content it names in its own `.synck`, so it works offline.
The token is kept in `.synck/remote-token` (mode 0600); replace that file to
change it.

```sh
SYNCK_TOKEN=... synck clone https://sync.example/v2/repositories/0190... matter --author laptop
cd matter
synck commit -m "Revise the brief"   # sent to the server at once
synck pull                           # take in everyone else's commits
```

If the transfer is interrupted, repeat the same clone command in the same
destination. The clone publishes its metadata from a private sibling
directory once it can resume. A process killed sooner may leave a
`.synck-clone-*` directory beside the destination with partial bootstrap files.
The clone keeps verified history pages and complete objects. The object that
was downloading starts again from the beginning.
The server URL, repository generation, author and checkout options must match.

Add `--on-demand` to verify and retain the same history and metadata while
fetching file content for the checkout. Combine it with `--include PATH` to
materialize only selected files or subtrees. Pulls fetch content as needed
for the working tree. Commands such as `restore`, `diff` and `export-tree`
fetch older content when they need it and cache the verified bytes in
`.synck`. If the server is unavailable, operations that need uncached content
fail with the affected path or revision. Cached content can be read offline.
`repository verify DIR` and `fsck` work with full and on-demand clones.
For an on-demand clone they report uncached content in `remote_backed_objects`.
An archive requires every referenced object locally.
To obtain a complete copy directly from the server, use
[`synck repository import URL DIRECTORY`](portable-repository.md#copies-from-a-sync-server).

- `commit`, `revert`, `mv`, `recover`, `duplicate`, `adopt` and `version` take
  in the server's newer commits first, then send theirs. When the server cannot
  be reached the commit stays here, held, and the command says so; `status`
  lists held commits and `push` sends them. `--hold` keeps every commit until
  `push`, as in a held clone.
- A commit keeps its ID on the server. Its operation ID there is its commit ID,
  so a push repeated after a lost reply finds the accepted commit instead of
  adding it again. The submission uses the installed cursor's generation and
  carries any subtree guards prepared with the local commit.
- A held commit that changes an item the server changed too is withdrawn at
  `pull` or `push`, with every later unaccepted commit. A conflicting folder
  move can require the user to align the working tree with the server's move
  before retrying. Withdrawn changes stay in the working files and can be merged
  as in a held clone. Until then `commit` stops with `CONFLICT`.
- `lock` commands take, list, renew, release and break the server's leases,
  after the same local check that the paths are clean. Local commands do not
  check leases in an HTTPS clone: the server checks them when a commit arrives,
  with the tokens given by `--lock-token`. A commit to a path someone else
  reserved is refused there (`LOCKED`) and stays held.
- `UNREACHABLE` means nothing was sent or taken in; `SERVER` carries the
  server's refusal in `status` (for instance `FORBIDDEN` for a commit sent with
  a read token, which stays held).
- An encrypted repository has no working tree here: this client holds no key.
  `clone` refuses it; copy it with `synck repository import URL DIRECTORY`
  (see [portable repositories](portable-repository.md#copies-from-a-sync-server)).
  An HTTPS clone cannot be cloned again or served; clone the server URL instead.

### Server checkouts: working files without history

`synck checkout https://HOST[/BASE]/v2/repositories/REPO_ID [DIRECTORY] --author NAME`
writes the working files of a repository a [sync server](https://github.com/synergyos/synckhub/blob/dev/docs/community-server.md) holds,
with the token in `SYNCK_TOKEN`; `--include PATH`, repeated, writes only those
files and folders. It keeps no history: only each file and folder as the
server last served it, and the content of those versions, verified by hash. It
trusts the server for everything else, which is why `synck clone` is the
default way to work and this is not. To resume an interrupted checkout, repeat
the same command. Edit the files with any tool.

```sh
SYNCK_TOKEN=... synck checkout https://sync.example/v2/repositories/0190... work --include Drafts --author agent
cd work
synck checkout Briefs                # write Briefs as well
synck fetch Drafts                   # what changed on the server, writing nothing
synck commit -m "Revise the brief"   # one proposal, sent at once
```

- `status` says it is a server checkout (`"kind": "server_checkout"` in
  `--json`); `diff` compares the working files with the versions last read,
  Office documents, PDFs and folios by their text.
- `pull` reads the server's changes since the last read and merges them with
  local changes as a clone's pull does: text three ways, other files with a
  `~theirs` copy, and a move or delete against an edit stops with `CONFLICT`.
  `resolve` marks a conflict done. `pull --include PATH` replaces the paths
  and needs a clean working tree. When the server answers that what the token may read
  changed (`STATE_RESET`), `pull` reads the paths again from the start: files
  no longer served are removed, newly readable ones written, and a file no
  longer served that has local changes stays as a new file, listed in `kept`.
  `--json` lists written paths in `updated`, removed ones in `removed` and
  files left with conflicts only in `conflicts`. A checked-out path the
  server no longer serves is listed in `lost_paths`; the checkout follows
  instead the folders under it the server still serves, keeping the folders
  between as ones above them. Files under it that belong to no remaining
  path are removed when unchanged, and kept and listed in `kept` when
  changed; they are no longer part of the checkout. Only when nothing at all
  is left does the lost path stay checked out.
- `checkout PATH...`, inside the checkout, writes those repository paths as
  well and follows them; it may run with local changes. It reads every
  followed path again from the start, so it also takes in the server's changes
  to them, as `pull` does. A path already checked out changes nothing.
- `fetch [PATH]` lists what changed on the server under a file or folder
  (from the current directory, which is the default) since the last pull,
  reading only that subtree, and changes no file. Each change is in one group:
  changed on the server only (`server`; a pull applies it), changed here too
  (`both`; a pull merges it or stops with `CONFLICT`), or added or removed on
  the server (`added`, `removed`; moved out of the path counts as removed). A
  path is where the item is here, or for an addition where the server put it.
  `--json` prints `path` (empty for the whole checkout), `base` (the sequence
  the checkout is at), `through` (the server's), `fetched_at` and the four
  lists. `base` and `through` are repository positions; the checkout's own
  commits never show as server changes, as their items' versions are the
  base's. `status` then says the server is ahead under that path
  (`server_ahead` in `--json`, the same records) until a pull takes the
  changes in. When the server answers that what the token may read changed,
  `fetch` fails with `SERVER` and status `STATE_RESET`, naming on stderr the
  checked-out paths the server no longer serves there (or names only as a
  bare folder above what the token may read): `pull` reads the paths again.
- `commit -m MSG` sends one commit at once, based on the versions last read.
  If the server has a newer version of an item it changes, the commit is
  refused (`CONFLICT`, listing the paths) and nothing here changes: `pull`,
  then commit again. `commit --dry-run` lists what it would send. A commit cut
  off before its answer is finished by the next `commit`, `pull` or `push`
  under the same operation ID; `status` shows it as `pending_commit`.
- `restore PATH` puts back the version last read, or with `--item-seq` an
  older one; `versions` and `history` read a file's history from the server.
- `log`, `show`, `compare`, `diff A B`, `restore-tree`, `revert`, `recover`,
  `deleted`, `export`, `fsck` and the other history commands refuse
  and point to `synck clone`.

The checkout's state is in `.synck`: `config.json` (`"kind":
"server_checkout"`), `remote-token` (the CLI's; a program using
`synck_local::server_checkout` may pass a token on each open instead), the
versions last read in
`repository.local.sqlite3` (tables `local_checkout_items`, `local_checkout_roots`
and `local_checkout_position`; unlike a clone's, not rebuilt from history),
their content in `objects/`, what `fetch` found in `fetched.json`, and while
unfinished `pull.json` or `commit.json`. A pull writes its files from content already fetched, so one cut
off is finished by the next command without the server. Folders above the
included paths are kept as they were when the path was added.

## Alternatives instead of branches

An alternative is a copy of a file or folder inside the same history: a design
option, another cut, a second draft of a clause. There are no branches.

```sh
synck duplicate Design "Design option B"     # copy and commit
# ... edit and commit inside "Design option B" ...
synck adopt "Design option B" Design         # take it back
```

`duplicate SOURCE DESTINATION` copies the committed file or folder and commits
the copies; each records the revision it began as (`derived_from`). Both stay
visible, versioned and comparable (`compare`, `diff`). `adopt ALTERNATIVE
ORIGINAL` makes the original match the alternative, path by path, in one
commit: a file at the same relative path gets the alternative's content as a
new version recording where it came from (`merged_from`), a file only in the
alternative is created, and a file only in the original is deleted, so the
original keeps its items, identities and history. Both need the paths clean in
the working tree and write the files before committing; an interruption leaves
the written files as ordinary changes. Delete the alternative afterwards if it
is no longer wanted; its history stays.

## Content and imported email

FILE content is stored as its exact bytes, and its object ID is their SHA-256, so
`sha256sum` confirms a file and identical bytes are stored once. Captures stream
with bounded memory. CHUNKED is the CLI initialization default; WHOLE_FILE is
available with `--storage-mode`. Chunking uses FastCDC and, for Office files, ZIP
member boundaries; small inputs are stored directly when compression does not help.
File exports and restores return exact source bytes.

An `.eml` or `.msg` file in a working tree is an ordinary FILE. Committing never
converts it. `synck repository import-email` creates an EMAIL record, linked to a
folder with `--link`, and leaves the file alone. `synck item export` writes its
original source to disk. An email has no name: its
title is its subject unless set otherwise, and two emails may share a title. The
stored `title` exists only when the import names one. No provider acquisition client
ships in 0.2. Originals and extracted attachments are retained; Markdown/HTML rendering is
computed when read. EMAIL creation metadata records the parser version.

## Inspect, restore and undo

```sh
synck log --oneline
synck history notes.txt
synck versions notes.txt
synck show HEAD
synck diff
synck export notes.txt ./saved-notes.txt --item-seq 2
synck export-tree HEAD ./exported-tree
```

`diff` shows a line patch for text files. For a Word, Excel or PowerPoint
file (`.docx`, `.xlsx`, `.pptx`) or a PDF it compares the document's text
instead of its bytes: Word paragraphs, slide paragraphs under `Slide N`, sheet
cells as `A1: value (=formula)` under `Sheet N`, and PDF paragraphs under
`Page N`. Each hunk header names the slide, sheet or page the hunk starts in,
as Git names a function. JSON marks this `DOCUMENT`; the patch describes the
text and cannot be applied to the file. A change only in formatting, images or
anything else outside that text, and a document that cannot be read, shows as
a binary difference. Files over 8 MiB are not compared.

A folio (`.folio`) is compared by its parts in their order: each document, sheet
and presentation as its own source text under `=== Name (file) ===`, then the
fields, then a line per asset with its size and SHA-256. Comments, saved results,
the sources of answers and the earlier version kept for tracked changes are
left out.

A PDF's text is what its pages draw, read through each font's Unicode map or
encoding. Lines that wrap join into one paragraph, so a word added to a
paragraph changes one line of the diff. A hyphen at a wrap is kept, since it
may be part of the word. A scanned page has text only where OCR added it.
Encrypted PDFs, compression other than Flate, and annotations and form fields
are not read.

Commit log order is repository publication order. Item history follows stable
identity through moves/renames. A FILE content revision is distinct from a named
version label: labels point at FILE item sequences and do not store duplicate
content references. `version list/create/promote/demote/set-description/tombstone`
manages those labels. Tombstoning a label does not delete its FILE history. Each
new FILE gets its first label in the commit that creates it.

`restore` and `restore-tree` change working files; recording them requires a
commit. `restore-tree <revision>` discards every working change and writes that
commit's tree, leaving ignored entries alone. `status` then shows the earlier
tree as changes against HEAD, with moved and edited items keeping their
identities: plain `restore-tree` returns to HEAD, and `commit` records the
rollback. `revert` appends a compensating commit, preserving prior history. Durable
recovery intents retain the metadata and expected plaintext identities needed
to finish interrupted operations. Do not delete intents as if they were caches.
Export commands refuse existing destinations and publish validated output only.
`deleted` lists trash, and `recover` restores retained items through new history.

## Working-tree files

These files are outside the repository format: no hash covers them, and
copies do not carry them.

`.synck/checkout.json` holds mutable checkout state, apart from the file that
identifies the repository. It is an object with `paths` (array of selected
relative paths; empty means all), `hidden_files` (`ignore`, default, or `track`),
optional `pending`, which holds `previous_paths` (null or an array) while
transitioning its materialized paths, and optional `baseline`: the `repo_seq` of
the commit the working files are based on, which is HEAD unless another working
tree has committed since. A missing `baseline` means HEAD. Optional
`committing` is the `operation_id` of a commit this working tree is making at
HEAD; at open, if that commit is in history past `baseline`, it becomes the
baseline, and the field is cleared whenever the baseline is written. A missing file means
the repository has no working tree, and a `FOLLOWER` has none whatever the file
says. It is not canonical history and copies do not carry it.

`.synck/conflicts.json`, present only after a pull merged files, is an array of
`{path, item_id, head_seq, digest, theirs, conflicted}`: the file merged, the
repository head it took in, the SHA-256 of the merged file, where the
repository's version was written when the file is not text, and whether a
decision is still needed. It is working-tree state, not history.

A clone is another working tree of a repository on the same machine. Its
`config.json` names the absolute path of the origin's root in `origin`, and its
`.synck/` holds `config.json`, `checkout.json`, `lock` and `tmp/` but no history
or objects: it reads the origin's `repository.sqlite3`, `objects/` and
`object-store.sqlite3` in place, holding the origin's `lock` while it does.
A clone is not a repository a reader can open on its own, and it cannot be
copied or cloned; `synck repository export` gives a repository.

A held clone (`"hold": true`) also has its own `repository.sqlite3`: a copy of
the origin's history made when it was cloned, with its unpushed commits after
it. Its sequence numbers and checkpoints are its own; commit IDs are the
origin's. `held.json` holds `origin_seq`, through which every origin commit is
in the copy, and `pushed_seq`, through which every commit of the copy is in the
origin. Its content objects are written to the origin's store, and the origin's
`pins/<SHA-256 of the clone's root path>.json` names them, as `{"clone": path,
"objects": [object IDs]}`, until they are pushed; optional `withdrawn` is an
array of `{"until": RFC 3339 time, "objects": [object IDs]}` for withdrawn
saves. `gc` keeps every object a pin names, a withdrawn entry's until its
`until`, and removes the pins of clones that are gone. Neither file is history.

A held or HTTPS clone's `withdrawn.json`, present once a pull withdrew a held
commit, is `{"next": n, "saves": [...]}`: `next` is the number the next
withdrawn save is labelled with (`w<n>`), and each save is `{label, commit_id,
metadata, saved_at, withdrawn_at, records, metadata_objects, changes, files}`.
`metadata` is an object of the commit's `author_id`, `committer_id`, `message`
and `occurred_at`, and `records` its item and ref envelopes, each in lowercase
hexadecimal, so the events and header hash to `commit_id` as any commit's do.
`metadata_objects` maps each metadata ID the events name to its stored bytes in
lowercase hexadecimal. `changes` and `files` are what `show` listed and the
paths, object IDs and sizes of the file contents the commit saved. A save is
kept until 90 days after `withdrawn_at`. An HTTPS clone's `gc` keeps the
objects of the saves it has not expired. It is not history.

## Verification, caches and copies

`fsck` checks canonical history/checkpoints and objects. It reports missing
payloads as thin history; present invalid bytes are corruption. A cache cannot
prove that a repository is correct. `repository.local.sqlite3` holds checkout
projections and scan digests; `repository.state.sqlite3`
holds historical indexes. Missing caches are rebuilt under the repository lock,
without accepting working-file edits or changing commit identity. Existing
malformed databases fail explicitly rather than being silently reset. History
reads catch a valid but stale index up before using it, including in a normal
checkout; being behind canonical history is not an integrity failure. `fsck`
checks stored row validity before decoding checkpoints so malformed timestamps
are reported with the affected commit and field, also under `--json`.

`repository.local.sqlite3`, `repository.state.sqlite3`, their SQLite sidecars and
scan caches are disposable and outside the format. `agent-locks.sqlite3`,
`checkout.json` and the recovery journals beside it are not disposable. A database's
`-wal` sidecar holds committed transactions between commands, so never copy a SQLite
main file without it: use SQLite's backup API or copy the quiescent `.synck` whole.
Delete a disposable database with its sidecars; a local database whose main file is
gone has its stale sidecars removed when it is rebuilt.

The state cache holds `vcs_state_nodes`, `vcs_state_roots` and
`vcs_state_projection_heads`. Historical listings create and replay a missing cache
under the repository lock, and explicit index rebuilding repairs damaged contents
without modifying canonical history. `repository.sqlite3` has no `local_*` tables:
FILE-head projections, plaintext digests and filesystem observations live in
`repository.local.sqlite3`, whose schema version is an implementation detail. Local
transactions may read canonical history through a read-only attachment and cannot
write it. Acceptance and projection updates are separate transactions, and recovery
replays accepted history after an interrupted update. Changed working files are
never promoted into history during a rebuild.

`storage` reports physical usage, `storage optimize` changes supported physical
storage, and `gc` removes unreferenced content. Reachability includes all retained
revisions and ref events, not just current heads. These commands do not erase
referenced content or rewrite history.

`repository export DEST` creates a verified complete portable copy, excluding working files
and caches. Missing referenced objects prevent a complete archive. Imported
copies and sparse checkout behavior are described in
[portable repositories](portable-repository.md). For direct save APIs, base
conflicts and accepted-write recovery, see [application integration](integration.md).
