# Portable repositories

A portable repository is a directory containing `.synck/` canonical history and
objects. It need not have a working tree. Its exact layout, schema, encodings and
verification procedure are defined by the [format specification](spec/format.md).

## Read and verify

```sh
synck repository verify ./copy
synck repository log ./copy
synck item list --path ./copy
synck item list --records --path ./copy
synck item show ITEM_ID --path ./copy
synck item export FILE_ID ./report.pdf --path ./copy
```

Opening validates identity and schema without repairing history. Explicit
verification checks event/commit hashes, structure, publication checkpoints,
metadata and objects. Missing payloads are reported separately from corruption.
A valid thin repository can support structural history while some typed reads
or exports are unavailable. Existing malformed caches or databases are not
silently reset by opening them.

`repository verify` also checks full and on-demand sync server clones. It
reports any uncached content of an on-demand clone in `remote_backed_objects`.
Use working-tree commands to modify a server clone.

The typed reader supports FILE/FOLDER, CHAT and EMAIL. FILE exports return exact
original application bytes. Historical reads use a
published boundary; refs and item histories retain their separate sequences.

## Copies

```sh
synck repository import ./my-repository ./my-copy
synck repository checkout ./my-copy --author "Alex"
```

`repository import SOURCE DESTINATION` copies a repository on this machine, or
one a [sync server](https://github.com/synergyos/synckhub/blob/dev/docs/community-server.md)
serves, into a new directory as a follower. `repository export DESTINATION
[--path SOURCE]` is the same copy, read from a repository on this machine,
including a working repository or a local clone. Every copy takes the same
path: the
source's published history is read as protocol 2 pages, each page is verified,
each commit is replayed, and every object it names is copied as stored and
checked against its ID. The copy keeps the source's history exactly: its
repository ID, generation, positions, acceptance times, checkpoints and
envelopes, so its head checkpoint is the source's. Working files and cache
databases are not copied. `repository verify` runs before the copy is
published from a private staging directory; an existing destination is never
overwritten. After an interruption, run the same command again to resume.

`--only` takes part of the repository:

- `--only history` copies history and its metadata objects without file
  content. The copy opens and lists its history; `repository verify` names the
  content it lacks.
- `--only objects` copies into an existing copy of the same repository (same
  ID and generation) the content its history names and it lacks, each object
  verified and stored on its own. A later run copies only what is still
  missing. History and objects may come from different sources.

A program copies from its own storage with
`synck_local::portable::copy_repository` and an implementation of
`synck_local::Source`: history pages as protocol 2 serves them, and objects by
ID. The copy verifies both, so the source is trusted for nothing.

Without `--only` the copy is complete: a source that lacks an object history
names fails the copy. WHOLE_FILE stores one object per file; CHUNKED stores
deduplicated chunks in SQLite. `--storage-mode WHOLE_FILE|CHUNKED` picks the
copy's layout without changing any object ID; by default it is the source's,
or WHOLE_FILE from a sync server.

### Copies from a sync server

```sh
SYNCK_TOKEN=... synck repository import https://sync.example/v2/repositories/0190... ./copy
synck repository verify ./copy
```

A sync server's repository URL needs a read token in `SYNCK_TOKEN`. Verified
pages of an unfinished commit stay on disk until that commit can install
atomically. An encrypted repository is copied the same way: names are tags,
metadata and content stay ciphertext, and frames verify without a key. Keys are
the product profile's and are never copied, so this CLI can verify the copy and
list its history but not read its content. Federation domain cursors, which
protocol 2 does not carry, are not copied.

## Checkout and authority

A checkout materializes FILE/FOLDER state so ordinary applications can edit it.
`repository checkout --include PATH` can select subtrees. Selection changes
which paths are on disk, not which history is retained. Unselected paths must
not be interpreted as deletions. Checkout transitions and their intents are
durable; scan and projection caches are rebuildable.

Imported copies are FOLLOWERs. An independent editable continuation has no
synchronization/rejoin guarantee. `repository activate` is an explicit local
source-retirement acknowledgement, not a distributed fencing mechanism.
It cannot prove another writer has stopped. Follow the command's required
acknowledgements and preserve the source until its replacement is verified.

Application integrations can use direct `repository create-file`, `save-file`,
`duplicate`, `import-email`, `create-chat` and `append-chat`; see [integration](integration.md). Recovery of an
accepted but incompletely projected write uses `synck repository finalize PATH`.
The transaction that accepts a commit also publishes it, with its `repo_seq` and
checkpoint, so a repository never holds accepted, unpublished commits. This
explicit recovery catches up the derived indexes and the checkout after an
accepted write; it preserves commit IDs and working-file edits. If that
post-acceptance work fails, the CLI reports `ACCEPTED_NEEDS_RECOVERY` with the
accepted commit ID and `repository finalize` guidance; the nonzero command exit
does not mean the commit was rejected. Repeating such a write under a new
operation ID risks a duplicate accepted action. See the
[publication contract](spec/format.md).

## Retention boundary

A verified complete archive is suitable input to a separate archival service.
It is not itself immutable storage. Continuous regulated capture needs durable
progress, pins until verified acknowledgement, independent permissions, holds,
retrieval and long-term reader availability. It must cover accepted unpublished
records and survive history replacement. Periodic exports alone cannot preserve
records deleted between exports.

A future administrative rewrite may replace history under the same repository ID. It
must allocate a new generation, validate structural dependencies and bases, and
publish the replacement atomically. Clients must reconcile explicitly and revalidate
pending proposals; a reclone is not the required mechanism. Original exports keep
their generation, IDs, salts and bytes.

Archive credentials must prevent live-repository administrators from changing
retained copies. Retention periods, legal holds, classification, immutable storage,
redundancy and preservation of encryption keys belong to that separate product,
which must retain compatible readers or verified migrations despite this project's
pre-1.0 single-format policy. Synck 0.2 implements none of this: no administrative
rewrite command, capture pins, acknowledgement service or WORM compliance. Its
complete export is the foundation, not a substitute for those controls.
