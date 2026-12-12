# The sync server

`synck-server` serves repositories over protocols 2 and 3 ([spec/protocol.md](spec/protocol.md))
to one owner's devices and agents and to the people they give a token. It is to
a hosted service what a plain Git server is to GitHub: no users, folder
permissions, encryption, mail or web UI. It is a separate binary and crate,
[`crates/synck-server`](../crates/synck-server), licensed AGPL-3.0-only; the
rest of Synck, the `synck` client included, is Apache-2.0. It builds on
`synck-local`'s public repository API (`synck_local::server_support` and
`synck_local::portable`), which anyone may use to write their own server.

## Use

```bash
synck-server init ~/synck-state
synck-server token add ~/synck-state --name laptop --access write --repository ~/Documents/personal
synck-server ~/synck-state --listen 127.0.0.1:8740 ~/Documents/personal ~/Documents/work
```

- `init` creates a private state root (mode 0700): `server.lock` and
  `state.sqlite3`.
- `token add` prints the token once; only the SHA-256 of its secret is kept. A
  token is `read` or `write` and names the repositories it may use. `token
  list` and `token revoke <name>` work while the server runs and apply at the
  next request.
- `synck-server STATE` takes repository directories that order their own
  history (not clones or followers) and routes each by its repository ID. It
  reads them without their lock, so their working trees keep working. One
  server per state root.
- It listens on loopback only. Protocol 2 requires TLS on any network;
  Caddy on the same host terminates it ([TLS](#tls)).
- `synck-server` has no JSON output.

## Try it on one machine

Without Caddy, a clone on the same machine talks to the server over plain HTTP.
`synck-server` prints each repository's ID as it starts (`serving <repo_id>
from …`):

```bash
SYNCK_TOKEN=<token> synck clone http://127.0.0.1:8740/v2/repositories/<repo_id> /tmp/laptop --author laptop
```

`http://` is accepted only for `localhost`, `127.0.0.1` and `[::1]`, and the
server listens only on loopback. Another machine, even on the same home
network, connects through HTTPS ([TLS](#tls)).

## Compared with Git's servers

Git has two built-in ways to serve repositories:

- `git daemon` speaks Git's own protocol with no login and no encryption. It
  is meant for public read-only access; pushing through it is off by default.
- Git's smart HTTP is `git http-backend` behind a web server such as Apache or
  nginx. The web server does the login and the TLS; Git does the transfer, and
  both fetching and pushing work.

`synck-server` sits closest to smart HTTP, as one program:

- **Login is built in.** Each device or agent gets a named token, read or
  write, for chosen repositories; revoking it takes effect at the next
  request. Git leaves this to the web server.
- **TLS comes from Caddy**, as smart HTTP's comes from its web server, but
  Caddy gets and renews the certificate itself.
- **Every commit is checked as it arrives**, as in the repository itself. A
  commit that touches a file someone else changed is refused with `CONFLICT`,
  and the client merges with `pull`, as `git push` is refused when the branch
  moved. There are no branches and no force push: history only grows.
- **Retries are safe.** A commit carries its ID and gets a receipt; a client cut
  off before the answer asks again and finds it accepted, never sending it
  twice.
- **Leases** let an agent reserve a file that cannot be merged, such as a Word
  document. Git servers have no locks (Git LFS adds them).
- **Offline commits are proposals.** A client keeps a complete, verified copy
  and keeps committing while the server is away; `push` sends those commits
  later, each with its ID. The server decides: a commit that touches a file
  changed on the server meanwhile is not taken, and `pull` puts its changes
  back in the client's files, merged, to be committed again. Git commits
  offline too, but a refused push leaves the merge or rebase to the user.
- **Objects travel in packs** of up to 512 objects and about 64 MiB per
  request, where Git sends one pack per fetch or push. A transfer cut off
  resumes from the pack it was in.

## TLS

[`deploy/Caddyfile`](../crates/synck-server/deploy/Caddyfile) puts Caddy in front of the server.
Caddy obtains and renews a public certificate by itself, and clients check it
against the system's trusted roots. On a Linux host with a DNS name pointing at
it and ports 80 and 443 open:

1. Install `synck-server` (a Linux release asset, or `cargo build --release
   -p synck-server`) and Caddy (its package runs it as the `caddy` service),
   then run `synck-server init` and `synck-server token add` as the owner.
2. Copy [`deploy/synck-serve.service`](../crates/synck-server/deploy/synck-serve.service) to
   `/etc/systemd/system/`, set the owner, the paths and the repositories, and
   run `systemctl enable --now synck-serve`.
3. Put the host's name in `deploy/Caddyfile`, copy it to `/etc/caddy/Caddyfile`
   and run `systemctl reload caddy`.
4. On each device: `SYNCK_TOKEN=<token> synck clone
   https://sync.example.com/v2/repositories/<repo_id> <directory> --author
   <name>`. `synck info` in a served repository prints its ID.

Leave the server on `127.0.0.1`: Caddy is the only listener on the network.

## Write path

- Upload pages are kept in `state.sqlite3` until their commit is accepted or
  the upload expires, 24 hours after its first page; expiry is never extended.
  Expired uploads are deleted when another page arrives. The streaming summary
  of each upload is in memory and rebuilt from its pages after a restart.
- An object upload is written to `<state>/tmp`, checked against its ID and its
  declared size, then stored in the repository under the repository lock. A
  pack's objects are each written and checked, then stored together under one
  lock. Its form is checked when a commit names it, since only the commit gives
  it a role; an object named in several roles is checked in each form they
  select, on item and attached-ref events alike. It is
  durable once a commit is accepted: acceptance checkpoints the object store
  first, so an upload lost to a crash answers `OBJECTS_MISSING` and is sent
  again.
- The server keeps an idle connection to each repository's history and
  object databases. They keep their WAL when a connection closes, and a
  database with no connection open rebuilds its WAL index from the whole WAL
  at the next open.
- Operation IDs belong to the token's name and the history generation: one
  token's uploads, digests and receipts are not another's, and a token
  revoked and added again under its name keeps them.
- A submission is verified again from its pages, then its request digest is
  recorded before acceptance, so a receipt always has its digest. A later
  request replaces the digest while its operation has no accepted commit, so a
  refused submission does not hold the operation. Acceptance
  is `synck_server::ServedRepository::accept`: the repository lock (waited for, as
  a clone waits for its origin's), Core's checked FILE/FOLDER append with refs
  and head guards, which publishes the commit. A pushed commit carries no
  subtree guard, so a folder trash that would leave a live item the commit
  neither trashes nor moves out, such as a file added since, is a conflict.
  One submission is accepted at a time
  across all repositories, and the whole proposal is in memory while it is
  accepted.
- The working tree of a served repository takes in accepted commits at its
  next `synck pull`, as it does a clone's. `synck gc` there may remove an
  object uploaded for a commit not yet submitted; the submission then answers
  `OBJECTS_MISSING` and the client uploads it again.
- A proposal needs every metadata object it names, uploaded through `PUT
  /objects` like content; acceptance installs them in the repository's
  history in one transaction, and `GET /objects` serves them from there.
- An object download checks that every requested object is stored first, then
  reads and checks each one as it is sent. It holds one of the 16 blocking-job
  slots while the client
  reads it.

## Clients

`synck clone https://HOST/v2/repositories/REPO_ID` makes a working tree that
pulls and pushes over these routes ([HTTPS clones](local-repository.md)). The
server's own repository directory keeps working as before; its working tree
takes in remote commits at its next `synck pull`.

Without a clone, `synck ls`, `stat`, `cat`, `tree` and `find -name` read the
current tree over protocol 3, with the token in `SYNCK_TOKEN`:

```sh
export SYNCK_TOKEN=...
synck ls -l https://sync.example/v2/repositories/0190.../Drafts
synck cat https://sync.example/v2/repositories/0190.../Drafts/brief.txt
synck find https://sync.example/v2/repositories/0190... --name '*.pdf'
```

`ls` lists a folder's files and folders and then its records (email, chats)
by item ID; `cat FOLDER/ITEM_ID` renders a record from its own history as
`synck item show` does. `tree` and `find` walk files and folders only.
`--json` prints each entry's path and protocol state. An encrypted repository
cannot be read this way. The reading code is `synck_local::remote_read`.

`synck checkout URL [DIR] --include PATH` writes working files without the
history ([server checkouts](local-repository.md#server-checkouts-working-files-without-history)):
it follows its paths through rooted `/state` reads, resolves them with
`/paths`, reads file versions with `/items/histories`, fetches content with
`/objects` and commits through `/proposals`. `synck fetch PATH` reads only
that path's subtree, rooted at its item, from the checkout's sequence. It
needs protocol 3.

## History and leases

- `POST /history` packs published history pages straight from the
  repository, without its lock. A cursor that is not on this history is
  `CHECKPOINT`.
- Leases follow `synck lock`: they live in the repository's own
  `.synck/agent-locks.sqlite3`, so a remote lease fences the repository's
  local working trees and a local reservation fences remote writers. `synck
  lock list` in the repository shows both. A submission presents its lease
  tokens in `synck-lock-token` headers; writing a reserved path without one is
  `LOCKED`, and a dead or uncovering token is `LOCK_LOST`. Lease changes and
  that check wait for the repository lock.
- The server cannot see a client's files: the client checks that the paths
  it leases are clean before it asks.

## Responses

Refusals are binary `Refusal` bodies, as the protocol's "Refusals" lists.
`SERVER_OVERLOADED` (503) means no blocking-job slot within 5 s, or shutdown.
An internal error is 500 with an empty body and is logged to stderr.

## Routes

All under `/v2/repositories/{repo_id}/sync`:

| Route | Token |
| --- | --- |
| `GET /capabilities` | read |
| `PUT /uploads/{operation_id}/pages/{offset}` | write |
| `POST /proposals` | write |
| `GET /receipts/{operation_id}` | read |
| `PUT /objects` | write |
| `POST /objects` | read |
| `POST /history` | read |
| `POST /state`, `/items/histories`, `/commits` | read |
| `POST /paths`, `/children` (protocol 3) | read |
| `GET /leases` | read |
| `POST /leases`, `/leases/renew`, `/leases/release`, `/leases/break` | write |

A request names its protocol in the `synck-protocol` header and is answered
in the lower of that and 3; without the header it is protocol 2, where
`/paths` and `/children` are `NOT_FOUND`. The state reads read a map of the
repository's items kept in its local database (`.synck/repository.local.sqlite3`,
schema 18). Each read first extends it with the commits published since, so
the first read after a long time without one costs a pass over those commits;
the map is rebuilt from history whenever it no longer matches it. A token
reads the whole repository: a rooted `/state` read narrows what is sent, not
what may be read, so state pages carry an empty view and no read is refused
`STATE_RESET`.
