# VisiJson

*A spreadsheet for JSON — cells are pointers, formulas recalculate on commit,
and everyone watching sees the change.*

An in-memory JSON document store built on **immutable persistent tree nodes**
(`Arc<Node>`) with **atomic root swaps** (`ArcSwap<Committed>`). Every write is
a path-copy that shares all untouched subtrees with the previous version, and
commits land via a CAS on the root pointer — readers are lock-free and always
see a fully consistent snapshot.

Features:

- **JSON pointer addressing** (RFC 6901, including `~0`/`~1` escapes and `-`
  array append)
- **REST API** — GET / PUT / POST (append) / DELETE, PATCH speaking both
  RFC 6902 JSON Patch (`add`/`replace`/`remove`/`test`) and RFC 7396 JSON
  Merge Patch, plus a `/txn` batch endpoint
- **Optimistic transactions** — read-set validation with automatic retry
  (Rust closure API) and conditional commits (`test` ops / `conditions`) over
  REST
- **WebSocket subscriptions by path** — upgrade the document URL itself
  (`ws://…/doc/users/alice`); no separate endpoint. A consistent initial
  snapshot is followed by gap-free, strictly version-ordered **standard
  patch** events: RFC 6902 JSON Patch by default (paths relative to the
  subscription root, directly applicable with any JSON Patch library), or
  RFC 7396 JSON Merge Patch via the `merge-patch` WebSocket subprotocol
  (`Sec-WebSocket-Protocol`). Only changed paths are shipped, never untouched
  siblings; every commit records its precisely-diffed changed paths
- **Server-Sent Events** — the same subscription over plain HTTP: request any
  document URL with `Accept: text/event-stream` (exactly what the browser
  `EventSource` API sends). Identical snapshot/change payloads, commit
  versions as SSE event ids, automatic resync on lag; merge-patch format via
  an Accept parameter (`text/event-stream;patch=merge-patch`)
- **Formula nodes** — spreadsheet-style expressions over pointer references
  with dependency tracking, topological re-evaluation, and cycle detection
  (cycles reject the commit); embedded **jq** (`jq(/scope, 'program')` via
  jaq) for projections and reshaping — extract `[.[] | .name]` slices or
  `map_values({name, age})` keyed views of a subtree
  — and embedded **JavaScript** (`js(a = /x, b = /y) { ... }`) for logic
  over several parts of the document at once
- **HTTP caching** — every read carries an `ETag` (the version of the last
  commit that touched *that subtree*) and `Last-Modified`; `If-None-Match`
  and `If-Modified-Since` answer `304`. A write elsewhere in the document
  does not invalidate your path
- **Conditional writes** — `If-Match` / `If-Unmodified-Since` on any write
  turn the read validators into preconditions (`412` when the subtree moved)
- **Durability** — append-only WAL (one JSON line per commit) + periodic
  snapshots with atomic rotation; recovery on startup replays snapshot + WAL,
  tolerating a torn WAL tail
- **Typed fast lane** — `put_typed` for any `Serialize` type, and
  `#[derive(Document)]` + `TypedMount` for native struct diffing
- **Users and permissions** (opt-in, `AUTH=on`) — principals, passwords,
  scoped API keys, sessions, and per-path grants
- **Two built-in clients** — an embedded web UI and a terminal UI
  (`visijson-tui`)

## Layout

| Module | Responsibility |
|---|---|
| `model` | Immutable `Node` tree, `Pointer`, path-copy `get/set/insert/remove` |
| `store` | `ArcSwap` root, CAS commits, ops, conditions, optimistic transactions |
| `api` | axum REST + WebSocket handlers, embedded UI, `/info` ticker |
| `subscriptions` | Ordered event publication (`Hub`), path relevance |
| `formulas` | Expression parser/evaluator, dependency graph, topo re-eval |
| `persistence` | WAL append/replay, snapshot write/rotate, recovery |
| `meta` | Per-path modification index (`ModIndex`) behind `ETag` / `Last-Modified` and write preconditions |
| `typed` | The typed fast lane: `to_node`, `Document`, `TypedMount` |
| `auth` | Principals, credentials, sessions, grants, and the `/auth/...` endpoints |
| `stats` | Always-on operational counters (`Store::stats()`) |

The repository is a three-crate workspace: the store (this crate),
`derive/` (`visijson-derive`, the `#[derive(Document)]` proc macro,
re-exported through `typed`), and `tui/` (`visijson-tui`, a terminal client
that speaks only the HTTP API — see "Terminal UI").

## Live web UI

Every document URL is fully content-negotiated: a WebSocket upgrade
subscribes, `Accept: text/event-stream` subscribes over SSE, an `Accept`
preferring `text/html` (a browser) gets an embedded single-file UI, and
everything else gets JSON (`?raw=true` forces JSON from the address bar).
So opening `http://localhost:8080/doc` or `/doc/any/sub/path` in a browser
serves the UI, which then subscribes to the same URL over WebSocket and:

- renders the value as a navigable JSON tree (keys link deeper, breadcrumbs
  link up), live-updating with per-row flashes on every relevant commit
- lets you click any scalar to edit it in place (PUT to that pointer), or
  edit the whole subtree as raw JSON — formulas round-trip intact
- marks every formula with an `ƒ` badge that opens a formula editor: syntax
  highlighting, a `format` button, completion of the members of each
  parameter's current value (and of pointer segments in the parameter
  list), and a live preview of the result — evaluated by the server on the
  unsaved text, and re-run as the document changes. JavaScript formulas
  open in it automatically; type `=js(` in any scalar to start one
- shows connection status, current version, and a change-event log
- reconnects automatically with backoff, resyncing via a fresh snapshot

The server also maintains liveness metadata at `/info` — a **sibling** of
`/doc`, backed by its own in-memory store — wall-clock time (RFC 3339),
epoch millis, uptime, start time, and the document store's current version
and commit time (`/info/doc/version`, `/info/doc/time_ms`), rewritten once
per second (`INFO_TICK_SECS`, `0` disables). It gets the same content
negotiation: open `/info` in a browser for a live heartbeat,
`GET /info/time` as a liveness probe, or subscribe to `ws://…/info`.
`/info/doc/version` can trail a live commit by up to one tick; the
authoritative version of a write is in its commit response, `ETag`, or
subscription event. It is read-only over HTTP (writes answer `405`),
and because it is a separate store, document subscribers never see the
ticker churn and it never touches the WAL — leverage it if you want it,
ignore it if you don't.

## Running

```sh
cargo run                       # data in ./data, listens on 127.0.0.1:8080
DATA_DIR=none cargo run         # pure in-memory
ADDR=0.0.0.0:9000 SNAPSHOT_SECS=10 DATA_DIR=/var/lib/jds cargo run
AUTH=on cargo run               # users + permissions (see "Users and permissions")
```

Environment variables (all read in `src/main.rs`):

| Variable | Default | Meaning |
|---|---|---|
| `ADDR` | `127.0.0.1:8080` | Listen address |
| `DATA_DIR` | `./data` | Directory for the WAL and snapshots; `none` disables persistence |
| `DURABILITY` | `sync` | What a write ack promises: `sync` (record fsynced), `async` (record written; fsync still runs per batch but acks don't wait), `nofsync` (written, never fsynced) |
| `SNAPSHOT_SECS` | `30` | Periodic snapshot interval; `0` disables |
| `INFO_TICK_SECS` | `1` | `/info` heartbeat interval; `0` disables |
| `REBASE` | on | `0` / `false` / `off` disables the lost-CAS rebase fast path (see "Consistency model") |
| `AUTH` | off | `on` / `1` / `true` enables users and permissions |
| `SESSION_TTL_SECS` | `604800` (7 days) | Session lifetime (with `AUTH=on`) |
| `COOKIE_SECURE` | off | `1` / `true` marks the session cookie `Secure` (set behind TLS) |
| `RUST_LOG` | `info` | Log filter |

The data directory holds an exclusive advisory `LOCK` file: a second
process pointed at the same directory fails to start ("already locked by
another visijson process") instead of corrupting the log.

## API tour

```sh
# Write and read
curl -X PUT localhost:8080/doc/users/alice -d '{"age": 30}' -H 'content-type: application/json'
curl localhost:8080/doc/users/alice/age            # → 30

# Append to an array (created on first append)
curl -X POST localhost:8080/doc/log -d '"started"' -H 'content-type: application/json'

# RFC 6902 JSON Patch with a guard (array body, or content-type
# application/json-patch+json)
curl -X PATCH localhost:8080/doc -H 'content-type: application/json' -d '[
  {"op": "test", "path": "/users/alice/age", "value": 30},
  {"op": "replace", "path": "/users/alice/age", "value": 31}
]'

# RFC 7396 JSON Merge Patch (object body, or content-type
# application/merge-patch+json); null deletes a member
curl -X PATCH localhost:8080/doc/users -H 'content-type: application/merge-patch+json' \
  -d '{"alice": {"age": 32}, "bob": null}'

# Conditional transaction (409 on conflict — retry client-side)
curl -X POST localhost:8080/txn -H 'content-type: application/json' -d '{
  "ops": [{"op": "put", "path": "/bal", "value": 70}],
  "conditions": [{"path": "/bal", "expected": 100}]
}'

# Guarded write: the ETag of a read is a precondition for the write
# (412 if the subtree changed in between — see "Conditional requests")
curl -X PUT localhost:8080/doc/users/alice/age -H 'if-match: "4"' \
  -d '33' -H 'content-type: application/json'

# Formulas: write an object with "$formula"; reads return the computed value
curl -X PUT localhost:8080/doc/total -d '{"$formula": "sum(/cart/prices) * 1.08"}' -H 'content-type: application/json'
curl localhost:8080/doc/total                      # computed number
curl 'localhost:8080/doc/total?raw=true'           # {"$formula": ..., "$value": ...}

# Every formula in the document (path + expression), sorted by path
curl localhost:8080/formulas
# → {"formulas":[{"expr":"sum(/cart/prices) * 1.08","path":"/total"}],"version":7}

# Try a formula without saving it: what would it evaluate to at this path?
curl -X POST localhost:8080/formulas/preview -H 'content-type: application/json' \
  -d '{"path": "/total", "expr": "sum(/cart/prices) * 2"}'
# → {"deps":["/cart/prices"],"value":84,"version":7}
# Evaluation errors come back as the "#ERR: ..." value a write would store;
# a parse error is 400 and a formula that reads its own path is 422.

# Subscribe by upgrading the document URL itself: snapshot first, then
# RFC 6902 patches relative to the subscription root — pipe them into any
# JSON Patch library as-is
websocat ws://localhost:8080/doc/users/alice
# → {"type":"snapshot","version":3,"path":"/users/alice","exists":true,"value":{...}}
# (subscribing to a path that doesn't exist yet is fine: the snapshot says
#  "exists":false, and the path's creation arrives as an add event)
# → {"type":"change","version":4,"patch":[{"op":"replace","path":"/age","value":31}]}
# → {"type":"change","version":5,"patch":[{"op":"remove","path":"/nick"}]}

# Or RFC 7396 merge patches (arrays replace wholesale; null means delete) —
# the format is a WebSocket subprotocol, e.g. new WebSocket(url, "merge-patch")
websocat --protocol merge-patch ws://localhost:8080/doc/users/alice
# → {"type":"change","version":6,"merge":{"age":33,"nick":null}}

# Same subscription over SSE — new EventSource("/doc/users/alice") in a
# browser, or curl. Frames are named (`event: snapshot` / `event: change`,
# matching the payload's "type"), and commit versions double as SSE event ids.
curl -N -H 'accept: text/event-stream' localhost:8080/doc/users/alice
# → event: snapshot
# → id: 3
# → data: {"type":"snapshot","version":3,"path":"/users/alice","exists":true,"value":{...}}
# →
# → event: change
# → id: 4
# → data: {"type":"change","version":4,"patch":[...]}

# Merge-patch format rides an Accept parameter (EventSource can't set custom
# headers, so it always gets the json-patch default)
curl -N -H 'accept: text/event-stream;patch=merge-patch' localhost:8080/doc/users/alice
```

**Consuming SSE in a browser.** Because the frames are named, they never
fire `EventSource.onmessage` — listen per event name:

```js
const es = new EventSource("/doc/users/alice");
es.addEventListener("snapshot", e => { /* JSON.parse(e.data).value is the whole subtree */ });
es.addEventListener("change",   e => { /* JSON.parse(e.data).patch is an RFC 6902 patch */ });
```

A subscriber that falls behind the broadcast buffer is resynced with a
fresh `snapshot` whose payload carries `"resync": true` (WebSocket and SSE
alike), never a gapped stream.

**Reconnects resume.** `EventSource` reconnects with `Last-Event-ID` set to
the last id it saw — a commit version. If the subscribed subtree has not
been modified since that version, the stream simply continues with **no
snapshot**: the client is already current, and the next frame is the next
`change`. Otherwise the reconnect gets a fresh snapshot marked
`"resync": true`. (A first connect, with no `Last-Event-ID`, gets a plain
unmarked snapshot.)

Formula grammar: `+ - * /`, parentheses, unary minus, numeric and string
(`'...'` / `"..."`) literals, pointer references (`/a/b`), and
`sum` / `count` / `min` / `max` (scalars and arrays). A bare pointer
expression mirrors any JSON value. Evaluation errors (missing ref,
divide-by-zero) surface as `"#ERR: ..."` values and heal when the dependency
is fixed; dependency cycles reject the writing commit (HTTP 422).

Query engines are formula functions of the form `engine(scope, 'program')`.
`jq(...)` runs a jq program (via [jaq]) against the plain value of the
subtree at `scope`; the scope pointer doubles as the formula's dependency,
so it re-evaluates exactly when that subtree changes. The program must
produce a single value — wrap streams in `[...]`. More engines can slot in
as sibling functions later (`jmes(...)` is reserved for JMESPath).

Both arguments are ordinary formula expressions. The scope is usually a
pointer, and the program usually a string literal, but the program may be
any expression that evaluates to a string — including another `jq(...)`
call that builds the program text. Every pointer referenced anywhere in
the expression, nested calls included, is a dependency of the formula.

[jaq]: https://github.com/01mf02/jaq

```sh
# All player names, as a bare array
curl -X PUT localhost:8080/doc/names -H 'content-type: application/json' \
  -d "{\"\$formula\": \"jq(/players, '[.[] | .name]')\"}"

# A keyed projection — uid → {name, level}. Prefer this shape for live
# views: object keys are stable, so subscription diffs stay tiny (a name
# change is `replace /u7/name`, never an array reshuffle).
curl -X PUT localhost:8080/doc/roster -H 'content-type: application/json' \
  -d "{\"\$formula\": \"jq(/players, 'map_values({name, level})')\"}"

# Engines compose with the numeric functions
#   sum(jq(/players, '[.[] | .age]')) / count(jq(/players, '[.[] | .age]'))
```

### JavaScript formulas

When the logic outgrows a jq one-liner, or needs more than one part of the
document, write the formula as a JavaScript function:

```
js(name = /pointer, other = /another/pointer, ...) { function body }
```

Each parameter is bound to the plain value at its pointer — a pointer to an
object hands the function that whole subtree, with formulas resolved — and
the value the body returns becomes the formula's value. Any number of
parameters is allowed, including none.

```sh
curl -X PUT localhost:8080/doc/owner -H 'content-type: application/json' \
  -d "{\"\$formula\": \"js(bug = /bugzilla/b1, lead = /team/lead) { if (bug.owner == lead.name) return 'joebob' }\"}"
```

- **Dependencies** are the parameter pointers: the formula re-evaluates when
  anything at or under any of them changes, and a parameter whose subtree
  contains the formula itself is a cycle (HTTP 422). Pointers are full
  paths; quote one that contains whitespace, `,` or `)` (`a = "/my key"`).
- **Values cross as JSON.** A pointer that resolves to nothing is passed as
  `undefined`. The result is converted as `JSON.stringify` would write it
  (`toJSON` is honored, so a `Date` becomes an ISO string; inside objects and
  arrays, `undefined`, functions and non-finite numbers are dropped or
  become `null`). Returning nothing yields `null`. A top-level `NaN`,
  `Infinity`, function, symbol, `BigInt` or `Promise` is an error.
- **Errors** — a thrown exception, a syntax error in the body, an
  unrepresentable result — surface as `"#ERR: js: ..."` values and heal like
  any other formula error. Only a malformed parameter list rejects the write
  (HTTP 400).
- **Sandbox.** The body runs in [Boa], a pure-Rust engine, in strict mode,
  in a fresh context per evaluation: no I/O, timers, modules or
  `eval`/`Function`, and nothing carries over from one evaluation to the
  next. Results depend only on the body and its inputs: `Math.random` is
  removed, `Date.now()` is `0`, and local time is UTC.
- **Limits.** One evaluation may run 1,000,000 bytecode instructions and
  nest 256 calls; the body may be 8 KiB with 1,024 opening brackets; the
  result may be 4 MiB of JSON. A 5-second wall-clock limit backstops work
  the instruction count cannot see (for example a pathological regular
  expression). Exceeding any of them is an `#ERR` value, not a failed or
  hung commit. These limits contain mistakes, not attackers — engine
  built-ins can still exhaust memory or the native stack — so grant the
  `formula` permission only to callers you would trust with the process.

The `js(...) { ... }` form is a whole formula; it does not combine with the
operators and functions above. To build on its result, point another
formula at it.

[Boa]: https://boajs.dev

## Using it as a library

The common types re-export at the crate root:

```rust
use visijson::{Store, StoreConfig, Durability, Op, Condition, Document, TypedMount};
```

**Open a store** — `Store::in_memory()` for no persistence, or:

```rust
let store = Store::open(StoreConfig {
    data_dir: Some("/var/lib/jds".into()),  // None disables persistence
    durability: Durability::Sync,           // what a commit ack promises
    max_retries: 64,                        // retry budget (CAS races, transactions)
    rebase_on_conflict: true,               // lost-CAS rebase fast path
})?;                                        // recovers snapshot + WAL
store.snapshot()?;                          // write a snapshot, rotate the WAL
```

`StoreConfig::default()` is in-memory, `Durability::Sync`, 64 retries,
rebase on — so `StoreConfig { data_dir: Some(dir), ..Default::default() }`
is the usual persistent store. `Durability` is `Sync` (ack after fsync),
`Async` (ack after the record is written; fsync still runs per batch), or
`NoFsync` (never fsync). Opening takes an exclusive `LOCK` file in
`data_dir`, so a directory can back only one open store at a time.

**Read** — lock-free against the current root:

```rust
store.get("/players/u1/age")?;   // Option<Value>, formulas resolved
store.get_raw("/players/u1")?;   // Option<Value>, formulas as {"$formula","$value"}
store.get_node("/players")?;     // Option<Arc<Node>> — zero-copy handle
store.head();                    // Arc<Committed>: an immutable point-in-time
                                 // snapshot of the whole document, valid forever
store.version();                 // u64
```

**Write** — each call is one atomic commit returning
`CommitInfo { version, changed_paths }`:

```rust
store.put("/a/b", json!(1))?;                 // Value in
store.put_node("/a", node)?;                  // Arc<Node> in
store.put_typed("/config", &config)?;         // any T: Serialize, no Value
store.append("/log", json!("entry"))?;        // array append (creates the array)
store.merge("/users", json!({"bob": null}))?; // RFC 7396 merge patch
store.remove("/a/b")?;
store.commit(ops, &conditions)?;              // batch of Ops + preconditions
```

A write that changes nothing (re-putting an identical value) is elided:
no new version, no WAL record, no event — `CommitInfo` reports the
current version and empty `changed_paths`. Preconditions come in two
flavors: `Condition::value(path, expected)` (the value must match, or be
absent for `None`; failure is `StoreError::Conflict`) and
`Condition::unmodified_since_version(path, version)` (the subtree must
not have been modified after that version; failure is
`StoreError::PreconditionFailed`). `store.last_modified(path)?` returns
the `Stamp { version, time_ms }` such a condition is checked against, and
`store.stats()` returns the operational counters.

**Optimistic transactions** — read-set validation with automatic retry:

```rust
let (out, info, retries) = store.transaction(|txn| {
    let bal = txn.get("/bal")?.and_then(|v| v.as_i64()).unwrap_or(0);
    txn.put("/bal", json!(bal - 30))?;
    Ok(bal)
})?;
```

**Subscribe** — a consistent snapshot plus every commit after it,
version-ordered and gap-free:

```rust
let (snapshot, mut rx) = store.subscribe();
while let Ok(ev) = rx.recv().await {
    // ev: Arc<CommitEvent> { version, changed_paths, committed }
}
```

**Embed the HTTP server** (optional): `api::router(doc, info)` is an axum
`Router` over two stores — the document and the `/info` namespace
(`Store::in_memory()` is fine for the latter);
`api::router_with_auth(doc, info, Some(auth))` adds users and permissions.
`api::spawn_info_ticker(info, doc, period)` runs the heartbeat, writing
the liveness metadata (including `doc`'s version) into `info`.

Lower-level tree tools live in `visijson::model`: `Pointer`,
path-copy `get_at`/`set_at`/`insert_at`/`remove_at` on any root,
`diff_paths`, `merge_patch_diff`, `reconcile`, `walk`, and `PlainView`
(streaming formula-resolved serialization — pairs with `get_node`).

### The typed fast lane

Typed data gets a fast path in — while the tree stays the single source of
truth (reads, subscriptions, formulas, and the WAL never see the typed
layer). For poll-style syncing of big collections, derive `Document` and
use a `TypedMount`: it retains the last synced value and diffs each new one
against it **natively** — generated field-by-field comparisons, no
serialization of anything unchanged — committing only minimal ops:

```rust
#[derive(Document, Clone)]
struct Player { name: String, age: i64, level: i64 }

let mut mount: TypedMount<BTreeMap<String, Player>> =
    TypedMount::new(store.clone(), "/players")?;
mount.sync(fetch_players()?)?; // first sync: one PUT of everything
mount.sync(fetch_players()?)?; // after: native diff → minimal ops (or none)
```

At 20k entries × 110 fields (`examples/bench_diff.rs`), an unchanged sync
costs ~44ms of pure comparison and commits nothing; a 3-field drift commits
3 tiny ops — versus ~330–440ms for a full-replace PUT of the same data,
typed or not, because a full replace must rebuild and re-compare the whole
tree. Field types: integers, floats, `bool`, `String`, `Option` (`None` ⇢
JSON null), `Vec` (same length diffs per index, length changes replace
wholesale), string-keyed `BTreeMap`/`HashMap`, and nested
`#[derive(Document)]` structs.

## Conditional requests

Reads are cacheable and precisely invalidated:

```sh
curl -i localhost:8080/doc/players/u1
# → ETag: "742"
# → Last-Modified: Sat, 08 Aug 2026 23:50:08 GMT
# → Cache-Control: no-cache

curl -i -H 'if-none-match: "742"' localhost:8080/doc/players/u1
# → 304 Not Modified            (and stays 304 when /players/u2 changes)
```

The ETag is the version of the last commit whose changed paths **overlap**
that subtree — the same relevance rule subscriptions use — so a write to a
sibling leaves your cached copy valid. `?raw=true` is a distinct
representation with its own ETag. `If-None-Match` takes precedence over
`If-Modified-Since` (RFC 9110), weak comparison applies, and an
unparseable date is ignored rather than trusted.

Commit timestamps are persisted in the WAL and in snapshots, so
`Last-Modified` survives restarts. The per-path index behind ETags is
rebuilt on recovery — from the snapshot version as a floor, sharpened by
every replayed commit — and always errs newer than the truth, so a stale
`304` is impossible; the cost of imprecision is only a needless refetch.
The same applies if the index hits its size cap and collapses to
whole-store validators.

### Conditional writes

The same validators guard writes (PUT, POST, PATCH, DELETE), so a
read-modify-write over HTTP cannot lose a concurrent update:

```sh
curl -i localhost:8080/doc/players/u1          # → ETag: "742"
curl -X PUT localhost:8080/doc/players/u1 -H 'if-match: "742"' \
  -H 'content-type: application/json' -d '{"name": "Ann", "age": 31}'
# → 200 if /players/u1 is unmodified since version 742
# → 412 Precondition Failed if anything in that subtree changed since
```

- `If-Match: "<etag>"` means "unmodified since that version" — the ETag
  *is* the subtree's last-modified version (a `?raw=true` ETag works too).
  A list matches on its newest version; `*` imposes no constraint.
- `If-Unmodified-Since: <HTTP-date>` is the timestamp equivalent, at the
  header's one-second granularity.
- The check runs inside the commit, atomically with the write. Like the
  read validators it can only err toward "modified": a spurious `412`
  (refetch and retry) is possible, a spurious pass is not.
- `/txn` reaches the same machinery per condition, on any path:
  `{"path": "/players/u1", "unmodified_version": 742}` or
  `"unmodified_ms": <epoch millis>` — failure is `412`, where a failed
  value condition (`"expected"`) is `409`.

## Terminal UI

`tui/` is `visijson-tui`, a [ratatui] client for a running server. It
speaks only the HTTP API — live updates over SSE (patches applied to a
local mirror, `Last-Event-ID` resume on reconnect), edits through
PUT/POST/DELETE guarded by `If-Match`, so a concurrent change surfaces as
a conflict instead of a lost update.

```sh
cargo run -p visijson-tui                             # http://127.0.0.1:8080
cargo run -p visijson-tui -- http://host:9000
cargo run -p visijson-tui -- --check [URL]            # headless: connect, print state, exit
cargo run -p visijson-tui -- --token vjk_… [URL]      # or VISIJSON_TOKEN=…, for AUTH=on servers
```

Keys: `↑`/`k` `↓`/`j` move · `←`/`h` `→`/`l`/`Enter` fold/unfold ·
`e` edit (`=expr` makes a formula, other input is JSON, bare words become
strings) · `a` add a child · `d` delete · `g`/`G` top/bottom · `q` quit.

[ratatui]: https://ratatui.rs

## Users and permissions

Off by default — every request is unrestricted, exactly as before. With
`AUTH=on`, identities live in a separate store under `DATA_DIR/sys`
(never routed directly; secrets stored only as hashes). On first start
with no users, the server bootstraps an `admin` principal and logs its
API key **once**:

```sh
AUTH=on cargo run
# WARN … bootstrapped an admin. Its API key (shown once): vjk_…
K=vjk_…   # the admin key

# Create a user with a password, and grant them a subtree
curl -X POST localhost:8080/auth/principals -H "Authorization: Bearer $K" \
  -H 'content-type: application/json' \
  -d '{"display":"Alice","username":"alice","password":"correct horse"}'
# → {"id":"p_…"}
curl -X POST localhost:8080/auth/grants -H "Authorization: Bearer $K" \
  -H 'content-type: application/json' \
  -d '{"subject":"principal:p_…","path":"/teamA","perms":["read","write"]}'

# Log in → session token (also set as an HttpOnly cookie for the web UI)
curl -X POST localhost:8080/auth/login -H 'content-type: application/json' \
  -d '{"username":"alice","password":"correct horse"}'
# → {"token":"vjs_…","principal":"p_…","expires_ms":…}

# Mint a narrower API key for a dashboard (scope ∩ grants, never wider)
curl -X POST localhost:8080/auth/keys -H "Authorization: Bearer vjs_…" \
  -H 'content-type: application/json' \
  -d '{"name":"dash","scope":[{"path":"/teamA","perms":["read"]}],"expires_in_secs":86400}'

# Public read access: grant the built-in group
#   {"subject":"group:anonymous","path":"/public","perms":["read"]}
```

**The model.** A *principal* (human or service) holds any number of
*credentials* — today passwords and API keys; OIDC providers, passkeys,
and mTLS slot in as more credential kinds. Authorization only sees the
principal. A *grant* is `subject × path × perms` covering the whole
subtree; subjects are `principal:<id>`, `group:<name>`, and the built-in
`group:anonymous` (everyone) and `group:authenticated`. Perms are `read`,
`write`, `formula`, and `admin` (implies all; on a path it lets you grant
under it, on `/` it also manages principals).

**Rules worth knowing:**
- **No holes.** Reading a path needs a grant on it or an ancestor; a
  grant on `/teamA` doesn't let you read `/`. `GET /auth/whoami` lists
  your grants.
- **Writes authorize on their effect.** The commit's actual changed paths
  must all be writable — so a full-document PUT that only changes
  `/teamA/score` is fine for a `/teamA` writer… provided they can *read*
  the PUT's target. (Otherwise accept/deny would leak whether guessed
  values elsewhere were right.)
- **Formulas run with the definer's rights.** Creating or changing one
  needs `formula` on its path and `read` on everything it references, so
  a view at `/leaderboard` can publish aggregates of `/raw_scores` to
  readers who can't see the raw data.
- **Conditions need read** (`/txn` conditions, JSON Patch `test`,
  `If-Match`) — they reveal values. `POST /formulas/preview` is checked
  like the write it stands in for. `GET /formulas` lists only readable
  formulas. ETags/versions reveal activity timing; that's accepted.
- **Live streams are re-validated** on every identity change and at
  credential expiry: revoke a key, a grant, or disable an account and its
  WebSocket closes (code 1008, "access revoked") / its SSE stream ends.
- **Credentials on the wire:** `Authorization: Bearer <vjs_…|vjk_…>`, the
  `vj_session` cookie, or — for `EventSource`, which can't send headers —
  a single-use `?ticket=` from `POST /auth/ticket` (30 s; good for one
  connection, so fetch a fresh one per reconnect). Cookie-authenticated
  writes must send `X-VisiJson-Request` (CSRF), and cookie WebSocket
  upgrades must be same-origin. Set `COOKIE_SECURE=1` behind TLS;
  `SESSION_TTL_SECS` defaults to 7 days.
- Every WAL record carries the committing principal as `actor`.

The TUI takes `--token` / `VISIJSON_TOKEN` (see "Terminal UI"). Full endpoint list:
`src/auth/http.rs`; the design and its remaining phases (OIDC/Google,
Facebook, passkeys, account linking, mTLS, formula ownership): `TODO.md` #6.

## Consistency model

- A commit: load current root → apply ops by path-copy → re-evaluate affected
  formulas topologically → CAS the root. CAS losers replay against the new
  root; transaction commits additionally validate their read-set and abort
  with a conflict (retrying the closure) if any read was invalidated.
- Commits publish through an ordering stage that hands records to a dedicated
  WAL writer thread strictly by version: WAL order == broadcast order ==
  version order, and subscribers get a snapshot plus exactly the events after
  it — no gaps, no reordering. The writer batches whatever queued up during
  the previous write into one fsync (group commit), so concurrent writers
  share fsyncs and throughput scales with load.
- A commit does not return until its own WAL record has been written
  (`Durability::Async`/`NoFsync`) or fsynced (`Durability::Sync`, the
  default) — ack implies durable to the configured strength, and events are
  broadcast only after their batch reaches that level, so subscribers never
  observe a commit a crash could take back. If a WAL write ever fails, the
  store fail-stops: the failing commit and everything queued behind it
  error, and every subsequent write is rejected up front rather than
  silently lost; restart recovers to the last durable record.
- Snapshots never stall commits: the publication lock is held only to pin a
  version and mark a WAL segment rotation at that exact boundary; the
  document serializes outside the lock and superseded segments are deleted
  after the snapshot lands. Recovery = snapshot + replay of newer WAL
  records (legacy `wal.log` first, then `wal/` segments in order).

## Durability model: how the WAL and snapshots relate

The two files do different jobs, and neither is derived from the other:

- **The WAL is per-commit durability, and it's cheap.** Every commit (except
  elided no-ops) appends one JSON line — the *effect*, not the request: a
  20k-object full replace that changed three fields records three small ops
  — to the current `wal/NNNNNN.log` segment. One appended line makes a
  commit crash-safe. Left alone, though, the log would grow forever and
  replaying it from the beginning of time would take forever.
- **The snapshot is a checkpoint, not WAL compaction.** It never reads the
  WAL. It serializes the *in-memory tree*: pin the current immutable root
  by `Arc` (free), stream it to `snapshot.json.tmp` outside any lock,
  fsync, atomically rename. Its only relationship to the WAL is
  obsolescence — every commit up to the snapshot's version is now baked
  into one file, so the sealed segments covering them are deleted.
- **Recovery = snapshot + replay of the newer WAL records**, re-running
  each commit's ops and formula evaluation. The periodic snapshot cadence
  (`SNAPSHOT_SECS`) contributes nothing to durability — the WAL already
  provided that — it only bounds how much replay a crash can cost and how
  large the log can grow. An idle tick is skipped entirely (a version
  compare), so an unchanged store never rewrites an identical snapshot.

**Group commit** means shared I/O, not merged records. Each commit keeps
its own WAL line, its own version, individually replayable in strict
order. What concurrent commits share is the *fsync*: everything that
queues up while the writer thread is busy with the previous batch gets
written together under one fsync — and in `Durability::Sync` each of
those commits still acks only after that shared fsync lands, so batching
changes throughput, never the promise. `Store::stats()` shows it
directly: `wal_records / wal_fsyncs` is the average batch size.

Life of a write, end to end: commit CASes the root in memory → its record
enqueues to the writer thread in version order → written (maybe alongside
neighbors, one fsync) → the commit acks → subscribers get the event.
Independently, every `SNAPSHOT_SECS` (if anything changed) the in-memory
tree is checkpointed and the WAL segments it supersedes are deleted.

## Tests

`cargo test` covers concurrency (racing increments, disjoint writes, torn-read
detection), transaction retries and conditions, formula correctness and
cycles, subscription snapshot/ordering guarantees, crash recovery (WAL-only,
snapshot+WAL, torn tail), and end-to-end REST/WebSocket behavior.
