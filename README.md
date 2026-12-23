# hakocli

> Part of [**HakoDB**](https://github.com/hakodb/hakodb) — embedded document DB with native vector search and multi-plane sync, written in Rust. The engine + C ABI live in `hakodb/hakodb`; this repo holds the CLI.

Command-line manager for the HakoDB
embedded document engine: document CRUD, queries, indexes, watch streams,
and LAN/cloud sync management.

## Dependency policy

The CLI declares a compatible core dependency in its manifest and is built
against that release. The C ABI is append-only: existing symbols keep working
across compatible updates, while newly added symbols need a runtime that
exports them. Sync transports are enabled by default through the mesh and
cloud feature flags; disable them only for a minimal local build.

## Install

```sh
# latest published build
cargo install hakocli

# latest source
cargo install --git https://github.com/hakodb/hakocli

# from a local checkout
cargo install --path .
```

## Build

```sh
cargo build --release
```

The binary lands at `target/release/hakocli`. The `hakodb` dependency
comes from crates.io — this release is built and tested against the engine
**0.26.11**; sync modes wire through the `net-sync` /
`cloud-sync` cargo features (both on by default).

## Config file

`--config <file>` loads options from TOML — handy for serve nodes with
long flag lists. Precedence is always **CLI flag > config file >
built-in default**, so a file can hold the stable base while one-off
flags override it.

```toml
# hako.toml
db = "./demo.db"
durability = "on-commit"   # always | interval | manual | on-commit
# encryption_key = "secret"
# encrypted_cols = "users,tx"
time = true
count = false

[serve]
port = 7070
node_id = "node-1"
key = "room-key"
discovery = "both"         # mdns | broadcast | both
# bind = "0.0.0.0:8080"    # cloud server, or:
# server = "ws://127.0.0.1:8080"  # cloud client
# room_name = "game"
token = "s3cret"
```

```sh
hakocli --config hako.toml serve
hakocli --config hako.toml --db ./other.db query users --limit 5
```

`node_id` has no default: pass `--node-id` or set `serve.node_id`,
otherwise serve refuses to start (a mesh with duplicate ids is worse
than an explicit error).

## User guide

Three workflows:

1. **Non-serve mode (one-shot commands)** — run a single command against a database and exit. Ideal for scripting, debugging, and shell pipelines.
2. **Serve mode (interactive REPL + networking)** — starts a server loop with an interactive prompt and a required node identity, optionally enabling **Net Sync** (LAN mesh) and/or **Cloud Sync** (server or client).
3. **Shell mode (interactive REPL without sync)** — starts the same command loop with no node identity and no networking.

### Global options

| Flag | Description |
|---|---|
| `--db <path>` | Database path (default `./hako.db`) |
| `--durability <mode>` | `always` \| `interval` \| `manual` \| `on-commit` (default `on-commit`) |
| `--encryption-key <key>` | Enables storage encryption with the given master key |
| `--encrypted-cols <list>` | Comma-separated collections to encrypt (empty = all) |
| `--time` | Print execution time for the operation |
| `--count` | Print the number of results (queries and collections) |
| `--table` | Render query/HQL/get/aggregate results as a table instead of JSON; global session default, also accepted per command |

### Non-serve mode: one-shot commands

Seed a collection with sample data, then run typical operations:

```bash
# seed 100 documents with a few sample indexes (simple + FTS + composite)
hakocli --db ./demo.db seed users 100

# write / read / update / delete a document
hakocli --db ./demo.db set users/alice --data '{"name":"Alice","age":30,"active":true}'
hakocli --db ./demo.db get users/alice
hakocli --db ./demo.db update users/alice --data '{"age":31}'
hakocli --db ./demo.db delete users/alice

# batch write from a JSON array (path is the collection name)
hakocli --db ./demo.db set users --batch --data '[
  {"id":"a","data":{"name":"Alice","age":30}},
  {"id":"b","data":{"name":"Bob","age":25}}
]'

# query with filters, ordering, and pagination
hakocli --db ./demo.db query users --where age:gte:21 --order name:asc --limit 10 --offset 5
hakocli --db ./demo.db query users --or status:eq:active --or status:eq:pending --count

# deferred blobs: skip blob inflation, return {"__blob__": {"len","offset"}} placeholders
hakocli --db ./demo.db query bench --where active:eq:true --defer-blobs --limit 20
# resolve later with a point get (always eager):
hakocli --db ./demo.db get bench/b_121

# HQL: SQL-shaped SELECT over the same engine (parameters bind as values)
hakocli --db ./demo.db hql "SELECT name, age FROM users WHERE age >= $min ORDER BY age DESC LIMIT 10" --param min=18
hakocli --db ./demo.db hql 'SELECT name FROM users WHERE scores ALL WHERE > 30'

# grouped aggregation
hakocli --db ./demo.db aggregate users count --group-by team

# full-text search (match) and projections
hakocli --db ./demo.db query users --fts description:seeded
# prefix / autocomplete search (matches "seeded" from "seed")
hakocli --db ./demo.db query users --where description:matchPrefix:seed
hakocli --db ./demo.db query users --select name,age

# aggregates (count, sum, avg, min, max)
hakocli --db ./demo.db aggregate users count
hakocli --db ./demo.db aggregate users sum --field age --where active:eq:true
hakocli --db ./demo.db query users --aggregate count --aggregate avg:age
hakocli --db ./demo.db query users --aggregate min:age --aggregate max:age

# soft delete, restore, and the retention queue
hakocli --db ./demo.db delete users/alice          # soft (restoreable until swept)
hakocli --db ./demo.db delete users/alice --force  # hard (no restore)
hakocli --db ./demo.db restore-available users     # list restoreable docs
hakocli --db ./demo.db restore users/alice         # undo the delete
hakocli --db ./demo.db delete-queue                # what the next sweep will purge
hakocli --db ./demo.db sweep                       # purge expired records now

# mass update / mass delete from a query
hakocli --db ./demo.db query users --where status:eq:trial --set --data '{"tier":"pro"}'
hakocli --db ./demo.db query users --where active:eq:false --delete

# per-collection schema (engine write gate: defaults + kind/required checks)
hakocli --db ./demo.db schema set users --data '{"fields":[{"name":"name","kind":"string","required":true},{"name":"age","kind":"int","default":0}]}'
hakocli --db ./demo.db schema get users

# index management
hakocli --db ./demo.db index create users age
hakocli --db ./demo.db index create-composite users --fields age:asc,name:asc
hakocli --db ./demo.db index create-fts users description
hakocli --db ./demo.db index list users

# real-time watch (blocks and prints change events until Ctrl+C)
hakocli --db ./demo.db watch users

# database maintenance and inspection
hakocli --db ./demo.db collections
hakocli --db ./demo.db stats
hakocli --db ./demo.db compact
hakocli --db ./demo.db index keys users
hakocli --db ./demo.db index inspect users age

# sync-scoped collection maintenance
hakocli --db ./demo.db collection-local users       # never sync this collection
hakocli --db ./demo.db collection-local users --off  # rejoin sync
hakocli --db ./demo.db vacuum users                  # purge tombstones locally
hakocli --db ./demo.db load users                    # load lazy snapshot into RAM
hakocli --db ./demo.db unload users                  # drop from RAM, keep snapshot
hakocli --db ./demo.db unloaded
hakocli --db ./demo.db relocate users archive --id alice --id bob

# vector index and KNN search (field holds binary little-endian f32)
hakocli --db ./demo.db vector create items emb 3 --metric cosine
hakocli --db ./demo.db vector search items emb --query 1.0,0.5,0.25 --k 5
hakocli --db ./demo.db vector drop items emb

# graph: backlink tracking, edge registration, and walks
hakocli --db ./demo.db traverse create users
hakocli --db ./demo.db traverse create-edge follows
hakocli --db ./demo.db traverse paths users alice --direction incoming --depth 3
hakocli --db ./demo.db traverse paths users alice --via follows --weight cost --simple
hakocli --db ./demo.db traverse drop users
hakocli --db ./demo.db traverse drop-edge follows

# REST-like one-shot surface: METHOD PATH [--data JSON]
hakocli --db ./demo.db rest GET users/alice
hakocli --db ./demo.db rest PATCH users/alice --data '{"age":32}'
```

Query filter syntax is `field:op:value` where `op` is one of `eq, ne, gt, gte, lt, lte, in, notIn, match, matchPrefix, contains, startsWith, endsWith, like, between, exists, isNull, isNotNull, arrayContains, arrayContainsAny, arrayContainsAll, arrayAllEq, arrayAll` (`arrayall:<op>:<value>` carries an element predicate, e.g. `scores:arrayall:gt:5`; presence ops take no value). Array values use JSON, e.g. `tags:in:["a","b"]`. `--and` is an alias for repeated `--where`; `--or` adds disjunctions. Ordering uses `field:asc` / `field:desc`. `match` runs a full-text (inverted-index) word search; `matchPrefix` is autocomplete-style prefix search over the same index. Cursor paging is available through `--start-at`, `--start-after`, `--end-at`, and `--end-before`, and any one-shot command can write results with `--output <file>`.

> **Windows PowerShell note:** when passing inline JSON to `--data`, use `--fromfile payload.json` (or `cmd.exe`) instead of `'{"key":"value"}'` — PowerShell 5.1 strips the inner double quotes when invoking native executables.

#### HQL query language

HQL runs in-process against the database opened by the CLI; it is not an HTTP
or gateway endpoint. Projection, filtering, ordering, limit/offset and bound
parameters use the same engine planner as the other commands. Parameters bind
as values rather than being interpolated into the script:

```bash
hakocli --db ./demo.db hql 'SELECT name, age FROM users WHERE age >= $min ORDER BY age DESC LIMIT 10' --param min=18
```

`FROM collection/id` is a point read. It returns at most one row and pushes
the requested projection down into the document read:

```bash
hakocli --db ./demo.db hql 'SELECT name FROM users/u1'
```

Expressions must have an alias with `AS`. `timestamp()` requires an explicit
timezone and returns epoch microseconds:

```bash
hakocli --db ./demo.db hql 'SELECT age * 2 AS double FROM users/u1'
hakocli --db ./demo.db hql "SELECT timestamp('2026-01-01T00:00:00Z') AS ts FROM users/u1"
```

An `id` column is included in **document** rows. A projected field that is
absent from a document is omitted from that row rather than being emitted as
`null`.

The row key rides **only** when the row is a document. An aggregate-only row,
a grouped row and a mutation-count row carry **no `id` key at all** — the
engine's row contract, and the same shape the gateway's HQL driver answers:

```bash
# a document row -> the id is there
hakocli --db ./demo.db hql 'SELECT name FROM users'
# [{"id":"u1","name":"Alice"}, ...]

# an aggregate row -> NO `id` key
hakocli --db ./demo.db hql 'SELECT COUNT(*) FROM users'
# [{"count":2.0}]
```

A document that carries its **own** `id` field still shadows the row key —
the field is written after the key, exactly as the server does it.

Paths in `FROM` read by segment count: one segment is a collection, two
segments (`collection/id`) are a point read, and three or more segments are
the nested collection path (`collection/doc/subcollection`). The full-path
nested family (see `--full-path` for document access) is the canonical
spelling; a legacy derived collection name is addressed with a quoted
literal instead:

```bash
hakocli --db ./demo.db hql 'SELECT v FROM posts/p9/revisions'
hakocli --db ./demo.db hql 'SELECT v FROM "p9/revisions"'
```

Beyond `SELECT`, the language includes graph and vector commands
(`TRAVERSE`, `MATCH`, `NEAR`, `HYBRID`), mutations (`INSERT INTO`,
`UPDATE ... SET`, `DELETE FROM`), and transaction commands
(`BEGIN`/`COMMIT`/`ROLLBACK`) that run as one session inside a single
script:

```bash
hakocli --db ./demo.db hql "BEGIN; INSERT INTO users ID 'u3' VALUES {name: 'Carol'}; COMMIT;"
hakocli --db ./demo.db hql 'TRAVERSE FROM users/u2'
```

##### The SQL surface (since engine 0.26.4)

Engine 0.26.4 added the SQL-shaped commands to HQL (0.26.5+ adds the
multi-row write forms and the `BATCH; …; END;` block). The CLI
forwards the script as it is, so they work in the one-shot mode and in the
interactive shell alike:

```bash
# DISTINCT
hakocli --db ./demo.db hql 'SELECT DISTINCT dept FROM users'

# the aggregates: COUNT, SUM, AVG, MIN, MAX (the set is closed)
hakocli --db ./demo.db hql 'SELECT COUNT(*), SUM(age), AVG(age), MIN(age), MAX(age) FROM users'

# the groups + the filter over the groups
hakocli --db ./demo.db hql 'SELECT dept, COUNT(*) FROM users GROUP BY dept HAVING count > 1'

# the join: the outer id + the inner fields under the reserved _inner_ namespace
# (the inner field must be indexed — the engine refuses a cross product)
hakocli --db ./demo.db index create orders user_id
hakocli --db ./demo.db hql 'JOIN users orders ON user_id = user_id'

# the upsert: the affected id + the written fields + `upserted`
hakocli --db ./demo.db hql "UPSERT INTO users ID 'u3' CONFLICT email VALUES {name: 'Carol', age: 41}"
```

The aggregate columns are the engine's `f64`s, so a count reads `2.0`, not
`2`, and they carry the engine's names: `COUNT(*)` → `count`, `SUM(age)` →
`sum_age`, `AVG(age)` → `avg_age`, `MIN(age)` → `min_age`, `MAX(age)` →
`max_age`. `AS` renames a column (`SELECT COUNT(*) AS n`). An aggregate-only
command answers **one** row and a grouped command answers one row per group
— neither carries an `id` key (see the row contract above).

Unsupported plan shapes, expressions without `AS`, timestamps without a
zone, and invalid paths fail with a named parse/plan error instead of
returning partial results. Collection listings report leaf collection
names, so nested collections appear by their full path. For free-form HQL
in an interactive session, use `hakocli --db ./demo.db shell`.

### Serve mode: interactive REPL + networking

`serve` opens the database and drops you into an interactive prompt where every CLI command keeps working (type `collections`, `query users --where ...`, `peers`, `exit`):

```bash
# 1) Interactive shell without sync or node identity
hakocli --db ./demo.db shell

# 2) LAN Net Sync mesh node (mDNS discovery, room-key isolated)
hakocli --db ./demo.db serve --port 7070 --node-id node-1 --key my-room-key

# 3) Cloud Sync SERVER (central WebSocket hub on 0.0.0.0:8080)
hakocli --db ./cloud.db serve \
  --node-id cloud-1 --key room-key \
  --bind 0.0.0.0:8080 --token s3cret-token

# 4) Cloud Sync CLIENT (connects to the central server, offline-first)
hakocli --db ./local.db serve \
  --node-id device-1 --key room-key --room-name game \
  --server ws://cloud-host:8080 --token s3cret-token
```

The prompt shows the live sync status, e.g.:

```text
hakocli(node-1 | LAN:Online (Peers:2)) > query users --where active:eq:true --limit 10
hakocli(node-1 | LAN:Online (Peers:2)) > peers
hakocli(node-1 | LAN:Online (Peers:2)) > exit
```

Exiting the REPL (`exit` / `quit` / EOF / Ctrl+C) flushes committed
writes and releases the runtime without waiting for idle sync tasks,
so one Ctrl+C is always enough.

#### Serve flags

| Flag | Purpose |
|---|---|
| `--port <u16>` | Enable **Net Sync**; start LAN mesh listener on this port |
| `--node-id <id>` | Unique node identifier |
| `--key <key>` | Room key (SHA-256 hashed for room isolation) |
| `--bind <addr>` | Enable **Cloud Sync server** on this bind address (e.g. `0.0.0.0:8080`) |
| `--server <url>` | Enable **Cloud Sync client**; connect to this server (`ws://`, `wss://`, or `https://`) |
| `--room-name <name>` | Room name for Cloud Sync clients (defaults to `default`); the server hosts any room |
| `--token <token>` | Auth token shared with the cloud server |

### Interactive shell without sync

Use `shell` for an interactive session with no node identity and no mesh:

```bash
hakocli --db ./demo.db shell
```

Bare `SELECT` lines run as free-form HQL. End a script with `;`; subsequent
lines accumulate until that terminator, so multi-line queries work without
quoting each line:

```text
SELECT title, n
FROM media
WHERE n > 10;
```

A completed script is stored as one history entry. Press ↑/↓ to recall it and
Enter to execute it again. Other commands keep their one-shot syntax, and a
trailing `;` is tolerated on those lines too. `exit`, `quit`, EOF, or Ctrl+C
flushes committed writes and closes the session.

Nested document paths can be addressed explicitly with `--full-path`: the last
segment is the document id and everything before it is the collection path.

```bash
hakocli --db ./demo.db get posts/p9/revisions/r1 --full-path
hakocli --db ./demo.db set posts/p9/revisions/r2 --full-path --data '{"v":42}'
```

### Table output

Without `--table`, result output remains JSON. Add it globally for the whole
session or per command for `query`, `hql`, `get`, and `aggregate`:

```bash
hakocli --db ./demo.db --table shell
hakocli --db ./demo.db query users --table
hakocli --db ./demo.db hql 'SELECT name, age FROM users' --table
```

Columns are separated with `|`, `id` comes first, and remaining fields follow
first-seen order. Arrays/objects render as compact JSON. `COLUMNS=<width>`
limits the table width: the widest columns shrink toward the available space
and long cells truncate with `…`. Empty query results print `(0 rows)` and a
missing document prints `(not found)`. With `--output`, the table text is
written to the file instead of JSON.

## API guidance: query and write paths

Consumers should not have to guess which execution or write entry point to use. The core exposes one canonical executor plus advisory-deprecated wrappers and several materialization lanes with different costs.

### Execution lanes

| Lane | Returns | Use when |
|---|---|---|
| canonical executor (`hk_query_execute_ex` / SDK default) | JSON documents for an application | ordinary API calls |
| JSON egress (`hk_query_execute_json`) | JSON from pinned bytes, no owned document | wire/egress output |
| handles (`hk_query_execute_to_handles`) | borrowed document handles | engine throughput, caller reads selected fields |
| raw (`hk_query_execute_raw`) | pinned storage bytes | index-satisfied scans, zero decode |
| aggregation / explain | aggregate values or plan report | tuning and aggregate-only queries |

Do not compare a JSON-document lane with an engine-only lane and call it the same benchmark. Mark lanes without an equivalent in another engine as not applicable.

### In this repository

- query modes and when to use raw/handles JSON vs decoded output
- --durability and group-commit semantics
- set vs batch write, explain, and index readiness
- do not mix JSON-render output with engine-only throughput lanes

### Further reading

- Core decision table: https://github.com/hakodb/hakodb/blob/main/docs/ffi-query-lanes.md
- Manual C ABI chapter: https://hakodb.github.io/manual/sdk-c-abi.html
