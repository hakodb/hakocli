use std::io::{Read, Write};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{anyhow, bail, Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use hakodb::config::{DurabilityMode, HakoConfig};
use hakodb::document::hako_doc::HakoDoc;
use hakodb::document::value::Value;
use hakodb::engine::{BatchMutation, Hako};
use hakodb::index::composite::definition::SortDirection;
use hakodb::index::vector::{decode_f32s, distance, encode_f32s, Metric};
use hakodb::query::filter::Operator;
use hakodb::hql::HqlParams;
use hakodb::query::query::{AggregateOp, Query};
use rustyline::error::ReadlineError;
use rustyline::DefaultEditor;
use serde::ser::{SerializeMap, SerializeSeq};
use serde::Serialize;
use serde_json::{json, Map, Value as JsonValue};

#[cfg(feature = "net-sync")]
use hakodb::net_sync::{NetSyncer, SyncStatus, DiscoveryMode};

#[cfg(feature = "cloud-sync")]
use hakodb::cloud_sync::CloudSync;

#[derive(Parser, Debug)]
#[command(name = "hakocli")]
#[command(version, about = "HakoDB command-line database manager")]
struct Cli {
    /// Load options from a TOML file. Explicit CLI flags always win over
    /// the file; anything set in neither falls back to built-in defaults.
    #[arg(long, global = true)]
    config: Option<String>,

    /// Database path (default: ./hako.db)
    #[arg(long, global = true)]
    db: Option<String>,

    /// Durability mode (always | interval | manual | on-commit)
    #[arg(long, global = true, value_enum)]
    durability: Option<DurabilityArg>,

    /// Encryption secret key (enables storage encryption)
    #[arg(long, global = true)]
    encryption_key: Option<String>,

    /// Comma-separated list of collections to encrypt (if empty, all are encrypted)
    #[arg(long, global = true)]
    encrypted_cols: Option<String>,

    /// Show execution time for the operation
    #[arg(long, global = true)]
    time: bool,

    /// Show count of results (for queries and collections)
    #[arg(long, global = true)]
    count: bool,

    /// Render tabular results as a table instead of JSON (session
    /// default for query/hql/get/aggregate; per-command --table also
    /// works and wins locally)
    #[arg(long, global = true)]
    table: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Copy, Clone, Debug, ValueEnum, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
enum DurabilityArg {
    Always,
    Interval,
    Manual,
    OnCommit,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// List collections
    Collections,
    /// Mark a collection local-only (never syncs) or rejoin it with --off
    CollectionLocal {
        collection: String,
        /// Rejoin the collection to sync instead of marking local-only
        #[arg(long)]
        off: bool,
    },
    /// Vacuum a collection: purge tombstones (no sync traffic); next
    /// handshake pulls peer state. The restore half of a local reset.
    Vacuum { collection: String },
    /// Move docs by id from one collection to another (same engine).
    /// Refuses excluded (sync-withheld/local-only) sides; reports moved
    /// vs missing ids instead of failing half-way.
    Relocate {
        src: String,
        dst: String,
        /// Repeated id: --id a --id b (or comma-separated in one flag)
        #[arg(long = "id")]
        ids: Vec<String>,
    },
    /// Load a lazy collection's snapshot into the index now (sync).
    Load { collection: String },
    /// Unload a lazy collection from the index (frees RAM; snapshot stays).
    Unload { collection: String },
    /// List lazy collections currently unloaded (not in the index).
    Unloaded,
    /// Get one document by path: `<collection>/<doc_id>`
    Get {
        path: String,
        /// Write JSON output to file path
        #[arg(long)]
        output: Option<String>,
        /// update/patch the result
        #[arg(long)]
        set: bool,
        /// Data for the update (JSON object)
        #[arg(long)]
        data: Option<String>,
        /// Read JSON payload from file
        /// Batch Write
        #[arg(long)]
        fromfile: Option<String>,
        /// Treat path as full nested path: last segment is doc id, rest is
        /// (possibly nested) collection path.
        #[arg(long = "full-path")]
        full_path: bool,
        /// Render the document as a table instead of JSON
        #[arg(long)]
        table: bool,
    },
    /// Create/replace a document from JSON object
    Set {
        path: String,
        /// Inline JSON payload
        #[arg(long)]
        data: Option<String>,
        /// Read JSON payload from file
        #[arg(long)]
        fromfile: Option<String>,
        /// Batch Write
        #[arg(long)]
        batch: Option<bool>,
        /// Treat path as full nested path: last segment is doc id, rest is collection path.
        #[arg(long = "full-path")]
        full_path: bool,
    },
    /// Patch/update fields of an existing document (or create if missing)
    Update {
        path: String,
        /// Inline JSON payload
        #[arg(long)]
        data: Option<String>,
        /// Read JSON payload from file
        #[arg(long)]
        fromfile: Option<String>,
        /// Batch Write
        #[arg(long)]
        batch: Option<bool>,
        /// Treat path as full nested path: last segment is doc id, rest is collection path.
        #[arg(long = "full-path")]
        full_path: bool,
    },
    /// Delete one document by path: `<collection>/<doc_id>`
    Delete {
        path: String,
        /// Batch Write
        #[arg(long)]
        batch: Option<bool>,
        #[arg(long)]
        data: Option<String>,
        /// Local-only: mark so no sync tailer or handshake ever transmits it
        #[arg(long)]
        local: bool,
        /// Hard delete: skip the soft-delete retention/restore window
        #[arg(long)]
        force: bool,
        /// Treat path as full nested path: last segment is doc id, rest is collection path.
        #[arg(long = "full-path")]
        full_path: bool,
    },
    /// Restore a soft-deleted document: `<collection>/<doc_id>` (fresh
    /// version; the retention record is consumed)
    Restore {
        path: String,
        /// Treat path as full nested path: last segment is doc id, rest is collection path.
        #[arg(long = "full-path")]
        full_path: bool,
    },
    /// List restoreable soft-deleted docs (all collections or one)
    RestoreAvailable {
        /// Restrict to one collection
        collection: Option<String>,
    },
    /// List soft-deleted docs due for the sweeper purge (all or one)
    DeleteQueue {
        /// Restrict to one collection
        collection: Option<String>,
    },
    /// Run one sweeper pass now; prints the purged record count
    Sweep,
    /// Query documents in a collection
    Query {
        collection: String,
        /// Repeated filter: field:op:value (e.g. age:gte:21, tags:in:[\"a\",\"b\"])
        #[arg(long = "where")]
        filters: Vec<String>,
        /// Repeated AND filter alias: field:op:value
        #[arg(long = "and")]
        and_filters: Vec<String>,
        /// Repeated OR filter: field:op:value
        #[arg(long = "or")]
        or_filters: Vec<String>,
        /// Full-text search shortcut: field:text (equivalent to field:match:text)
        #[arg(long)]
        fts: Option<String>,
        /// order format: field[:asc|desc]
        #[arg(long = "order")] // Explicitly name it for clarity
        order_by: Vec<String>,
        #[arg(long)]
        limit: Option<usize>,
        #[arg(long)]
        offset: Option<usize>,
        /// Cursor start_at values (comma-separated literals)
        #[arg(long)]
        start_at: Option<String>,
        /// Cursor start_after values (comma-separated literals)
        #[arg(long)]
        start_after: Option<String>,
        /// Cursor end_at values (comma-separated literals)
        #[arg(long)]
        end_at: Option<String>,
        /// Cursor end_before values (comma-separated literals)
        #[arg(long)]
        end_before: Option<String>,
        /// comma separated projection fields
        #[arg(long)]
        select: Option<String>,
        /// return blob-backed fields as __blob__ placeholders (no blob reads);
        /// resolve later with `get`. List views over image docs stay tiny.
        #[arg(long)]
        defer_blobs: bool,
        /// Repeated aggregate: count | countdistinct:`<field>` | sum:`<field>` | avg:`<field>` | min:`<field>` | max:`<field>`
        #[arg(long = "aggregate")]
        aggregates: Vec<String>,
        /// Prefer an index for the scan (field name, or composite fields joined with `,`)
        #[arg(long = "use-index", conflicts_with = "require_index")]
        use_index: Option<String>,
        /// Require an index to serve the query (fail closed if none can)
        #[arg(long = "require-index")]
        require_index: Option<String>,
        /// Write JSON output to file path
        #[arg(long)]
        output: Option<String>,
        /// Mass delete the results of this query
        #[arg(long)]
        delete: bool,
        /// Local-only mass delete: matched docs never leave this device
        #[arg(long)]
        local: bool,
        /// Mass update/patch the results of this query
        #[arg(long)]
        set: bool,
        /// Data for the mass update (JSON object)
        #[arg(long)]
        data: Option<String>,
        /// Read JSON payload from file
        #[arg(long)]
        fromfile: Option<String>,
        /// Render results as a table instead of JSON
        #[arg(long)]
        table: bool,
    },
    /// Aggregations: count | count-distinct | sum | avg | min | max
    Aggregate {
        collection: String,
        #[arg(value_enum)]
        kind: AggregateKindArg,
        #[arg(long)]
        field: Option<String>,
        #[arg(long = "where")]
        filters: Vec<String>,
        /// Group rows by this field (grouped aggregation)
        #[arg(long = "group-by")]
        group_by: Option<String>,
        /// Prefer an index for the scan (field name, or composite fields joined with `,`)
        #[arg(long = "use-index", conflicts_with = "require_index")]
        use_index: Option<String>,
        /// Require an index to serve the query (fail closed if none can)
        #[arg(long = "require-index")]
        require_index: Option<String>,
        /// Render results as a table instead of JSON
        #[arg(long)]
        table: bool,
    },
    /// Run an HQL script (SELECT; parameters bind as values via --param)
    Hql {
        script: String,
        /// Bind a parameter: name=<json-value> (bare words are strings)
        #[arg(long = "param")]
        params: Vec<String>,
        /// Write JSON output to file path
        #[arg(long)]
        output: Option<String>,
        /// Render results as a table instead of JSON
        #[arg(long)]
        table: bool,
    },
    /// Explain a query plan without executing it (engine explain_report)
    Explain {
        collection: String,
        /// Repeated filter: field:op:value
        #[arg(long = "where")]
        filters: Vec<String>,
        /// Prefer an index for the scan (field name, or composite fields joined with `,`)
        #[arg(long = "use-index", conflicts_with = "require_index")]
        use_index: Option<String>,
        /// Require an index to serve the query (fail closed if none can)
        #[arg(long = "require-index")]
        require_index: Option<String>,
    },
    /// Per-collection schema management (engine gate: defaults + validation)
    Schema {
        #[command(subcommand)]
        command: SchemaCommands,
    },
    /// Watch changes in a collection
    Watch { collection: String },
    /// Seed a collection with random-ish complex JSON docs (max: 500)
    Seed { collection: String, docsize: usize },
    /// Index operations
    Index {
        #[command(subcommand)]
        command: IndexCommands,
    },
    /// Vector (KNN) operations: index admin + similarity search
    Vector {
        #[command(subcommand)]
        command: VectorCommands,
    },
    /// Graph operations: backlink tracking + BFS traversal
    Traverse {
        #[command(subcommand)]
        command: TraverseCommands,
    },
    /// Serializable transaction helper (single-doc set)
    TxSet {
        path: String,
        #[arg(long)]
        data: Option<String>,
        #[arg(long)]
        fromfile: Option<String>,
        /// Treat path as full nested path: last segment is doc id, rest is collection path.
        #[arg(long = "full-path")]
        full_path: bool,
    },
    /// Print internal stats
    Stats,
    /// Force compaction
    Compact,
    /// REST-like command surface: METHOD + PATH + optional --data JSON
    Rest {
        method: String,
        path: String,
        #[arg(long)]
        data: Option<String>,
        #[arg(long = "where")]
        filters: Vec<String>,
    },
    /// Network Peer Management (Only in Serve mode)
    Peers,
    /// Exit the shell
    Exit,
    /// Exit the shell
    Quit,
    /// main serve
    Serve {
        #[arg(long)]
        port: Option<u16>,

        #[arg(long)]
        node_id: Option<String>,

        #[arg(long)]
        key: Option<String>,

        /// LAN discovery transports: mdns (desktop default), broadcast
        /// (mobile default, no multicast), or both (mixed groups — a desktop
        /// joining mobile peers must opt into both or broadcast).
        #[arg(long, value_enum)]
        discovery: Option<DiscoveryModeArg>,

        /// Cloud Sync Server bind address (e.g. 0.0.0.0:8080)
        #[arg(long)]
        bind: Option<String>,

        /// Cloud Sync Client target server URL (e.g. ws://127.0.0.1:8080)
        #[arg(long)]
        server: Option<String>,

        /// Room name for Cloud Sync (client joins it; server serves it).
        #[arg(long)]
        room_name: Option<String>,

        /// Auth Token for Cloud Sync
        #[arg(long)]
        token: Option<String>,
    },
    /// Interactive shell without sync: free-form HQL (SELECT ... ;) plus
    /// all other commands, no node identity or mesh required
    Shell,
}

#[derive(Subcommand, Debug)]
enum IndexCommands {
    Create {
        collection: String,
        field: String,
    },
    CreateComposite {
        collection: String,
        /// Comma separated list: field[:asc|desc],field[:asc|desc]
        #[arg(long)]
        fields: String,
        /// Unique composite definition (engine-enforced)
        #[arg(long)]
        unique: bool,
        /// Sparse composite definition (only meaningful with --unique; the engine rejects sparse-without-unique)
        #[arg(long)]
        sparse: bool,
    },
    CreateFts {
        collection: String,
        field: String,
    },
    /// Drop a secondary index
    Drop {
        collection: String,
        field: String,
    },
    /// Drop an FTS index
    DropFts {
        collection: String,
        field: String,
    },
    /// Drop a composite index by engine id (see `index list` for ids)
    DropComposite {
        collection: String,
        #[arg(long)]
        id: u32,
    },
    List {
        /// Optional collection filter
        collection: Option<String>,
    },
    /// list index of collection
    Keys { collection: String },
    /// Inspec Index of a field 
    Inspect {
        collection: String,
        field: String,
    }
}

#[derive(Subcommand, Debug)]
enum VectorCommands {
    /// Create a vector index over a binary LE-f32 field
    Create {
        collection: String,
        field: String,
        dim: u32,
        /// Distance metric (default: cosine)
        #[arg(long, value_enum, default_value_t = VectorMetricArg::Cosine)]
        metric: VectorMetricArg,
        /// HNSW m (max connections per layer); engine-validated
        #[arg(long)]
        m: Option<usize>,
        /// HNSW ef_construction; engine-validated
        #[arg(long = "ef-construction")]
        ef_construction: Option<usize>,
        /// HNSW ef_search; engine-validated
        #[arg(long = "ef-search")]
        ef_search: Option<usize>,
        /// Binary stage-1 quantization toggle
        #[arg(long = "binary-stage1")]
        binary_stage1: bool,
    },
    /// KNN search: prints nearest-first [{id, score, doc}] as JSON
    Search {
        collection: String,
        field: String,
        /// Query vector as comma-separated floats, e.g. --query 1.0,0.5
        #[arg(long)]
        query: String,
        /// Top-K (default: 10)
        #[arg(long, default_value_t = 10)]
        k: usize,
    },
    /// Drop a vector index over a field
    Drop {
        collection: String,
        field: String,
    },
}

#[derive(Subcommand, Debug)]
enum SchemaCommands {
    /// List collections that have a declared schema
    List,
    /// Print one collection's schema as JSON
    Get { collection: String },
    /// Declare/replace a schema from JSON: {fields:[{name,kind,required,default}]}
    Set {
        collection: String,
        /// Inline JSON schema object
        #[arg(long)]
        data: Option<String>,
        /// Read JSON payload from file
        #[arg(long)]
        fromfile: Option<String>,
    },
    /// Clear a collection's schema (unconstrained writes again)
    Clear { collection: String },
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum VectorMetricArg {
    Cosine,
    L2,
    InnerProduct,
}

impl VectorMetricArg {
    fn metric(self) -> Metric {
        match self {
            VectorMetricArg::Cosine => Metric::Cosine,
            VectorMetricArg::L2 => Metric::L2,
            VectorMetricArg::InnerProduct => Metric::InnerProduct,
        }
    }
}

#[derive(Subcommand, Debug)]
enum TraverseCommands {
    /// Track inbound edges to a collection (reverse lookup + incoming BFS)
    Create {
        collection: String,
    },
    /// Register an edge collection (tracks it + indexes _from/_to)
    CreateEdge {
        collection: String,
    },
    /// Drop a collection's backlink (traverse) index
    Drop {
        collection: String,
    },
    /// Drop an edge collection registration
    DropEdge {
        collection: String,
    },
    /// BFS walk (or with --simple: simple-path enumeration) from a doc
    /// from a doc: prints [{collection, id, depth, cost, doc}] as JSON
    Paths {
        collection: String,
        id: String,
        /// Walk direction (default: outgoing)
        #[arg(long, value_enum, default_value_t = TraverseDirectionArg::Outgoing)]
        direction: TraverseDirectionArg,
        /// Single edge field (default: any ref field)
        #[arg(long)]
        edge: Option<String>,
        /// Max depth 1..=32 (default: 10)
        #[arg(long, default_value_t = 10)]
        depth: usize,
        /// Top-K hits (default: 100)
        #[arg(long, default_value_t = 100)]
        k: usize,
        /// Edge collection (docs with _from/_to join the walk)
        #[arg(long)]
        via: Option<String>,
        /// Numeric prop on edge docs for Dijkstra ordering
        #[arg(long)]
        weight: Option<String>,
        /// Enumerate simple paths (no repeated nodes) in cost order
        /// instead of the BFS walk
        #[arg(long)]
        simple: bool,
        /// Decorate hits with the full discovery path
        #[arg(long)]
        include_path: bool,
        /// Decorate hits with per-hop edge docs (via chains)
        #[arg(long)]
        include_via: bool,
        /// Prune the walk to nodes whose field equals this value
        /// (field:json, e.g. language:rust)
        #[arg(long)]
        node_match: Option<String>,
        /// Route edge-collection hops: type field must equal this
        /// (field:json, e.g. type:follows)
        #[arg(long)]
        edge_type: Option<String>,
        /// Filter edge-collection hops on any property (field:json)
        #[arg(long)]
        edge_match: Option<String>,
    },
    /// Personalized PageRank over the ref graph; prints
    /// [{node, score}] score desc. Empty seeds = classic PageRank.
    Pagerank {
        collection: String,
        /// Seeds as "col/id" (empty = classic PageRank)
        #[arg(long)]
        seeds: Vec<String>,
        #[arg(long, value_enum, default_value_t = TraverseDirectionArg::Outgoing)]
        direction: TraverseDirectionArg,
        /// Single edge field (default: any ref field)
        #[arg(long)]
        edge: Option<String>,
        /// Edge collection (docs with _from/_to join the walk)
        #[arg(long)]
        via: Option<String>,
        /// Prune the graph's node set (field:json, e.g. language:rust)
        #[arg(long)]
        node_match: Option<String>,
        /// Damping in (0,1); 0 = engine default 0.85
        #[arg(long, default_value_t = 0.0)]
        damping: f64,
        /// Top rows (0 = all)
        #[arg(long, default_value_t = 0)]
        top: usize,
    },
    /// Seed-scoped N-hop subgraph; prints {nodes, edges}
    Subgraph {
        collection: String,
        id: String,
        /// Max depth 1..=32 (default: 10)
        #[arg(long, default_value_t = 10)]
        depth: usize,
        #[arg(long, value_enum, default_value_t = TraverseDirectionArg::Outgoing)]
        direction: TraverseDirectionArg,
        /// Single edge field (default: any ref field)
        #[arg(long)]
        edge: Option<String>,
        /// Edge collection (docs with _from/_to join the walk)
        #[arg(long)]
        via: Option<String>,
        /// Prune the graph's node set (field:json, e.g. language:rust)
        #[arg(long)]
        node_match: Option<String>,
    },
    /// Hybrid retrieval: FTS + KNN fused with RRF; prints
    /// [{id, score, doc}] fused score desc
    Hybrid {
        collection: String,
        /// FTS (sparse) side: indexed text field
        #[arg(long)]
        text_field: String,
        #[arg(long)]
        text_query: String,
        /// KNN (dense) side: indexed binary f32 field
        #[arg(long)]
        vec_field: String,
        /// Query vector as a JSON array, e.g. [1.0,0.0]
        #[arg(long)]
        query: String,
        /// Top-K rows (default: 10)
        #[arg(long, default_value_t = 10)]
        k: usize,
        /// RRF constant (0 = engine default 60)
        #[arg(long, default_value_t = 0)]
        rrf_k: usize,
    },
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum TraverseDirectionArg {
    Outgoing,
    Incoming,
    Both,
}

impl TraverseDirectionArg {
    fn dir(self) -> hakodb::index::traverse::TraverseDir {
        use hakodb::index::traverse::TraverseDir;
        match self {
            TraverseDirectionArg::Outgoing => TraverseDir::Outgoing,
            TraverseDirectionArg::Incoming => TraverseDir::Incoming,
            TraverseDirectionArg::Both => TraverseDir::Both,
        }
    }
}

#[derive(Copy, Clone, Debug, ValueEnum, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
enum DiscoveryModeArg {
    Mdns,
    Broadcast,
    Both,
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum AggregateKindArg {
    Count,
    /// COUNT(DISTINCT field) (#720, engine 0.26.10+)
    CountDistinct,
    Sum,
    Avg,
    Min,
    Max,
}

/// TOML config file shape (`--config`). Every field is optional: an absent
/// field falls back to the CLI flag, then to the built-in default.
/// Precedence is always CLI flag > config file > default.
///
/// ```toml
/// db = "./demo.db"
/// durability = "on-commit"   # always | interval | manual | on-commit
/// # encryption_key = "secret"
/// # encrypted_cols = "users,tx"
/// time = true
/// count = false
///
/// [serve]
/// port = 7070
/// node_id = "node-1"
/// key = "room-key"
/// discovery = "both"         # mdns | broadcast | both
/// # bind = "0.0.0.0:8080"    # cloud server, or:
/// # server = "ws://127.0.0.1:8080"  # cloud client
/// # room_name = "game"
/// token = "s3cret"
/// ```
#[derive(Debug, Default, serde::Deserialize)]
struct FileConfig {
    db: Option<String>,
    durability: Option<DurabilityArg>,
    encryption_key: Option<String>,
    encrypted_cols: Option<String>,
    time: Option<bool>,
    count: Option<bool>,
    #[serde(default)]
    serve: ServeFileConfig,
}

#[derive(Debug, Default, serde::Deserialize)]
struct ServeFileConfig {
    port: Option<u16>,
    node_id: Option<String>,
    key: Option<String>,
    discovery: Option<DiscoveryModeArg>,
    bind: Option<String>,
    server: Option<String>,
    room_name: Option<String>,
    token: Option<String>,
}

/// Fully resolved serve options (CLI > file > default). Passed as one
/// value so `run_server` doesn't grow a new parameter per option.
#[derive(Debug, Clone)]
struct ServeParams {
    port: Option<u16>,
    node_id: String,
    key: String,
    discovery: DiscoveryModeArg,
    bind: Option<String>,
    server: Option<String>,
    room_name: Option<String>,
    token: String,
}

fn main() -> Result<()> {
    let mut cli = Cli::parse();
    // Parsed once: both the global overlay and the serve overlay below
    // read from this value (no re-reads).
    let fc = load_file_config(cli.config.as_deref())?;
    apply_config(&mut cli, &fc)?;

    if let Commands::Serve {
        port,
        node_id,
        key,
        discovery,
        bind,
        server,
        room_name,
        token,
    } = &cli.command
    {
        let fs = &fc.serve;
        let params = ServeParams {
            port: *port,
            node_id: node_id.clone().or_else(|| fs.node_id.clone()).ok_or_else(|| {
                anyhow!("node identity needed: pass --node-id or set serve.node_id in --config")
            })?,
            key: key
                .clone()
                .or_else(|| fs.key.clone())
                .unwrap_or_else(|| "default_key".to_string()),
            discovery: discovery.or_else(|| fs.discovery).unwrap_or(DiscoveryModeArg::Mdns),
            bind: bind.clone().or_else(|| fs.bind.clone()),
            server: server.clone().or_else(|| fs.server.clone()),
            room_name: room_name.clone().or_else(|| fs.room_name.clone()),
            token: token
                .clone()
                .or_else(|| fs.token.clone())
                .unwrap_or_else(|| "default_token".to_string()),
        };
        return run_server(&cli, params);
    }

    let db = open_db(&cli)?;
    // Owned copy first: `cli.command` moves below while the path borrows `cli`.
    let db_path = cli_db(&cli).to_string();
    execute_command(
        &db,
        cli.command,
        &db_path,
        cli.durability.unwrap_or(DurabilityArg::OnCommit),
        None,
        cli.time,
        cli.count,
        cli.table,
    )
}

/// Database path after config resolution (flag > file > ./hako.db).
fn cli_db(cli: &Cli) -> &str {
    cli.db.as_deref().unwrap_or("./hako.db")
}

/// Reads + parses `--config` (TOML). No flag means "no file": an empty
/// config, so every overlay below is a no-op.
fn load_file_config(path: Option<&str>) -> Result<FileConfig> {
    match path {
        None => Ok(FileConfig::default()),
        Some(p) => {
            let text = std::fs::read_to_string(p)
                .with_context(|| format!("failed to read --config {p}"))?;
            toml::from_str(&text).with_context(|| format!("failed to parse --config {p} as TOML"))
        }
    }
}

/// Fills every option the CLI left unset from the config file. CLI flags
/// always win; fields set in neither keep `None` for late defaults.
fn apply_config(cli: &mut Cli, fc: &FileConfig) -> Result<()> {
    // (file already loaded by load_file_config; overlays below use `fc`.)
    if cli.db.is_none() {
        cli.db = fc.db.clone();
    }
    if cli.durability.is_none() {
        cli.durability = fc.durability;
    }
    if cli.encryption_key.is_none() {
        cli.encryption_key = fc.encryption_key.clone();
    }
    if cli.encrypted_cols.is_none() {
        cli.encrypted_cols = fc.encrypted_cols.clone();
    }
    cli.time |= fc.time.unwrap_or(false);
    cli.count |= fc.count.unwrap_or(false);

    if let Commands::Serve {
        port,
        node_id,
        key,
        discovery,
        bind,
        server,
        room_name,
        token,
    } = &mut cli.command
    {
        let s = &fc.serve;
        if port.is_none() {
            *port = s.port;
        }
        if node_id.is_none() {
            *node_id = s.node_id.clone();
        }
        if key.is_none() {
            *key = s.key.clone();
        }
        if discovery.is_none() {
            *discovery = s.discovery;
        }
        if bind.is_none() {
            *bind = s.bind.clone();
        }
        if server.is_none() {
            *server = s.server.clone();
        }
        if room_name.is_none() {
            *room_name = s.room_name.clone();
        }
        if token.is_none() {
            *token = s.token.clone();
        }
    }
    Ok(())
}

fn open_db(cli: &Cli) -> Result<Hako> {
    let encrypted_cols = cli.encrypted_cols.as_ref().map(|cols_str| {
        cols_str
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect::<std::collections::HashSet<String>>()
    });
    let cfg = HakoConfig {
        durability_mode: match cli.durability.unwrap_or(DurabilityArg::OnCommit) {
            DurabilityArg::Always => DurabilityMode::Always,
            DurabilityArg::Interval => DurabilityMode::Interval,
            DurabilityArg::Manual => DurabilityMode::Manual,
            DurabilityArg::OnCommit => DurabilityMode::OnCommit,
        },
        encryption_key: cli.encryption_key.clone(),
        encrypted_cols,
        ..Default::default()
    };

    Hako::open(cli_db(cli), cfg)
        .with_context(|| format!("failed to open db at {}", cli_db(cli)))
        .inspect(|db| {
            // ponytail: open() returns while index recovery still runs, and
            // queries issued first silently plan FullCollection (cursor
            // bounds ignored, pages repeat) — so wait for READINESS here.
            // Deliberately NOT full quiescence (blob drain/maintenance don't
            // affect read correctness and could take minutes on big DBs).
            let t0 = std::time::Instant::now();
            while !db.is_indexes_ready() {
                if t0.elapsed() > std::time::Duration::from_secs(30) {
                    eprintln!("warning: indexes not ready after 30s, continuing degraded");
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        })
}

fn read_payload_input(data: Option<&str>, fromfile: Option<&str>) -> Result<String> {
    if let Some(path) = fromfile {
        return std::fs::read_to_string(path)
            .with_context(|| format!("failed to read input file: {path}"));
    }
    if let Some(inline) = data {
        return Ok(inline.to_string());
    }
    let mut buf = String::new();
    std::io::stdin()
        .read_to_string(&mut buf)
        .context("failed to read stdin payload")?;
    if buf.trim().is_empty() {
        bail!("no input data provided (use --data, --fromfile, or stdin)");
    }
    Ok(buf)
}

fn emit_json<T: Serialize + ?Sized>(value: &T, output: Option<&str>) -> Result<()> {
    // Stream pretty JSON instead of building one full String first. The
    // emitted bytes are identical to `to_string_pretty` + `println!`.
    if let Some(path) = output {
        let mut file = std::fs::File::create(path)
            .with_context(|| format!("failed to create output file: {path}"))?;
        serde_json::to_writer_pretty(&mut file, value)
            .with_context(|| format!("failed to write output file: {path}"))?;
    } else {
        let stdout = std::io::stdout();
        let mut out = stdout.lock();
        serde_json::to_writer_pretty(&mut out, value)?;
        writeln!(out)?;
    }
    Ok(())
}

/// Table rendering for query/hql/get results (--table): columns are
/// `id` first, then the union of object keys in first-seen order.
/// Cells are compact JSON scalars/text; arrays/objects render compact
/// and every cell truncates at 40 chars. Empty result → `(0 rows)`.
fn term_width() -> usize {
    std::env::var("COLUMNS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|w| *w >= 20)
        .unwrap_or(120)
}

fn render_table(rows: &[JsonValue]) -> String {
    render_table_width(rows, term_width())
}

fn render_table_width(rows: &[JsonValue], max_width: usize) -> String {
    fn cell_text(v: &JsonValue) -> String {
        match v {
            JsonValue::Null => "null".to_string(),
            JsonValue::Bool(b) => b.to_string(),
            JsonValue::Number(n) => n.to_string(),
            JsonValue::String(s) => s.clone(),
            other => other.to_string(),
        }
    }
    fn truncate(s: &str, width: usize) -> String {
        if s.chars().count() <= width {
            s.to_string()
        } else if width <= 1 {
            "…".to_string()
        } else {
            let cut: String = s.chars().take(width - 1).collect();
            format!("{cut}…")
        }
    }
    if rows.is_empty() {
        return "(0 rows)\n".to_string();
    }
    let mut headers: Vec<String> = Vec::new();
    if rows.iter().any(|r| r.as_object().is_some_and(|o| o.contains_key("id"))) {
        headers.push("id".to_string());
    }
    for r in rows {
        match r.as_object() {
            Some(o) => {
                for k in o.keys() {
                    if k != "id" && !headers.iter().any(|h| h == k) {
                        headers.push(k.clone());
                    }
                }
            }
            None => {
                if headers.is_empty() {
                    headers.push("value".to_string());
                }
            }
        }
    }
    let cell = |r: &JsonValue, h: &str| -> String {
        match r.as_object() {
            Some(o) => o.get(h).map(cell_text).unwrap_or_default(),
            None => cell_text(r),
        }
    };
    let mut widths: Vec<usize> = headers
        .iter()
        .map(|h| {
            rows.iter()
                .map(|r| cell(r, h).chars().count())
                .max()
                .unwrap_or(0)
                .max(h.chars().count())
                .min(40)
        })
        .collect();
    // Shrink-to-fit: water-fill the widest columns down toward a floor
    // until the table fits max_width (3-char " | " gutters between
    // columns).
    let ncols = widths.len();
    if ncols > 0 {
        let budget = max_width.saturating_sub(3 * (ncols - 1));
        let floor = (budget / ncols).max(1).min(6);
        while widths.iter().sum::<usize>() > budget {
            let Some(i) = widths.iter().enumerate().max_by_key(|(_, w)| *w).map(|(i, _)| i) else { break };
            if widths[i] <= floor { break; }
            widths[i] -= 1;
        }
    }
    let fmt_row = |cells: &[String]| -> String {
        cells
            .iter()
            .zip(&widths)
            .map(|(c, w)| format!("{:<width$}", truncate(c, *w), width = w))
            .collect::<Vec<_>>()
            .join(" | ")
            .trim_end()
            .to_string()
    };
    let mut out = String::new();
    out.push_str(&fmt_row(&headers));
    out.push('\n');
    out.push_str(&widths.iter().map(|w| "-".repeat(*w)).collect::<Vec<_>>().join("-+-"));
    out.push('\n');
    for r in rows {
        let cells: Vec<String> = headers.iter().map(|h| cell(r, h)).collect();
        out.push_str(&fmt_row(&cells));
        out.push('\n');
    }
    out
}
fn emit_rows(rows: Vec<JsonValue>, output: Option<&str>, table: bool) -> Result<()> {
    if table {
        let text = render_table(&rows);
        match output {
            Some(path) => std::fs::write(path, text)
                .with_context(|| format!("failed to write output file: {path}"))?,
            None => print!("{text}"),
        }
        Ok(())
    } else {
        emit_json(&JsonValue::Array(rows), output)
    }
}

fn list_collections(db: &Hako) -> Result<()> {
    let cols = db.list_collections()?;
    let marked: Vec<String> = cols.into_iter()
        .map(|c| if db.is_collection_local(&c) { format!("{c} (local-only)") } else { c })
        .collect();
    println!("{}", serde_json::to_string_pretty(&marked)?);
    Ok(())
}

fn split_doc_path(path: &str, full_path: bool) -> Result<(&str, &str)> {
    let (collection, doc_id, fields) = split_doc_path_with_fields(path, full_path)?;
    if !fields.is_empty() {
        bail!("expected path format: <collection>/<doc_id>");
    }
    Ok((collection, doc_id))
}

/// Split a doc path (#49). Legacy mode: `collection/doc/[fields...]`
/// (first slash splits collection from id; the tail is field projection).
/// Full-path mode (`--full-path`): even/odd grammar — the last segment is
/// the doc id and everything before it is the (possibly nested)
/// collection path, e.g. `posts/p9/revisions/r1` ->
/// collection `posts/p9/revisions`, id `r1`. Field projection by path is
/// unavailable in full-path mode.
fn split_doc_path_with_fields(path: &str, full_path: bool) -> Result<(&str, &str, Vec<String>)> {
    let clean = path.trim_matches('/');
    let parts: Vec<&str> = clean.split('/').filter(|s| !s.is_empty()).collect();
    if parts.len() == 1 {
        return Ok((path, "", Vec::new()));
    }
    if full_path {
        // Last segment = doc id; everything before it is the collection
        // path (slices of the trimmed input, empty segments impossible
        // here beyond redundant slashes which trim/split already handled
        // by re-joining would change bytes — slice at the final '/').
        let cut = clean.rfind('/').unwrap();
        return Ok((&clean[..cut], &clean[cut + 1..], Vec::new()));
    }
    Ok((
        parts[0],
        parts[1],
        parts[2..].iter().map(|s| s.to_string()).collect(),
    ))
}

fn get_doc(
    db: &Hako,
    path: &str,
    output: Option<&str>,
    is_set: bool,
    data: Option<&str>,
    show_time: bool,
    full_path: bool,
    show_table: bool
) -> Result<()> {
    let start_time = Instant::now();
    let (collection, doc_id, fields) = split_doc_path_with_fields(path, full_path)?;
    let out = if fields.is_empty() {
        db.get(collection, doc_id)?
            .map(|doc| doc_to_json(doc_id, &doc))
            .unwrap_or(JsonValue::Null)
    } else {
        db.get(collection, doc_id)?
            .map(|doc| {
                let selected: Vec<(String, Value)> = fields
                    .iter()
                    .filter_map(|f| doc.get(f).cloned().map(|v| (f.clone(), v)))
                    .collect();
                projected_to_json(doc_id, selected)
            })
            .unwrap_or(JsonValue::Null)
    };
    if is_set {
        set_doc(db, path, data.expect("Should not empty"), true, false, false, full_path)?;
    }
    let elapsed = start_time.elapsed();
    if show_table && out.is_object() {
        emit_rows(vec![out], output, true)?;
    } else if show_table && out.is_null() {
        match output {
            Some(path) => std::fs::write(path, "(not found)\n")
                .with_context(|| format!("failed to write output file: {path}"))?,
            None => println!("(not found)"),
        }
    } else {
        emit_json(&out, output)?;
    }
    if show_time {
        eprintln!("Execution time: {:?}", elapsed);
    }
    Ok(())
}

fn set_doc(db: &Hako, path: &str, data: &str, merge: bool, is_batch: bool, show_time: bool, full_path: bool) -> Result<()> {
    let start_time = Instant::now();
    if is_batch {
        let collection = path; // In batch mode, path is just the collection name
        let array: JsonValue =
            serde_json::from_str(data).context("Batch data must be a JSON array")?;
        let items = array
            .as_array()
            .ok_or_else(|| anyhow!("--batch requires a JSON array of objects"))?;

        let mut mutations = Vec::with_capacity(items.len());
        let mut results = Vec::new();

        for (idx, item) in items.iter().enumerate() {
            let obj = item
                .as_object()
                .ok_or_else(|| anyhow!("Item at index {} is not an object", idx))?;

            // Generate ID if missing
            let doc_id = obj
                .get("id")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .unwrap_or_else(generate_id);

            // Handle data (might be inside a "data" field or the object itself)
            let raw_data = obj.get("data").unwrap_or(item);
            let mut doc = if merge {
                db.get(collection, &doc_id)?.unwrap_or_default()
            } else {
                HakoDoc::default()
            };

            for (k, v) in raw_data
                .as_object()
                .ok_or_else(|| anyhow!("Data for item {} is not an object", idx))?
            {
                if k == "id" && obj.get("data").is_none() {
                    continue;
                } // Skip ID if it's top level
                doc.insert(k.clone(), json_to_fire(v.clone())?);
            }

            mutations.push(hakodb::engine::BatchMutation::Put {
                collection: collection.to_string(),
                doc_id: doc_id.clone(),
                doc,
            });
            results.push(doc_id);
        }

        db.write_batch(mutations)?;
        println!("Ok: {collection}/[{}]", results.join(", "));
    } else {
        let (collection, doc_id, fields) = split_doc_path_with_fields(path, full_path)?;
        let payload: JsonValue = serde_json::from_str(data).context("data must be valid JSON")?;
        let mut doc = if merge {
            db.get(collection, doc_id)?.unwrap_or_default()
        } else {
            HakoDoc::default()
        };

        if fields.is_empty() {
            let obj = payload
                .as_object()
                .ok_or_else(|| anyhow!("data must be a JSON object"))?;
            for (k, v) in obj {
                doc.insert(k.clone(), json_to_fire(v.clone())?);
            }
        } else if fields.len() == 1 && !payload.is_object() {
            doc.insert(fields[0].clone(), json_to_fire(payload)?);
        } else {
            let obj = payload.as_object().ok_or_else(|| {
                anyhow!("data must be a JSON object when multiple path fields are provided")
            })?;
            for field in fields {
                if let Some(v) = obj.get(&field) {
                    doc.insert(field, json_to_fire(v.clone())?);
                }
            }
        }

        let id = db.put(collection, doc_id, &doc)?;
        println!("OK: {collection}/{id}");
    }
    if show_time {
        eprintln!("Execution time: {:?}", start_time.elapsed());
    }
    Ok(())
}

fn delete_doc(db: &Hako, path: &str, is_batch: bool, data: Option<&str>, show_time: bool, local_only: bool, force: bool, full_path: bool) -> Result<()> {
    let start_time = Instant::now();
    if is_batch {
        let collection = path;
        let id_input =
            data.ok_or_else(|| anyhow!("Batch delete requires --data with an array of IDs"))?;
        let array: JsonValue = serde_json::from_str(id_input)?;
        let ids = array
            .as_array()
            .ok_or_else(|| anyhow!("--data must be an array of ID strings"))?;

        let id_list: Vec<String> = ids.iter().filter_map(|v| v.as_str().map(str::to_string)).collect();
        let count = if local_only {
            db.delete_ids_local(collection, &id_list)?
        } else {
            // Soft by default; `BatchMutation::Delete` is the legacy hard
            // variant the engine keeps for force deletes and sync paths.
            let mutations: Vec<_> = id_list
                .iter()
                .map(|id| if force {
                    hakodb::engine::BatchMutation::Delete {
                        collection: collection.to_string(),
                        doc_id: id.clone(),
                    }
                } else {
                    hakodb::engine::BatchMutation::SoftDelete {
                        collection: collection.to_string(),
                        doc_id: id.clone(),
                    }
                })
                .collect();
            let count = mutations.len();
            db.write_batch(mutations)?;
            count
        };
        let mode = if force { " (hard)" } else { " (soft; restoreable, see restore-available)" };
        println!("OK: deleted {} documents from {}{}", count, collection, mode);
    } else {
        let (collection, doc_id) = split_doc_path(path, full_path)?;
        if local_only {
            let id = db.delete_local(collection, doc_id)?;
            println!("OK: locally deleted {collection}/{id} (not synced)");
        } else if force {
            let id = db.delete_force(collection, doc_id)?;
            println!("OK: deleted {collection}/{id} (hard)");
        } else {
            let id = db.delete(collection, doc_id)?;
            println!("OK: deleted {collection}/{id} (soft; restoreable, see restore-available)");
        }
    }
    if show_time {
        eprintln!("Execution time: {:?}", start_time.elapsed());
    }
    Ok(())
}

fn restore_doc(db: &Hako, path: &str, full_path: bool) -> Result<()> {
    let (collection, doc_id) = split_doc_path(path, full_path)?;
    db.restore(collection, doc_id)?;
    match db.get(collection, doc_id)? {
        Some(doc) => println!("{}", serde_json::to_string_pretty(&doc_to_json(doc_id, &doc))?),
        None => bail!("restore: {collection}/{doc_id} missing after restore"),
    }
    Ok(())
}

fn run_tx_set(db: &Hako, path: &str, data: &str, full_path: bool) -> Result<()> {
    let (collection, doc_id) = split_doc_path(path, full_path)?;
    let payload: JsonValue = serde_json::from_str(data).context("data must be valid JSON")?;
    let obj = payload
        .as_object()
        .ok_or_else(|| anyhow!("data must be a JSON object"))?;

    let mut doc = HakoDoc::default();
    for (k, v) in obj {
        doc.insert(k.clone(), json_to_fire(v.clone())?);
    }

    let mut tx = db.begin_serializable_transaction();
    tx.get(db, collection, doc_id)?;
    tx.put(collection, doc_id, doc);
    let ids = tx.commit(db)?;
    println!(
        "OK: transaction committed for {collection}/{}",
        ids.into_iter().next().unwrap_or_default()
    );
    Ok(())
}

fn parse_composite_fields(input: &str) -> Result<Vec<(String, SortDirection)>> {
    let mut out = Vec::new();
    for raw in input.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let mut parts = raw.split(':');
        let field = parts
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("invalid composite field spec: {raw}"))?;
        let direction = match parts.next().map(str::trim).unwrap_or("asc") {
            "asc" => SortDirection::Asc,
            "desc" => SortDirection::Desc,
            other => bail!("invalid direction '{other}' in composite field spec: {raw}"),
        };
        if parts.next().is_some() {
            bail!("invalid composite field spec: {raw}");
        }
        out.push((field.to_string(), direction));
    }
    if out.is_empty() {
        bail!("composite fields cannot be empty");
    }
    Ok(out)
}

/// Key used by the engine's aggregate result map for one operation.
/// Keeping this mapping in one place lets a multi-op query be executed once
/// while still emitting the historical per-operation JSON array.
fn aggregate_result_key(op: &AggregateOp) -> String {
    match op {
        AggregateOp::Count => "count".to_string(),
        AggregateOp::Sum(field) => format!("sum_{field}"),
        AggregateOp::Avg(field) => format!("avg_{field}"),
        AggregateOp::Min(field) => format!("min_{field}"),
        AggregateOp::Max(field) => format!("max_{field}"),
        AggregateOp::CountDistinct(field) => format!("count_distinct_{field}"),
    }
}

#[allow(clippy::too_many_arguments)]
fn run_query(
    db: &Hako,
    collection: &str,
    filters: &[String],
    and_filters: &[String],
    or_filters: &[String],
    fts: Option<&str>,
    order_by: &[String],
    limit: Option<usize>,
    offset: Option<usize>,
    start_at: Option<&str>,
    start_after: Option<&str>,
    end_at: Option<&str>,
    end_before: Option<&str>,
    select: Option<&str>,
    defer_blobs: bool,
    aggregates: &[String],
    use_index: Option<&str>,
    require_index: Option<&str>,
    output: Option<&str>,
    delete_action: bool,
    local_only: bool,
    set_action: bool,
    action_data: Option<&str>,
    show_count: bool,
    show_time: bool,
    show_table: bool
) -> Result<()> {
    let start_time = Instant::now();
    let mut q = Query::new(collection);
    // ponytail: deferred blob fields come back as __blob__ placeholders.
    q.defer_blobs = defer_blobs;

    // --- Build Query using new Fluent logic ---
    for f in filters.iter().chain(and_filters.iter()) {
        let parsed = parse_filter(f)?;
        q = q.where_filter(&parsed.field, parsed.op, parsed.value);
    }
    for f in or_filters {
        let parsed = parse_filter(f)?;
        q = q.or_where(&parsed.field, parsed.op, parsed.value);
    }
    if let Some(fts) = fts {
        let (field, text) = parse_fts(fts)?;
        q = q.where_filter(field, Operator::Match, Value::String(text.to_string()));
    }
    for order_spec in order_by {
        let (field, asc) = parse_order(order_spec)?;
        q = q.order_by(field, asc);
    }
    if let Some(limit) = limit { q = q.limit(limit); }
    if let Some(offset) = offset { q = q.offset(offset); }
    if let Some(idx) = use_index { q = q.use_index(idx); }
    if let Some(idx) = require_index { q = q.require_index(idx); }
    
    // Cursor handling
    if let Some(v) = start_at { q.start_at = Some(parse_cursor_values(v)?); }
    if let Some(v) = start_after { q.start_after = Some(parse_cursor_values(v)?); }
    if let Some(v) = end_at { q.end_at = Some(parse_cursor_values(v)?); }
    if let Some(v) = end_before { q.end_before = Some(parse_cursor_values(v)?); }

    // --- CORE CHAINING: Mass Delete ---
    if delete_action {
        let count = if local_only {
            db.delete_where_local(q.clone())
        } else {
            db.delete_where(q.clone())
        }
        .context("Failed to execute chained delete")?;
        let scope = if local_only { " (local-only, not synced)" } else { "" };
        println!("OK: mass deleted {count} documents from {collection}{scope}");
        if show_time {
            eprintln!("Execution time: {:?}", start_time.elapsed());
        }
        return Ok(());
    }

    // --- CORE CHAINING: Mass Update/Patch ---
    if set_action {
        let raw_json = action_data.ok_or_else(|| anyhow!("--set requires --data with a JSON object"))?;
        let payload: JsonValue = serde_json::from_str(raw_json).context("Action data must be valid JSON")?;
        let update_map = payload.as_object().ok_or_else(|| anyhow!("Action data must be an object"))?;

        let mut updates = Vec::new();
        for (k, v) in update_map {
            updates.push((k.clone(), json_to_fire(v.clone())?));
        }

        let count = db.patch_where(q.clone(), updates)
            .context("Failed to execute chained patch")?;
        println!("OK: mass updated {count} documents in {collection}");
        if show_time {
            eprintln!("Execution time: {:?}", start_time.elapsed());
        }
        return Ok(());
    }

    // --- Aggregates (using improved core aggregate executor) ---
    if !aggregates.is_empty() {
        // Build one query with every requested operation: the engine scans
        // once and returns a keyed map. Reshape it into the same array of
        // single-operation objects the CLI has always printed.
        let mut agg_query = q.clone();
        let mut ops = Vec::with_capacity(aggregates.len());
        for spec in aggregates {
            let op = parse_aggregate_spec(spec)?;
            ops.push(op.clone());
            agg_query = agg_query.aggregate(op);
        }
        let out = db.execute_aggregation(agg_query)?;
        let agg_results: Vec<JsonValue> = ops
            .iter()
            .map(|op| {
                let key = aggregate_result_key(op);
                let mut obj = Map::new();
                if let Some(value) = out.get(&key) {
                    obj.insert(key, json!(value));
                }
                JsonValue::Object(obj)
            })
            .collect();
        let elapsed = start_time.elapsed();
        emit_rows(agg_results, output, show_table)?;
        if show_time {
            eprintln!("Execution time: {:?}", elapsed);
        }
        return Ok(());
    }

    // --- Standard Data Retrieval ---
    if let Some(select_str) = select {
        let fields: Vec<String> = select_str.split(',').map(|s| s.trim().to_string()).collect();
        let rows = db.query_projected(q, &fields)?;
        let elapsed = start_time.elapsed();
        let cnt = rows.len();
        if show_table {
            emit_rows(rows.iter().map(|(id, fields)| projected_to_json(id, fields.clone())).collect(), output, true)?;
        } else {
            emit_json(&ProjectedRows(&rows), output)?;
        }
        if show_count { eprintln!("Results count: {}", cnt); }
        if show_time {
            eprintln!("Execution time: {:?}", elapsed);
        }
    } else {
        let rows = db.query(q)?;
        let elapsed = start_time.elapsed();
        let cnt = rows.len();
        if show_table {
            emit_rows(rows.iter().map(|(id, doc)| doc_to_json(id, doc)).collect(), output, true)?;
        } else {
            emit_json(&QueryRows(&rows), output)?;
        }
        if show_count { eprintln!("Results count: {}", cnt); }
        if show_time {
            eprintln!("Execution time: {:?}", elapsed);
        }
    }

    Ok(())
}

/// Parse `--param name=value` specs into bound HQL parameters.
/// Values are JSON-parsed when possible (numbers/bools/objects/arrays
/// keep their types); anything else binds as a bare string.
fn parse_hql_params(specs: &[String]) -> Result<HqlParams> {
    let mut p = HqlParams::new();
    for spec in specs {
        let (name, raw) = spec
            .split_once('=')
            .ok_or_else(|| anyhow!("invalid --param '{spec}', expected name=value"))?;
        let name = name.trim();
        if name.is_empty() {
            bail!("invalid --param '{spec}': empty parameter name");
        }
        let raw = raw.trim();
        let value = match serde_json::from_str::<JsonValue>(raw) {
            Ok(j) => Value::from_json(j).map_err(|e| anyhow!(e))?,
            Err(_) => Value::String(raw.to_string()),
        };
        p = p.with(name, value);
    }
    Ok(p)
}

/// Run an HQL script and print rows as `[{id, ...fields}]` JSON.
/// Free-form HQL detection for the serve REPL: a bare SELECT line runs
/// as HQL without the `hql` command prefix (sqlite-style shell).
fn is_hql_start(line: &str) -> bool {
    let first = line.split_whitespace().next().unwrap_or("");
    first.eq_ignore_ascii_case("select")
}

/// Map one engine HQL row to the CLI's JSON row.
///
/// The row key rides only when the row IS a document — the engine's
/// contract (hakodb 0.26.4 `docs/hql-reference.md` § "The rows"): an
/// aggregate-only, a grouped and a mutation-count row carry no id.
/// The gateway's HQL driver maps the rows the same way
/// (`hakobackend-db-hako`: `if !r.id.is_empty()`), so the CLI and the
/// server answer one shape.
///
/// A document that carries its OWN `id` field still shadows the row
/// key: the field is written after the key, exactly as the server
/// does.
fn hql_row_to_json(id: &str, fields: &[(String, Value)]) -> JsonValue {
    let mut m = Map::new();
    if !id.is_empty() {
        m.insert("id".to_string(), json!(id));
    }
    for (k, v) in fields {
        m.insert(k.clone(), v.to_json());
    }
    JsonValue::Object(m)
}

fn run_hql(
    db: &Hako,
    script: &str,
    params: &[String],
    output: Option<&str>,
    show_count: bool,
    show_time: bool,
    show_table: bool,
) -> Result<()> {
    let start_time = Instant::now();
    let p = parse_hql_params(params)?;
    let rows = db.hql(script, &p).map_err(|e| anyhow!("{e}"))?;
    let arr: Vec<JsonValue> = rows
        .iter()
        .map(|r| hql_row_to_json(&r.id, &r.fields))
        .collect();
    let cnt = arr.len();
    emit_rows(arr, output, show_table)?;
    if show_count {
        eprintln!("Results count: {cnt}");
    }
    if show_time {
        eprintln!("Execution time: {:?}", start_time.elapsed());
    }
    Ok(())
}

/// Per-collection schema management (#47 parity): engine gate defaults +
/// validation, persisted by the engine.
fn run_schema(db: &Hako, command: SchemaCommands) -> Result<()> {
    match command {
        SchemaCommands::List => {
            let m = db.list_schemas();
            println!("{}", serde_json::to_string_pretty(&serde_json::to_value(&m)?)?);
        }
        SchemaCommands::Get { collection } => match db.schema(&collection) {
            Some(s) => println!("{}", serde_json::to_string_pretty(&serde_json::to_value(&s)?)?),
            None => bail!("no schema for collection {collection}"),
        },
        SchemaCommands::Set {
            collection,
            data,
            fromfile,
        } => {
            let payload = read_payload_input(data.as_deref(), fromfile.as_deref())?;
            let schema: hakodb::schema::CollectionSchema = serde_json::from_str(&payload)
                .context("schema JSON expected: an object with fields[] of {name, kind, required, default}")?;
            db.set_schema(&collection, schema)?;
            println!("OK: schema set for {collection}");
        }
        SchemaCommands::Clear { collection } => {
            db.clear_schema(&collection)?;
            println!("OK: schema cleared for {collection}");
        }
    }
    Ok(())
}

fn run_aggregate(
    db: &Hako,
    collection: &str,
    kind: AggregateKindArg,
    field: Option<&str>,
    filters: &[String],
    group_by: Option<&str>,
    use_index: Option<&str>,
    require_index: Option<&str>,
    show_time: bool,
    show_table: bool
) -> Result<()> {
    let start_time = Instant::now();
    let mut q = Query::new(collection);
    for f in filters {
        let parsed = parse_filter(f)?;
        q = q.where_filter(&parsed.field, parsed.op, parsed.value);
    }
    if let Some(idx) = use_index { q = q.use_index(idx); }
    if let Some(idx) = require_index { q = q.require_index(idx); }

    // Use core AggregateOp definitions
    q = match kind {
        AggregateKindArg::Count => q.aggregate(AggregateOp::Count),
        AggregateKindArg::CountDistinct => {
            let f = field.ok_or_else(|| anyhow!("--field required for count-distinct"))?;
            q.aggregate(AggregateOp::CountDistinct(f.to_string()))
        },
        AggregateKindArg::Sum => {
            let f = field.ok_or_else(|| anyhow!("--field required for sum"))?;
            q.aggregate(AggregateOp::Sum(f.to_string()))
        },
        AggregateKindArg::Avg => {
            let f = field.ok_or_else(|| anyhow!("--field required for avg"))?;
            q.aggregate(AggregateOp::Avg(f.to_string()))
        },
        AggregateKindArg::Min => {
            let f = field.ok_or_else(|| anyhow!("--field required for min"))?;
            q.aggregate(AggregateOp::Min(f.to_string()))
        },
        AggregateKindArg::Max => {
            let f = field.ok_or_else(|| anyhow!("--field required for max"))?;
            q.aggregate(AggregateOp::Max(f.to_string()))
        },
    };

    if let Some(group_field) = group_by {
        let op = match kind {
            AggregateKindArg::Count => AggregateOp::Count,
            AggregateKindArg::CountDistinct => AggregateOp::CountDistinct(field.ok_or_else(|| anyhow!("--field required for count-distinct"))?.to_string()),
            AggregateKindArg::Sum => AggregateOp::Sum(field.ok_or_else(|| anyhow!("--field required for sum"))?.to_string()),
            AggregateKindArg::Avg => AggregateOp::Avg(field.ok_or_else(|| anyhow!("--field required for avg"))?.to_string()),
            AggregateKindArg::Min => AggregateOp::Min(field.ok_or_else(|| anyhow!("--field required for min"))?.to_string()),
            AggregateKindArg::Max => AggregateOp::Max(field.ok_or_else(|| anyhow!("--field required for max"))?.to_string()),
        };
        let gq = q.group_by(group_field).aggregate(op.clone());
        let rows = db.execute_grouped_aggregation(gq)?;
        let key = aggregate_result_key(&op);
        let arr: Vec<JsonValue> = rows
            .iter()
            .map(|r| {
                let mut m = Map::new();
                let kv = r.key.first().map(|(_, v)| v.to_json()).unwrap_or(JsonValue::Null);
                m.insert("key".to_string(), kv);
                if let Some(v) = r.values.get(&key) {
                    m.insert(key.clone(), json!(v));
                }
                JsonValue::Object(m)
            })
            .collect();
        let elapsed = start_time.elapsed();
        if show_table {
            emit_rows(arr, None, true)?;
        } else {
            println!("{}", serde_json::to_string_pretty(&arr)?);
        }
        if show_time {
            eprintln!("Execution time: {:?}", elapsed);
        }
        return Ok(());
    }

    // The core now handles the O(N) scan automatically if no index matches
    let out = db.execute_aggregation(q)?;
    let elapsed = start_time.elapsed();
    if show_table {
        let mut m = Map::new();
        for (k, v) in &out {
            m.insert(k.clone(), json!(v));
        }
        emit_rows(vec![JsonValue::Object(m)], None, true)?;
    } else {
        println!("{}", serde_json::to_string_pretty(&out)?);
    }
    if show_time {
        eprintln!("Execution time: {:?}", elapsed);
    }
    Ok(())
}

fn parse_aggregate_spec(input: &str) -> Result<AggregateOp> {
    let raw = input.trim();
    if raw.eq_ignore_ascii_case("count") {
        return Ok(AggregateOp::Count);
    }

    let (kind, field) = raw.split_once(':').ok_or_else(|| {
        anyhow!("invalid aggregate '{input}', expected count, countdistinct:<field>, or sum/avg/min/max:<field>")
    })?;
    let field = field.trim();
    if field.is_empty() {
        bail!("aggregate field cannot be empty in '{input}'");
    }
    match kind.to_ascii_lowercase().as_str() {
        "sum" => Ok(AggregateOp::Sum(field.to_string())),
        "avg" => Ok(AggregateOp::Avg(field.to_string())),
        "min" => Ok(AggregateOp::Min(field.to_string())),
        "max" => Ok(AggregateOp::Max(field.to_string())),
        "countdistinct" | "count-distinct" => Ok(AggregateOp::CountDistinct(field.to_string())),
        _ => bail!("unsupported aggregate kind in '{input}'"),
    }
}

fn watch_collection(db: &Hako, collection: &str) -> Result<()> {
    println!("Watching [{collection}] ... Ctrl+C to exit");
    let rx = db.watch_collection(collection);
    while let Ok(event) = rx.recv() {
        println!(
            "{} {}",
            format!("{:?}", event.kind).to_uppercase(),
            event.path
        );
    }
    Ok(())
}

fn seed_collection(db: &Hako, collection: &str, docsize: usize) -> Result<()> {
    if docsize == 0 {
        bail!("docsize must be > 0");
    }
    if docsize > 500 {
        bail!("docsize max is 500");
    }

    // Example indexes for all 3 index modes
    db.create_index(collection, "data")?;
    db.create_fts_index(collection, "description")?;
    let _ = db.create_composite_index(
        collection,
        vec![
            ("data".to_string(), SortDirection::Asc),
            ("score".to_string(), SortDirection::Desc),
        ],
    );

    let mut mutations = Vec::with_capacity(docsize);
    for i in 0..docsize {
        let mut doc = HakoDoc::default();
        let valid = i % 2 == 0;
        let status = if i % 3 == 0 { "active" } else { "idle" };
        let score = ((i * 37) % 1000) as i64;

        doc.insert(
            "data".to_string(),
            Value::String(if valid { "valid" } else { "invalid" }.to_string()),
        );
        doc.insert("status".to_string(), Value::String(status.to_string()));
        doc.insert("score".to_string(), Value::Int(score));
        doc.insert(
            "description".to_string(),
            Value::String(format!(
                "seeded hako document {} with {} state and score {}",
                i, status, score
            )),
        );
        doc.insert(
            "tags".to_string(),
            Value::Array(vec![
                Value::String(format!("group_{}", i % 10)),
                Value::String(if valid { "valid" } else { "invalid" }.to_string()),
                Value::String(status.to_string()),
            ]),
        );
        doc.insert(
            "profile".to_string(),
            Value::Map(vec![
                ("level".into(), Value::Int((i % 7) as i64)),
                (
                    "country".into(),
                    Value::String(if i % 2 == 0 { "US" } else { "CA" }.to_string()),
                ),
                (
                    "flags".into(),
                    Value::Array(vec![Value::Bool(valid), Value::Bool(i % 5 == 0)]),
                ),
            ]),
        );

        mutations.push(BatchMutation::Put {
            collection: collection.to_string(),
            doc_id: format!("{}", 19800429 + i as i64),
            doc,
        });
        // db.put(collection, &id, &doc)?;
    }

    db.write_batch(mutations)?;

    println!("OK: seeded {docsize} docs into '{collection}'");
    println!("OK: created sample indexes:");
    println!("  - simple/secondary: {collection}.data");
    println!("  - fts: {collection}.description");
    println!("  - composite: (data asc, score desc)");
    println!("Try:");
    println!("  hakocli --db <db> query {collection} --where data:eq:valid");
    println!("  hakocli --db <db> query {collection} --where description:match:seeded");
    println!("  hakocli --db <db> query {collection} --where data:eq:valid --order score:desc --limit 5");
    Ok(())
}

fn run_rest(
    db: &Hako,
    method: &str,
    path: &str,
    data: Option<&str>,
    filters: &[String],
) -> Result<()> {
    match method.to_ascii_uppercase().as_str() {
        "GET" => {
            let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
            match parts.len() {
                0 => list_collections(db),
                1 => run_query(
                    db,
                    parts[0],
                    filters,
                    &[],
                    &[],
                    None,
                    &[],
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    false,
                    &[],
                    None,
                    None,
                    None,
                    false,
                    false,
                    false,
                    None,
                    false,
                    false,
                    false
                ),
                2 => get_doc(db, path, None, false, None, false, false, false),
                _ => bail!("unsupported path depth for GET"),
            }
        }
        "POST" | "PUT" => set_doc(
            db,
            path,
            data.ok_or_else(|| anyhow!("--data required for {method}"))?,
            false,
            false,
            false,
            false
        ),
        "PATCH" => set_doc(
            db,
            path,
            data.ok_or_else(|| anyhow!("--data required for PATCH"))?,
            true,
            false,
            false,
            false
        ),
        "DELETE" => delete_doc(db, path, false, Some(" "), false, false, false, false),
        other => bail!("unsupported REST method: {other}"),
    }
}

struct ParsedFilter {
    field: String,
    op: Operator,
    value: Value,
}

fn parse_filter(input: &str) -> Result<ParsedFilter> {
    let parts: Vec<&str> = input.splitn(3, ':').collect();
    if parts.len() < 2 {
        bail!("invalid filter '{input}', expected field:op:value");
    }
    let field = strip_wrapping_quotes(parts[0]).trim().to_string();
    let op = parse_operator(parts[1])?;
    // Presence ops take no value: `age:isnull` or `age:isnull:` both work.
    if matches!(op, Operator::IsNull | Operator::IsNotNull | Operator::Exists) {
        return Ok(ParsedFilter { field, op, value: Value::Null });
    }
    if parts.len() != 3 {
        bail!("invalid filter '{input}', expected field:op:value");
    }
    if op == Operator::ArrayAll {
        // Element-predicate syntax: field:arrayall:<elem_op>:<value>
        let raw = parts[2].trim();
        let (elem_op_str, elem_val_str) = raw.split_once(':').ok_or_else(|| anyhow!("arrayall expects <op>:<value>, e.g. scores:arrayall:gt:5"))?;
        let elem_op = parse_operator(elem_op_str.trim())?;
        if matches!(elem_op, Operator::Near | Operator::Traverse | Operator::ArrayAll) {
            bail!("arrayall element op must be a plain comparison");
        }
        let elem_val = parse_literal_for_operator(&elem_op, elem_val_str.trim())?;
        return Ok(ParsedFilter { field, op, value: hakodb::query::filter::array_all_predicate(elem_op, elem_val) });
    }
    
    let value = if matches!(op, Operator::In | Operator::NotIn | Operator::Between | Operator::ArrayContainsAll) {
        let val_str = parts[2].trim();
        
        // Ensure it has brackets
        if !val_str.starts_with('[') || !val_str.ends_with(']') {
            bail!("IN operator requires array format: [item1,item2]");
        }

        let inner = &val_str[1..val_str.len()-1];
        if inner.trim().is_empty() {
            Value::Array(vec![])
        } else {
            let mut items = Vec::new();
            // Split by comma, but respect potential JSON inside
            for raw_item in inner.split(',') {
                let trimmed = raw_item.trim();
                // Use parse_literal but fallback to String if parsing fails (for pv1, etc)
                items.push(parse_literal(trimmed).unwrap_or(Value::String(trimmed.to_string())));
            }
            if op == Operator::Between && items.len() != 2 {
                bail!("between requires exactly [lo,hi]");
            }
            Value::Array(items)
        }
    } else if op == Operator::Near {
        // KNN marker: the query vector rides as LE-f32 Binary; k rides --limit.
        let val = parse_literal_for_operator(&op, parts[2].trim())?;
        let v: Vec<f32> = match val {
            Value::Array(items) => items
                .iter()
                .map(|v| match v {
                    Value::Int(i) => Ok(*i as f32),
                    Value::Float(f) => Ok(*f as f32),
                    other => bail!("near elements must be numbers, got {other:?}"),
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => bail!("near requires a JSON array of numbers: field:near:[1.0,2.5]"),
        };
        Value::Binary(encode_f32s(&v))
    } else {
        parse_literal_for_operator(&op, parts[2].trim())?
    };
    Ok(ParsedFilter { field, op, value })
}

/// field:json (or field:scalar) -> (field, Value) for traverse hop filters.
fn parse_kv_spec(input: &str) -> Result<(String, Value)> {
    let (field, rest) = input
        .split_once(':')
        .context("expected field:value (e.g. type:follows)")?;
    let value = parse_literal(rest.trim())?;
    Ok((field.trim().to_string(), value))
}

fn parse_order(input: &str) -> Result<(&str, bool)> {
    let mut parts = input.splitn(2, ':');
    let field = parts.next().unwrap_or_default();
    if field.is_empty() {
        bail!("order field cannot be empty");
    }
    let asc = match parts.next().unwrap_or("asc").to_ascii_lowercase().as_str() {
        "asc" => true,
        "desc" => false,
        other => bail!("invalid order direction: {other}"),
    };
    Ok((field, asc))
}

fn parse_operator(input: &str) -> Result<Operator> {
    match input.to_ascii_lowercase().as_str() {
        "eq" | "==" => Ok(Operator::Eq),
        "ne" | "!=" => Ok(Operator::Ne),
        "gt" | ">" => Ok(Operator::Gt),
        "gte" | ">=" => Ok(Operator::Gte),
        "lt" | "<" => Ok(Operator::Lt),
        "lte" | "<=" => Ok(Operator::Lte),
        "match" => Ok(Operator::Match),
        "matchprefix" | "match_prefix" => Ok(Operator::MatchPrefix),
        "contains" => Ok(Operator::Contains),
        "startswith" | "starts_with" => Ok(Operator::StartsWith),
        "in" => Ok(Operator::In),
        "notin" | "not_in" => Ok(Operator::NotIn),
        "arraycontains" | "array_contains" => Ok(Operator::ArrayContains),
        "arraycontainsany" | "array_contains_any" => Ok(Operator::ArrayContainsAny),
        "arraycontainsall" | "array_contains_all" | "array-contains-all" => Ok(Operator::ArrayContainsAll),
        "arrayalleq" | "array_all_eq" => Ok(Operator::ArrayAllEq),
        "arrayall" | "array_all" | "array-all" => Ok(Operator::ArrayAll),
        "between" => Ok(Operator::Between),
        "like" => Ok(Operator::Like),
        "endswith" | "ends_with" => Ok(Operator::EndsWith),
        "isnull" | "is_null" => Ok(Operator::IsNull),
        "isnotnull" | "is_not_null" => Ok(Operator::IsNotNull),
        "exists" => Ok(Operator::Exists),
        "near" => Ok(Operator::Near),
        "traverse" => Ok(Operator::Traverse),
        other => bail!("unsupported operator: {other}"),
    }
}

fn parse_fts(input: &str) -> Result<(&str, &str)> {
    let mut parts = input.splitn(2, ':');
    let field = parts.next().unwrap_or_default().trim();
    let text = parts.next().unwrap_or_default().trim();
    if field.is_empty() || text.is_empty() {
        bail!("invalid --fts format, expected field:text");
    }
    Ok((field, strip_wrapping_quotes(text)))
}

fn parse_cursor_values(input: &str) -> Result<Vec<Value>> {
    let mut out = Vec::new();
    // for token in input.split(',').map(str::trim).filter(|v| !v.is_empty()) {
    //     out.push(parse_literal(strip_wrapping_quotes(token))?);
    // }
    for token in input.split(',').map(str::trim).filter(|v| !v.is_empty()) {
        out.push(parse_literal(token)?);
    }
    if out.is_empty() {
        bail!("cursor values cannot be empty");
    }
    Ok(out)
}

fn parse_literal_for_operator(op: &Operator, input: &str) -> Result<Value> {
    match op {
        Operator::Contains | Operator::StartsWith | Operator::EndsWith | Operator::Like | Operator::Match => {
            // Because we bypassed parse_literal, we manually strip quotes here
            Ok(Value::String(strip_wrapping_quotes(input).to_string()))
        }
        _ => parse_literal(input),
    }
}

fn parse_literal(input: &str) -> Result<Value> {
    let trimmed = input.trim();
    
    // 1. Explicit String via Quotes (if they survived the shell)
    if (trimmed.starts_with('"') && trimmed.ends_with('"')) || 
       (trimmed.starts_with('\'') && trimmed.ends_with('\'')) {
        return Ok(Value::String(trimmed[1..trimmed.len()-1].to_string()));
    }

    // 2. Keywords
    let lower = trimmed.to_ascii_lowercase();
    match lower.as_str() {
        "null" => return Ok(Value::Null),
        "true" => return Ok(Value::Bool(true)),
        "false" => return Ok(Value::Bool(false)),
        _ => {}
    }
    
    // 3. Numbers (Standard parsing)
    if let Ok(i) = i64::from_str(trimmed) { return Ok(Value::Int(i)); }
    if let Ok(f) = f64::from_str(trimmed) { return Ok(Value::Float(f)); }
    
    // 4. JSON fallback (for Maps/complex Arrays)
    if (trimmed.starts_with('{') && trimmed.ends_with('}')) || 
       (trimmed.starts_with('[') && trimmed.ends_with(']')) {
        if let Ok(json) = serde_json::from_str::<JsonValue>(trimmed) {
            return json_to_fire(json);
        }
    }
    
    // 5. Default to String (Catch-all for pv1, status codes, etc)
    Ok(Value::String(trimmed.to_string()))
}

fn strip_wrapping_quotes(input: &str) -> &str {
    let trimmed = input.trim();
    if trimmed.len() >= 2 {
        let b = trimmed.as_bytes();
        let first = b[0];
        let last = b[trimmed.len() - 1];
        if (first == b'"' && last == b'"') || (first == b'\'' && last == b'\'') {
            return &trimmed[1..trimmed.len() - 1];
        }
    }
    trimmed
}

fn json_to_fire(v: JsonValue) -> Result<Value> {
    convert_f32_markers(Value::from_json(v).map_err(|e| anyhow!(e))?)
}

/// `{"__f32__":[...]}` -> LE-f32 `Value::Binary`: the carrier the KNN scan
/// reads. JSON has no bytes, so this is the only way CLI users can ingest
/// vector fields (set/update/batch/tx all route through here).
fn convert_f32_markers(v: Value) -> Result<Value> {
    match v {
        Value::Array(items) => Ok(Value::Array(
            items
                .into_iter()
                .map(convert_f32_markers)
                .collect::<Result<Vec<_>, _>>()?,
        )),
        Value::Map(map) => {
            if let Some((_, val)) = map.iter().find(|(k, _)| &**k == "__f32__") {
                if map.len() == 1 {
                    let nums = match val {
                        Value::Array(items) => items,
                        _ => bail!("__f32__ requires an array of numbers"),
                    };
                    let f32s = nums
                        .iter()
                        .map(|n| match n {
                            Value::Int(i) => Ok(*i as f32),
                            Value::Float(f) => Ok(*f as f32),
                            other => bail!("__f32__ requires numbers, got {other:?}"),
                        })
                        .collect::<Result<Vec<f32>, _>>()?;
                    return Ok(Value::Binary(encode_f32s(&f32s)));
                }
            }
            let mut out = Vec::with_capacity(map.len());
            for (k, val) in map {
                out.push((k, convert_f32_markers(val)?));
            }
            Ok(Value::Map(out))
        }
        other => Ok(other),
    }
}

fn fire_to_json(v: &Value) -> JsonValue {
    v.to_json()
}

/// Serializes a `Value` with exactly the same JSON shape as `Value::to_json`,
/// without building an intermediate `serde_json::Value` tree.
struct JValue<'a>(&'a Value);

impl Serialize for JValue<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            Value::Null | Value::ServerTimestamp => s.serialize_unit(),
            Value::Bool(b) => s.serialize_bool(*b),
            Value::Int(i) => s.serialize_i64(*i),
            Value::Float(f) => s.serialize_f64(*f),
            Value::String(v) => s.serialize_str(v.as_str()),
            Value::Timestamp(micros) => s.serialize_i64(*micros),
            Value::Binary(bytes) => {
                let mut seq = s.serialize_seq(Some(bytes.len()))?;
                for b in bytes {
                    seq.serialize_element(b)?;
                }
                seq.end()
            }
            Value::Reference { collection, doc_id } => {
                let mut map = s.serialize_map(Some(1))?;
                map.serialize_entry("__ref__", &format!("{collection}/{doc_id}"))?;
                map.end()
            }
            Value::BlobLink { offset, len } => {
                let mut map = s.serialize_map(Some(1))?;
                map.serialize_entry("__blob__", &json!({ "offset": offset, "len": len }))?;
                map.end()
            }
            Value::Map(fields) => {
                let mut entries: Vec<(&str, &Value)> =
                    fields.iter().map(|(k, v)| (k.as_ref(), v)).collect();
                entries.sort_by(|a, b| a.0.cmp(b.0));
                let mut map = s.serialize_map(Some(entries.len()))?;
                for (k, v) in entries {
                    map.serialize_entry(k, &JValue(v))?;
                }
                map.end()
            }
            Value::Array(items) => {
                let mut seq = s.serialize_seq(Some(items.len()))?;
                for v in items {
                    seq.serialize_element(&JValue(v))?;
                }
                seq.end()
            }
        }
    }
}

enum JEntry<'a> {
    Field(&'a str, &'a Value),
    Id(&'a str),
    Time(i64),
}

impl Serialize for JEntry<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            JEntry::Field(_, v) => JValue(v).serialize(s),
            JEntry::Id(v) => s.serialize_str(v),
            JEntry::Time(v) => s.serialize_i64(*v),
        }
    }
}

/// Stream a decoded row directly to JSON. `serde_json::Map` is a BTreeMap,
/// so keys (including the synthetic `id`) are emitted in sorted order.
struct QueryRow<'a> {
    id: &'a str,
    doc: &'a HakoDoc,
}

impl Serialize for QueryRow<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let mut entries: Vec<(&str, JEntry<'_>)> = self
            .doc
            .fields
            .iter()
            .filter(|(k, _)| k.as_ref() != "id")
            .map(|(k, v)| (k.as_ref(), JEntry::Field(k.as_ref(), v)))
            .collect();
        entries.push(("id", JEntry::Id(self.id)));
        entries.push(("_time", JEntry::Time(self.doc._time)));
        entries.sort_by(|a, b| a.0.cmp(b.0));
        let mut map = s.serialize_map(Some(entries.len()))?;
        for (_, entry) in entries {
            map.serialize_entry(match &entry {
                JEntry::Field(k, _) => *k,
                JEntry::Id(_) => "id",
                JEntry::Time(_) => "_time",
            }, &entry)?;
        }
        map.end()
    }
}

struct QueryRows<'a>(&'a [(String, HakoDoc)]);

impl Serialize for QueryRows<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let mut seq = s.serialize_seq(Some(self.0.len()))?;
        for (id, doc) in self.0 {
            seq.serialize_element(&QueryRow { id, doc })?;
        }
        seq.end()
    }
}

struct ProjectedRow<'a> {
    id: &'a str,
    fields: &'a [(String, Value)],
}

impl Serialize for ProjectedRow<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let has_id = self.fields.iter().any(|(k, _)| k == "id");
        let mut entries: Vec<(&str, JEntry<'_>)> = self
            .fields
            .iter()
            .map(|(k, v)| (k.as_str(), JEntry::Field(k.as_str(), v)))
            .collect();
        if !has_id {
            entries.push(("id", JEntry::Id(self.id)));
        }
        entries.sort_by(|a, b| a.0.cmp(b.0));
        let mut map = s.serialize_map(Some(entries.len()))?;
        for (_, entry) in entries {
            map.serialize_entry(match &entry {
                JEntry::Field(k, _) => *k,
                JEntry::Id(_) => "id",
                JEntry::Time(_) => "_time",
            }, &entry)?;
        }
        map.end()
    }
}

struct ProjectedRows<'a>(&'a [(String, Vec<(String, Value)>)]);

impl Serialize for ProjectedRows<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        let mut seq = s.serialize_seq(Some(self.0.len()))?;
        for (id, fields) in self.0 {
            seq.serialize_element(&ProjectedRow { id, fields })?;
        }
        seq.end()
    }
}

fn doc_to_json(id: &str, doc: &HakoDoc) -> JsonValue {
    let mut json = doc.to_json();
    if let Some(obj) = json.as_object_mut() {
        obj.insert("id".to_string(), serde_json::json!(id));
    }
    json
}

fn projected_to_json(id: &str, fields: Vec<(String, Value)>) -> JsonValue {
    let mut map = Map::new();
    map.insert("id".to_string(), json!(id));
    for (k, v) in fields {
        map.insert(k, fire_to_json(&v));
    }
    JsonValue::Object(map)
}

fn generate_id() -> String {
    // A simple, fast ID based on hex-encoded nanoseconds
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{:x}", now)
}

// 1. Move the match logic into a reusable function
fn execute_command(
    db: &Hako,
    command: Commands,
    _db_path: &str,
    _durability: DurabilityArg,
    net: Option<&NetSyncer>,
    show_time: bool,   // New parameter
    show_count: bool,
    show_table: bool,
) -> Result<()> {
    match command {
        Commands::Shell => {
            println!("hakocli v{} - shell (no sync)", env!("CARGO_PKG_VERSION"));
            println!("  DB: {_db_path}");
            println!("  HQL: type SELECT ... ; for free-form HQL (multi-line ok), or hql 'SELECT ...' one-shot");
            repl_loop(db, _db_path, show_time, show_count, show_table, None, _db_path, &|| "Standalone".to_string())?;
            let _ = db.flush();
        }
        Commands::Collections => list_collections(db)?,
        Commands::CollectionLocal { collection, off } => {
            db.set_collection_local(&collection, !off);
            if off {
                println!("OK: {collection} rejoined sync (newer remote ops apply per LWW)");
            } else {
                println!("OK: {collection} is now local-only (never syncs)");
            }
        }
        Commands::Vacuum { collection } => {
            let n = db.vacuum_collection(&collection)?;
            println!("OK: vacuumed {n} tombstones from {collection} (not synced)");
        }
        Commands::Relocate { src, dst, ids } => {
            let flat: Vec<String> = ids
                .iter()
                .flat_map(|s| s.split(','))
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            let rep = db.relocate_docs(&src, &dst, &flat)?;
            println!(
                "OK: relocated {} docs {src} -> {dst} ({} missing)",
                rep.moved.len(),
                rep.missing.len()
            );
            for id in &rep.missing {
                println!("  missing: {id}");
            }
        }
        Commands::Load { collection } => {
            db.load_collection(&collection)?;
            println!("OK: {collection} loaded into the index");
        }
        Commands::Unload { collection } => {
            db.unload_collection(&collection)?;
            println!("OK: {collection} unloaded (snapshot retained)");
        }
        Commands::Unloaded => {
            let cols = db.unloaded_lazy_collections();
            if cols.is_empty() {
                println!("OK: no unloaded lazy collections");
            } else {
                for c in cols {
                    println!("{c}");
                }
            }
        }
        Commands::Get {
            path,
            output,
            set,
            fromfile,
            data,
            full_path,
            table,
        } => {
            let payload = if set {
                Some(read_payload_input(data.as_deref(), fromfile.as_deref())?)
            } else {
                None
            };
            get_doc(db, &path, output.as_deref(), set, payload.as_deref(), show_time, full_path, table || show_table)?
        }
        Commands::Set {
            path,
            data,
            fromfile,
            batch,
            full_path,
        } => {
            let payload = read_payload_input(data.as_deref(), fromfile.as_deref())?;
            set_doc(db, &path, &payload, false, batch.unwrap_or(false), show_time, full_path)?
        }
        Commands::Update {
            path,
            data,
            fromfile,
            batch,
            full_path,
        } => {
            let payload = read_payload_input(data.as_deref(), fromfile.as_deref())?;
            set_doc(db, &path, &payload, true, batch.unwrap_or(false), show_time, full_path)?
        }
        Commands::Delete { path, batch, data, local, force, full_path } => {
            delete_doc(db, &path, batch.unwrap_or(false), data.as_deref(), show_time, local, force, full_path)?
        }
        Commands::Restore { path, full_path } => restore_doc(db, &path, full_path)?,
        Commands::RestoreAvailable { collection } => {
            let rows = db.restore_available(collection.as_deref())?;
            if rows.is_empty() {
                println!("no restoreable documents");
            } else {
                println!("{}", serde_json::to_string_pretty(&rows)?);
            }
        }
        Commands::DeleteQueue { collection } => {
            let rows = db.delete_queue(collection.as_deref())?;
            if rows.is_empty() {
                println!("nothing due for sweep");
            } else {
                println!("{}", serde_json::to_string_pretty(&rows)?);
            }
        }
        Commands::Sweep => println!("purged {} retention records", db.sweep_now()?),
        Commands::Query {
            collection,
            filters,
            and_filters,
            or_filters,
            fts,
            order_by,
            limit,
            offset,
            start_at,
            start_after,
            end_at,
            end_before,
            select,
            aggregates,
            use_index,
            require_index,
            output,
            delete,
            local,
            set,
            data,
            fromfile,
            defer_blobs,
            table,
        } => {
            let payload = if set {
                Some(read_payload_input(data.as_deref(), fromfile.as_deref())?)
            } else {
                None
            };
            run_query(
                db,
                &collection,
                &filters,
                &and_filters,
                &or_filters,
                fts.as_deref(),
                &order_by,
                limit,
                offset,
                start_at.as_deref(),
                start_after.as_deref(),
                end_at.as_deref(),
                end_before.as_deref(),
                select.as_deref(),
                defer_blobs,
                &aggregates,
                use_index.as_deref(),
                require_index.as_deref(),
                output.as_deref(),
                delete,
                local,
                set,
                payload.as_deref(),
                show_count,
                show_time,
                table || show_table
            )?
        }
        Commands::Aggregate {
            collection,
            kind,
            field,
            filters,
            group_by,
            use_index,
            require_index,
            table,
        } => run_aggregate(db, &collection, kind, field.as_deref(), &filters, group_by.as_deref(), use_index.as_deref(), require_index.as_deref(), show_time, table || show_table)?,
        Commands::Hql {
            script,
            params,
            output,
            table,
        } => run_hql(db, &script, &params, output.as_deref(), show_count, show_time, table || show_table)?,
        Commands::Explain {
            collection,
            filters,
            use_index,
            require_index,
        } => {
            let mut q = Query::new(&collection);
            for f in &filters {
                let parsed = parse_filter(f)?;
                q = q.where_filter(&parsed.field, parsed.op, parsed.value);
            }
            if let Some(idx) = use_index.as_deref() { q = q.use_index(idx); }
            if let Some(idx) = require_index.as_deref() { q = q.require_index(idx); }
            println!("{}", db.explain_report(q)?);
        }
        Commands::Schema { command } => run_schema(db, command)?,
        Commands::Watch { collection } => watch_collection(db, &collection)?,
        Commands::Seed {
            collection,
            docsize,
        } => seed_collection(db, &collection, docsize)?,
        Commands::Index { command } => match command {
            IndexCommands::Create { collection, field } => {
                db.create_index(&collection, &field)?;
                println!("OK: created index");
            }
            IndexCommands::CreateComposite { collection, fields, unique, sparse } => {
                let parts = parse_composite_fields(&fields)?;
                if unique || sparse {
                    db.create_composite_index_ex(&collection, parts, unique, sparse, None)?;
                } else {
                    db.create_composite_index(&collection, parts)?;
                }
            }
            IndexCommands::CreateFts { collection, field } => {
                db.create_fts_index(&collection, &field)?
            }
            IndexCommands::Drop { collection, field } => {
                db.drop_index(&collection, &field)?;
                println!("OK: dropped index");
            }
            IndexCommands::DropFts { collection, field } => {
                db.drop_fts_index(&collection, &field)?;
                println!("OK: dropped fts index");
            }
            IndexCommands::DropComposite { collection, id } => {
                db.drop_composite_index(&collection, id)?;
                println!("OK: dropped composite index {id}");
            }
            IndexCommands::List { collection } => {
                let out = db.list_indexes(collection.as_deref());
                println!("{}", serde_json::to_string_pretty(&out)?);
            }
            IndexCommands::Keys { collection } => {
                let keys = db.list_storage_keys(&collection)?;
                println!("{}", serde_json::to_string_pretty(&keys)?);
            }
            IndexCommands::Inspect { collection, field } => {
                let entries = db.inspect_index(&collection, &field);
                for entry in entries {
                    println!("{}", entry);
                }
            }
        },
        Commands::Vector { command } => match command {
            VectorCommands::Create { collection, field, dim, metric, m, ef_construction, ef_search, binary_stage1 } => {
                if m.is_some() || ef_construction.is_some() || ef_search.is_some() || binary_stage1 {
                    let params = hakodb::index::vector::HnswParams {
                        m,
                        ef_construction,
                        ef_search,
                        binary_stage1,
                    };
                    db.create_vector_index_with_params(&collection, &field, dim, metric.metric(), params)?;
                } else {
                    db.create_vector_index(&collection, &field, dim, metric.metric())?;
                }
                println!("OK: created vector index");
            }
            VectorCommands::Search { collection, field, query, k } => {
                let q: Vec<f32> = query
                    .split(',')
                    .map(|s| s.trim().parse::<f32>())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| anyhow!("bad --query floats: {e}"))?;
                // Exact per-hit scores recomputed from the stored document
                // vector — twin of `hk_engine_find_near` (hakodb ffi.rs)
                // and the FindNear arm (hakotauri gateway.rs). Same rule:
                // promote to a core helper if a fourth consumer appears.
                let metric = db.vector_metric(&collection, &field).unwrap_or(Metric::Cosine);
                let rows = db.find_near(&collection, &field, &q, k)?;
                let hits: Vec<JsonValue> = rows
                    .iter()
                    .map(|(id, doc)| {
                        let score = match doc.get(&field) {
                            Some(Value::Binary(b)) => decode_f32s(b)
                                .ok()
                                .filter(|v| v.len() == q.len())
                                .map(|v| distance(metric, &q, &v))
                                .unwrap_or(f64::INFINITY),
                            _ => f64::INFINITY,
                        };
                        json!({"id": id, "score": score, "doc": doc_to_json(id, doc)})
                    })
                    .collect();
                println!("{}", serde_json::to_string_pretty(&hits)?);
            }
            VectorCommands::Drop { collection, field } => {
                db.drop_vector_index(&collection, &field)?;
                println!("OK: dropped vector index");
            }
        },
        Commands::Traverse { command } => match command {
            TraverseCommands::Create { collection } => {
                db.create_traverse_index(&collection)?;
                println!("OK: tracking inbound edges");
            }
            TraverseCommands::CreateEdge { collection } => {
                db.create_edge_index(&collection)?;
                println!("OK: edge collection registered");
            }
            TraverseCommands::Drop { collection } => {
                db.drop_traverse_index(&collection)?;
                println!("OK: dropped traverse index");
            }
            TraverseCommands::DropEdge { collection } => {
                db.drop_edge_index(&collection)?;
                println!("OK: dropped edge index");
            }
            TraverseCommands::Paths { collection, id, direction, edge, depth, k, via, weight, simple, include_path, include_via, node_match, edge_type, edge_match } => {
                let spec = hakodb::index::traverse::TraverseSpec {
                    direction: direction.dir(),
                    edge_field: edge.clone(),
                    max_depth: depth,
                    limit: k,
                    via_edge: via.clone(),
                    weight_field: weight.clone(),
                    node_match: node_match.as_deref().map(parse_kv_spec).transpose()?,
                    edge_type: edge_type.as_deref().map(parse_kv_spec).transpose()?,
                    edge_match: edge_match.as_deref().map(parse_kv_spec).transpose()?,
                    include_path,
                    include_via,
                };
                let rows = if simple {
                    db.find_simple_paths(&collection, &id, &spec)?
                } else {
                    db.find_paths(&collection, &id, &spec)?
                };
                let hits: Vec<JsonValue> = rows
                    .iter()
                    .map(|h| {
                        let mut hit = json!({"collection": h.collection, "id": h.id, "depth": h.depth, "cost": h.cost, "doc": doc_to_json(&h.id, &h.doc)});
                        if include_path {
                            hit["path"] = json!(h.path.iter().map(|(c, i)| format!("{c}/{i}")).collect::<Vec<_>>());
                        }
                        if include_via {
                            hit["via"] = json!(h.via);
                        }
                        hit
                    })
                    .collect();
                println!("{}", serde_json::to_string_pretty(&hits)?);
            }
            TraverseCommands::Pagerank { collection, seeds, direction, edge, via, node_match, damping, top } => {
                let spec = hakodb::index::traverse::TraverseSpec {
                    direction: direction.dir(),
                    edge_field: edge.clone(),
                    max_depth: 10,
                    limit: 100,
                    via_edge: via.clone(),
                    weight_field: None,
                    node_match: node_match.as_deref().map(parse_kv_spec).transpose()?,
                    edge_type: None,
                    edge_match: None,
                    include_path: false,
                    include_via: false,
                };
                let seed_nodes: Vec<(String, String)> = seeds
                    .iter()
                    .filter_map(|s| s.split_once('/').map(|(c, i)| (c.to_string(), i.to_string())))
                    .collect();
                // 0 rides the engine default, mirroring the FFI contract.
                let damping = if damping == 0.0 { 0.85 } else { damping };
                let rows = db.graph_pagerank(&collection, &seed_nodes, &spec, damping, top)?;
                let out: Vec<JsonValue> = rows
                    .into_iter()
                    .map(|((c, i), score)| json!({"node": format!("{c}/{i}"), "score": score}))
                    .collect();
                println!("{}", serde_json::to_string_pretty(&out)?);
            }
            TraverseCommands::Subgraph { collection, id, depth, direction, edge, via, node_match } => {
                let spec = hakodb::index::traverse::TraverseSpec {
                    direction: direction.dir(),
                    edge_field: edge.clone(),
                    max_depth: depth,
                    limit: 100,
                    via_edge: via.clone(),
                    weight_field: None,
                    node_match: node_match.as_deref().map(parse_kv_spec).transpose()?,
                    edge_type: None,
                    edge_match: None,
                    include_path: false,
                    include_via: false,
                };
                println!("{}", db.subgraph_json(&collection, &id, &spec)?);
            }
            TraverseCommands::Hybrid { collection, text_field, text_query, vec_field, query, k, rrf_k } => {
                let vec: Vec<f32> = serde_json::from_str::<Vec<f64>>(&query)?
                    .into_iter()
                    .map(|f| f as f32)
                    .collect();
                // 0 rides the engine default, mirroring the FFI contract.
                let rrf_k = if rrf_k == 0 { 60 } else { rrf_k };
                let rows = db.hybrid_search(&collection, &text_field, &text_query, &vec_field, &vec, k, rrf_k)?;
                let out: Vec<JsonValue> = rows
                    .iter()
                    .map(|(id, score, doc)| json!({"id": id, "score": score, "doc": doc_to_json(id, doc)}))
                    .collect();
                println!("{}", serde_json::to_string_pretty(&out)?);
            }
        },
        Commands::TxSet {
            path,
            data,
            fromfile,
            full_path,
        } => {
            let payload = read_payload_input(data.as_deref(), fromfile.as_deref())?;
            run_tx_set(db, &path, &payload, full_path)?
        }
        Commands::Stats => println!("{}", serde_json::to_string_pretty(&db.get_stats())?),
        Commands::Compact => db.compact()?,
        Commands::Rest {
            method,
            path,
            data,
            filters,
        } => run_rest(db, &method, &path, data.as_deref(), &filters)?,
        // For Serve, we handle it separately to avoid infinite recursion
        Commands::Peers => {
            #[cfg(feature = "net-sync")]
            if let Some(_n) = net {
                let status = net
                    .ok_or_else(|| anyhow!("Networking not active."))?
                    .status();
                println!("\n--- Mesh Network ---");
                println!("Status: {}", format_sync_status(status.status)); // <--- Used here too
                println!("Peers:  {}", status.peer_count);
                println!("\n{:<20} | {:<10}", "PEER ID", "NETWORK");
                println!("{}", "-".repeat(35));
                for id in status.known_peers {
                    println!("{:<20} | ONLINE", id);
                }
                println!();
            } else {
                println!("LAN Net Sync not enabled for this session.");
            }
        }
        Commands::Exit | Commands::Quit => {
            // Handled by the loop break
        }
        Commands::Serve { .. } => bail!("Server already running"),
    }

    Ok(())
}

fn format_sync_status(status: SyncStatus) -> &'static str {
    match status {
        SyncStatus::Idle => "Idle",
        SyncStatus::Connected => "Online",
        SyncStatus::Syncing => "Syncing",
    }
}


/// Shared interactive REPL loop for `serve` and `shell` (#hql-shell):
/// bare SELECT lines run as free-form HQL (accumulated until ';'),
/// everything else parses as a normal CLI command. `status` renders
/// the prompt's right-hand label per iteration.
fn repl_loop(
    db: &Hako,
    db_path: &str,
    base_time: bool,
    base_count: bool,
    base_table: bool,
    net: Option<&NetSyncer>,
    label: &str,
    status: &dyn Fn() -> String,
) -> Result<()> {
        let mut rl = DefaultEditor::new().map_err(|e| anyhow!("Readline error: {}", e))?;
        let mut hql_buf = String::new();

        loop {
            let status_str = status();
            let prompt = if hql_buf.is_empty() {
                format!("hakocli({} | {}) > ", label, status_str)
            } else {
                "hakocli ... > ".to_string()
            };

            match rl.readline(&prompt) {
                Ok(line) => {
                    let line = line.trim();
                    if line.is_empty() {
                        continue;
                    }
                    if hql_buf.is_empty() && (line == "exit" || line == "quit") {
                        break;
                    }
                    // Free-form HQL: bare SELECT starts a script;
                    // accumulate lines until ';'-terminated, then run.
                    if !hql_buf.is_empty() || is_hql_start(line) {
                        hql_buf.push_str(line);
                        hql_buf.push(' ');
                        if line.ends_with(';') {
                            let script = hql_buf.trim().trim_end_matches(';').trim().to_string();
                            hql_buf.clear();
                            let _ = rl.add_history_entry(format!("{script};"));
                            if let Err(e) = run_hql(db, &script, &[], None, false, false, base_table) {
                                println!("Error: {e}");
                            }
                        }
                        continue;
                    }

                    let _ = rl.add_history_entry(line);
                    // sqlite-style tolerance: a trailing ';' on a plain
                    // command line is not part of the last argument.
                    let line = line.trim_end_matches(';').trim_end();
                    let cmd_str = format!("hakocli {}", line);
                    let args = shlex::split(&cmd_str).unwrap_or_default();

                    match Cli::try_parse_from(args) {
                        Ok(repl_cli) => {
                            if let Err(e) = execute_command(
                                db,
                                repl_cli.command,
                                db_path,
                                DurabilityArg::OnCommit,
                                net,
                                repl_cli.time || base_time,
                                repl_cli.count || base_count,
                                repl_cli.table || base_table,
                            ) {
                                println!("Error: {e}");
                            }
                        }
                        Err(e) => println!("{}", e),
                    }
                }
                Err(ReadlineError::Interrupted) | Err(ReadlineError::Eof) => break,
                Err(err) => {
                    println!("Readline Error: {:?}", err);
                    break;
                }
            }
        }
    Ok(())
}

async fn serve_async(cli: &Cli, p: ServeParams) -> Result<()> {
    let ServeParams {
        port,
        node_id,
        key,
        discovery,
        bind,
        server,
        room_name,
        token,
    } = p;
    {
        let db = Arc::new(open_db(cli)?);

        // 1. Initialize LAN Net Sync (if --port provided)
        #[cfg(feature = "net-sync")]
        let net_syncer = if let Some(p) = port {
            let mode = match discovery {
                DiscoveryModeArg::Mdns => DiscoveryMode::Mdns,
                DiscoveryModeArg::Broadcast => DiscoveryMode::Broadcast,
                DiscoveryModeArg::Both => DiscoveryMode::Both,
            };
            let syncer = NetSyncer::new(db.clone(), &node_id, &key, vec!["app_state".to_string()])
                .with_discovery(mode);
            syncer.start(p).await.map_err(|e| anyhow!(e.to_string()))?;
            Some(syncer)
        } else {
            None
        };

        // 2. Initialize Cloud Sync (if --bind or --server provided)
        #[cfg(feature = "cloud-sync")]
        let cloud_syncer = if let Some(b) = bind {
            // Single-room server: bound to --room-name/--key like a
            // client (a room-agnostic hub no longer exists).
            let room = room_name.clone().unwrap_or("default".to_string());
            let cs = CloudSync::server(db.clone(), &node_id, &token, &room, &key);
            cs.start(&b).await.map_err(|e| anyhow!(e.to_string()))?;
            Some((cs, format!("Server ({b}) (room: {room})")))
        } else if let Some(s) = server {
            let room = room_name.unwrap_or("default".to_string());
            let cs = CloudSync::client(db.clone(), &node_id, &room, &key, &token);
            cs.start(&s).await.map_err(|e| anyhow!(e.to_string()))?;
            Some((cs, format!("Client -> {s} (room: {room})")))
        } else {
            None
        };

        println!("hakocli v{} - server active", env!("CARGO_PKG_VERSION"));
        println!("  HQL: type SELECT ... ; for free-form HQL (multi-line ok), or hql 'SELECT ...' one-shot");
        println!("  Node ID: {}", node_id);

        #[cfg(feature = "net-sync")]
        if let Some(p) = port {
            println!("  LAN Net Sync: active on port {}", p);
        }

        #[cfg(feature = "cloud-sync")]
        if let Some((_, ref desc)) = cloud_syncer {
            println!("  Cloud Sync: active [{}]", desc);
        }

        let status_fn = || {
            let mut status_str = String::from("Standalone");
            #[cfg(feature = "net-sync")]
            if let Some(ref net) = net_syncer {
                let status = net.status();
                status_str = format!("LAN:{} (Peers:{})", format_sync_status(status.status), status.peer_count);
            }
            #[cfg(feature = "cloud-sync")]
            if let Some((_, ref desc)) = cloud_syncer {
                if status_str == "Standalone" {
                    status_str = format!("Cloud:{}", desc);
                } else {
                    status_str = format!("Hybrid [{}+Cloud]", status_str);
                }
            }
            status_str
        };
        #[cfg(feature = "net-sync")]
        let net_arg = net_syncer.as_ref();
        #[cfg(not(feature = "net-sync"))]
        let net_arg = None;
        repl_loop(&db, cli_db(cli), cli.time, cli.count, cli.table, net_arg, &node_id, &status_fn)?;

        if let Some(net) = net_syncer {
            net.stop();
        }

        if let Some((cs, _)) = cloud_syncer {
            cs.stop();
        }

        // Persist committed writes before the runtime goes away.
        let _ = db.flush();
    }
    Ok(())
}

/// Foreground serve: opens the DB, starts sync, runs the REPL. Returns only
/// after the loop breaks (exit/quit/Ctrl+C). The runtime is released with
/// `shutdown_background` so exit never hangs (see below).
fn run_server(cli: &Cli, p: ServeParams) -> Result<()> {
    let rt = tokio::runtime::Runtime::new()?;
    rt.block_on(serve_async(cli, p))?;
    // Don't `drop(rt)` here: cloud accept loops only notice `stop()` on the
    // next traffic, and an implicit drop would block until then — the old
    // "press Ctrl+C twice" bug (the second press killed the hung process).
    rt.shutdown_background();
    Ok(())
}

#[cfg(test)]
mod op_parse_tests {
    use super::*;

    #[test]
    fn near_filter_encodes_le_f32() {
        let f = parse_filter("emb:near:[1.5,2.0,-0.25]").expect("parses");
        assert_eq!(f.field, "emb");
        assert!(matches!(f.op, Operator::Near));
        match f.value {
            Value::Binary(b) => assert_eq!(decode_f32s(&b).expect("decodes"), vec![1.5, 2.0, -0.25]),
            other => panic!("expected binary marker, got {other:?}"),
        }
    }

    #[test]
    fn traverse_filter_carries_map_marker() {
        let f = parse_filter(r#"users:traverse:{"id":"alice","dir":2,"depth":3,"edge":"rels"}"#)
            .expect("parses");
        assert_eq!(f.field, "users");
        assert!(matches!(f.op, Operator::Traverse));
        assert!(matches!(f.value, Value::Map(_)));
    }

    #[test]
    fn kv_spec_parsing() {
        let (field, v) = parse_kv_spec("type:follows").expect("parses");
        assert_eq!(field, "type");
        assert!(matches!(v, Value::String(ref s) if s == "follows"));
        let (field, v) = parse_kv_spec("meta:{\"kind\":\"dep\"}").expect("parses json");
        assert_eq!(field, "meta");
        assert!(matches!(v, Value::Map(_)));
    }

    #[test]
    fn f32_marker_becomes_vector_binary() {
        let v = json_to_fire(serde_json::json!({ "vec": { "__f32__": [1, 2.5, -0.25] } }))
            .expect("parses");
        match v {
            Value::Map(m) => match &m[0].1 {
                Value::Binary(b) => {
                    assert_eq!(decode_f32s(b).expect("decodes"), vec![1.0, 2.5, -0.25])
                }
                other => panic!("expected binary, got {other:?}"),
            },
            other => panic!("expected map, got {other:?}"),
        }
    }

    #[test]
    fn f32_marker_rejects_non_numbers() {
        assert!(json_to_fire(serde_json::json!({ "__f32__": [1, "x"] })).is_err());
    }

    #[test]
    fn split_legacy_collection_doc_and_fields() {
        assert_eq!(
            split_doc_path_with_fields("notes/n1", false).unwrap(),
            ("notes", "n1", Vec::<String>::new())
        );
        assert_eq!(
            split_doc_path_with_fields("notes/n1/a/b", false).unwrap(),
            ("notes", "n1", vec!["a".to_string(), "b".to_string()])
        );
        assert_eq!(
            split_doc_path_with_fields("solo", false).unwrap(),
            ("solo", "", Vec::<String>::new())
        );
    }

    #[test]
    fn split_full_path_last_segment_is_id() {
        assert_eq!(
            split_doc_path_with_fields("posts/p9/revisions/r1", true).unwrap(),
            ("posts/p9/revisions", "r1", Vec::<String>::new())
        );
        assert_eq!(
            split_doc_path_with_fields("/posts/p9/revisions/r1/", true).unwrap(),
            ("posts/p9/revisions", "r1", Vec::<String>::new())
        );
        assert_eq!(
            split_doc_path("posts/p9", true).unwrap(),
            ("posts", "p9")
        );
        // Legacy mode keeps the old field-projection grammar untouched.
        assert!(split_doc_path("notes/n1/a", false).is_err());
    }

    /// 0.26.11 smoke: the CLI's HQL pass-through reaches the new grammar —
    /// DDL/SHOW, EXPLAIN, COUNT(DISTINCT), hints and projection expressions
    /// must all run against the pinned engine (no CLI-side parser of our own).
    #[test]
    fn hql_02611_grammar_smoke() {
        let dir = std::env::temp_dir().join(format!("hakocli_hql2611_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Hako::open(dir.to_string_lossy().as_ref(), HakoConfig::default()).unwrap();
        let p = HqlParams::new();
        for script in [
            "INSERT INTO users ID 'u1' VALUES {name: 'Alice', nick: 'Al', age: 30}",
            "SET SCHEMA users FIELDS {name: string REQUIRED, age: int}",
            "SHOW SCHEMA users",
            "CREATE INDEX users.name",
            "SHOW INDEXES users",
            "SELECT COUNT(DISTINCT name) AS n FROM users",
            "SELECT name FROM users USE INDEX name",
            "SELECT COALESCE(nick, 'anon') AS label FROM users",
            "SELECT CASE WHEN age > 18 THEN 'adult' ELSE 'minor' END AS bucket FROM users",
            "EXPLAIN SELECT name FROM users WHERE age > 18",
        ] {
            db.hql(script, &p).unwrap_or_else(|e| panic!("{script}: {e}"));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aggregate_result_keys_match_engine_map() {
        assert_eq!(aggregate_result_key(&AggregateOp::Count), "count");
        assert_eq!(aggregate_result_key(&AggregateOp::Sum("age".into())), "sum_age");
        assert_eq!(aggregate_result_key(&AggregateOp::Avg("age".into())), "avg_age");
        assert_eq!(aggregate_result_key(&AggregateOp::Min("age".into())), "min_age");
        assert_eq!(aggregate_result_key(&AggregateOp::Max("age".into())), "max_age");
        assert_eq!(aggregate_result_key(&AggregateOp::CountDistinct("email".into())), "count_distinct_email");
        // Spec parser (#76): both spellings of the distinct count.
        assert_eq!(parse_aggregate_spec("countdistinct:email").unwrap(), AggregateOp::CountDistinct("email".into()));
        assert_eq!(parse_aggregate_spec("count-distinct:email").unwrap(), AggregateOp::CountDistinct("email".into()));
    }

    /// The HQL row contract (parity with the gateway's HQL driver):
    /// the row key rides ONLY when the row is a document. An
    /// aggregate-only, a grouped and a mutation-count row carry no
    /// `id` key at all — the CLI used to emit `"id": ""` there, which
    /// the server never sends.
    #[test]
    fn hql_row_carries_the_id_only_for_a_document_row() {
        // A document row: the id + the projected fields.
        let doc = hql_row_to_json(
            "u1",
            &[
                ("name".to_string(), Value::String("Alice".into())),
                ("age".to_string(), Value::Int(30)),
            ],
        );
        assert_eq!(
            doc,
            json!({ "id": "u1", "name": "Alice", "age": 30 }),
            "a document row carries the id"
        );

        // An aggregate-only row: the id is empty -> NO `id` key.
        let agg = hql_row_to_json("", &[("count".to_string(), Value::Float(2.0))]);
        assert_eq!(agg, json!({ "count": 2.0 }));
        assert!(
            agg.as_object().expect("object").get("id").is_none(),
            "an aggregate row must not carry an `id` key (the server sends none)"
        );

        // A grouped row: the id is empty -> NO `id` key.
        let grouped = hql_row_to_json(
            "",
            &[
                ("dept".to_string(), Value::String("eng".into())),
                ("count".to_string(), Value::Float(1.0)),
            ],
        );
        assert_eq!(grouped, json!({ "dept": "eng", "count": 1.0 }));
        assert!(grouped.as_object().expect("object").get("id").is_none());

        // A mutation-count row (UPDATE / DELETE): the id is empty -> NO
        // `id` key.
        let updated = hql_row_to_json("", &[("updated".to_string(), Value::Int(1))]);
        assert_eq!(updated, json!({ "updated": 1 }));
        assert!(updated.as_object().expect("object").get("id").is_none());

        // A document that carries its OWN `id` field still shadows the
        // row key: the field is written after the key, exactly as the
        // server does.
        let shadow = hql_row_to_json(
            "d1",
            &[("id".to_string(), Value::String("my-own-id".into()))],
        );
        assert_eq!(shadow, json!({ "id": "my-own-id" }));
    }

    #[test]
    fn streamed_query_rows_match_value_array() {
        let mut doc = HakoDoc::default();
        doc.insert("z", Value::String("x".into()));
        doc.insert("id", Value::String("shadow".into()));
        doc.insert("n", Value::Int(7));
        doc.insert(
            "nested",
            Value::Map(vec![
                ("b".into(), Value::Int(2)),
                ("a".into(), Value::String("y".into())),
            ]),
        );
        doc.insert("arr", Value::Array(vec![Value::Int(1), Value::Bool(true)]));
        let rows = vec![("real".to_string(), doc)];
        let old: Vec<JsonValue> = rows
            .iter()
            .map(|(id, doc)| doc_to_json(id, doc))
            .collect();
        let expected = serde_json::to_string_pretty(&JsonValue::Array(old)).expect("pretty");

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("hako-cli-rows-{nanos}.json"));
        emit_json(&QueryRows(&rows), Some(path.to_str().unwrap())).expect("emit");
        assert_eq!(std::fs::read_to_string(&path).expect("read"), expected);
        let _ = std::fs::remove_file(path);

        let projected = vec![(
            "p".to_string(),
            vec![
                ("b".to_string(), Value::Int(2)),
                ("a".to_string(), Value::String("y".into())),
            ],
        )];
        let old_projected: Vec<JsonValue> = projected
            .iter()
            .map(|(id, fields)| projected_to_json(id, fields.clone()))
            .collect();
        let expected_projected =
            serde_json::to_string_pretty(&JsonValue::Array(old_projected)).expect("pretty");
        let path2 = std::env::temp_dir().join(format!("hako-cli-proj-{nanos}.json"));
        emit_json(&ProjectedRows(&projected), Some(path2.to_str().unwrap())).expect("emit");
        assert_eq!(std::fs::read_to_string(&path2).expect("read"), expected_projected);
        let _ = std::fs::remove_file(path2);
    }

    #[test]
    fn parse_filter_new_ops() {
        // Presence ops need no value (trailing colon optional).
        let f = parse_filter("age:isnull").unwrap();
        assert!(matches!(f.op, Operator::IsNull));
        assert_eq!(f.value, Value::Null);
        let f = parse_filter("age:isnotnull:").unwrap();
        assert!(matches!(f.op, Operator::IsNotNull));
        let f = parse_filter("age:exists").unwrap();
        assert!(matches!(f.op, Operator::Exists));
        // Between takes exactly [lo,hi].
        let f = parse_filter("age:between:[1,5]").unwrap();
        assert!(matches!(f.op, Operator::Between));
        assert!(parse_filter("age:between:[1]").is_err());
        // ArrayContainsAll shares the IN list syntax.
        let f = parse_filter("tags:arraycontainsall:[a,b]").unwrap();
        assert!(matches!(f.op, Operator::ArrayContainsAll));
        // ArrayAll encodes the element predicate via the engine helper.
        let f = parse_filter("scores:arrayall:gt:5").unwrap();
        assert!(matches!(f.op, Operator::ArrayAll));
        assert_eq!(f.value, hakodb::query::filter::array_all_predicate(Operator::Gt, Value::Int(5)));
        assert!(parse_filter("scores:arrayall:near:5").is_err());
        // Like/EndsWith parse as string operators.
        let f = parse_filter("name:like:a%").unwrap();
        assert!(matches!(f.op, Operator::Like));
        let f = parse_filter("name:endswith:son").unwrap();
        assert!(matches!(f.op, Operator::EndsWith));
    }

    #[test]
    fn render_table_shrinks_to_fit() {
        let row = serde_json::json!({
            "id": "x1", "alpha": "aaaaaaaaaaaaaaaaaaaa", "beta": "bbbbbbbbbbbbbbbbbbbb",
            "gamma": "cccccccccccccccccccc", "delta": "dddddddddddddddddddd",
            "epsilon": "eeeeeeeeeeeeeeeeeeee", "zeta": "ffffffffffffffffffff"
        });
        let out = render_table_width(&[row], 48);
        for line in out.lines() {
            assert!(line.chars().count() <= 48, "line wider than 48: {line:?}");
        }
        assert!(out.contains('…'), "cells truncated with ellipsis:\n{out}");
        // Wide budget keeps natural widths (no ellipsis for short cells).
        let wide = render_table_width(&[serde_json::json!({"id": "x1", "a": "hello"})], 200);
        assert!(wide.contains("hello") && !wide.contains('…'));
    }

    #[test]
    fn render_table_shapes() {
        let rows = vec![
            serde_json::json!({"id": "a", "title": "Hello", "n": 42, "tags": ["x", "y"], "v": null}),
            serde_json::json!({"id": "b", "title": "Hi", "extra": true}),
        ];
        let out = render_table(&rows);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines[0], "id | n  | tags      | title | v    | extra");
        assert!(lines[1].starts_with("--"));
        assert!(lines[2].contains("a") && lines[2].contains("Hello") && lines[2].contains("42"));
        assert!(lines[2].contains("[\"x\",\"y\"]"), "compact array cell: {}", lines[2]);
        assert!(lines[2].contains("null"));
        assert!(lines[3].contains("b") && lines[3].contains("true"));
        // empty + scalars + truncation
        assert_eq!(render_table(&[]), "(0 rows)\n");
        let scalars = render_table(&[serde_json::json!(1), serde_json::json!("two")]);
        assert!(scalars.starts_with("value"));
        let long = render_table(&[serde_json::json!({"s": "x".repeat(50)})]);
        assert!(long.contains('…') && !long.contains(&"x".repeat(45)));
    }

    #[test]
    fn hql_start_detection() {
        assert!(is_hql_start("SELECT * FROM media"));
        assert!(is_hql_start("  select title from media"));
        assert!(is_hql_start("SeLeCt 1"));
        assert!(!is_hql_start("selection of things"));
        assert!(!is_hql_start("get media/m1"));
        assert!(!is_hql_start(""));
    }

    #[test]
    fn parse_hql_params_values() {
        let p = parse_hql_params(&[
            "min=18".into(),
            "name=alice".into(),
            "flag=true".into(),
            "obj={\"a\":1}".into(),
            "list=[1,2]".into(),
        ])
        .unwrap();
        assert_eq!(p.get("min"), Some(&Value::Int(18)));
        assert_eq!(p.get("name"), Some(&Value::String("alice".into())));
        assert_eq!(p.get("flag"), Some(&Value::Bool(true)));
        assert!(matches!(p.get("obj"), Some(Value::Map(_))));
        assert!(matches!(p.get("list"), Some(Value::Array(_))));
        assert!(parse_hql_params(&["noequals".into()]).is_err());
        assert!(parse_hql_params(&["=x".into()]).is_err());
    }

    #[test]
    fn emit_json_file_bytes_are_unchanged() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("hako-cli-emit-{nanos}.json"));
        let value = json!({ "b": 2, "a": [1, 3] });
        emit_json(&value, Some(path.to_str().unwrap())).expect("emit");
        let got = std::fs::read_to_string(&path).expect("read");
        assert_eq!(got, serde_json::to_string_pretty(&value).expect("pretty"));
        let _ = std::fs::remove_file(path);
    }
}

