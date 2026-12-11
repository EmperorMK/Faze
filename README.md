# Faze

<p align="center"><img src="faze-wordmark.jpg" alt="Faze" width="520"></p>

Embedded, concurrent LSM-tree key/value storage engine in Rust with WAL crash recovery, optimistic transactions, value-log separation, at-rest encryption, native streams, a typed query planner, a RESP2 TCP server, an MCP stdio server, and a C ABI.

---

## Architecture & Features

- **Leveled LSM-Tree (`src/db.rs`, `src/compact.rs`, `src/sst.rs`)**: Arena skiplist memtable with background flushing and leveled compaction. SSTable v4 format (reads v1–v4) with CRC32C block checksums, double-hashed Bloom filters (10 bits/key, `k = 6`), and a shared sharded LRU block cache (`8` shards, 2 MiB default).
- **Write-Ahead Log (`src/wal.rs`)**: WAL v4 with CRC32C frame integrity, group commit (`fdatasync` / `fsync`), optional buffered mode, runtime checkpointing (`DB::flush` / `wal_checkpoint_bytes`), and torn-tail truncation on recovery.
- **Value Log (`src/vlog.rs`)**: WiscKey-style payload separation (`vlog-%06d.log`, 32 MiB roll size) for values `>= value_log_threshold` (4 MiB default). Reads use `preadv` and fall back to older versions if a tail frame is unreadable; unreferenced files are reclaimed after compaction.
- **Transactions & Snapshots (`src/txn.rs`, `src/snapshot.rs`)**: Snapshot-isolated reads pinned at `visible_seq`. `Txn` buffers writes and validates read/write sets at commit, returning `FazeError::Conflict` on write-write or read-write conflicts. `Snapshot` provides point-in-time `get` and `scan`.
- **Native Streams (`src/streams.rs`)**: Append-only turn records (`append`) paired with a mutable head (`set_head` / `head`) and automatic background retention (`stream_turns` and `stream_max_age`).
- **Retention & Range Deletes (`src/retention.rs`)**: Prefix-scoped `RetentionRule`s (`max_age`, `keep_newest`, optional `group_fn`) enforced periodically and during compaction, plus chunked `delete_range`.
- **Typed Query Layer (`src/query.rs`)**: Big-endian prefix-encoded schemas (`Uint64`, `Int64`, `String`, `Bytes`) compiled into point `get`, bounded prefix range seeks, or full scans with residual filters.
- **Encryption at Rest (`src/encrypt.rs`)**: AES-256-GCM envelope encryption (`FZENCRT\x01`) across WAL, SSTs, MANIFEST, and vlog with per-file wrapped DEKs and scoped AAD.
- **Single-Process Lock**: Exclusive `fcntl` `F_WRLCK` on `LOCK` in the data directory (`FazeError::Locked`).
- **Interfaces**: Rust crate (`faze`), CLI (`faze`), RESP2 TCP server (`faze-server`), MCP stdio server (`faze-mcp`), and C shared library (`cdylib`).

---

## Installation & Building

Requires Rust (`edition = "2021"`, stable) on Unix/Linux/macOS.

```bash
# Build all binaries (faze, faze-server, faze-mcp, killstorm)
cargo build --release

# Run unit, integration, and crash/binary tests
cargo test --release

# Run benchmarks
cargo bench

# Build the C shared library (target/release/libfaze_cdylib.so / .dylib)
cd cdylib && cargo build --release
```

---

## Rust Library Usage

### Core KV, Ranges, and Lifecycle

```rust
use faze::{DB, Options};
use tempfile::TempDir;

fn main() -> faze::Result<()> {
    let dir = TempDir::new().unwrap();
    let db = DB::open(Options {
        dir: dir.path().to_path_buf(),
        ..Default::default()
    })?;

    db.put(b"hello", b"world")?;
    assert!(db.has(b"hello")?);
    assert_eq!(db.get(b"hello")?, b"world");

    // scan is inclusive [start, end]; keys is half-open [start, end)
    let entries = db.scan(Some(b"a"), Some(b"z"))?;
    let keys = db.keys(Some(b"a"), Some(b"z"))?;
    assert_eq!(entries.len(), 1);
    assert_eq!(keys, vec![b"hello".to_vec()]);

    db.delete(b"hello")?;
    db.flush()?; // checkpoint memtables to SSTs and truncate WAL
    db.close()
}
```

Other `DB` methods:
- `db.new_iterator(start, end)` / `db.new_key_iterator(start, end)`: Streaming merge iterator over `[start, end)`.
- `db.delete_range(start, end)`: Deletes all keys in `[start, end)` in batches of `max_batch_entries`.
- `db.compact_full()`: Synchronously compacts all levels down to the bottom level.
- `db.recover()`: Drains in-flight writes, replays the valid WAL prefix, and truncates any corrupt tail without restarting.
- `db.stats()`: Returns `Stats` (per-level file counts/bytes, `wal_bytes`, `memtable_bytes`, `visible_seq`, `l0_files`, `compact_pending`, `oldest_snapshot_seq`, `tombstones`, `tombstone_bytes`, `vlog_files`, `vlog_bytes`).
- `db.backup(dst_dir)` / `DB::restore(backup_dir, db_dir, opts)`: Consistent file-level backup (preserving encryption state) and restore.
- `faze::verify(dir, enc_cfg)` / `faze::repair(dir, enc_cfg)`: Offline integrity check of `MANIFEST`, `.sst` files (including orphans), `wal.log`, and `vlog-*.log`; `repair` clamps `MANIFEST.vlog_live` to actual file extents.

### Transactions & Snapshots

```rust
// Optimistic transaction
let txn = db.new_txn();
let cur = txn.get(b"counter")?;
txn.set(b"counter", b"next");
txn.commit()?; // returns Err(FazeError::Conflict) if a concurrent writer modified read/written keys

// Point-in-time snapshot
let snap = db.new_snapshot();
let val = snap.get(b"counter")?;
let rows = snap.scan(None, None)?;
snap.release(); // also released automatically on Drop
```

### Native Streams

Streams store sequential turns alongside a mutable head record under the reserved key tag `0xff 0xff 'T'` (stream names containing those bytes are rejected; `faze.streams` marks directories with streams so reopens sweep automatically).

```rust
db.set_head(b"session:1", br#"{"step":1}"#)?;
db.append(b"session:1", b"turn-1")?;
db.append(b"session:1", b"turn-2")?;

let head = db.head(b"session:1")?;
let latest = db.read_turns(b"session:1", 10)?; // newest n turns, chronological (0 = all)
db.delete_stream(b"session:1")?;
```

### Retention Rules

Configure prefix-based expiration in `Options`:

```rust
use std::sync::Arc;
use std::time::Duration;
use faze::{Options, RetentionRule};

let opts = Options {
    dir: path,
    retention_interval: Duration::from_secs(60),
    retention: vec![RetentionRule {
        prefix: b"logs:".to_vec(),
        max_age: Duration::from_secs(7 * 24 * 3600),
        keep_newest: 100,
        group_fn: Some(Arc::new(|k| &k[..k.len().min(12)])),
    }],
    ..Default::default()
};
```

### Typed Query Layer

```rust
use faze::query::{compile, Field, FieldType, Op, Predicate, Schema, Tuple, Value};

let schema = Schema {
    table: "users".into(),
    fields: vec![
        Field { name: "org".into(), field_type: FieldType::String, in_key: true },
        Field { name: "id".into(), field_type: FieldType::Uint64, in_key: true },
        Field { name: "role".into(), field_type: FieldType::String, in_key: false },
    ],
};

let mut row = Tuple::new();
row.insert("org".into(), Value::String("acme".into()));
row.insert("id".into(), Value::Uint64(42));
row.insert("role".into(), Value::String("admin".into()));
db.put(&schema.encode_key(&row)?, &schema.encode_value(&row)?)?;

let plan = compile(schema, &[
    Predicate { field: "org".into(), op: Op::Eq, value: Value::String("acme".into()) },
    Predicate { field: "id".into(), op: Op::Ge, value: Value::Uint64(10) },
])?;
let matches = plan.run(&db)?;
```

### Error Taxonomy

`FazeError` variants (with helper methods `is_not_found()`, `is_conflict()`, etc.):
`NotFound`, `Conflict`, `Closed`, `Locked(String)`, `Corrupt(String)`, `Format(String)`, `Encrypted(String)`, `WrongKey(String)`, `Busy`, `Io(std::io::Error)`, `Other(String)`.

---

## Tuning profiles

Default `Options` values (when fields are `0` / default): `memtable_size = 2 MiB`, `block_size = 4 KiB`, `l0_trigger = 4`, `level_ratio = 4`, `max_level = 5`, `sst_max_size = 16 MiB`, `block_cache_bytes = 2 MiB`, `reader_cache_bytes = 4 MiB`, `max_open_readers = 64`, `value_log_threshold = 4 MiB`, `wal_checkpoint_bytes = 32 MiB`, `stream_turns = 200`, `stream_max_age = 30 days`, `retention_interval = 5 min`, `no_sync = false`.

Apply a preset via `opts.apply_profile(Profile::...)`, `opts.apply_profile_name(name)`, or `--profile NAME`. Profiles never alter `no_sync` or durability settings.

| Profile | `memtable_size` | `block_size` | `l0_trigger` | `level_ratio` | `sst_max_size` | `group_commit_delay` | Extra overrides |
|---|---|---|---|---|---|---|---|
| `balanced` | 4 MiB | 4 KiB | 4 | 4 | 16 MiB | `0` | — |
| `hot-reads` | 16 MiB | 2 KiB | 3 | 4 | 32 MiB | `0` | — |
| `bulk-ingest` | 32 MiB | 8 KiB | 8 | 6 | 64 MiB | `2 ms` | — |
| `low-memory` | 1 MiB | 2 KiB | 3 | 4 | 4 MiB | `0` | `block_cache_bytes = 4 MiB`, `value_log_threshold = 512 KiB`, `memory_limit_bytes = 256 MiB`, `max_open_readers = 128` |

---

## Encryption at rest

Enable encryption in Rust via `EncryptionConfig::new(material)` (any passphrase or raw key material `>= 8` bytes; hashed via SHA-256 to derive the master AES-256-GCM key) or pass `--keyfile FILE` / `--keyenv VAR` (defaults to `FAZE_MASTER_KEY`) to `faze`, `faze-server`, and `faze-mcp`.

- Every newly written WAL, SST, MANIFEST, and vlog file receives a random 32-byte data encryption key (DEK) wrapped by the master key in a 76-byte `FZENCRT\x01` header.
- Each encrypted unit binds its file scope and offset into the AEAD additional authenticated data (AAD), preventing ciphertext relocation across files or offsets.
- Opening an encrypted database without a key fails with `FazeError::Encrypted`; opening with the wrong key fails with `FazeError::WrongKey`.
- Opening an existing plaintext database with a key leaves old files readable in plaintext while sealing all newly written files (flushes, compactions, checkpoints, manifests). Backups preserve the encryption state of the source store.

---

## CLI (`faze`)

```bash
faze --dir DIR [FLAGS] COMMAND [ARGS]
```

Flags (single-dash `-flag` or double-dash `--flag`):
- `--dir DIR`: Data directory (default `faze-data`).
- `--nosync`: Skip `fdatasync`/`fsync` on WAL commits.
- `--profile PRESET`: Apply `balanced`, `hot-reads`, `bulk-ingest`, or `low-memory`.
- `--json`: Emit machine-readable JSON on `put`, `get`, `delete`, `scan`, `stats`, and `verify` (binary bytes are encoded as `*_b64` / `v_b64`).
- `--keyfile FILE`: Read master encryption key from `FILE` (32 raw bytes or trimmed text).
- `--keyenv VAR`: Read master encryption key from environment variable `VAR` (default `FAZE_MASTER_KEY`; pass `""` to disable env lookup).

Commands:
- `put KEY VALUE` / `get KEY` (exits `1` if not found) / `delete KEY`
- `scan START END`
- `stats`
- `verify`: Offline integrity check of manifest, SSTs (including orphans), WAL, and vlog extents (exits `1` on failure).
- `audit`: Scans live keys and cross-checks `MANIFEST.vlog_live` and vlog files for mismatches or dead pointers.
- `repair`: Clamps `MANIFEST.vlog_live` to actual validated vlog file sizes.
- `compact --full`: Compacts every level down to the bottom level.
- `backup DSTDIR` / `restore BACKUPDIR NEWDIR`
- `dump [PREFIX] [LIMIT]`: Inspects raw SST entries across levels.
- `bench N` / `demo`

---

## TCP server (RESP2)

`faze-server` exposes a RESP2-compatible TCP endpoint usable with `redis-cli` and standard Redis clients:

```bash
faze-server --dir DIR [--addr 127.0.0.1:6379] [--nosync] [--password PASS] \
            [--profile PRESET] [--keyfile FILE] [--keyenv FAZE_MASTER_KEY]
```

Supported command subset (25 commands):
- **Connection & Server**: `PING [msg]`, `ECHO msg`, `QUIT`, `RESET`, `SELECT 0`, `HELLO [2]`, `AUTH [user] pass`, `CLIENT` (`ID`, `SETNAME`, `GETNAME`, `INFO`, `SETINFO`, `NO-EVICT`, `NO-TOUCH`, `UNPAUSE`, `LIST`), `CONFIG` (`GET`, `SET`, `RESETSTAT`, `REWRITE`), `COMMAND` (`COUNT`, `DOCS`), `INFO`, `DBSIZE`, `STATS`.
- **Keys & Strings**: `GET`, `SET key value` (no `EX`/`PX`/`NX`/`XX`/`GET` modifiers), `SETNX`, `MSET`, `MGET`, `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `STRLEN`, `KEYS pattern`, `SCAN cursor [MATCH pattern] [COUNT n]`.

Unsupported command classes (TTL/expiry, counters, pub/sub, `MULTI`/`EXEC`, `FLUSHDB`/`FLUSHALL`, hashes/lists/sets/sorted sets) return explicit `ERR` replies.

---

## MCP server (`faze-mcp`)

`faze-mcp` speaks newline-delimited JSON-RPC 2.0 over stdio for LLM/agent tool integration (`protocolVersion` `2024-11-05` by default). Only one process may hold a data directory lock at a time.

```bash
faze-mcp --dir DIR [--nosync] [--profile PRESET] [--keyfile FILE] [--keyenv FAZE_MASTER_KEY]
```

Exposed tools:
- `put`, `get`, `delete`, `scan` (`start`, `end`, `limit` up to `100000`, default `1000`): Byte args accept a string or `{"b64": "..."}`; byte results return `{"v": "..."}` or `{"v_b64": "..."}`.
- `stats`, `verify`
- `insert`, `query`: Typed schema writes and compiled-plan queries (`uint64`, `int64`, `string`, `bytes`; ops `eq`, `ne`, `gt`, `ge`, `lt`, `le`).

---

## C ABI (`cdylib`)

[`cdylib/`](cdylib/README.md) builds a panic-safe `cdylib` (`libfaze_cdylib`) for Go (`cgo`), Python (`ctypes`), or any C FFI caller:

- `fz_open(dir, no_sync, memtable_mb)` / `fz_open_keyed(dir, no_sync, memtable_mb, key, klen)`
- `fz_put`, `fz_get`, `fz_delete`
- `fz_keys_collect`, `fz_keys_range`, `fz_free`
- `fz_flush`, `fz_close`, `fz_noop`

---

## Testing & Crash Verification

- `cargo test --release`: Runs unit tests (`tests/unit_modules.rs`, white-box tests), integration tests (`tests/db_integration.rs`), and end-to-end binary/crash tests (`tests/binaries_and_crash.rs`).
- `killstorm`: Binary (`src/bin/killstorm.rs`) with `storm <dir> <rounds>` and `verify <dir> <acklog>` modes for exercising hard-kill durability and vlog garbage collection.

---

## Performance

### Faze vs DragonflyDB 2.1

Head-to-head on a single-core test container: 5,000,000 keys x 100-byte values (~550 MB dataset), two rounds per engine. Faze was driven in-process through its C API; DragonflyDB ran as a local server (`--proactor_threads=1`) accessed over RESP with a pipeline depth of 64.

| Metric | Faze | DragonflyDB 2.1 |
|---|---|---|
| Bulk load | 438-446k ops/s (11.2 s) | 140-145k ops/s (35 s) |
| Memory after load | 151 MB RSS, data on disk | 701 MB RSS, all in RAM |
| Random get (5M keys) | 34-35k ops/s, p50 ~25 us | 124-128k ops/s (pipelined) |
| Full key walk x3 | 3.7-4.3 s per walk | 2.6-2.8 s per walk (SCAN) |
| Durable put | 3.8-4.0 ms, fsync per write | n/a, journal fsynced in background |

Faze loads about 3x faster on 4.6x less memory. It is a disk-backed engine: the dataset lives in SSTables on disk (621 MB) and the engine keeps a small in-RAM footprint. DragonflyDB holds the whole dataset in RAM, which is where its memory figure comes from.

DragonflyDB's pipelined reads are faster: it batches concurrent requests over the network, while faze's API is one synchronous call at a time, and its SCAN walk is slightly quicker. DragonflyDB's unpipelined read latency is dominated by the test host's loopback round trip and is not comparable to faze's in-process call latency. Durable writes are not compared: faze fsyncs every durable put, while DragonflyDB batches journal fsyncs in the background.
