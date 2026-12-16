# Faze

<p align="center">
  <img src="faze-wordmark.jpg" alt="Faze" width="520">
</p>

<p align="center">
  Crash-safe memory for agents and apps: a fast, disk-backed LSM key/value engine in Rust.<br>
  Durable writes, honest errors, optional encryption at rest, and drop-in Redis, MCP, and C interfaces.
</p>

<p align="center">
  <a href="https://github.com/EmperorMK/Faze/releases"><img src="https://img.shields.io/github/v/release/EmperorMK/Faze" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT license"></a>
  <img src="https://img.shields.io/badge/rust-edition%202021-orange" alt="Rust edition 2021">
  <img src="https://img.shields.io/badge/platforms-macOS%20%7C%20Linux-lightgrey" alt="macOS and Linux, amd64 and arm64">
</p>

---

## Quickstart

Install the prebuilt binaries (macOS and Linux, amd64 and arm64):

```sh
curl -fsSL https://faze.auxlo.xyz/install.sh | sh
```

Installs `faze`, `faze-mcp` and `faze-server` into `~/.local/bin`, verifying the sha256 of the downloaded tarball before installing. Pin a version with `curl -fsSL https://faze.auxlo.xyz/install.sh | sh -s -- 0.4.0`. Prebuilt tarballs are also on the [releases page](https://github.com/EmperorMK/Faze/releases).

Or build from source (Rust, edition 2021, Unix/Linux/macOS):

```bash
git clone https://github.com/EmperorMK/Faze.git
cd Faze
cargo build --release
```

A first session, captured from a real run:

```console
$ faze --dir demo-data put session:1 '{"step":1}'
ok session:1
$ faze --dir demo-data put session:2 '{"step":2}'
ok session:2
$ faze --dir demo-data get session:1
{"step":1}
$ faze --dir demo-data scan session:1 session:9
session:1 = {"step":1}
session:2 = {"step":2}
$ faze --dir demo-data stats
visible_seq=2 memtable=134B wal=112B l0_files=0 compact_pending=0 oldest_snapshot_seq=2 tombstones=0 tombstone_bytes=0
  L0: 0 files, 0 bytes
  L1: 0 files, 0 bytes
  L2: 0 files, 0 bytes
  L3: 0 files, 0 bytes
  L4: 0 files, 0 bytes
$ faze --dir demo-data verify
ok   MANIFEST         manifest 
ok   wal.log          wal       (112 bytes, 2 records)
verify: all files pass
```

---

## Contents

- [Quickstart](#quickstart)
- [Architecture & Features](#architecture--features)
- [Installation & Building](#installation--building)
- [Rust Library Usage](#rust-library-usage)
- [Tuning profiles](#tuning-profiles)
- [Encryption at rest](#encryption-at-rest)
- [CLI (`faze`)](#cli-faze)
- [TCP server (RESP2)](#tcp-server-resp2)
- [MCP server (`faze-mcp`)](#mcp-server-faze-mcp)
- [C ABI (`cdylib`)](#c-abi-cdylib)
- [Testing & Crash Verification](#testing--crash-verification)
- [Performance](#performance)

---

## Architecture & Features

- **Leveled LSM-Tree** (`src/db.rs`, `src/compact.rs`, `src/sst.rs`)
  - Arena skiplist memtable with background flushing and leveled compaction.
  - SSTable v4 format (backward-compatible reads for v1–v4) with CRC32C block checksums, double-hashed Bloom filters (10 bits/key, `k = 6`), and a shared 8-shard LRU block cache.

- **Write-Ahead Log** (`src/wal.rs`)
  - WAL v4 with CRC32C frame integrity, group commit (`fdatasync` / `fsync`), and optional buffered appends.
  - Supports runtime checkpointing (`DB::flush` / `wal_checkpoint_bytes`) and automatic torn-tail truncation during recovery.

- **Value Log** (`src/vlog.rs`)
  - WiscKey-style payload separation (`vlog-%06d.log`, 32 MiB roll size) for values at or above `value_log_threshold`.
  - Uses `preadv` reads, falls back to older key versions if a vlog tail is unreadable, and reclaims unreferenced log files after compaction.

- **Transactions & Snapshots** (`src/txn.rs`, `src/snapshot.rs`)
  - Snapshot-isolated reads pinned at `visible_seq`.
  - `Txn` buffers writes and validates read/write sets on `commit()`, returning `FazeError::Conflict` on write-write or read-write conflicts. Iterator reads are tracked, scans and iterators predicate-read their range (phantoms conflict), and read-only commits validate their reads.
  - `Snapshot` exposes point-in-time `get` and `scan`.

- **Native Streams** (`src/streams.rs`)
  - Append-only turn records paired with a mutable head record and automatic background retention (`stream_turns` and `stream_max_age`).

- **Retention & Range Deletes** (`src/retention.rs`)
  - Prefix-scoped `RetentionRule` policies (`max_age`, `keep_newest` by write age, optional `group_fn`) enforced by a background sweeper and during compaction.
  - Chunked `delete_range` for bounded-memory range tombstoning.

- **Typed Query Layer** (`src/query.rs`)
  - Big-endian prefix-encoded schemas (`Uint64`, `Int64`, `String`, `Bytes`) compiled into exact point `get`s, bounded prefix seeks, or full scans with residual filters.

- **Encryption at Rest** (`src/encrypt.rs`)
  - AES-256-GCM envelope encryption (`FZENCRT\x02`, legacy `\x01` still readable) across WAL, SSTs, MANIFEST, and vlog files with per-file wrapped DEKs and scoped AAD.

- **Single-Process Lock**
  - Exclusive `fcntl` `F_WRLCK` on `LOCK` in the data directory (`FazeError::Locked`).

---

## Installation & Building

Requires Rust (`edition = "2021"`, stable) on Unix/Linux/macOS.

```bash
# Build all binaries (faze, faze-server, faze-mcp, killstorm)
cargo build --release

# Run unit, integration, and binary/crash tests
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
use faze::{Options, DB};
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

    db.put(b"empty", b"")?; // empty is a real value, distinct from a tombstone
    db.delete(b"hello")?;
    db.flush()?; // checkpoint memtables to SSTs and truncate WAL
    db.close()
}
```

#### Additional `DB` & Crate Operations

| Method / Function | Purpose |
|---|---|
| `db.new_iterator(start, end)` | Streaming merge iterator over `[start, end)` |
| `db.new_key_iterator(start, end)` | Keys-only streaming iterator over `[start, end)` |
| `db.delete_range(start, end)` | Deletes keys in `[start, end)` in batches of `max_batch_entries` |
| `db.compact_full()` | Synchronously compacts every level down to the bottom |
| `db.recover()` | Drains writes, replays valid WAL prefix, and truncates corrupt tail in-process; on failure the prior state is kept and the WAL restored (or the DB marked closed if it cannot be) |
| `db.stats()` | Returns `Stats` (levels, WAL/memtable bytes, `visible_seq`, tombstones, vlog, flush/compaction failure counts and last errors) |
| `db.backup(dst_dir)` | Creates a consistent file-level backup preserving encryption state, staged and renamed into place; destination must be absent, empty, or a previous backup |
| `DB::restore(backup_dir, db_dir, opts)` | Validates and restores a backup directory into an absent or empty destination and opens it |
| `faze::verify(dir, enc_cfg)` | Offline integrity check of `MANIFEST`, SSTs (with orphans), WAL, and vlog |
| `faze::repair(dir, enc_cfg)` | Clamps `MANIFEST.vlog_live` to the plaintext value bytes validated vlog frames hold; errors without touching the manifest unless a file is definitively gone |

<br>

### Transactions & Snapshots

```rust
// Optimistic transaction
let txn = db.new_txn();
let cur = txn.get(b"counter")?;
txn.set(b"counter", b"next")?;
txn.commit()?; // returns Err(FazeError::Conflict) on concurrent read/write conflict

// Point-in-time snapshot
let snap = db.new_snapshot();
let val = snap.get(b"counter")?;
let rows = snap.scan(None, None)?;
snap.release(); // also released automatically on Drop
```

<br>

### Native Streams

Streams store sequential turns alongside a mutable head record under the reserved key tag `0xff 0xff 'T'`. Stream names containing those bytes are rejected. Only keys of the exact record shape (name, tag, 8-byte sequence) are treated as stream records, and a `faze.streams` marker file, synced before the first stream write, ensures reopens continue automatic sweeping.

```rust
db.set_head(b"session:1", br#"{"step":1}"#)?;
db.append(b"session:1", b"turn-1")?;
db.append(b"session:1", b"turn-2")?;

let head = db.head(b"session:1")?;
let latest = db.read_turns(b"session:1", 10)?; // newest n turns chronologically (0 = all)
db.delete_stream(b"session:1")?;
```

<br>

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

<br>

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

A plan with every key field equality-pinned is a single exact `get`,
with any residual predicates checked against that row. Decoding is
strict (trailing key/value bytes and overlong uvarint lengths are
malformed): scan plans skip malformed rows under the table prefix
instead of failing the whole query, while a malformed row at a point
plan's exact key returns `FazeError::Corrupt`.

<br>

### Error Taxonomy

`FazeError` provides helper predicates (`is_not_found()`, `is_conflict()`, `is_closed()`, `is_locked()`, `is_corrupt()`, `is_format()`, `is_encrypted()`, `is_wrong_key()`, `is_busy()`):

| Variant | Meaning |
|---|---|
| `NotFound` | Key does not exist or has a tombstone |
| `Conflict` | Optimistic transaction conflicted at commit |
| `Closed` | Operation attempted on a closed `DB` |
| `Locked(String)` | Another process holds the directory lock |
| `Corrupt(String)` | Checksum, framing, or format check failed |
| `Format(String)` | On-disk format version is newer than this build |
| `Encrypted(String)` | Database is encrypted and no key was provided |
| `WrongKey(String)` | Provided master key failed to unwrap the file DEK |
| `Busy` | Value log file is busy during reclamation |
| `Io(std::io::Error)` | Underlying OS I/O error |
| `Other(String)` | Validation or configuration error |

---

## Tuning profiles

### Default `Options`

| Option | Default | Notes |
|---|---|---|
| `memtable_size` | `2 MiB` | Memtable flush threshold |
| `block_size` | `4 KiB` | SST data block target size |
| `l0_trigger` | `4` | L0 file count triggering compaction |
| `level_ratio` | `4` | File-count trigger for deeper levels |
| `max_level` | `5` | Total LSM levels (`L0`–`L4`); reopening with a smaller value keeps the manifest's deeper levels live |
| `sst_max_size` | `16 MiB` | Max SST file size during compaction |
| `block_cache_bytes` | `2 MiB` | Shared sharded SST block cache |
| `reader_cache_bytes` | `4 MiB` | Per-reader fallback cache when shared cache is disabled |
| `max_open_readers` | `64` | Open SST reader pool cap |
| `value_log_threshold` | `4 MiB` | Minimum value size routed to `vlog` |
| `wal_checkpoint_bytes` | `32 MiB` | Auto-checkpoint WAL size (`< 0` disables) |
| `stream_turns` | `200` | Max retained turns per stream |
| `stream_max_age` | `30 days` | Max turn age (`None` disables) |
| `retention_interval` | `5 min` | Background retention & stream sweep interval |
| `no_sync` | `false` | Durable `fdatasync`/`fsync` per commit |

### Presets

Apply a preset with `opts.apply_profile(Profile::...)`, `opts.apply_profile_name(name)`, or `--profile NAME`. Profiles never modify `no_sync` or durability behavior.

| Profile | `memtable_size` | `block_size` | `l0_trigger` | `level_ratio` | `sst_max_size` | `group_commit_delay` | Extra overrides |
|---|---|---|---|---|---|---|---|
| `balanced` | `4 MiB` | `4 KiB` | `4` | `4` | `16 MiB` | `0` | none |
| `hot-reads` | `16 MiB` | `2 KiB` | `3` | `4` | `32 MiB` | `0` | none |
| `bulk-ingest` | `32 MiB` | `8 KiB` | `8` | `6` | `64 MiB` | `2 ms` | none |
| `low-memory` | `1 MiB` | `2 KiB` | `3` | `4` | `4 MiB` | `0` | `block_cache_bytes = 4 MiB`, `value_log_threshold = 512 KiB`, `memory_limit_bytes = 256 MiB`, `max_open_readers = 128` |

---

## Encryption at rest

Enable encryption in Rust via `EncryptionConfig::new(material)` (raw bytes `>= 8` bytes; the master AES-256-GCM key is derived with PBKDF2-HMAC-SHA256, 600,000 iterations, under a random salt stored in each file header), or pass `--keyfile FILE` / `--keyenv VAR` (defaults to `FAZE_MASTER_KEY`) to `faze`, `faze-server`, and `faze-mcp`. Passing `--keyenv VAR` explicitly with VAR unset or empty is a startup error, never a silent plaintext open; only the unset default means unencrypted.

- **Envelope Encryption**: Every newly written WAL, SST, MANIFEST, and vlog file receives a random 32-byte data encryption key (DEK) wrapped by the master key in a 92-byte `FZENCRT\x02` header carrying the KDF salt and iteration count. Stores written with the legacy v1 header still open; new files upgrade them in place, no migration.
- **Scoped Authentication**: Each encrypted unit binds its file scope and offset into the AEAD additional authenticated data (AAD), preventing ciphertext relocation across files or positions.
- **Strict Key Errors**: Opening an encrypted database without a key fails with `FazeError::Encrypted`; opening with the wrong key fails with `FazeError::WrongKey`.
- **Plaintext Migration & Backups**: Opening an existing plaintext store with a key leaves old files readable as plaintext while sealing all newly written files. Backups preserve the encryption state of the source store.

---

## CLI (`faze`)

```bash
faze --dir DIR [FLAGS] COMMAND [ARGS]
```

### Flags

Single-dash (`-flag`) and double-dash (`--flag`) forms are both accepted. Flags may appear before the command or after its arguments (`faze --dir DIR verify -json` works); `--` stops flag parsing. Extra arguments and invalid boolean flag values (`--nosync=garbage`) are usage errors (exit `2`), never silently ignored. Keys, values, and paths may be non-UTF8 bytes.

| Flag | Default | Description |
|---|---|---|
| `--dir DIR` | `faze-data` | Database directory |
| `--nosync` | `false` | Skip `fdatasync`/`fsync` on WAL commits |
| `--profile PRESET` | none | Apply `balanced`, `hot-reads`, `bulk-ingest`, or `low-memory` |
| `--json` | `false` | Emit JSON on `put`, `get`, `delete`, `scan`, `stats`, `verify` (byte values as nested `{"v": ...}` / `{"v_b64": ...}` objects) |
| `--keyfile FILE` | none | Read master key from `FILE` (32 raw bytes or trimmed text) |
| `--keyenv VAR` | `FAZE_MASTER_KEY` | Read master key from env var `VAR` (pass `""` to disable) |

### Commands

| Command | Description |
|---|---|
| `put KEY VALUE` | Write a key/value pair |
| `get KEY` | Fetch a key (exits `1` if not found) |
| `delete KEY` | Delete a key |
| `scan START END` | Scan keys in `[START, END]` |
| `stats` | Print engine level, WAL, memtable, and tombstone stats |
| `verify` | Offline check of `MANIFEST`, SSTs (including orphans), WAL, and vlog (exits `1` on failure in both human and `--json` modes) |
| `audit` | Cross-check `MANIFEST.vlog_live` and live pointers against vlog files on disk (exits `1` on any mismatch, dead pointer, or missing file) |
| `repair` | Clamp `MANIFEST.vlog_live` to validated vlog file sizes |
| `compact --full` | Compact all levels down to the bottom level |
| `backup DSTDIR` | Write a consistent backup to `DSTDIR` |
| `restore BACKUPDIR NEWDIR` | Restore a backup into `NEWDIR` and spot-check keys |
| `dump [PREFIX] [LIMIT]` | Inspect raw SST entries across levels (default limit `200`; exits `1` if a file cannot be read) |
| `bench N` | Run quick write, random read, and scan benchmark for `N` keys |
| `demo` | Populate sample keys and run a scan + transaction demo (refuses, exit `1`, if any `user:*` demo key already exists) |

---

## TCP server (RESP2)

`faze-server` exposes a RESP2-compatible TCP endpoint usable with `redis-cli` and standard Redis clients:

```bash
faze-server --dir DIR \
  [--addr 127.0.0.1:6379] \
  [--nosync] \
  [--password PASS] \
  [--profile PRESET] \
  [--keyfile FILE] \
  [--keyenv FAZE_MASTER_KEY]
```

### Supported Command Subset (25 Commands)

| Category | Commands |
|---|---|
| **Connection & Server** | `PING [msg]`, `ECHO msg`, `QUIT`, `RESET` (drops auth and client name), `SELECT 0`, `HELLO [2] [AUTH user pass] [SETNAME name]`, `AUTH [default] pass` |
| **Introspection & Config** | `CLIENT` (`ID`, `SETNAME`, `GETNAME`, `INFO`, `SETINFO`, `NO-EVICT`, `NO-TOUCH`, `UNPAUSE`, `LIST`), `CONFIG GET` (requires auth when a password is set; `SET`/`RESETSTAT`/`REWRITE` return an honest `ERR`, parameters are fixed at startup), `COMMAND` (`COUNT`, `DOCS`), `INFO`, `DBSIZE`, `STATS` |
| **Keys & Strings** | `GET`, `SET key value` (no `EX`/`PX`/`NX`/`XX`/`GET`), `SETNX`, `MSET`, `MGET`, `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `STRLEN`, `KEYS pattern`, `SCAN cursor [MATCH pattern] [COUNT n]` |

Unsupported Redis command classes (TTL/expiry, counters, pub/sub, `MULTI`/`EXEC`, `FLUSHDB`/`FLUSHALL`, hashes, lists, sets, sorted sets) return explicit `ERR` responses. `SETNX`, `MSET`, and `DEL` are atomic (one transaction each). `SCAN` returns an opaque key-based cursor (`k:...`) that seeks instead of re-walking the keyspace; pass it back verbatim until it returns `0`. `COUNT` bounds both the page and the keys examined to fill it, capped at 100000.

---

## MCP server (`faze-mcp`)

`faze-mcp` speaks newline-delimited JSON-RPC 2.0 over stdio for LLM and agent tool integration (`protocolVersion` `2024-11-05` by default). Only one process may hold the data directory lock at a time.

```bash
faze-mcp --dir DIR [--nosync] [--profile PRESET] [--keyfile FILE] [--keyenv FAZE_MASTER_KEY]
```

### Exposed Tools

| Tool | Description |
|---|---|
| `put` | Store a value under a key (byte args accept string or `{"b64": "..."}`) |
| `get` | Fetch a key (`{"v": "..."}` for UTF-8, `{"v_b64": "..."}` for binary) |
| `delete` | Delete a key |
| `scan` | Scan a range, inclusive on both ends; iteration stops at `limit` (default `1000`, maximum `100000`) and reports `truncated` |
| `stats` | Return per-level file/byte counts, `wal_bytes`, `memtable_bytes`, `visible_seq` |
| `verify` | Run offline integrity verification across all store files |
| `insert` | Insert typed rows using a schema (`uint64`, `int64`, `string`, `bytes`); 1 to 10000 rows, all-or-nothing |
| `query` | Execute compiled-plan predicates (`eq`, `ne`, `gt`, `ge`, `lt`, `le`); `limit` as `scan` |

---

## C ABI (`cdylib`)

[`cdylib/`](cdylib/README.md) builds a shared library (`libfaze_cdylib.so` / `.dylib` / `.dll`) for Go (`cgo`), Python (`ctypes`), and other C FFI callers. Panics are caught at the boundary and null arguments return an error code instead of crashing; see [`cdylib/README.md`](cdylib/README.md) for the error-code table:

| Function | Purpose |
|---|---|
| `fz_open(dir, no_sync, memtable_mb)` | Open an unencrypted database handle |
| `fz_open_keyed(dir, no_sync, memtable_mb, key, klen)` | Open with AES-256-GCM at-rest encryption |
| `fz_put` / `fz_get` / `fz_delete` | Point write, read, and delete operations |
| `fz_keys_collect` / `fz_keys_range` | Collect all keys or `[start, end)` keys into a packed buffer |
| `fz_free(ptr, len)` | Free a buffer returned by `fz_keys_collect` or `fz_keys_range` |
| `fz_flush(db)` | Runtime WAL checkpoint (flush memtables + truncate WAL) |
| `fz_close(db)` | Flush and close the database handle |
| `fz_noop()` | FFI call overhead baseline |

---

## Testing & Crash Verification

- **`cargo test --release`**: Runs unit tests (`tests/unit_modules.rs`, white-box tests), integration tests (`tests/db_integration.rs`), and end-to-end binary/crash tests (`tests/binaries_and_crash.rs`).
- **`killstorm`** (`src/bin/killstorm.rs`): Standalone crash-testing binary with `storm <dir> <rounds>` and `verify <dir> <acklog>` subcommands for exercising hard-kill durability and vlog garbage collection.

---

## Performance

### Faze vs DragonflyDB 2.1

Measured with faze 0.2.0, head-to-head on a single-core test container: 5,000,000 keys x 100-byte values (~550 MB dataset), two rounds per engine. Faze was driven in-process through its C API; DragonflyDB ran as a local server (`--proactor_threads=1`) accessed over RESP with a pipeline depth of 64.

| Metric | Faze | DragonflyDB 2.1 |
|---|---|---|
| Bulk load | 438-446k ops/s (11.2 s) | 140-145k ops/s (35 s) |
| Memory after load | 151 MB RSS, data on disk | 701 MB RSS, all in RAM |
| Random get (5M keys) | 34-35k ops/s, p50 ~25 us | 124-128k ops/s (pipelined) |
| Full key walk x3 | 3.7-4.3 s per walk | 2.6-2.8 s per walk (SCAN) |
| Durable put | 3.8-4.0 ms, fsync per write | n/a, journal fsynced in background |

Faze loads about 3x faster on 4.6x less memory. It is a disk-backed engine: the dataset lives in SSTables on disk (621 MB) and the engine keeps a small in-RAM footprint. DragonflyDB holds the whole dataset in RAM, which is where its memory figure comes from.

DragonflyDB's pipelined reads are faster: it batches concurrent requests over the network, while faze's API is one synchronous call at a time, and its SCAN walk is slightly quicker. DragonflyDB's unpipelined read latency is dominated by the test host's loopback round trip and is not comparable to faze's in-process call latency. Durable writes are not compared: faze fsyncs every durable put, while DragonflyDB batches journal fsyncs in the background.
