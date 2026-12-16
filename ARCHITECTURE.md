# faze architecture

The design of the Rust engine (crate version 0.2.0), stated explicitly.
Where a behavior is a policy decision it is labeled as one. Where the
current implementation falls short of the design, that is noted rather
than papered over; see "Known limitations" at the end.

Faze began as a Go implementation (see CHANGELOG.md for that history).
This document describes the Rust crate in this repository.

## Layout

```
src/lib.rs        public surface: re-exports plus module tree
src/core.rs       Entry, key/sequence comparison, FazeError, vlog pointers
src/db.rs         DB open/close, levels, read/write entry points, stats
src/write.rs      commit path: WAL append, memtable insert, flush, checkpoint
src/wal.rs        write-ahead log: group commit, CRC32C recovery
src/memtable.rs   arena skiplist memtable
src/sst.rs        SST format v4: blocks, index, Bloom filter, block cache
src/compact.rs    leveled compaction, conflict-map pruning
src/manifest.rs   MANIFEST load/save (live files per level, vlog accounting)
src/vlog.rs       WiscKey-style value log for large values
src/txn.rs        optimistic transactions
src/snapshot.rs   point-in-time snapshots, backup/restore
src/streams.rs    native append-only streams with head records
src/retention.rs  prefix retention rules and the background sweeper
src/query.rs      typed schemas, prefix-encoded keys, compiled plans
src/encrypt.rs    AES-256-GCM envelope encryption at rest
src/verify.rs     offline verify and repair
src/iter.rs       merge-iterator core over sorted sources
src/iterator.rs   DB-level iterators built on the merge core
src/profile.rs    tuning profiles (balanced, hot-reads, bulk-ingest, low-memory)
src/resp.rs       RESP2 wire parsing/encoding
src/server.rs     RESP2 TCP server logic, shared key loading
src/bin/faze.rs        CLI
src/bin/faze-server.rs RESP2 server binary
src/bin/faze-mcp.rs    MCP server over stdio
src/bin/killstorm.rs   crash-testing harness
cdylib/           C ABI wrapper (libfaze_cdylib)
tests/            unit, integration, and binary/crash tests
benches/          hand-rolled benchmark harness
```

Note: every module under `src/` is currently `pub`, so internals are
reachable as public API. Treat only the re-exports in `src/lib.rs` as the
stable surface.

## Write path

`DB::put` → WAL commit (group commit, one `fdatasync` per batch) →
memtable insert → background flush to a level-0 SST → leveled compaction.

- Durable is the default: a commit returns after the WAL sync.
  `Options::no_sync` trades durability for speed; the option is explicit,
  not a default. Tuning profiles never change durability.
- Values at or above `value_log_threshold` (default 4 MiB) are written
  once to the value log; the WAL, memtable, and SSTs carry a pointer
  instead of the bytes (WiscKey-style separation). Vlog files roll at
  32 MiB and are reclaimed whole once no live entry references them.
- An empty value in `put` is stored as a tombstone, so empty values are
  not representable through `put`. The same applies to `Txn::set`.
- Overlapping concurrent writes to the same key can return
  `FazeError::Conflict` instead of last-writer-wins, because the conflict
  claim is taken before the write is applied. Callers that need blind
  overwrite semantics should retry on conflict.

## Read path

Memtable → immutable memtables → L0 → deeper levels, newest first. Bloom
filters (10 bits/key) and per-file key ranges prune candidate files
before any block is touched. SST blocks are read through a shared,
sharded LRU block cache; vlog values are fetched with `preadv`.

- A tombstone in newer data stops the search: a deleted key never reads
  back an older value.
- `DB::scan(start, end)` is inclusive on both ends. `DB::keys` and the
  iterators are half-open `[start, end)`.
- `DB::has` stops at the winning entry's header and does not copy the
  value or dereference a vlog pointer.

## Corruption policy (a decision)

- WAL: replay stops at the first record failing CRC or decode; that tail
  is truncated on open. Recovered state is a contiguous prefix of
  acknowledged writes.
- SSTables: a block failing its CRC32C, or a bad footer, makes reads
  return `FazeError::Corrupt` rather than a silent miss. A corrupt table
  never lies.
- `faze verify` checks the MANIFEST, every SST (including orphans), the
  WAL, and the vlog, offline. Torn WAL/vlog tails and orphan SSTs are
  reported as notes, not failures, because recovery handles them by
  design. In human mode a failed verify exits 1; in `-json` mode check
  the `"ok"` field.
- `faze repair` clamps `MANIFEST.vlog_live` to validated vlog extents.
  Run it offline, with the same key the database was written with.

## Error taxonomy

`FazeError` variants, with `is_*` predicate helpers (`is_not_found()`,
`is_conflict()`, `is_closed()`, `is_locked()`, `is_corrupt()`,
`is_format()`, `is_encrypted()`, `is_wrong_key()`, `is_busy()`):

- `NotFound`: key has no live value
- `Conflict`: transaction or overlapping write lost the conflict check
- `Closed`: operation after `close()`
- `Locked`: another process holds the data directory
- `Corrupt`: integrity check failed; reads touching the file fail
- `Format`: on-disk format is newer than this build
- `Encrypted`: database is encrypted and no key was provided
- `WrongKey`: provided key failed to unwrap a file key
- `Busy`: vlog file busy during reclamation
- `Io`, `Other`: OS errors and validation/configuration errors

## Concurrency and lifecycle

- One process at a time holds a data directory, enforced with an
  exclusive `fcntl` write lock on `LOCK` (`FazeError::Locked`).
- After `close()`, operations return `FazeError::Closed`. Snapshots and
  transactions should not be used after release, commit, or rollback.
- Background threads handle memtable flushing, compaction, and the
  retention/stream sweeper. `close()` drains them.

## Transactions and snapshots

Transactions are optimistic: reads and writes are buffered against a
pinned `visible_seq`, and `commit()` validates the read/write sets,
returning `FazeError::Conflict` on a write-write or read-write conflict
instead of retrying. That is a policy: the loser retries explicitly.

Snapshots pin a sequence number and serve point-in-time `get` and
`scan` while writes continue; compaction keeps versions a live snapshot
can still see.

Current limits, stated plainly:

- Iterator reads inside a transaction are not recorded in the read set,
  and scans have no phantom protection: a concurrent insert into a
  scanned range is not detected at commit.
- Read-only transactions commit without validating their reads.

## Streams and retention

Streams store append-only turn records beside a mutable head record,
under the reserved key tag `0xff 0xff 'T'`. Stream names containing
those bytes are rejected. A background sweeper enforces per-stream caps
(`stream_turns`, default 200; `stream_max_age`, default 30 days); heads
never expire. A `faze.streams` marker file makes reopens resume sweeping
without waiting for a new stream write.

Retention rules are prefix-scoped (`max_age`, `keep_newest`, optional
grouping function), enforced by the sweeper and during compaction.
`keep_newest` ranks by key order, so it means "newest" only when keys
embed a monotonic suffix. Chunked `delete_range` tombstones a range in
bounded-memory batches.

## Query layer

Key fields of a schema are prefix-encoded into keys (table name, then
fixed-width big-endian fields; sign-flipped for signed integers,
NUL-terminated for strings), so the LSM's sorted order is the index. A
compiled plan is a seek range plus residual predicates:

- key bounds pinned → bounded range seek (or a point lookup when every
  key field is equality-pinned)
- no key bounds → full scan plus filter, paying decode cost honestly

Range bounds only ever widen the scan; residual predicates restore
exactness, so a bound never excludes a valid row.

## Encryption at rest

A decision: with `EncryptionConfig` set (or `--keyfile` / `--keyenv` on
the binaries), every newly written WAL, SST, MANIFEST, and vlog file is
sealed with AES-256-GCM under a random per-file data key. The data key
is wrapped by the master key in a 92-byte `FZENCRT\x02` header. Each
sealed unit binds its offset (and block kind, for SSTs) into the AEAD
additional data, so ciphertext moved between positions fails
authentication; per-file keys prevent relocation between files.

- The master key is derived with PBKDF2-HMAC-SHA256 (600,000
  iterations) under a random 16-byte salt stored in the header, so
  the same passphrase yields different keys for different stores and
  offline guessing pays the KDF cost per guess. Derivation happens
  once per config and once per distinct salt opened, then is cached.
  Legacy v1 headers (`FZENCRT\x01`, single SHA-256, deterministic
  key_id) still open read-compatibly; new files are always v2, so an
  existing encrypted store upgrades file by file with no migration.
- Opening an encrypted database without a key fails with
  `FazeError::Encrypted`; the wrong key fails with `FazeError::WrongKey`.
- Plaintext is never rewritten behind your back: opening a plaintext
  store with a key leaves old files readable as plaintext and seals new
  files. Backups preserve the encryption state of the source.
- Passing `--keyenv VAR` explicitly with VAR unset or empty is a
  startup error, never a silent plaintext open. Only the unset
  `FAZE_MASTER_KEY` default means unencrypted; `--keyenv ""`
  disables encryption explicitly.

## On-disk format

- `MANIFEST` lists live SST files per level, the next file id, and vlog
  live-byte accounting. Format versioning gates forward compatibility:
  a newer format returns `FazeError::Format` instead of guessing.
- SST v4: blocked, indexed, CRC32C per block, Bloom filter per file,
  optional per-file encryption. v1 to v3 files still read.
- WAL v4: CRC32C-framed records with write timestamps, group commit,
  torn-tail truncation on recovery.
- Vlog files (`vlog-%06d.log`) hold large values behind pointers stored
  in the LSM tree.

## Interfaces

- Rust library: `faze::{DB, Options, Txn, Snapshot, ...}`.
- CLI (`faze`): put/get/delete/scan/stats/verify/audit/repair/compact/
  backup/restore/dump/bench/demo. Backup and restore operate on
  directories.
- RESP2 server (`faze-server`): a 25-command Redis subset for
  `redis-cli` and standard clients. Unsupported command classes return
  explicit errors. Parsing is bounded before auth: 64 KiB inline
  lines, at most 10,000 array elements, bulk arguments up to
  512 MiB read incrementally as bytes arrive, 128 concurrent
  connections, and 120-second socket timeouts. Bind it to localhost
  unless you have thought about exposure.
- MCP server (`faze-mcp`): newline-delimited JSON-RPC 2.0 over stdio,
  tools put/get/delete/scan/stats/verify/insert/query. Scan bounds are
  inclusive on both ends, matching `DB::scan`.
- C ABI (`cdylib/`): `fz_*` functions for Go (cgo), Python (ctypes), and
  other FFI callers. Panics are caught at the boundary; callers must
  still pass valid, non-null pointers.

## Agent contract

- `faze --json` (also `-json`) on put/get/delete/scan/stats/verify emits
  machine-readable JSON. Byte values render as nested objects:
  `{"v": "..."}` when valid UTF-8, `{"v_b64": "..."}` otherwise, for
  both keys and values.
- Exit codes: 0 success, 1 runtime error or failed verify (human mode;
  in JSON mode verify reports `"ok": false`), 2 usage error.
- `faze-mcp` byte arguments accept a plain string or `{"b64": "..."}`;
  responses use the same `v` / `v_b64` shapes.

## Known limitations

The load-bearing findings from the 2026-12-16 audit (data-loss
windows, sweep delete races, transaction retry semantics, RESP
pre-auth allocation, passphrase KDF) are fixed. Remaining known
issues from that audit are smaller: see the audit notes in the
project history. Faze is still best used embedded, single-process,
on a trusted host.
