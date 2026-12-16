# faze architecture

The design of the Rust engine (crate version 0.3.0), stated explicitly.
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
- An empty value is a real value, distinct from a tombstone, on every
  path (`put`, `Txn::set`, batch entries, stream heads): `get` returns
  `Ok` with zero bytes and `has` returns true, through the WAL,
  memtable, SSTs, and compaction. The entry kind byte already
  distinguished the two on disk, so no format change was needed.
  `delete` is how a key is removed. Stream turn records still reject
  empty values as a domain rule.
- Key and value sizes are validated before anything is written, and
  oversize writes fail with a clear error instead of truncating a u32
  length field. The binding limits: one WAL record payload is at most
  1 GiB (the replay cap; an encrypted record's seal overhead counts
  against it), so an inline key plus value plus 29 bytes of overhead
  must fit in 1 GiB, and a transaction batch must fit in one record.
  A value separated into the value log may be up to 4 GiB minus 1 byte
  (minus 28 more bytes when encrypted, for the seal overhead inside
  the frame length), with the key still bound by the WAL record that
  carries its pointer.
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
- SSTables: a block failing its CRC32C, a CRC-valid block that does
  not decode, or a bad footer makes reads (point gets and scans
  alike) return `FazeError::Corrupt` rather than a silent miss. A
  corrupt table never lies. Length headers in SST, WAL, and vlog
  files are validated against the bytes the file actually holds
  before they size any allocation.
- `faze verify` checks the MANIFEST, every SST (including orphans), the
  WAL, and the vlog, offline. Torn WAL/vlog tails and orphan SSTs are
  reported as notes, not failures, because recovery handles them by
  design. A failed verify exits 1 in human and `-json` modes alike
  (JSON also reports `"ok": false`).
- `faze repair` clamps `MANIFEST.vlog_live` to the plaintext value
  bytes validated vlog frames actually hold (the unit live counts are
  kept in, not raw file size)
  and drops entries whose files are definitively gone. Any other
  probe failure (missing or wrong key, IO error) aborts repair and
  leaves the manifest untouched, so live bytes are never marked dead
  on a guess. Run it offline, with the same key the database was
  written with.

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

- One handle at a time holds a data directory, enforced with an
  exclusive `fcntl` write lock on `LOCK` (`FazeError::Locked`), taken
  before any state is read and released only after the WAL and vlog
  are closed. Linux uses OFD locks, so a second open in the same
  process also conflicts; macOS POSIX locks are per-process.
- After `close()`, operations return `FazeError::Closed`. `close()` is
  idempotent, and a concurrent second `close()` waits for teardown to
  finish and returns the same result. Snapshots and transactions
  should not be used after release, commit, or rollback.
- `DB::recover()` failure leaves the pre-recover state untouched with
  the WAL handle restored, so it can be retried; if the WAL cannot be
  reopened the DB is marked closed instead of serving half-reset
  state, and `close()` still tears down and releases the lock.
- Background threads handle memtable flushing, compaction, and the
  retention/stream sweeper. `close()` drains them. Flush and
  compaction failures are never swallowed: each is logged, counted in
  `Stats` (`flush_failures`, `compaction_failures`), and kept as
  `last_flush_error` / `last_compaction_error` until a success clears
  it, so a corrupt SST stalling compaction with L0 growing is visible
  in `db.stats()` and the CLI/MCP stats output. Retries back off
  exponentially (50 ms doubling to a 30 s cap) on the worker threads
  instead of hot-looping; a failed compaction pass stops the run
  immediately. Data stays in the WAL and memtables while flushing is
  stalled, and partial SST outputs from a failed merge or flush are
  removed so retries do not pile up orphans.
- Compaction decides the bottom level from the levels actually in
  the manifest, not from `opts.max_level`. Reopening a database with
  a smaller `max_level` than it was created with keeps the deeper
  levels live and compacting, and tombstones are only dropped at the
  real bottom, so deleted keys cannot resurrect from below.

## Transactions and snapshots

Transactions are optimistic: reads and writes are buffered against a
pinned `visible_seq`, and `commit()` validates the read/write sets,
returning `FazeError::Conflict` on a write-write or read-write conflict
instead of retrying. That is a policy: the loser retries explicitly.

Snapshots pin a sequence number and serve point-in-time `get` and
`scan` while writes continue; compaction keeps versions a live snapshot
can still see. The sequence capture and pin registration are one
atomic step under the pin lock (the same lock compaction's
minimum-active-sequence scan holds), for snapshots, transactions, and
iterators alike, so compaction can never be told a sequence is
unpinned moments before a snapshot pins it.

Read validation covers point reads, iterator reads, and predicate
ranges: `scan` and `iterator` record their range (inclusive end for
`scan`, half-open for `iterator`), every key an iterator yields joins
the read set, and a concurrent insert or update anywhere in a
recorded range conflicts at commit, so scans have phantom
protection and write-skew through a scanned range is detected.
Read-only transactions validate their reads the same way and return
`FazeError::Conflict` when a read key or range changed underneath
them. Two costs are stated plainly: an iterator's range is recorded
at creation, so a partially consumed iterator can conflict on a key
it never reached, and range validation scans the retained conflict
claims once per commit. Consume iterators before committing; keys
yielded after commit are not validated.

## Streams and retention

Streams store append-only turn records beside a mutable head record,
under the reserved key tag `0xff 0xff 'T'`. Stream names containing
those bytes are rejected. A stream record is exactly a name, the tag,
and an 8-byte sequence suffix with nothing after it; only keys of
that exact shape are listed, swept, or deleted as stream records, so
an ordinary key that merely contains the tag bytes is never treated
as a turn. A key matching the exact shape is in the reserved stream
namespace by definition, since it is indistinguishable from a record
an older build wrote. A background sweeper enforces per-stream caps
(`stream_turns`, default 200; `stream_max_age`, default 30 days);
heads never expire. The `faze.streams` marker file is written and
synced before the first stream record commits, and a stream write
fails if the marker cannot be made durable. If a marker was lost
under an older build, the first sweep pass after open still scans
for turn records and re-creates the marker when it finds them, so
sweeping cannot stay disabled for the life of a store.

Retention rules are prefix-scoped (`max_age`, `keep_newest`, optional
grouping function), enforced by the sweeper and during compaction.
`keep_newest` ranks by write age, newest first (write time, then
sequence, then key spelling as a deterministic tie-break), within
each group when a grouping function is set. Age comparisons saturate:
a `max_age` beyond the i64 nanosecond range (about 292 years) expires
nothing, in the sweeper and in compaction alike, instead of wrapping
negative. Chunked `delete_range` tombstones a range in
bounded-memory batches.

## Backup and restore

`backup(dst)` builds the copy (SSTs, value-log files, the stream
marker, manifest last) in a staging directory next to the destination
and renames it into place only when complete, so a crash or failure
leaves any previous backup intact and never a half-copied mix. The
destination must be absent, empty, or a previous faze backup, which
is replaced atomically; a non-empty directory that is not a previous
backup, and any destination overlapping the data directory, is
refused untouched. `DB::restore(backup, dst, opts)` validates that
the backup holds exactly the expected files (manifest, the SSTs it
lists, value-log files, the stream marker) and nothing else, stages
the copy the same way, and opens it. The restore destination must be
absent or empty and must not overlap the backup; an existing store
is refused, never merged into or cleared. When opening the restored
store fails, the destination is removed again so the restore can be
retried, and the backup is never modified. A crash can leave a
hidden staging or replaced-destination directory (`.name.faze-tmp-*`
or `.name.faze-old-*`) next to the destination; it is safe to delete.
Backups preserve the encryption state of the source, and backups
taken by older builds restore unchanged.

## Query layer

Key fields of a schema are prefix-encoded into keys (table name, then
fixed-width big-endian fields; sign-flipped for signed integers,
NUL-terminated for strings), so the LSM's sorted order is the index. A
compiled plan is a seek range plus residual predicates:

- key bounds pinned → bounded range seek (or a point lookup when every
  key field is equality-pinned)
- no key bounds → full scan plus filter, paying decode cost honestly

Range bounds only ever widen the scan; residual predicates restore
exactness, so a bound never excludes a valid row. A point plan (every
key field equality-pinned) is one exact `get` even when residual
predicates remain: they are evaluated against that single row, and
extra predicates on a pinned key field are residuals, never dropped.
Decoding is strict: trailing bytes in a key or value and
non-canonical (overlong) uvarint lengths are malformed. In a scan
plan a malformed row under the table prefix (a raw `put`, a row from
another schema version) is skipped and does not count against the
limit, so one bad row cannot fail the whole query; engine-level
corruption still errors. A malformed row at a point plan's exact key
returns `FazeError::Corrupt` instead of reading as a miss.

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
- Exit codes: 0 success, 1 runtime error or failed verify/audit/dump
  (JSON mode included; verify also reports `"ok": false`), 2 usage
  error.
- `faze-mcp` byte arguments accept a plain string or `{"b64": "..."}`;
  responses use the same `v` / `v_b64` shapes.

## Known limitations

The findings from the 2026-12-16 audit are fixed in tiers: the
load-bearing ones (data-loss windows, sweep delete races,
transaction retry semantics, RESP pre-auth allocation, passphrase
KDF), the next tier (empty-value semantics, key/value size
validation, WAL replay double-counting value-log references,
bottom-level tombstone drops trusting `opts.max_level`, silent
flush/compaction stalls with hot retries, the snapshot pin
registration race, stream sweep tag collisions, `keep_newest` key
ranking, huge `max_age` overflow, the fire-and-forget stream
marker, backup/restore destination safety, transaction phantom and
read-only validation), the surface tier (C ABI null checks, handle
reclamation, and distinct error codes; CLI exit codes, argument and
flag validation, non-UTF8 handling, restore without opening the
--dir database, demo refusing to overwrite user:* keys; killstorm
torn ack lines and anomaly exit; RESP atomic SETNX/MSET/DEL, MGET
error isolation, CONFIG auth and honest SET errors, constant-time
password comparison, RESET dropping auth, Redis-shaped HELLO,
fabrication-free INFO, and the linear key-cursor SCAN; MCP limits
that stop iteration, all-or-nothing insert batches, fractional
float rejection, the 16 MiB stdin line cap, and lazy-open retry),
and the query/test tier (point plans are exact gets with residuals
evaluated on the row, strict query decode, malformed rows isolated
in scan plans, and regression tests that assert instead of
printing). What remains is stated plainly:

- Overlapping concurrent plain writes to the same key can return
  `FazeError::Conflict` instead of last-writer-wins, because the
  conflict claim is taken before the write is applied. This is
  current behavior, deliberately kept: callers that need blind
  overwrite semantics retry on conflict.
- Every module under `src/` is `pub`, so internals are reachable
  as public API. Only the re-exports in `src/lib.rs` are the stable
  surface; no module-visibility hygiene pass has been done.
- A `MANIFEST.vlog_live` count already inflated by the old WAL
  replay double-count is only clamped to the file's plaintext
  capacity on open or by `faze repair`, not recomputed from the
  live pointer set, so some dead bytes can stay counted (delaying
  vlog reclamation) until the file's references turn over.
- Directory locking is per-handle on Linux (OFD locks) but only
  per-process on macOS (POSIX locks): a second open of the same
  directory inside one macOS process is not excluded by the lock.
- Performance costs kept by design: transaction range validation
  scans the retained conflict claims once per commit, and an
  iterator's range is recorded at creation, so a partially
  consumed iterator can conflict on a key it never reached (keys
  yielded after commit are not validated). `DB::scan` and the
  snapshot/transaction scans materialize their whole range; the
  iterators stream. RESP `KEYS` materializes every matching key
  (`SCAN` pages instead, and a legacy integer cursor keeps its old
  positional, quadratic-walk meaning). A query plan with no key
  bounds is a full scan with decode and residual filtering.
  Passphrase derivation is PBKDF2-HMAC-SHA256 at 600,000 iterations
  per config and per distinct salt opened, which is slow in debug
  builds by design.
- A scan query skips malformed rows silently; no skipped-row count
  is reported. A key matching the exact stream-record shape is in
  the reserved stream namespace even if user code wrote it. The C
  ABI checks nulls but cannot check that pointers are valid for
  their stated length or that a handle is still live. A crashed
  backup or restore can leave a hidden staging directory beside
  the destination; it is safe to delete.

Faze is still best used embedded, single-process, on a trusted
host. Bind the RESP server to localhost unless you have thought
about exposure.
