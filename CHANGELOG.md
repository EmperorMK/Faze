# Changelog

## Rust crate 0.4.0 (2026-12-16)

The remaining audit backlog, cleared. No on-disk format changes:
existing stores, including encrypted v1 and v2, open unchanged
with no migration.

Engine safety:

- `repair` only drops vlog live entries on definitive absence and
  aborts on probe errors such as a wrong key, instead of inviting
  garbage collection of live data.
- The directory lock is taken before the manifest is read and
  released only after WAL and vlog close; concurrent close waits
  and returns the same result. Linux uses OFD locks, since POSIX
  per-process locks let a same-process second open steal the lock.
- `recover()` failure fails cleanly instead of bricking the DB.
- CRC-valid but undecodable SST blocks error on point reads
  instead of reading as misses; corrupt length headers in SST,
  WAL, and vlog no longer size allocations.
- Key, value, and batch sizes are validated before any write, so
  oversize input is rejected instead of truncating.
- WAL replay vlog accounting no longer double-counts
  already-flushed records; live counts use plaintext units.
- Bottom-level tombstone drop uses actual manifest levels, not
  `opts.max_level`, so reopening with fewer levels cannot
  resurrect deleted keys.
- Compaction and flush failures surface in stats and logs with
  backoff instead of stalling silently or hot-looping. API
  change: `Stats` gained `flush_failures`,
  `compaction_failures`, `last_flush_error`, and
  `last_compaction_error` fields.
- Snapshot, transaction, and iterator pin registration is atomic
  with sequence capture.
- Stream sweeps only match exact record-shaped keys,
  `keep_newest` ranks by write age, huge `max_age` saturates
  instead of expiring everything, and the stream marker is synced
  and self-healing.
- Backup and restore are staged and destination-safe: restore
  refuses non-empty destinations and unexpected files instead of
  clearing or merging.
- Transaction iterator and scan reads are tracked: phantoms
  conflict, and read-only transaction commit validates its reads
  and can return `Conflict`.

Surfaces:

- C ABI: null checks everywhere, `fz_close` reclaims the handle,
  `fz_destroy` added, and error kinds have distinct codes.
- CLI: `verify`, `audit`, and `dump` exit 1 on failure in JSON
  mode too; `restore` no longer opens `./faze-data`; extra
  arguments and bad boolean flag values are usage errors.
- RESP: `SETNX`, `DEL`, and `MSET` are atomic; `MGET` errors no
  longer desync the connection; `CONFIG` requires auth and
  `CONFIG SET` errors honestly; password comparison is
  constant-time; `RESET` clears auth; `HELLO` is Redis-shaped;
  the fabricated `rust_version` is removed from `INFO`; `SCAN`
  uses a linear key-based cursor.
- MCP: scan and query limits are enforced during iteration with
  a `truncated` flag, stdin lines are capped, insert batches are
  all-or-nothing, and a failed open is retried instead of cached.
- Query: point plans evaluate residual predicates, decoding is
  strict, and malformed rows are isolated instead of failing the
  whole scan query.

Behavior changes:

- Empty values are real values on every path: `put` of an empty
  value now stores it, where it previously deleted the key.
  `delete` removes.
- C ABI missing key returns -4, previously -2.
- Restore refuses non-empty destinations.
- Pre-auth `CONFIG` returns `NOAUTH`; only the `default` user is
  accepted for `AUTH`.
- MCP zero, fractional, or over-cap limits are errors.
- CLI usage errors exit 2.

## Rust crate 0.3.0 (2026-12-16)

A hardening release. Existing stores, including encrypted ones, open
unchanged; no migration.

Data-loss windows closed:

- Partial L0 compaction merges the oldest files first, so stale L0
  values and tombstones cannot shadow merged output.
- The WAL checkpoint barrier is held through truncation in
  `flush_oldest`.
- Vlog reference drops are deferred until after the manifest save
  that makes the new SST set durable, and applied in batch; nothing
  is dropped on error paths.
- `visible_seq` is a true watermark over contiguous completed
  sequence numbers, so snapshots cannot gain concurrent writes
  retroactively.
- The MANIFEST tmp file is fsynced before rename; WAL truncation
  and vlog roll sync their directory entries.

Sweep, transaction, server, and encryption hardening:

- Retention, stream sweep, and `delete_range` deletes are
  conditional on the scanned version: keys rewritten after the scan
  survive the sweep.
- A finished transaction or released snapshot errors on further use
  instead of silently succeeding. API change: `Txn::set`,
  `Txn::delete`, `Txn::rollback`, `Txn::delete_range`, and
  `Txn::iterator` now return `Result`.
- The RESP parser enforces caps during reads with no allocation
  from unauthenticated length headers; `faze-server` caps
  connections, sets socket timeouts, and reports accept errors
  loudly instead of exiting with a success status.
- Passphrase derivation is PBKDF2-HMAC-SHA256 (600,000 iterations)
  with a random salt in a v2 encryption header. Legacy v1 encrypted
  stores open unchanged and upgrade file by file as new files are
  written.
- An explicit `--keyenv` naming an unset variable fails startup
  instead of opening the database unencrypted. The unset
  `FAZE_MASTER_KEY` default still means unencrypted.
- macOS release builds (arm64 and amd64) are produced by a GitHub
  Actions workflow, alongside the Linux musl builds.

## Rust crate 0.2.0

Faze was rewritten in Rust. The entries below this one, up to 1.2.0,
describe the
original Go implementation and are kept as history. Go API names,
paths (`cmd/`, `internal/`), and measurements in those entries refer
to the Go version, not the Rust crate.

The Rust engine carries the same design: leveled LSM with an arena
skiplist memtable, WAL v4 with group commit, SST v4 (reads v1 to v4)
with CRC32C checksums and Bloom filters, WiscKey-style value log,
optimistic transactions and snapshots, native streams, prefix
retention rules, typed query layer, and AES-256-GCM envelope
encryption at rest. Interfaces: Rust library, `faze` CLI,
`faze-server` (RESP2), `faze-mcp` (MCP over stdio), `killstorm`
crash harness, and a C ABI in `cdylib/`.

## 1.2.0 (2026-11-15, Go implementation)
- Added `DB.Has(key)` for existence checks: it walks mem/immutable/L0/deeper levels and stops at the winning entry's header, with no value copy and no value-log deref (a vlog pointer proves existence). faze-server's EXISTS/SETNX/DEL path (`keyExists`) now uses it instead of `Get`. Benched on 100k keys: Has ~2.9-3.0 us/op, 21-22 B/op, 2 allocs/op vs Get 3.0-3.5 us/op, 28 B/op, 2 allocs/op.

- wal: default pending-buffer cap 32 -> 4 MiB (SetFlushThreshold still lifts it to twice its threshold); buffers parked for reuse are capped (256 KiB, or twice the flush threshold in buffered mode) so RAM snaps back after a burst instead of holding an oversized scratch until close; the per-cycle group-commit slice is reused; ReplayEach streams the log record by record during Open and Recover so a large WAL never materializes in RAM (Replay stays as the materializing wrapper for tests and Verify)

- reads: block decode borrows the block's bytes instead of copying every entry (audit item 3); get copies only the winning value (key is discarded by every caller); keys-only walks never materialize values; scan rows pack key and value into one allocation; first-key spans decode once and race-free; txn scan merges two sorted streams instead of parking rows in a map

Perf/memory audit round: 14 items from a targeted audit, implemented one at a time with a
same-day old-vs-new bench on each. Bench numbers move several-fold with machine state (GC
pressure), so only back-to-back comparisons are quoted.

Memory:

- Shrunk the out-of-the-box caps now that accounting is honest: Options.MemTableSize 4 -> 2 MiB (the arena memtable counts real bytes, so the threshold holds what it says), Options.BlockCacheBytes 32 -> 2 MiB, Options.MaxOpenReaders 512 -> 64 (-94% and -88% default footprint; ProfileBalanced and the other presets are untouched). Back-to-back benches: growth recipe parity (peak heap 35.0 MB both, peak RSS 126.5 -> 119.8 MB), root Put/Get parity within noise, cached SST walk parity at that working set (188 us with the 2 MiB cache vs 185-210 us at 32 MiB). A working set larger than the cache now evicts where it used to fit; ProfileHotReads raises the cache for read-heavy stores.
- Memtable rewritten on a full arena: nodes are 48-byte records in pooled 512-node blocks, keys and values append into byte slabs, higher skiplist levels are uint32 towers, all published atomically before a node becomes reachable. An entry used to be 3-4 separate heap objects (~160-208 B overhead, all GC-scanned) and SizeBytes counted only key+value+16, so the memtable overshot its flush threshold; now one object serves a few hundred entries and the threshold means what it says. Back-to-back: memtable Put/Get/walk parity (3.06 vs 3.08 us, 1.57 vs 1.53 us, 4.7 vs 4.8 ms/50k), root PutNoSync 3526 -> 2479 ns/op, growth recipe parity (peak heap 35.0 vs 34.9 MB, RSS 128 vs 125 MB). Honest accounting flushes earlier: the root Get bench, whose 100k-key setup used to ride the undercount and never flush, now crosses the 4 MiB threshold and pays the SST read path, 1329 -> 3154 ns/op; raise Options.MemTableSize if you want that residency back.
- Fixed three leaks: iterator Close skipped removing the read point when the read sequence
  was 0 and DeleteRange never released its pin at all (minActiveSeq froze, reads pinned
  everything); the conflict map only grew and never pruned (now pruned on snapshot advance,
  dropped whole in O(1) once snapshots pass the highest claimed sequence); writeSST leaked
  vlog references for skipped older versions. Growth recipe: peak heap 68.2 -> 34.9 MB,
  peak RSS 145 -> 128 MB, wall 21 s.
- Added one shared bounded block cache (Options.BlockCacheBytes, default 32 MiB, sharded
  LRU keyed by file id + block offset, negative disables) replacing per-reader 4 MiB
  private caches, and Options.MaxOpenReaders (default 512, negative disables) capping open
  SST readers with eviction on insert and on release. Structural win on many-file stores:
  100 open files used to mean ~400 MiB of private caches, now one 32 MiB pool. ProfileLowMemory
  sets a 4 MiB cache, 256 MiB GOMEMLIMIT, 128 readers.
- Copy elimination: vlog-bound values pass straight through Put/Append; the iterator has a
  key-only mode used by DeleteRange, retention and streamSweep; Get/scanRange stop
  double-copying dereferenced vlog values; new db.Keys walk that never materializes values;
  Restore streams with io.Copy. With 100 keys of 2 MiB vlog values: SCAN 419 -> 210 MB/op,
  637 -> 537 allocs, 419 -> 178 ms (2.4x faster).
- Memtable Put is zero-alloc (reused search-path scratch); the WAL releases oversized swap
  buffers instead of parking them for process lifetime; the SST index decodes lastKey in
  place (one alloc per open file instead of one per index entry).
- Replaced the debug.FreeOSMemory flush hook with Options.MemoryLimitBytes
  (debug.SetMemoryLimit at Open, process-wide; 0 or negative disables; ProfileLowMemory
  sets 256 MiB). Options.ReturnMemoryBytes is now a deprecated no-op.

Correctness:

- sst.Writer.Add now checks entry order against the last written key AND sequence, so
  multi-version flushes (an older version of a key arriving after its newer version) no
  longer slip past the order check.
- Encrypted WAL records keep WriteTime: 8 bytes per entry under a v4 flag; pre-v4 encrypted
  files still decode unchanged.

Read path:

- Reader releases are lock-free (the retired bit rides in the reference count) and get
  releases each reader inside its loop; eviction only runs when the cache is over cap.
  Deep-store get miss 594/585/617 -> 588/419/458 ns (~25-30% faster, 32 B/1 alloc -> 0 B/
  0 allocs); hit allocs 6 -> 4 with wall time flat; narrow scan flat.
- sst decodeGet compares raw key bytes in place before decoding (core.Entry.CompareKey is
  bytes.Compare; sst.bytesEqual is bytes.Equal), so a non-matching entry skips header and
  value without touching scratch buffers, and a truncated unrelated entry later in a block
  no longer discards an earlier match. Deep-store get hit 2630/2660/2765 -> 1614/1771/1958
  ns (~40% faster); miss and scan within noise.
- Txn.Get now shares DB.Get's getEntry path (the duplicate getEntryBelow walk is deleted):
  txn get miss 1910/1612/1876 -> 524/709/718 ns (~2.6x faster, 33 B/3 allocs -> 9 B/1 alloc);
  hit flat. Also fixes memtable hits returning a raw 16-byte vlog pointer instead of the
  value.

Write path:

- Flushing moved to a background goroutine: commit hands the rotated memtable to a flusher
  and the writer stalls only when the backlog reaches two memtables (the oldest flushes
  synchronously first). Compaction follows flushes, and Close drains the flusher before
  stopping compaction and runs one final synchronous pass so nothing lands uncompacted.
  PutRotating (2 MiB values) 84.2/88.1/85.6 -> 79.4/83.8/79.3 us; PutNoSync parity.
- The SST writer reuses one output buffer (was a fresh allocation per 4 KiB block) and
  Finish passes the last key it already holds instead of decoding the trailing block a
  second time (the double-pass lastKeyInBlock is gone). WriterAdd single-version
  1051/977 -> 806/824 ns, 183 -> 80 B/op; multi-version flat, 159 -> 57 B/op.

Query and server:

- Streaming query.Plan.Run over the iterator was implemented, benched, and rejected: wall
  time regressed (1.03-1.06 -> 1.17-1.50 ms/op on a ~667-row tenant scan), allocations rose
  (7392 -> 8057/op), bytes only ~8% lower, and the 30k-row bench stalled the streaming build
  past 60 s while the materializing build finished 30 reps in seconds. The materializing
  path stays; a borrowed-entry iterator mode (skip the per-entry key copy for engine-internal
  immediate-decode users) is the cheap route to the memory win if it is ever wanted.
- faze-server SCAN/KEYS/DBSIZE walk the key iterator directly instead of materializing the
  keyspace per call; SCAN keeps its numeric cursor and exact semantics (next is the position
  of the first unconsumed matching key when a page fills, 0 at end of walk). At 10k keys:
  SCAN page-100 memory 2.25-2.29 -> 0.07-0.10 MB (22-32x less), allocs 30.6-31.9k ->
  2.1-3.2k; DBSIZE 2.24-2.28 -> 1.01-1.05 MB; KEYS 3.23-3.27 -> 2.00-2.03 MB (output still
  buffers all matches for the RESP array header).

## 1.1.0 (2026-11-12)
- Added the value log (`internal/vlog`, WiscKey-style value separation). With the default `Options.ValueLogThreshold` (4 MiB), a `Put` or stream write whose value is at or above the threshold is written once to an append-only log file beside the LSM tree, straight from the caller's bytes for plaintext stores (one sealed frame for encrypted stores), and the memtable, WAL and SSTables carry a 16-byte pointer instead of the bytes. Reads take one extra pread and verify the frame checksum before handing bytes out; compaction drops dead references, and a log file whose every record is unreferenced is deleted whole (files roll at 32 MiB so dead bytes stay bounded; a file an in-flight read still borrows is deleted on the sweeper's next tick). The memtable rotates on vlog bytes too, so pointer-only memtables still flush on schedule. On the growth recipe (200 turns of a ~17 MB record): peak heap 243 -> 35 MB, peak RSS 313 -> 130 MB, steady directory 96 -> 0 MB, GC pauses 585 -> 134 ms, and the run got faster, 34 -> 21 s (big values are no longer rewritten through the index). The streams recipe is unchanged (small values never touch the log). New tests cover roundtrip, reopen, torn-tail recovery, rollover, reclaim after overwrite, backup/restore, deletion and the encrypted path; `Stats` gained `VlogFiles` and `VlogBytes`.

## 1.0.0 (2026-11-12)
- Added native streams, the structural fix for the rewrite-the-whole-record pattern: `DB.Append(stream, turn)` writes each turn as its own record keyed by the stream, `DB.SetHead`/`DB.Head` keep a small current-state record beside it, `DB.ReadTurns(stream, n)` returns the newest n turns chronologically, and `DB.DeleteStream` tombstones head and turns together. Retention is engine-side with sane defaults: `Options.StreamTurns` (default 200) caps turns per stream and `Options.StreamMaxAge` (default 30 days) expires old ones, while heads never expire. The byte tag `0xff 0xff 'T'` in keys is reserved for stream records: stream names containing it are refused, and the sweeper never touches plain keys that merely resemble stream records. The sweeper goroutine now always runs but only walks when a store holds stream records (an in-memory flag, plus a `faze.streams` marker file so a reopen sweeps pre-existing streams without waiting for a new write).
- Cut the session-workload memory footprint ~90% with four engine changes, each benchmarked on the growth recipe (200 turns of a ~17 MB session record, `FAZE_GROWTH_BENCH=1 go test -run TestSessionGrowth`): the flush path hands freed heap spans back to the OS once `Options.ReturnMemoryBytes` (default 64 MiB) has flushed since the last hand-back, so big-value workloads stop parking RSS at their high-water mark; the WAL streams records with a payload of 4 MiB or more straight to the file (checksum computed over the caller's bytes, one write per value) instead of parking them in the write buffer; SST readers pread blocks through a bounded per-reader FIFO cache (`Options.ReaderCacheBytes`, default 4 MiB) instead of mapping whole files, so an open reader pins a few MB rather than its file's size; and the SST writer streams entries of 4 MiB or more to disk as their own single-entry block with no staging copy. On the recipe, peak RSS went 462 → 313 MB and end-of-run RSS 462 → 85 MB; the cost is ~7% more SST bytes per turn, because a streamed value becomes its own block. A stream-shaped variant of the recipe (`TestSessionGrowthStreams`) rides along: 400 turns with a 150-turn cap peaks at 29 MB RSS and a 3.4 MB heap.
- Fixed SST reader lifetime: the reader cache never evicted, so every file a compaction retired kept its mmap and the process RSS climbed with each flush (~20 MB per turn under Ceraa's session shape). Readers are now refcounted; compaction retires removed files and the last borrow unmaps them. `Get`/`Scan` hand back owned bytes (SST entries subslice the mmap, which silently leaned on readers living forever). Also fixed `pickOverlapping` marking non-overlapping next-level files as consumed, which removed them from the tree without merging their data.
- Added the session growth recipe (`growth_test.go`, run on demand with `FAZE_GROWTH_BENCH=1`): seeds a ~17 MB Ceraa-shaped session record, saves it every turn, and reports sst bytes per turn, dir occupancy, heap cycle and a full RAM map.
- Added session-store retention and reclaim (part 1 of the Ceraa growth spec): every SST entry and WAL record now carries an 8-byte write time (format v4; pre-v4 files open unchanged and their entries are treated as time-unknown, never age-expired), so age-based expiry is possible. New API: `DB.NewIterator(start, end)` / `Txn.Iterator(start, end)` (bounded-memory walk of live keys at a pinned read sequence, tombstones skipped), `DB.DeleteRange(start, end)` (chunked commits of `Options.MaxBatchEntries`, default 10k), `Txn.DeleteRange`, `DB.CompactFull()` and `faze compact --full`. New `Options.Retention []RetentionRule` (Prefix + MaxAge + KeepNewest with optional GroupFn), enforced by a background sweeper every `Options.RetentionInterval` (default 5m) and by compaction itself for the age part. `Stats` gained operator fields (`L0Files`, `CompactPending`, `OldestSnapshotSeq`, `Tombstones`, `TombstoneBytes`, all in `-json` output), `Open` now deletes zero-entry SST files instead of letting them fill the manifest and force no-op compactions, one compaction nudge drains up to `Options.MaxCompactionPasses` (default 8) levels instead of moving one level per nudge (the L0-starvation fix: tombstones no longer stall at the top of the tree), and it warns when L0 runs 4x past its trigger.

## v0.9.0 (2026-11-10)
- Fixed: `Open` now sweeps orphan `.sst` files the manifest does not reference (truncated outputs of a killed flush or compaction, and retired tables whose unlink was cut short between the manifest commit and the unlink loop) and folds the file-id counter past any id seen on disk, so a store can no longer accumulate unreferenced files across crashes. Compaction's unlink failures are now logged instead of silently discarded.

## v0.8.0 (2026-11-06)
- Added `DB.Recover()`: rerun crash recovery while the process stays up. It drains in-flight writes, closes the log (flushing buffered records), replays the valid prefix into a fresh memtable, truncates any torn or corrupted tail, and reopens the log clean, so a sticky WAL error (the fail-stop class) can be cleared without restarting the embedding process. Sequence numbers are untouched; readers keep the last consistent state while it runs.
- Added a public Go API: the engine now lives in `package faze` at the module root (`gitlab.com/emperormk01/faze`), the industry-standard layout (pebble, bbolt, badger). `internal/db` is gone; importers switch the import path to the module root and `db.` to `faze.` with an unchanged API surface. The at-rest encryption config is public as `faze.EncryptionConfig` / `faze.NewEncryptionConfig`.
- Fixed: `get` on a missing key now exits 1 (it printed "not found" but exited 0, so scripts could not tell a hit from a miss without `-json`). The message is unchanged; `-json` mode also exits 1 on `found: false`.
- Fixed README quick start: the restore line now shows both arguments (`restore BACKUP NEWDIR`); it showed one and copy-pasting it failed.
- Fixed: `-keyenv ""` now disables the env key fallback in `faze` and `faze-mcp` as documented (it previously fell back to `FAZE_MASTER_KEY`). The flag default is now `FAZE_MASTER_KEY` itself.

- Fixed parallel durable writes: `Txn.Commit` held the commit mutex across
  the fsync wait, so concurrent writers serialized and each paid its own
  fdatasync; the WAL's group-commit queue never saw two writers at once.
  The commit lock now covers only conflict validation, sequence
  assignment and the conflict claim, and the visible sequence is
  monotonic (commits may complete out of order). 16k durable puts across
  8 writers went from ~35s to ~10s on the bench box, ahead of pebble's
  11.4s on the same run. The optional group-commit window is now a
  pessimization and stays off by default.
- Added at-rest encryption as an engine feature: `Options.Encryption`
  (or `-keyfile` / `-keyenv NAME` with a `FAZE_MASTER_KEY` default on
  the CLI and MCP server) seals
  every WAL record, SST block and the manifest with AES-256-GCM under a
  per-file data key wrapped by the user's master key. The key never
  touches disk; opening without it returns ErrEncrypted, with the wrong
  key ErrWrongKey. Plaintext databases stay readable when opened with a
  key (old files untouched, new files sealed), crash recovery and verify
  work under a key, and backups carry their source's encryption.
  SST format is now v3 (footer gains flags and header-offset fields;
  v1/v2 files still read). Measured cost: ~6µs CPU per write, reads
  within noise against the ~2ms durable-put floor. Documented in README
  ("Encryption at rest") and ARCHITECTURE.md.
- Renamed the project: flint is now Faze. Go module path is
  gitlab.com/emperormk01/faze (breaking for import paths), binaries are
  faze and faze-mcp, and the default data directory is faze-data.
- Added tuning profiles: `Options.ApplyProfile` with four presets
  (balanced, hot-reads, bulk-ingest, low-memory), pickable at db setup.
  Profiles never change durability flags. Documented in README with the
  knob table and when each profile applies. `-profile` on the CLI and
  `--profile` on the MCP server select one at startup.
- Added `cmd/faze-server` + `internal/resp`: the engine over TCP, speaking
  the RESP2 wire protocol implemented from the public spec (pure Go stdlib,
  zero dependencies, no redis code). Any language with a redis client can use
  faze as a networked key/value store. Commands: SET GET DEL EXISTS TYPE
  STRLEN MSET MGET SETNX DBSIZE SCAN KEYS PING ECHO HELLO INFO STATS AUTH.
  Binary-safe values, redis-cursor SCAN, optional auth, encryption and tuning
  profiles supported at startup.
- Added `cmd/faze-mcp`: an MCP (Model Context Protocol) server over
  stdio, zero dependencies, exposing put/get/delete/scan/stats/verify
  plus schema-typed insert and query to agents. Byte arguments accept
  strings or base64; the schema-typed tools run the same compiled plans
  as the Go API.

- Added: agent-friendly CLI: `-json` on get, scan, stats, put, delete and verify emits machine-readable JSON (byte fields are strings when valid UTF-8, base64 `<field>_b64` otherwise); `llms.txt` and `ARCHITECTURE.md` document the invariants, output shapes and exit codes.
- Added: query layer (`internal/query`): typed schemas, prefix-encoded keys, compiled plans. Full-key plans run as a single `Get`; bounded plans run as range seeks over the LSM's order; residual predicates filter in Go. Plan equivalence is tested against brute-force filtering, plus ordering and round-trip tests.
- Changed: async puts are about 1.8x faster. The WAL coalesces async flushes (its writer wakes on buffer size instead of per append) and the single-key put path skips transaction bookkeeping while keeping conflict detection.
- Added: `ScanContext` on the engine so plan-driven scans honor cancellation.
- Fixed: a memtable holding many versions of one key flushed them out of key order and broke the SST writer. Flushes now keep only the newest version per key (regression test included).
- Fixed: a tombstone in the memtable no longer shadows incorrectly. `getEntry` treated a memtable delete as "not found" and kept searching older levels, so a key deleted in the newest data could read back its old value. Memtable lookups now return the tombstone itself and the level search stops there.
- Fixed: `Scan` silently skipped sources that failed to open or seek; read errors now surface (`ErrCorrupt` included).
- Added: error taxonomy (`ErrNotFound`, `ErrConflict`, `ErrClosed`, `ErrLocked`, `ErrCorrupt`), all wrappable with `errors.Is` end to end.
- Added: defined WAL corruption policy (clean prefix, truncate tail, logged) with corruption tests.
- Added: `Options.Logger` for recovery and compaction notices.
- Added: WAL write backpressure (bounded pending-buffer cap, self-draining writers).
- Added: close semantics: operations after `Close` return `ErrClosed` instead of crashing.
- Added: randomized model-based equivalence test (100k ops vs reference map, reopen cycles, deterministic seed).

## v0.1.0 (2026-10-30)

First tagged release.

- LSM key/value engine: memtables, tiered SSTables (bloom filters, mmap reads), CRC-checked blocks
- Write-ahead log with group-commit write queue and configurable group-commit window
- Transactions with write-write conflict detection, snapshots, backup/restore, file locking
- Crash recovery: checksummed WAL replay, dir-fsync on file creation
- CLI: put/get/delete/scan/stats/backup/restore/bench/demo
