# Changelog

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
- Added: close semantics — operations after `Close` return `ErrClosed` instead of crashing.
- Added: randomized model-based equivalence test (100k ops vs reference map, reopen cycles, deterministic seed).

## v0.1.0 (2026-10-30)

First tagged release.

- LSM key/value engine: memtables, tiered SSTables (bloom filters, mmap reads), CRC-checked blocks
- Write-ahead log with group-commit write queue and configurable group-commit window
- Transactions with write-write conflict detection, snapshots, backup/restore, file locking
- Crash recovery: checksummed WAL replay, dir-fsync on file creation
- CLI: put/get/delete/scan/stats/backup/restore/bench/demo
