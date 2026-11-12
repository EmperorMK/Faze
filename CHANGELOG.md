# Changelog

## Unreleased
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
