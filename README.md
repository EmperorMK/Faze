# flint

A lightweight LSM key/value storage engine written from scratch in Go. Built to be read: the whole thing is a few thousand lines of dependency-free Go covering the parts a real engine needs — a crash-safe WAL, memtables and SSTables, tiered compaction, transactions with conflict detection, snapshots, and backups. Design cues taken from SQLite, BoltDB and Pebble, with speed as the first priority.

## Features

- **Write-ahead log with a group-commit write queue.** Commits encode into a shared buffer; a batching worker writes them together and issues one `fdatasync` for the whole batch. Concurrent durable writers arriving inside a configurable window share a single fsync instead of paying for one each.
- **Memtable + tiered SSTables.** Memtable flushes to level-0 SST files; compaction merges overlapping runs level by level and never drops a live key.
- **Bloom filters on every SST** (v2 format). Point reads skip files that cannot hold the key before opening them.
- **Fast read path.** SST blocks are read through `mmap` (zero copy) and entry decoding reuses pooled buffers instead of allocating per key. L0 lookups no longer sort files per get; deeper levels use range and bloom skips.
- **Crash recovery with a defined corruption policy.** The WAL is checksummed (CRC32) and replayed as a clean prefix; an unreadable tail (torn write or garbage) is truncated away on open and the recovery is logged. A corrupt table never lies: reads that touch it fail loudly with `ErrCorrupt` instead of reporting a miss.
- **Error taxonomy.** Sentinel errors (`ErrNotFound`, `ErrConflict`, `ErrClosed`, `ErrLocked`, `ErrCorrupt`) wrap through every layer, so callers branch with `errors.Is`.
- **Bounded write buffering.** Pending unwritten WAL bytes are capped (32 MiB, or twice the buffered-mode threshold); a writer that hits the cap drains the queue itself instead of growing memory without bound.
- **Operational logging.** `Options.Logger` receives recovery events and compaction runs; nil means quiet.
- **Transactions.** Multi-key read/write transactions with write-write conflict detection; conflicting commits are rejected instead of applied.
- **Snapshots and backup/restore.** Consistent point-in-time reads; single-file backup and restore.
- **File locking.** One process at a time holds the data directory.
- **Query layer.** Declare a typed schema; compile predicates into a plan that runs as engine primitives. Full-key lookups run at raw `Get` speed, range predicates become bounded scans over the LSM's sorted order (which is itself the index), and residual filters apply in Go with no reflection.

## Quick start

Library:

```go
db, err := db.Open(db.Options{Dir: "/tmp/mydata"})
if err != nil { panic(err) }
defer db.Close()

db.Put([]byte("user:1"), []byte("alice"))
v, _ := db.Get([]byte("user:1"))

// durable writes are the default; every commit returns after fdatasync.
// async mode and the group-commit window are options:
db2, _ := db.Open(db.Options{
    Dir:              "/tmp/mydata",
    NoSync:           true,                      // trade durability for speed
    GroupCommitDelay: 2 * time.Millisecond,      // batch concurrent durable commits into one fsync
})
```

CLI:

```
go build ./cmd/flint
./flint --dir /tmp/mydata put key value
./flint --dir /tmp/mydata get key
./flint --dir /tmp/mydata scan k0 k9
./flint --dir /tmp/mydata stats
./flint --dir /tmp/mydata backup /tmp/backup.bak
./flint --dir /tmp/mydata restore /tmp/backup.bak
./flint --dir /tmp/mydata -nosync bench 500000
./flint --dir /tmp/mydata -json get key        # machine-readable output
./flint --dir /tmp/mydata -json verify
```

`-json` works on get, scan, stats, put, delete and verify: structured
output on stdout for agents and scripts. Byte fields are strings when
valid UTF-8, base64 `<field>_b64` fields otherwise. Exit codes: 0
success, 1 error or failed verify, 2 usage.

## Performance

Measured on a 2-core Intel Xeon @ 2.20GHz (Go 1.23, ext4-backed overlay fs). Durable numbers are honest about the disk: raw `fdatasync` on this filesystem costs ~2.5ms, and every durable engine pays it.

| workload | result |
|---|---|
| async writes (NoSync) | ~8.7 µs/op |
| 500k end-to-end, async | 113k writes/s, 114k reads/s |
| point reads | ~2 µs/op (105–163k ops/s, up from 20k before the mmap/pooling work) |
| durable writes, single writer | ~2.1 ms/op (the fdatasync floor) |
| durable writes, 2 writers + 2ms group-commit window | ~1.79 ms/op (~30% better than without the window) |

Benchmarks: `go test -bench . ./internal/db`.

Same box, same workload, no engine tuning, one representative run each (values are 100 bytes, keys are 8-byte integers):

| workload | flint | bbolt | pebble |
|---|---|---|---|
| 100k async puts | 797ms | 10.9s | 247ms |
| 100k point gets | 327ms | 397ms | 1.42s |
| 100k-entry full scan | 142ms | 10ms | 64ms |
| 4k durable puts | 6.6s | 14.5s | 6.7s |
| 16k durable puts, 8 writers | 28.2s | 61.2s | 6.8s |

Reading it honestly:

- durable write speed on this box is the fsync floor, not code: all three engines land in the same band single-threaded. The gap that matters is parallel durable writes, where pebble's group commit is well ahead of flint's and bbolt (which serializes all writers) trails everything.
- flint wins point reads outright.
- the full-scan number favors bbolt, which walks a cursor without building a result; flint's Scan materializes the whole range as a slice, so part of its 142ms is allocation.
- flint's async write path is about 13x faster than bbolt's and in the same band as pebble's. The WAL's bare-fsync floor was measured directly (`write` + `fdatasync` with nothing else running) so the numbers separate machine cost from engine cost.

## Query layer

`internal/query` compiles a schema and a predicate list into a plan, and the
plan runs on the engine's own primitives instead of sitting between them:

```go
users := query.Schema{Table: "users", Fields: []query.Field{
    {Name: "tenant", Type: query.Uint64, InKey: true},
    {Name: "id",     Type: query.Uint64, InKey: true},
    {Name: "name",   Type: query.String},
    {Name: "score",  Type: query.Int64},
}}

plan, _ := query.Compile(users, []query.Predicate{
    {Field: "tenant", Op: query.Eq, Value: uint64(7)},
    {Field: "id",     Op: query.Eq, Value: uint64(12345)},
})
rows, err := plan.Run(ctx, db)
```

- key fields marked `InKey` are prefix-encoded into the key (a 1-byte marker, the table name, then each key field in fixed-width big-endian order), so the LSM's sorted order IS the index: no secondary structures, no per-query sorting.
- a plan where every key field is pinned compiles to one exact key and runs as a plain `Get`.
- a plan with key bounds compiles to a range seek; non-key predicates run as a residual filter over the rows the seek returns.
- a plan with no key bounds reads the whole range and filters, honestly paying the decode cost.
- range scans with a plan run through `ScanContext`, so cancellation stops the merge iterators mid-scan.

Same box as the tables above (2-core Xeon, 100k rows loaded durable, 100k lookups each run):

| query workload | result |
|---|---|
| compiled full-key lookup | ~8.6 µs/op (864ms for 100k) — same band as a raw `Get` (10.5 µs/op); the difference is row decoding |
| range predicate over 10% of the keyspace | 3.1ms for 1,250 rows, vs 142ms to full-scan the db |
| full scan + non-key filter | 282ms vs 142ms raw scan — the decode cost of turning entries into Go maps, paid only on the unindexed path |

Benchmarks: `go run ./cmd/benchquery` in a workspace with this module checked out.

## Agent friendliness

flint is built to be operated by tools, not only by humans:

- `flint-mcp --dir DIR` exposes the engine over the Model Context
  Protocol (stdio, newline-delimited JSON-RPC, zero dependencies), with
  tools for put/get/delete/scan/stats/verify plus schema-typed insert
  and query. Point an MCP client at the binary and it can read, write
  and verify the database with no custom glue.
- `flint -json` on get/scan/stats/put/delete/verify emits machine-readable
  JSON; byte fields render as strings when valid UTF-8 and base64
  `<field>_b64` otherwise. Exit codes: 0 success, 1 error or failed
  verify, 2 usage error.
- `llms.txt` and `ARCHITECTURE.md` describe the whole behavior surface
  for an agent that has never seen the code.

## Tuning profiles

Picking knobs one at a time is work, so flint ships four named presets.
Pass one at setup and the engine shapes itself for that workload:

```go
opts := db.Options{Dir: "/data/flint"}
if err := opts.ApplyProfile(db.ProfileHotReads); err != nil { ... }
// any single knob can still be overridden after the profile
opts.MemTableSize = 8 << 20
d := db.Open(opts)
```

On the CLI: `flint -dir /data/flint -profile hot-reads ...` (same for
`flint-mcp --profile`). Profiles never touch durability (`NoSync`,
`WALBufferKB`): that choice stays yours. Files already on disk keep the
parameters they were written with; a profile shapes behavior at open.

**hot-reads** (durable point-read latency)

| knob | value | why |
|---|---|---|
| MemTableSize | 16 MiB | fewer flushes, so fewer L0 files the read path must consult |
| BlockSize | 2 KiB | less data decompressed per point lookup |
| L0Trigger | 3 | keeps L0 shallow; the read path consults every L0 file |
| SSTMaxSize | 32 MiB | fewer files per level |
| LevelRatio / MaxLevel | 4 / 5 | unchanged |

Apply when reads dominate: serving paths, caches in front of heavier
storage, session lookups. Writes are durable and still fast; they just
compact a little more often.

**bulk-ingest** (write throughput and scans)

| knob | value | why |
|---|---|---|
| MemTableSize | 32 MiB | fewer flushes while ingesting |
| BlockSize | 8 KiB | better sequential I/O; point reads are bloom-gated anyway |
| L0Trigger | 8 | compaction runs less often during ingest |
| LevelRatio | 6 | more data amortized per compaction |
| SSTMaxSize | 64 MiB | fewer files, less manifest churn |
| GroupCommitDelay | 2 ms | one fdatasync amortized across concurrent durable writers |

Apply when writes dominate: log ingestion, queues, counters, bulk
loading. The 2 ms commit delay costs a little durable-write latency and
buys concurrent throughput; set `GroupCommitDelay = 0` after the profile
if you want per-commit latency back.

**low-memory** (small footprint)

| knob | value | why |
|---|---|---|
| MemTableSize | 1 MiB | the biggest single consumer, cut hard |
| BlockSize | 2 KiB | smaller buffers per read |
| SSTMaxSize | 4 MiB | small files, small peak file sets |
| L0Trigger | 3 | compaction early, so file sets stay small |

Apply on constrained hosts, sidecars, CI, embedded use. Expect more
flush and compaction churn than the other profiles; that is the trade.

**balanced** is the default set (4 MiB memtable, 4 KiB blocks, L0
trigger 4, level ratio 4, 16 MiB SSTs): a reasonable starting point for
mixed workloads with no dominant axis.

Read-heavy / write-heavy / low-memory: pick the one that names your
workload and benchmark from there. The knobs behind them are all settable
directly when a workload sits between presets.

## Design

```
cmd/flint/        CLI and demo driver
internal/core/    shared types (Entry, batches)
internal/wal/     write-ahead log: write queue, group commit, crc32 recovery
internal/memtable/ in-memory sorted table
internal/sst/     SST format v2: blocks, index, bloom filter
internal/query/   typed schemas, compiled plans, bounded scans
internal/db/      the engine: LSM levels, compaction, transactions,
                  snapshots, backup/restore, file locking
```

Write path: `Put` → WAL commit (batched, fsynced) → memtable → flush to L0 SST → tiered compaction. Read path: memtable → L0 → lower levels, with bloom filters and range skips pruning candidates before any block is touched.

## Errors and recovery

```go
v, err := db.Get([]byte("user:1"))
switch {
case errors.Is(err, db.ErrNotFound):   // key has no live value
case errors.Is(err, db.ErrCorrupt):    // a table failed its integrity check
case errors.Is(err, db.ErrClosed):     // database was closed
}
```

Corruption policy, tested by `internal/db/corrupt_test.go`:

- **WAL**: replay stops at the first record that fails its CRC or its decode; everything from that point is treated as the corrupt tail and truncated on open. The recovered state is always a contiguous prefix of acknowledged writes (verified byte-for-byte by the tests, mid-file corruption included).
- **SSTables**: a block that fails its CRC (or a file with a bad footer) makes `Get` and `Scan` return `ErrCorrupt` rather than a silent miss.
- **Close semantics**: after `Close`, every operation returns `ErrClosed`; iterators and transactions check it too, so nothing touches unmapped memory after shutdown.

The randomized model test (`internal/db/model_test.go`) replays 100k operations against a reference map with reopen cycles, deterministic seed, checking gets, scans and full state after recovery.

## Status

A learning-grade engine, not a SQLite replacement: no MVCC multi-version reads, single-writer transactions reject on conflict rather than retry, and no online repair tooling. Good as a readable reference for how the pieces fit.

Requires Go 1.23+.
