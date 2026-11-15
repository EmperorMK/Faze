# Faze

Faze is an LSM key/value storage engine written from scratch in Go, with speed as the first priority. It covers what a real engine needs: a crash-safe WAL with group commit, memtables and bloom-filtered SSTables, tiered compaction, transactions with conflict detection, snapshots, backup and restore, AES-256-GCM encryption at rest, a typed query layer, and server front doors that let agents and redis clients talk to it directly. The whole thing is a few thousand lines of dependency-free Go, small enough to read in an afternoon.

On the same box it reads 4x faster than pebble, holds ~300k async writes per second, and pays the same fdatasync floor as every other durable engine. The numbers are in [Performance](#performance).

## Features

- **Write-ahead log with a group-commit write queue.** Commits encode into a shared buffer; a batching worker writes them together and issues one `fdatasync` for the whole batch. Concurrent durable writers arriving inside a configurable window share a single fsync instead of paying for one each.
- **Memtable + tiered SSTables.** Memtable flushes to level-0 SST files; compaction merges overlapping runs level by level and never drops a live key.
- **Bloom filters on every SST** (v3 format). Point reads skip files that cannot hold the key before opening them.
- **Fast read path.** SST blocks are pread into a bounded per-reader cache (`Options.ReaderCacheBytes`, default 4 MiB), so an open reader pins a few MB instead of its file's size; entry decoding reuses pooled buffers instead of allocating per key. L0 lookups no longer sort files per get; deeper levels use range and bloom skips.
- **Crash recovery with a defined corruption policy.** The WAL is checksummed (CRC32) and replayed as a clean prefix; an unreadable tail (torn write or garbage) is truncated away on open and the recovery is logged. A corrupt table never lies: reads that touch it fail loudly with `ErrCorrupt` instead of reporting a miss.
- **Error taxonomy.** Sentinel errors (`ErrNotFound`, `ErrConflict`, `ErrClosed`, `ErrLocked`, `ErrCorrupt`) wrap through every layer, so callers branch with `errors.Is`.
- **Bounded write buffering.** Pending unwritten WAL bytes are capped (32 MiB, or twice the buffered-mode threshold); a writer that hits the cap drains the queue itself instead of growing memory without bound.
- **Operational logging.** `Options.Logger` receives recovery events and compaction runs; nil means quiet.
- **Transactions.** Multi-key read/write transactions with write-write conflict detection; conflicting commits are rejected instead of applied.
- **Snapshots and backup/restore.** Consistent point-in-time reads; single-file backup and restore.
- **File locking.** One process at a time holds the data directory.
- **At-rest encryption.** Every file the engine writes (WAL, SSTables, manifest) is sealed with AES-256-GCM under a per-file random data key wrapped by your master key. The key never touches disk; a database opened without it is refused loudly. Costs ~6µs of CPU per write; reads are unchanged (see "Encryption at rest").
- **Streams.** For append-heavy workloads (session logs, event feeds) every turn is its own record and the engine reclaims old turns itself: `Append`/`ReadTurns`/`SetHead`/`Head`/`DeleteStream`, with engine-side retention (200 turns, 30-day age cap by default) and heads that never expire. See "Streams" below.
- **Query layer.** Declare a typed schema; compile predicates into a plan that runs as engine primitives. Full-key lookups run at raw `Get` speed, range predicates become bounded scans over the LSM's sorted order (which is itself the index), and residual filters apply in Go with no reflection.

## Quick start

Install: download a [release tarball](https://gitlab.com/emperormk01/faze/-/releases) (linux and darwin, amd64 and arm64, with SHA256SUMS), or

```sh
go install gitlab.com/emperormk01/faze/cmd/faze@latest
```

Library:

```go
import "gitlab.com/emperormk01/faze"

db, err := faze.Open(faze.Options{Dir: "/tmp/mydata"})
if err != nil { panic(err) }
defer db.Close()

db.Put([]byte("user:1"), []byte("alice"))
v, _ := db.Get([]byte("user:1"))

// durable writes are the default; every commit returns after fdatasync.
// async mode and the group-commit window are options:
db2, _ := faze.Open(faze.Options{
    Dir:              "/tmp/mydata",
    NoSync:           true,                      // trade durability for speed
    GroupCommitDelay: 2 * time.Millisecond,      // batch concurrent durable commits into one fsync
})
```

CLI:

```
go build ./cmd/faze
./faze --dir /tmp/mydata put key value
./faze --dir /tmp/mydata get key
./faze --dir /tmp/mydata scan k0 k9
./faze --dir /tmp/mydata stats
./faze --dir /tmp/mydata backup /tmp/backup.bak
./faze --dir /tmp/mydata restore /tmp/backup.bak /tmp/restored
./faze --dir /tmp/mydata -nosync bench 500000
./faze --dir /tmp/mydata -json get key        # machine-readable output
./faze --dir /tmp/mydata -json verify
```

`-json` works on get, scan, stats, put, delete and verify: structured
output on stdout for agents and scripts. Byte fields are strings when
valid UTF-8, base64 `<field>_b64` fields otherwise. Exit codes: 0
success, 1 error, `get` on a missing key, or failed verify, 2 usage.

## Streams

For workloads that rewrite a whole record on every turn (a chat session, an
event log), rewriting the whole blob each time pays for the whole history
every turn. Streams make the right shape the only shape: each turn is its own
record, the current state is one small record, and the engine reclaims old
turns itself.

```go
d.Append([]byte("sess\x00user1"), turn)          // one turn record
d.SetHead([]byte("sess\x00user1"), summary)      // small current-state record
h, _ := d.Head([]byte("sess\x00user1"))
turns, _ := d.ReadTurns([]byte("sess\x00user1"), 50) // newest 50, oldest first
d.DeleteStream([]byte("sess\x00user1"))          // head and turns together
```

Retention is engine-side and on by default: `Options.StreamTurns` (default
200) caps turns per stream, `Options.StreamMaxAge` (default 30 days) expires
old ones, heads never expire. Old turns are reclaimed by the same sweeper and
compaction that reclaim ordinary deletions, so nothing accumulates on disk.
The recipe in the benchmarks below ran 400 turns with a 150-turn cap and kept
the directory at a steady ~0.6 MB against ~0.3 MB of live data.

## Performance

Measured on a 2-core Intel Xeon @ 2.20GHz (Go 1.23, ext4-backed overlay fs). Durable numbers are honest about the disk: raw `fdatasync` on this filesystem costs ~2.5ms, and every durable engine pays it.

| workload | result |
|---|---|
| async writes (NoSync) | ~8.7 µs/op |
| 500k end-to-end, async | 113k writes/s, 114k reads/s |
| point reads | ~2 µs/op (105–163k ops/s, up from 20k before the mmap/pooling work) |
| durable writes, single writer | ~2.4 ms/op (the fdatasync floor) |
| durable writes, 8 writers in parallel | ~0.65 ms/op (the WAL batches concurrent commits into one fdatasync) |

Benchmarks: `go test -bench .`.

Same box, same workload, no engine tuning, one representative run each (values are 100 bytes, keys are 8-byte integers):

| workload | faze | bbolt | pebble |
|---|---|---|---|
| 100k async puts | 336ms | 12.4s | 278ms |
| 100k point gets | 367ms | 398ms | 1.47s |
| 100k-entry full scan | 144ms | 8.4ms | 85ms |
| 4k durable puts | 9.1s | 17.7s | 8.8s |
| 16k durable puts, 8 writers | 9.12s | 1m18s | 9.12s |

Reading it honestly:

- durable single-writer speed is the fsync floor, not code: all three engines land in the same band. Parallel durable writes are where design shows: faze's commit path holds its write lock only for the conflict check and hands concurrent commits to the WAL's group-commit queue, so eight writers share one fdatasync and land level with pebble; bbolt serializes every writer and trails the field by 8x.
- faze wins point reads outright: 2.5x faster than bbolt and 4x faster than pebble on this box, with the same per-op band as its own micro-benchmarks (~2 µs/op).
- the full-scan number favors engines that walk a cursor in place: bbolt's 8.4ms and pebble's 85ms build nothing, while faze's Scan materializes the range as a slice, so part of its 144ms is allocation.
- async writes run ~37x faster than bbolt's and within 20% of pebble's. Two things bought that: the WAL coalesces async flushes (it wakes its writer on buffer size, not on every append) and the single-key put path skips transaction bookkeeping while keeping conflict detection. The WAL's bare-fsync floor was measured directly (`write` + `fdatasync` with nothing else running) so the numbers separate machine cost from engine cost.

### Audit-round micro-benchmarks (Nov 2026)

A same-day old-vs-new bench round after a targeted perf audit. Bench numbers move
several-fold with machine state (GC pressure), so every number here is back-to-back on the
same build pair; the deep-store benches walk a store whose reads land several levels down
(-benchtime=50000x -count=3, dataset rebuilt per count).

| bench | before | after |
|---|---|---|
| get, miss | 594/585/617 ns, 32 B, 1 alloc | 588/419/458 ns, 0 B, 0 allocs |
| get, hit | 2933/4337/2992 ns, 177 B, 6 allocs | 2894/2946/2541 ns, 145 B, 4 allocs |
| txn get, miss | 1910/1612/1876 ns, 33 B, 3 allocs | 524/709/718 ns, 9 B, 1 alloc |
| decodeGet hit (in-place key skip) | 2630/2660/2765 ns | 1614/1771/1958 ns |
| narrow scan | 24175/22621/24393 ns | 24963/21906/22178 ns |

| bench | before | after |
|---|---|---|
| writer add, single-version | 1051/977 ns, 183 B/op | 806/824 ns, 80 B/op |
| PutRotating, 2 MiB values | 84.2/88.1/85.6 us | 79.4/83.8/79.3 us |
| server SCAN page 100, 10k keys | 2.25-2.29 MB, 30.6-31.9k allocs | 69-103 KB, 2.1-3.2k allocs |
| server DBSIZE, 10k keys | 2.24-2.28 MB, 30.4-31.7k allocs | 1.01-1.05 MB, 21.7-22.8k allocs |
| server KEYS, 10k keys | 3.23-3.27 MB, 50.5-51.7k allocs | 2.00-2.03 MB, 41.7-42.8k allocs |

Streaming query.Plan.Run over the iterator was also tried here and rejected: slower
(1.03-1.06 -> 1.17-1.50 ms/op), more allocations, and it stalled past 60 s on a 30k-row
scan while the materializing build finished 30 reps in seconds. The materializing path
stays.

### Memory footprint

The session growth recipe (`FAZE_GROWTH_BENCH=1 go test -run TestSessionGrowth`)
saves a Ceraa-shaped ~17 MB session record every turn and watches RSS, heap and
disk for 200 turns. Same box, same recipe, same engine build for the last two
rows; the first row is the engine before the memory work:

| shape | peak rss | rss after 200 turns | notes |
|---|---|---|---|
| whole-record rewrite, before this work | 462 MB (oscillated 342–462) | 462 MB | RSS never came down between flushes |
| whole-record rewrite, current engine | 313 MB | 85 MB | freed spans returned to the OS; ~7% more SST bytes/turn |
| whole-record rewrite + value log (4 MiB threshold) | 130 MB | 130 MB | values live in the log, not the index: heap peak 35 MB, GC pauses 585 -> 134 ms, wall 34 -> 21 s |
| faze streams (`Append` + head), same engine | 29 MB | 29 MB | 400-turn variant, 150-turn cap, dir ~0.6 MB steady vs ~0.3 MB live |

The gap between row 2 and row 3 is the record shape, not engine tuning: a
turn-record stream never holds the whole history, so it peaks at a fraction of
the rewrite. The value log (`Options.ValueLogThreshold`, default 4 MiB) takes
the whole-record shape down another notch without changing the app: big values
are written once to an append-only log beside the LSM tree and the memtable and
SSTables carry a 16-byte pointer, so neither the heap nor the index ever holds
the bytes. The recipe is gated behind `FAZE_GROWTH_BENCH=1` and never runs
in CI.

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

faze is built to be operated by tools, not only by humans:

- `faze-mcp --dir DIR` exposes the engine over the Model Context
  Protocol (stdio, newline-delimited JSON-RPC, zero dependencies), with
  tools for put/get/delete/scan/stats/verify plus schema-typed insert
  and query. Point an MCP client at the binary and it can read, write
  and verify the database with no custom glue.
- `faze -json` on get/scan/stats/put/delete/verify emits machine-readable
  JSON; byte fields render as strings when valid UTF-8 and base64
  `<field>_b64` otherwise. Exit codes: 0 success, 1 error or failed
  verify, 2 usage error.
- `llms.txt` and `ARCHITECTURE.md` describe the whole behavior surface
  for an agent that has never seen the code.
- `faze-server --dir DIR` serves the same engine over TCP, speaking the
  RESP2 wire protocol (the format redis clients speak) implemented from
  the public spec: no redis code, no dependencies. Any language with a
  redis client can use faze as a networked key/value store, and
  `redis-cli` works as a debugging console.

## TCP server (RESP2 wire protocol)

`cmd/faze-server` runs faze as a networked key/value server. It speaks
the RESP2 wire protocol, implemented from the public spec with only the
Go standard library: no redis software or dependency is involved. Any
client library that speaks that format (python-redis, node-redis, go-redis,
rust-redis, ...) connects to faze with zero custom code.

```
go build -o faze-server ./cmd/faze-server
./faze-server --dir /tmp/mydata --addr 127.0.0.1:6380
# redis-cli -p 6380   works as a debugging console
```

Flags:

- `--dir DIR` data directory (required; the engine holds its file lock, so one server per directory)
- `--addr ADDR` listen address, default `127.0.0.1:6380`
- `-nosync` trade durability for write speed (same meaning as the library option)
- `-profile NAME` tuning profile (`balanced`, `hot-reads`, `bulk-ingest`, `low-memory`)
- `--keyfile FILE` or `FAZE_MASTER_KEY=hex` encrypt every file at rest (AES-256-GCM, same format as the CLI)
- `-auth PASSWORD` require `AUTH PASSWORD` before other commands (sent in plaintext; run behind a private network or tunnel)

Commands: `SET GET DEL EXISTS TYPE STRLEN MSET MGET SETNX DBSIZE SCAN KEYS
PING ECHO HELLO INFO STATS AUTH`. All byte values are binary-safe: keys and
values may contain any bytes including CRLF and NUL (note redis conventions:
`GETRANGE`-style substring commands are not exposed; use `SCAN` with the same
cursor/glob/count semantics as redis for paging).

`SCAN` follows the RESP cursor contract: cursor `0` starts a scan, the server
returns `["<cursor>", [keys...]]`, and iteration continues until the cursor
comes back `0`. `KEYS pattern` is a snapshot; prefer `SCAN` on live databases.

Testing: `internal/resp` (wire parser, 15 tests) and `cmd/faze-server`
(30+ tests including concurrent connections, pipelining, inline commands,
auth, encryption, and a subprocess end-to-end run of the real binary).

## Tuning profiles

Picking knobs one at a time is work, so faze ships four named presets.
Pass one at setup and the engine shapes itself for that workload:

```go
opts := faze.Options{Dir: "/data/faze"}
if err := opts.ApplyProfile(faze.ProfileHotReads); err != nil { ... }
// any single knob can still be overridden after the profile
opts.MemTableSize = 8 << 20
d := faze.Open(opts)
```

On the CLI: `faze -dir /data/faze -profile hot-reads ...` (same for
`faze-mcp --profile`). Profiles never touch durability (`NoSync`,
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

## Encryption at rest

Faze ships at-rest encryption as an engine feature, not a wrapper: every
file it writes (the WAL, every SSTable, the manifest) is sealed with
AES-256-GCM under a random per-file data key, and that data key is
wrapped with your master key in the file's header (an envelope, the same
shape cloud KMS systems use). The master key never touches disk: it
exists in process memory for the lifetime of the open database and is
supplied at open time.

```go
cfg, err := faze.NewEncryptionConfig([]byte("your passphrase or 32 raw bytes"))
if err != nil { ... }
d, err := faze.Open(faze.Options{Dir: "/data/faze", Encryption: cfg})
```

On the CLI and MCP server: `faze -dir /data/faze -keyfile /etc/faze/key
...`, or read the key from any environment variable with `-keyenv NAME`
(default `FAZE_MASTER_KEY`; pass an empty name to disable the env fallback entirely; same for `faze-mcp --keyfile/--keyenv`).
The keyfile may hold raw 32-byte key material or any passphrase; both
are normalized through the engine's key derivation. A missing key on an
encrypted database is an error, never a silent plaintext open.

**What it protects against:** anyone who obtains the data directory —
a stolen disk, a leaked backup, a filesystem snapshot, a mounted copy.
Every byte on disk is ciphertext; the randomized model and corruption
tests confirm no plaintext reaches any file.

**What it does not protect against:** an attacker who has the key, the
running process's memory, or your application's own behavior. Faze
encrypts at rest, not in transit (networking is yours) and not in
memory (pages live plaintext in RAM while the process runs). Keep the
key in a secret manager or a 0600 file; a key in an environment
variable is readable by anything that can read your process
environment.

**Behavior, all tested in `encrypt_test.go`:**

- A database opened without a key is refused with `ErrEncrypted`; the
  wrong key is refused with `ErrWrongKey`. Both branch with `errors.Is`
  like the rest of the taxonomy.
- Plaintext files are never touched: opening a plaintext database with
  a key works, keeps the old files plaintext, and seals every file
  written from then on. There is no forced migration and no surprise
  rewrite.
- Crash recovery replays and decrypts the WAL the same way it replays
  plaintext: a clean prefix, an unreadable tail truncated.
- Backups carry their source's encryption; restore requires the same
  key. `faze.Verify` and `faze verify` check an encrypted directory with
  the key and flag it under the wrong one.
- Authentication is position-bound: each record and block is sealed
  with its file scope, kind and offset as additional data, so
  ciphertext cannot be rearranged between files or positions without
  failing authentication loudly.

**Cost** (same box as the tables above, 128-byte values):

| workload | plain | sealed |
|---|---|---|
| durable put | 1.80 ms/op | 1.93 ms/op (+7%) |
| async put (seal cost only) | 7.6 µs/op | 13.9 µs/op (+6 µs) |
| point get | 1.45 µs/op | 1.37 µs/op (within noise) |
| 10k-key scan | 6.69 ms | 6.59 ms (within noise) |

The seal tax is one AES-GCM operation per record or block (hardware
AES-NI); against the ~2ms fdatasync floor of a durable write it is a
rounding error, and the read path decrypts only the one block a lookup
touches.

**Key rotation** is not yet built in. The honest path today is a new
directory opened with the new key and rows streamed over (`Scan` +
`Put`), or an offline copy. Nothing about the format prevents adding an
in-place re-encrypt later.

## Design

```
faze (root)       the engine: LSM levels, compaction, transactions,
                  snapshots, backup/restore, file locking
cmd/faze/         CLI and demo driver
cmd/faze-mcp/     MCP server for agents
cmd/faze-server/  RESP2 TCP server
internal/core/    shared types (Entry, batches)
internal/wal/     write-ahead log: write queue, group commit, crc32 recovery
internal/memtable/ in-memory sorted table
internal/sst/     SST format v3: blocks, index, bloom filter
internal/query/   typed schemas, compiled plans, bounded scans
```

Write path: `Put` → WAL commit (batched, fsynced) → memtable → flush to L0 SST → tiered compaction. Read path: memtable → L0 → lower levels, with bloom filters and range skips pruning candidates before any block is touched.

## Errors and recovery

```go
v, err := faze.Get([]byte("user:1"))
switch {
case errors.Is(err, faze.ErrNotFound):   // key has no live value
case errors.Is(err, faze.ErrCorrupt):    // a table failed its integrity check
case errors.Is(err, faze.ErrClosed):     // database was closed
}
```

Corruption policy, tested by `corrupt_test.go`:

- **WAL**: replay stops at the first record that fails its CRC or its decode; everything from that point is treated as the corrupt tail and truncated on open. The recovered state is always a contiguous prefix of acknowledged writes (verified byte-for-byte by the tests, mid-file corruption included).
- **SSTables**: a block that fails its CRC (or a file with a bad footer) makes `Get` and `Scan` return `ErrCorrupt` rather than a silent miss.
- **Close semantics**: after `Close`, every operation returns `ErrClosed`; iterators and transactions check it too, so nothing touches unmapped memory after shutdown.

The randomized model test (`model_test.go`) replays 100k operations against a reference map with reopen cycles, deterministic seed, checking gets, scans and full state after recovery.

**Live recovery.** `faze.Recover()` reruns the same recovery while the process stays up: in-flight writes are drained, the log is closed (flushing buffered records), its valid prefix is replayed into a fresh memtable, any torn or corrupted tail is truncated away, and the log reopens clean. Use it to clear a sticky WAL error without restarting the embedding application; sequence numbers are untouched.

Requires Go 1.23+.
