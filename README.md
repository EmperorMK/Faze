# flint

A lightweight LSM key/value storage engine written from scratch in Go. Built to be read: the whole thing is a few thousand lines of dependency-free Go covering the parts a real engine needs — a crash-safe WAL, memtables and SSTables, tiered compaction, transactions with conflict detection, snapshots, and backups. Design cues taken from SQLite, BoltDB and Pebble, with speed as the first priority.

## Features

- **Write-ahead log with a group-commit write queue.** Commits encode into a shared buffer; a batching worker writes them together and issues one `fdatasync` for the whole batch. Concurrent durable writers arriving inside a configurable window share a single fsync instead of paying for one each.
- **Memtable + tiered SSTables.** Memtable flushes to level-0 SST files; compaction merges overlapping runs level by level and never drops a live key.
- **Bloom filters on every SST** (v2 format). Point reads skip files that cannot hold the key before opening them.
- **Fast read path.** SST blocks are read through `mmap` (zero copy) and entry decoding reuses pooled buffers instead of allocating per key. L0 lookups no longer sort files per get; deeper levels use range and bloom skips.
- **Crash recovery.** The WAL is checksummed (CRC32) and replayed on open; directory entries are fsynced so a crash cannot lose a just-created file.
- **Transactions.** Multi-key read/write transactions with write-write conflict detection; conflicting commits are rejected instead of applied.
- **Snapshots and backup/restore.** Consistent point-in-time reads; single-file backup and restore.
- **File locking.** One process at a time holds the data directory.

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
```

## Performance

Measured on a 2-core Intel Xeon @ 2.20GHz (Go 1.23, ext4-backed overlay fs). Durable numbers are honest about the disk: raw `fdatasync` on this filesystem costs ~2.5ms, and every durable engine pays it.

| workload | result |
|---|---|
| async writes (NoSync) | ~8.7 µs/op |
| 500k end-to-end, async | 113k writes/s, 114k reads/s |
| point reads | ~2 µs/op (105–163k ops/s, up from 20k before the mmap/pooling work) |
| durable writes, single writer | ~2.1 ms/op (the fdatasync floor) |
| durable writes, 2 writers + 2ms group-commit window | ~1.79 ms/op (~30% better than without the window) |

Benchmarks: `go test -bench . ./internal/db`. The WAL's bare-fsync floor was measured directly (`write` + `fdatasync` with nothing else running) so the numbers separate machine cost from engine cost.

## Design

```
cmd/flint/        CLI and demo driver
internal/core/    shared types (Entry, batches)
internal/wal/     write-ahead log: write queue, group commit, crc32 recovery
internal/memtable/ in-memory sorted table
internal/sst/     SST format v2: blocks, index, bloom filter
internal/db/      the engine: LSM levels, compaction, transactions,
                  snapshots, backup/restore, file locking
```

Write path: `Put` → WAL commit (batched, fsynced) → memtable → flush to L0 SST → tiered compaction. Read path: memtable → L0 → lower levels, with bloom filters and range skips pruning candidates before any block is touched.

## Status

A learning-grade engine, not a SQLite replacement: no MVCC multi-version reads, single-writer transactions reject on conflict rather than retry, and no online repair tooling. Good as a readable reference for how the pieces fit.

Requires Go 1.23+.
