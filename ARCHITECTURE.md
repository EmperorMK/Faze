# flint architecture

The invariants, stated explicitly. Everything here is enforced by tests;
where a behavior is a policy decision it is labeled as one.

## Layout

```
cmd/flint/        CLI, verify, bench, demo
internal/core/    Entry, compare, batch types
internal/wal/     write-ahead log: write queue, group commit, CRC32 recovery
internal/memtable/ in-memory sorted table
internal/sst/     SST format v2: blocks, index, bloom filter
internal/db/      levels, compaction, transactions, snapshots,
                  backup/restore, file locking, verify, format versioning
internal/query/   typed schemas, compiled plans, bounded scans
```

## Write path

`Put` → WAL commit (batched through the group-commit write queue, one
fdatasync per batch) → memtable → flush to level-0 SST → tiered
compaction.

- Durable is the default: a commit returns after fdatasync. `NoSync`
  trades durability for speed; the option is explicit, not a default.
- Pending unwritten WAL bytes are capped (32 MiB or twice the buffered
  threshold). A writer hitting the cap drains the queue itself instead
  of growing memory unboundedly.
- A memtable flush keeps only the newest version per key; the SST writer
  rejects out-of-order entries, so a flush that violated ordering would
  fail loudly (regression-tested by TestFlushOverwrites).

## Read path

memtable → L0 → deeper levels, bloom filters and range skips prune
candidate files before any block is touched. SST blocks are read through
mmap and entry decoding reuses pooled buffers.

- A key deleted in newer data never reads back an older value: the
  memtable tombstone stops the level search (regression-tested).
- Full-range and plan-driven scans honor context cancellation through
  `ScanContext`.

## Corruption policy (a decision, tested by corrupt_test.go)

- WAL: replay stops at the first record failing CRC or decode; that tail
  is truncated on open and the recovery is logged. Recovered state is
  always a contiguous prefix of acknowledged writes, verified
  byte-for-byte mid-file by tests.
- SSTables: a block failing its CRC (or a bad footer) makes Get/Scan
  return ErrCorrupt rather than a silent miss. A corrupt table never lies.
- `flint verify` checks the manifest, every SST (footer, index, block
  CRCs, bloom) including orphan files, and WAL replayability, offline.

## Error taxonomy

Sentinel errors wrap through every layer; branch with errors.Is:

- ErrNotFound — key has no live value
- ErrConflict — transaction rejected on write-write conflict
- ErrClosed — operation after Close
- ErrLocked — another process holds the data directory
- ErrCorrupt — integrity check failed; reads that touch the file fail

## Concurrency and lifecycle

- File locking: one process at a time holds the data directory (ErrLocked).
- Close semantics: after Close every operation returns ErrClosed;
  iterators and transactions check too. Nothing touches unmapped memory
  after shutdown.

## On-disk format

- MANIFEST lists live files per level; format versioning gates forward
  compatibility.
- SST v2: blocked, indexed, CRC per block, bloom filter per file.

## Query layer

Key fields of a schema are prefix-encoded into keys (1-byte marker, table
name, fixed-width big-endian fields), so the LSM's sorted order IS the
index. A compiled plan is a seek range plus a residual filter:

- all key fields pinned → one exact key → a plain Get
- key bounds → bounded range seek
- no key bounds → full scan plus filter, paying decode cost honestly

Plan equivalence against brute-force filtering is tested; the memtable
flush fix above was found by those tests.

## Transactions and snapshots

Multi-key read/write transactions detect write-write conflicts and
reject the losing committer (ErrConflict) rather than retrying — a
policy, see README Status. Snapshots give consistent point-in-time
reads. There are no MVCC multi-version reads yet.

## Agent contract

- `flint -json` output shape: see llms.txt. Put/delete return
  {"ok":true,"key":...}; get returns {"found":bool,"key":...,"value":...};
  scan returns {"count":N,"entries":[...]}; stats returns levels with
  {"level","files","bytes"} plus wal_bytes, memtable_bytes, visible_seq;
  verify returns {"ok","bad","files":[{"name","kind","ok","note","error"}]}.
- Exit codes: 0 success; 1 runtime error or failed verify; 2 usage.
