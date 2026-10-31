# faze architecture

The invariants, stated explicitly. Everything here is enforced by tests;
where a behavior is a policy decision it is labeled as one.

## Layout

```
cmd/faze/        CLI, verify, bench, demo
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
- `faze verify` checks the manifest, every SST (footer, index, block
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
- SST v3: blocked, indexed, CRC per block, bloom filter per file,
  optional per-file encryption (footer flags + encrypt-header offset).
  v1/v2 files still read.

## Encryption at rest

A decision, tested by internal/db/encrypt_test.go and internal/encrypt:

- The engine seals every file it writes (WAL, SST, manifest) with
  AES-256-GCM under a random per-file data key; the data key is wrapped
  by the master key in the file's header (magic FZENCRT, format version,
  keyID, wrapped key). The master key exists only in process memory
  (Options.Encryption; CLI -keyfile / FAZE_MASTER_KEY).
- Each sealed unit binds its identity into the AEAD's additional data:
  record offset in the WAL, block kind and offset in the SST, scope tag
  per file kind. Ciphertext moved between files or positions fails
  authentication; a wrong key fails as ErrWrongKey, a missing key as
  ErrEncrypted.
- Sealing sits on the write path below the framing CRCs: the WAL keeps
  its [crc][len] record layout over the ciphertext, SSTs keep per-block
  CRCs over ciphertext, so existing integrity checks still run and the
  corruption policy (clean prefix, loud ErrCorrupt) is unchanged.
- Plaintext is never rewritten behind your back: legacy/plaintext files
  open fine under a key and stay plaintext until a flush, compaction or
  manifest write replaces them; a database written encrypted refuses to
  open without the key.
- Backups copy bytes and therefore carry their source's encryption; the
  backup manifest is sealed with the same key.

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

- `faze -json` output shape: see llms.txt. Put/delete return
  {"ok":true,"key":...}; get returns {"found":bool,"key":...,"value":...};
  scan returns {"count":N,"entries":[...]}; stats returns levels with
  {"level","files","bytes"} plus wal_bytes, memtable_bytes, visible_seq;
  verify returns {"ok","bad","files":[{"name","kind","ok","note","error"}]}.
- Exit codes: 0 success; 1 runtime error or failed verify; 2 usage.
