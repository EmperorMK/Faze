# Faze (Rust)

<p align="center"><img src="faze-wordmark.jpg" alt="Faze" width="520"></p>

**Faze** is a high-performance, concurrent, leveled LSM-tree key/value storage engine written in **Rust**, migrated from its original Go implementation. It features ACID transactions, MVCC, Write-Ahead Logging (WAL) with crash recovery, Value Log (`vlog`) separation for large values, AES-256-GCM encryption at rest, a RESP2-compatible TCP server, and a Model Context Protocol (MCP) JSON-RPC stdio server.

---

## Architecture & Features

- **Leveled LSM-Tree Storage Engine**: Configurable levels, SSTable v1–v4 format, double-hash Bloom filters (`k=6`), and sharded LRU block caching.
- **Write-Ahead Log (WAL)**: WAL v4 with CRC32C integrity checks, group commit, buffered/unbuffered appends, and torn-tail recovery.
- **Value Log (`vlog`)**: Out-of-line payload separation (`vlog-%06d.log`) for large values exceeding the threshold, optimized with `preadv` zero-copy reads.
- **MVCC & Transactions (`Txn`)**: Optimistic concurrency control (OCC), serializable snapshots, conflict detection, and range deletion.
- **Encryption at Rest**: AES-256-GCM envelope encryption (`FZENCRT\x01`) securing data, index, bloom, and log files.
- **Servers & Utilities**:
  - `faze`: CLI utility for database management, query, and dump.
  - `faze-server`: RESP2 TCP protocol server compatible with Redis clients.
  - `faze-mcp`: Model Context Protocol (MCP) server for LLM tool integration over stdio.

---

## Installation & Building

Ensure you have [Rust](https://rust-lang.org) (stable 2021 edition or newer) installed.

```bash
# Build release binaries (faze, faze-server, faze-mcp)
cargo build --release

# Run the test suite
cargo test --release

# Run benchmarks
cargo bench
```

---

## Usage Example

```rust
use faze::{DB, Options};
use tempfile::TempDir;

fn main() -> faze::Result<()> {
    let dir = TempDir::new().unwrap();
    let db = DB::open(Options {
        dir: dir.path().to_path_buf(),
        ..Default::default()
    })?;

    db.put(b"hello", b"world")?;
    let val = db.get(b"hello")?;
    assert_eq!(val, b"world");

    db.close()
}
```

---

## Performance

Faze-rust outperforms or matches the original Go implementation across all LSM workloads, achieving sub-microsecond point gets and fast leveled compactions with zero cache flooding.

### Faze vs DragonflyDB 2.1

Head-to-head on a single-core test container: 5,000,000 keys x 100-byte values (~550 MB dataset), two rounds per engine. Faze was driven in-process through its C API; DragonflyDB ran as a local server (`--proactor_threads=1`) accessed over RESP with a pipeline depth of 64.

| Metric | Faze | DragonflyDB 2.1 |
|---|---|---|
| Bulk load | 438-446k ops/s (11.2 s) | 140-145k ops/s (35 s) |
| Memory after load | 151 MB RSS, data on disk | 701 MB RSS, all in RAM |
| Random get (5M keys) | 34-35k ops/s, p50 ~25 us | 124-128k ops/s (pipelined) |
| Full key walk x3 | 3.7-4.3 s per walk | 2.6-2.8 s per walk (SCAN) |
| Durable put | 3.8-4.0 ms, fsync per write | n/a, journal fsynced in background |

Faze loads about 3x faster on 4.6x less memory. It is a disk-backed engine: the dataset lives in SSTables on disk (621 MB) and the engine keeps a small in-RAM footprint. DragonflyDB holds the whole dataset in RAM, which is where its memory figure comes from.

DragonflyDB's pipelined reads are faster: it batches concurrent requests over the network, while faze's API is one synchronous call at a time, and its SCAN walk is slightly quicker. DragonflyDB's unpipelined read latency is dominated by the test host's loopback round trip and is not comparable to faze's in-process call latency. Durable writes are not compared: faze fsyncs every durable put, while DragonflyDB batches journal fsyncs in the background.
