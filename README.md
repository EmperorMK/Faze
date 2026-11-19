# Faze (Rust)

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
