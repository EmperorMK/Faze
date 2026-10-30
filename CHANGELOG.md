# Changelog

## v0.1.0 (2026-10-30)

First tagged release.

- LSM key/value engine: memtables, tiered SSTables (bloom filters, mmap reads), CRC-checked blocks
- Write-ahead log with group-commit write queue and configurable group-commit window
- Transactions with write-write conflict detection, snapshots, backup/restore, file locking
- Crash recovery: checksummed WAL replay, dir-fsync on file creation
- CLI: put/get/delete/scan/stats/backup/restore/bench/demo
