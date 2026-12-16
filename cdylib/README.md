# faze-cdylib

C ABI wrapper over the faze crate, for embedding faze from languages that
cannot link Rust directly (Go via cgo, Python via ctypes, ...).

Benchmarked against in-process Go faze on 5M keys x 100B values through a Go
cgo driver: bulk load ~10% faster, full keys walk ~35% faster with about half
the memory, random reads tie at scale (both I/O-bound), durable puts tie
(fsync-bound). cgo call overhead measured at ~50ns per call.

## Build

    cd cdylib
    cargo build --release

Produces `target/release/libfaze_cdylib.so` (`.dylib` / `.dll` elsewhere).
The repo-root `.cargo/config.toml` sets `-C target-cpu=native`; drop it
for portable builds.

## API

| function | meaning |
|---|---|
| `fz_open(dir, no_sync, memtable_mb)` | open a DB; returns handle or NULL |
| `fz_put(db, key, klen, val, vlen)` | 0 ok, -2 engine error, -3 panic |
| `fz_get(db, key, klen, out, cap)` | value length (>0), 0 for an empty value, negative error when the key is missing or deleted (-2) |
| `fz_keys_collect(db, out_len)` | u64 count then u32 length + bytes per key; free with fz_free |
| `fz_delete(db, key, klen)` | 0 ok, -2 engine error, -3 panic |
| `fz_keys_range(db, start, slen, end, elen, out_len)` | ranged keys, half-open [start, end) (end exclusive); NULL or empty bound = unbounded on that side; same u64 count + u32 length + bytes shape as fz_keys_collect; free with fz_free |
| `fz_open_keyed(dir, no_sync, memtable_mb, key, klen)` | open with at-rest encryption; `key` is raw key material (>= 8 bytes, AES-256-GCM); NULL or empty key = unencrypted open, same as fz_open |
| `fz_flush(db)` | checkpoint: flush memtables to SSTs and truncate the WAL; 0 ok |
| `fz_free(ptr, len)` | free a buffer returned by fz_keys_collect or fz_keys_range |
| `fz_close(db)` | flush + close; 0 ok. Do not use the handle afterwards |
| `fz_noop()` | FFI overhead baseline |

Panics are caught at the boundary (catch_unwind), but callers must
still pass valid, non-null pointers: a null `dir`, handle, key, value,
or `out_len` is undefined behavior, not an error return. Known
limitation: `fz_close` does not yet reclaim the handle allocation, so
repeated open/close cycles leak a small amount per cycle.

## Go/cgo usage

    /*
    #cgo LDFLAGS: -L<cdylib>/target/release -lfaze_cdylib -Wl,-rpath,<cdylib>/target/release
    #include <stdint.h>
    void* fz_open(const char* dir, int no_sync, int memtable_mb);
    int   fz_put(void* db, const uint8_t* key, size_t klen, const uint8_t* val, size_t vlen);
    long  fz_get(void* db, const uint8_t* key, size_t klen, uint8_t* out, size_t cap);
    uint8_t* fz_keys_collect(void* db, size_t* out_len);
    void  fz_free(void* p, size_t len);
    int   fz_delete(void* db, const uint8_t* key, size_t klen);
    uint8_t* fz_keys_range(void* db, const uint8_t* start, size_t slen, const uint8_t* end, size_t elen, size_t* out_len);
    void* fz_open_keyed(const char* dir, int no_sync, int memtable_mb, const uint8_t* key, size_t klen);
    int   fz_flush(void* db);
    int   fz_close(void* db);
    void  fz_noop(void);
    */
    import "C"
