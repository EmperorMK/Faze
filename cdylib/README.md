# faze-cdylib

C ABI wrapper over the faze crate, for embedding faze-rust from languages that
cannot link Rust directly (Go via cgo, Python via ctypes, ...).

Benchmarked against in-process Go faze on 5M keys x 100B values through a Go
cgo driver: bulk load ~10% faster, full keys walk ~35% faster with about half
the memory, random reads tie at scale (both I/O-bound), durable puts tie
(fsync-bound). cgo call overhead measured at ~50ns per call.

## Build

    cd cdylib
    cargo build --release

Produces `target/release/libfaze_cdylib.so` (`.dylib` / `.dll` elsewhere).
`.cargo/config.toml` sets `-C target-cpu=native`; drop it for portable builds.

## API

| function | meaning |
|---|---|
| `fz_open(dir, no_sync, memtable_mb)` | open a DB; returns handle or NULL |
| `fz_put(db, key, klen, val, vlen)` | 0 ok, -2 engine error, -3 panic |
| `fz_get(db, key, klen, out, cap)` | value length (>0), 0 missing, negative error |
| `fz_keys_collect(db, out_len)` | u64 count then u32 length + bytes per key; free with fz_free |
| `fz_free(ptr, len)` | free a buffer returned by fz_keys_collect |
| `fz_close(db)` | flush + close; 0 ok |
| `fz_noop()` | FFI overhead baseline |

All functions are panic-safe (catch_unwind at the boundary).

## Go/cgo usage

    /*
    #cgo LDFLAGS: -L<cdylib>/target/release -lfaze_cdylib -Wl,-rpath,<cdylib>/target/release
    #include <stdint.h>
    void* fz_open(const char* dir, int no_sync, int memtable_mb);
    int   fz_put(void* db, const uint8_t* key, size_t klen, const uint8_t* val, size_t vlen);
    long  fz_get(void* db, const uint8_t* key, size_t klen, uint8_t* out, size_t cap);
    uint8_t* fz_keys_collect(void* db, size_t* out_len);
    void  fz_free(void* p, size_t len);
    int   fz_close(void* db);
    void  fz_noop(void);
    */
    import "C"
