use std::ffi::{c_char, CStr};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::slice;

use std::sync::Arc;

use faze::{DB, EncryptionConfig, Options};

#[no_mangle]
pub extern "C" fn fz_open(dir: *const c_char, no_sync: i32, memtable_mb: i32) -> *mut DB {
    let r = catch_unwind(AssertUnwindSafe(|| unsafe {
        let d = CStr::from_ptr(dir).to_string_lossy().into_owned();
        let opts = Options {
            dir: PathBuf::from(d),
            no_sync: no_sync != 0,
            memtable_size: (memtable_mb.max(0) as i64) << 20,
            ..Default::default()
        };
        DB::open(opts)
    }));
    match r {
        Ok(Ok(db)) => Box::into_raw(Box::new(db)),
        _ => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn fz_put(db: *mut DB, key: *const u8, klen: usize, val: *const u8, vlen: usize) -> i32 {
    let r = catch_unwind(AssertUnwindSafe(|| unsafe {
        (*db).put(slice::from_raw_parts(key, klen), slice::from_raw_parts(val, vlen))
    }));
    match r { Ok(Ok(())) => 0, Ok(Err(_)) => -2, Err(_) => -3 }
}

#[no_mangle]
pub extern "C" fn fz_get(db: *mut DB, key: *const u8, klen: usize, out: *mut u8, cap: usize) -> isize {
    let r = catch_unwind(AssertUnwindSafe(|| unsafe {
        (*db).get(slice::from_raw_parts(key, klen))
    }));
    match r {
        Ok(Ok(v)) => {
            let n = v.len().min(cap);
            unsafe { std::ptr::copy_nonoverlapping(v.as_ptr(), out, n) };
            v.len() as isize
        }
        Ok(Err(_)) => -2,
        Err(_) => -3,
    }
}

#[no_mangle]
pub extern "C" fn fz_keys_collect(db: *mut DB, out_len: *mut usize) -> *mut u8 {
    let r = catch_unwind(AssertUnwindSafe(|| unsafe { (*db).keys(None, None) }));
    match r {
        Ok(Ok(keys)) => {
            let mut buf: Vec<u8> = Vec::with_capacity(8 + keys.iter().map(|k| 4 + k.len()).sum::<usize>());
            buf.extend_from_slice(&(keys.len() as u64).to_le_bytes());
            for k in &keys {
                buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
                buf.extend_from_slice(k);
            }
            let len = buf.len();
            let p = Box::into_raw(buf.into_boxed_slice()) as *mut u8;
            unsafe { *out_len = len; }
            p
        }
        _ => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn fz_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() {
        unsafe { drop(Box::from_raw(slice::from_raw_parts_mut(ptr, len) as *mut [u8])); }
    }
}

#[no_mangle]
pub extern "C" fn fz_flush(db: *mut DB) -> i32 {
    // Runtime WAL checkpoint: flush every memtable to SSTs, then truncate
    // wal.log to zero, no restart needed.
    let r = catch_unwind(AssertUnwindSafe(|| unsafe { (*db).flush() }));
    match r { Ok(Ok(())) => 0, Ok(Err(_)) => -2, Err(_) => -3 }
}

#[no_mangle]
pub extern "C" fn fz_close(db: *mut DB) -> i32 {
    let r = catch_unwind(AssertUnwindSafe(|| unsafe { (*db).close() }));
    match r { Ok(Ok(())) => 0, Ok(Err(_)) => -2, Err(_) => -3 }
}

#[no_mangle]
#[no_mangle]
pub extern "C" fn fz_delete(db: *mut DB, key: *const u8, klen: usize) -> i32 {
    let r = catch_unwind(AssertUnwindSafe(|| unsafe {
        (*db).delete(slice::from_raw_parts(key, klen))
    }));
    match r { Ok(Ok(())) => 0, Ok(Err(_)) => -2, Err(_) => -3 }
}

#[no_mangle]
pub extern "C" fn fz_keys_range(
    db: *mut DB,
    start: *const u8,
    slen: usize,
    end: *const u8,
    elen: usize,
    out_len: *mut usize,
) -> *mut u8 {
    let r = catch_unwind(AssertUnwindSafe(|| unsafe {
        // NULL or empty bound = unbounded on that side, like fz_keys_collect.
        let s = if start.is_null() || slen == 0 { None } else { Some(slice::from_raw_parts(start, slen)) };
        let e = if end.is_null() || elen == 0 { None } else { Some(slice::from_raw_parts(end, elen)) };
        (*db).keys(s, e)
    }));
    match r {
        Ok(Ok(keys)) => {
            let mut buf: Vec<u8> = Vec::with_capacity(8 + keys.iter().map(|k| 4 + k.len()).sum::<usize>());
            buf.extend_from_slice(&(keys.len() as u64).to_le_bytes());
            for k in &keys {
                buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
                buf.extend_from_slice(k);
            }
            let len = buf.len();
            let p = Box::into_raw(buf.into_boxed_slice()) as *mut u8;
            unsafe { *out_len = len; }
            p
        }
        _ => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn fz_open_keyed(
    dir: *const c_char,
    no_sync: i32,
    memtable_mb: i32,
    key: *const u8,
    klen: usize,
) -> *mut DB {
    let r = catch_unwind(AssertUnwindSafe(|| unsafe {
        let d = CStr::from_ptr(dir).to_string_lossy().into_owned();
        // NULL or empty key = unencrypted open, same as fz_open.
        let encryption = if key.is_null() || klen == 0 {
            None
        } else {
            match EncryptionConfig::new(slice::from_raw_parts(key, klen)) {
                Ok(cfg) => Some(Arc::new(cfg)),
                Err(_) => return Err(()),
            }
        };
        let opts = Options {
            dir: PathBuf::from(d),
            no_sync: no_sync != 0,
            memtable_size: (memtable_mb.max(0) as i64) << 20,
            encryption,
            ..Default::default()
        };
        DB::open(opts).map_err(|_| ())
    }));
    match r {
        Ok(Ok(db)) => Box::into_raw(Box::new(db)),
        _ => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn fz_noop() {}
