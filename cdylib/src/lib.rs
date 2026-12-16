//! C ABI wrapper over the faze crate.
//!
//! Error codes returned by the int-returning functions (and, as
//! negative values, by fz_get):
//!   0    success (fz_get: length of the value, 0 for empty)
//!  -1    invalid argument: a null handle, a null pointer with a
//!        nonzero length, a null out_len, a null or empty dir
//!  -2    other engine error
//!  -3    a panic was caught at the boundary
//!  -4    key not found (fz_get)
//!  -5    database closed
//!  -6    data directory locked by another process
//!  -7    corrupt data
//!  -8    unsupported data format
//!  -9    data is encrypted, key required
//! -10    wrong encryption key
//! -11    value log busy
//! -12    transaction conflict
//! -13    I/O error
//!
//! Null pointers are checked everywhere and reported as -1 (or a
//! null return from the pointer-returning functions) instead of
//! being dereferenced. A null data pointer with length 0 is an
//! empty key or value and is accepted. fz_get with a null out and
//! cap 0 is a length query: nothing is copied and the value length
//! is returned. What cannot be checked remains the caller's
//! contract: pointers must be valid for the stated length, a
//! handle must come from fz_open/fz_open_keyed and not be used
//! after fz_close/fz_destroy, and fz_free must be given the exact
//! pointer and length a keys call returned.
//!
//! fz_close (alias fz_destroy) closes the database and reclaims
//! the handle allocation; the handle is invalid afterwards and
//! must not be closed twice.

use std::ffi::{c_char, CStr};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::slice;
use std::sync::Arc;

use faze::{DB, EncryptionConfig, FazeError, Options};

const ERR_INVALID: i32 = -1;
const ERR_OTHER: i32 = -2;
const ERR_PANIC: i32 = -3;

fn err_code(e: &FazeError) -> i32 {
    match e {
        FazeError::NotFound => -4,
        FazeError::Closed => -5,
        FazeError::Locked(_) => -6,
        FazeError::Corrupt(_) => -7,
        FazeError::Format(_) => -8,
        FazeError::Encrypted(_) => -9,
        FazeError::WrongKey(_) => -10,
        FazeError::Busy => -11,
        FazeError::Conflict => -12,
        FazeError::Io(_) => -13,
        FazeError::Other(_) => ERR_OTHER,
    }
}

/// Borrow a caller buffer. Null with length 0 is an empty slice;
/// null with a nonzero length is an invalid argument.
unsafe fn bytes<'a>(ptr: *const u8, len: usize) -> Option<&'a [u8]> {
    if ptr.is_null() {
        if len == 0 {
            Some(&[])
        } else {
            None
        }
    } else {
        Some(slice::from_raw_parts(ptr, len))
    }
}

/// The dir argument as a path, byte-exact on Unix so a non-UTF8
/// directory name opens the directory the caller named instead of
/// a lossy-mangled different one. Null or empty is invalid. On
/// non-Unix platforms a non-UTF8 dir is rejected.
unsafe fn dir_path(dir: *const c_char) -> Option<PathBuf> {
    if dir.is_null() {
        return None;
    }
    let raw = CStr::from_ptr(dir).to_bytes();
    if raw.is_empty() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        Some(PathBuf::from(std::ffi::OsStr::from_bytes(raw)))
    }
    #[cfg(not(unix))]
    {
        std::str::from_utf8(raw).ok().map(PathBuf::from)
    }
}

fn open_db(dir: PathBuf, no_sync: i32, memtable_mb: i32, encryption: Option<Arc<EncryptionConfig>>) -> *mut DB {
    let opts = Options {
        dir,
        no_sync: no_sync != 0,
        memtable_size: (memtable_mb.max(0) as i64) << 20,
        encryption,
        ..Default::default()
    };
    match DB::open(opts) {
        Ok(db) => Box::into_raw(Box::new(db)),
        Err(_) => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn fz_open(dir: *const c_char, no_sync: i32, memtable_mb: i32) -> *mut DB {
    let r = catch_unwind(AssertUnwindSafe(|| unsafe {
        dir_path(dir).map(|d| open_db(d, no_sync, memtable_mb, None))
    }));
    match r {
        Ok(Some(p)) => p,
        _ => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn fz_put(db: *mut DB, key: *const u8, klen: usize, val: *const u8, vlen: usize) -> i32 {
    if db.is_null() {
        return ERR_INVALID;
    }
    let (Some(key), Some(val)) = (unsafe { bytes(key, klen) }, unsafe { bytes(val, vlen) }) else {
        return ERR_INVALID;
    };
    let r = catch_unwind(AssertUnwindSafe(|| unsafe { (*db).put(key, val) }));
    match r {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => err_code(&e),
        Err(_) => ERR_PANIC,
    }
}

#[no_mangle]
pub extern "C" fn fz_get(db: *mut DB, key: *const u8, klen: usize, out: *mut u8, cap: usize) -> isize {
    if db.is_null() || (out.is_null() && cap > 0) {
        return ERR_INVALID as isize;
    }
    let Some(key) = (unsafe { bytes(key, klen) }) else {
        return ERR_INVALID as isize;
    };
    let r = catch_unwind(AssertUnwindSafe(|| unsafe { (*db).get(key) }));
    match r {
        Ok(Ok(v)) => {
            let n = v.len().min(cap);
            if n > 0 {
                unsafe { std::ptr::copy_nonoverlapping(v.as_ptr(), out, n) };
            }
            v.len() as isize
        }
        Ok(Err(e)) => err_code(&e) as isize,
        Err(_) => ERR_PANIC as isize,
    }
}

fn keys_buffer(keys: Vec<Vec<u8>>, out_len: *mut usize) -> *mut u8 {
    let mut buf: Vec<u8> = Vec::with_capacity(8 + keys.iter().map(|k| 4 + k.len()).sum::<usize>());
    buf.extend_from_slice(&(keys.len() as u64).to_le_bytes());
    for k in &keys {
        buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
        buf.extend_from_slice(k);
    }
    let len = buf.len();
    let p = Box::into_raw(buf.into_boxed_slice()) as *mut u8;
    unsafe { *out_len = len };
    p
}

#[no_mangle]
pub extern "C" fn fz_keys_collect(db: *mut DB, out_len: *mut usize) -> *mut u8 {
    if db.is_null() || out_len.is_null() {
        return std::ptr::null_mut();
    }
    let r = catch_unwind(AssertUnwindSafe(|| unsafe { (*db).keys(None, None) }));
    match r {
        Ok(Ok(keys)) => keys_buffer(keys, out_len),
        _ => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn fz_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() && len > 0 {
        unsafe { drop(Box::from_raw(slice::from_raw_parts_mut(ptr, len) as *mut [u8])) };
    }
}

#[no_mangle]
pub extern "C" fn fz_flush(db: *mut DB) -> i32 {
    if db.is_null() {
        return ERR_INVALID;
    }
    // Runtime WAL checkpoint: flush every memtable to SSTs, then truncate
    // wal.log to zero, no restart needed.
    let r = catch_unwind(AssertUnwindSafe(|| unsafe { (*db).flush() }));
    match r {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => err_code(&e),
        Err(_) => ERR_PANIC,
    }
}

/// Close the database and reclaim the handle allocation. The
/// handle must not be used or closed again afterwards. A null
/// handle is an invalid argument, not a no-op, so a double close
/// through a nulled-out pointer is caught.
#[no_mangle]
pub extern "C" fn fz_close(db: *mut DB) -> i32 {
    if db.is_null() {
        return ERR_INVALID;
    }
    let r = catch_unwind(AssertUnwindSafe(|| {
        // Reclaim the Box first so the allocation is freed even if
        // close itself errors or panics.
        let handle = unsafe { Box::from_raw(db) };
        let res = handle.close();
        drop(handle);
        res
    }));
    match r {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => err_code(&e),
        Err(_) => ERR_PANIC,
    }
}

/// Alias of fz_close under the destroy name: close plus reclaim.
#[no_mangle]
pub extern "C" fn fz_destroy(db: *mut DB) -> i32 {
    fz_close(db)
}

#[no_mangle]
pub extern "C" fn fz_delete(db: *mut DB, key: *const u8, klen: usize) -> i32 {
    if db.is_null() {
        return ERR_INVALID;
    }
    let Some(key) = (unsafe { bytes(key, klen) }) else {
        return ERR_INVALID;
    };
    let r = catch_unwind(AssertUnwindSafe(|| unsafe { (*db).delete(key) }));
    match r {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => err_code(&e),
        Err(_) => ERR_PANIC,
    }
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
    if db.is_null() || out_len.is_null() {
        return std::ptr::null_mut();
    }
    // NULL or empty bound = unbounded on that side, like fz_keys_collect.
    let bound = |ptr: *const u8, len: usize| -> Option<Option<&[u8]>> {
        if ptr.is_null() && len == 0 {
            Some(None)
        } else {
            unsafe { bytes(ptr, len) }.map(|b| if b.is_empty() { None } else { Some(b) })
        }
    };
    let (Some(start), Some(end)) = (bound(start, slen), bound(end, elen)) else {
        return std::ptr::null_mut();
    };
    let r = catch_unwind(AssertUnwindSafe(|| unsafe { (*db).keys(start, end) }));
    match r {
        Ok(Ok(keys)) => keys_buffer(keys, out_len),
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
        let d = dir_path(dir)?;
        // NULL or empty key = unencrypted open, same as fz_open.
        let encryption = if key.is_null() && klen == 0 {
            None
        } else {
            let material = bytes(key, klen)?;
            if material.is_empty() {
                None
            } else {
                match EncryptionConfig::new(material) {
                    Ok(cfg) => Some(Arc::new(cfg)),
                    Err(_) => return None,
                }
            }
        };
        Some(open_db(d, no_sync, memtable_mb, encryption))
    }));
    match r {
        Ok(Some(p)) => p,
        _ => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "C" fn fz_noop() {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;
    use std::path::Path;

    fn temp_dir(tag: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!("faze-cdylib-{}-{}", tag, std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        p
    }

    fn cdir(p: &Path) -> CString {
        CString::new(p.to_str().unwrap()).unwrap()
    }

    #[test]
    fn null_arguments_are_errors_not_ub() {
        let dir = temp_dir("nulls");
        let cd = cdir(&dir);
        assert!(fz_open(std::ptr::null(), 1, 0).is_null());
        assert!(fz_open(CString::new("").unwrap().as_ptr(), 1, 0).is_null());
        assert!(fz_open_keyed(std::ptr::null(), 1, 0, b"12345678".as_ptr(), 8).is_null());
        // Null key pointer with a nonzero length is invalid, not empty.
        assert!(fz_open_keyed(cd.as_ptr(), 1, 0, std::ptr::null(), 8).is_null());

        let db = fz_open(cd.as_ptr(), 1, 0);
        assert!(!db.is_null());
        assert_eq!(fz_put(std::ptr::null_mut(), b"k".as_ptr(), 1, b"v".as_ptr(), 1), -1);
        assert_eq!(fz_put(db, std::ptr::null(), 1, b"v".as_ptr(), 1), -1);
        assert_eq!(fz_put(db, b"k".as_ptr(), 1, std::ptr::null(), 1), -1);
        assert_eq!(fz_delete(std::ptr::null_mut(), b"k".as_ptr(), 1), -1);
        assert_eq!(fz_delete(db, std::ptr::null(), 1), -1);
        assert_eq!(fz_flush(std::ptr::null_mut()), -1);
        assert_eq!(fz_close(std::ptr::null_mut()), -1);
        assert_eq!(fz_destroy(std::ptr::null_mut()), -1);
        let mut out = [0u8; 8];
        assert_eq!(fz_get(std::ptr::null_mut(), b"k".as_ptr(), 1, out.as_mut_ptr(), 8), -1);
        assert_eq!(fz_get(db, std::ptr::null(), 1, out.as_mut_ptr(), 8), -1);
        assert_eq!(fz_get(db, b"k".as_ptr(), 1, std::ptr::null_mut(), 8), -1);
        let mut len = 0usize;
        assert!(fz_keys_collect(std::ptr::null_mut(), &mut len).is_null());
        assert!(fz_keys_collect(db, std::ptr::null_mut()).is_null());
        assert!(fz_keys_range(std::ptr::null_mut(), std::ptr::null(), 0, std::ptr::null(), 0, &mut len).is_null());
        assert!(fz_keys_range(db, std::ptr::null(), 3, std::ptr::null(), 0, &mut len).is_null());
        assert!(fz_keys_range(db, std::ptr::null(), 0, std::ptr::null(), 0, std::ptr::null_mut()).is_null());
        fz_free(std::ptr::null_mut(), 0);
        fz_free(std::ptr::null_mut(), 16);
        assert_eq!(fz_close(db), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn error_kinds_have_distinct_codes() {
        let dir = temp_dir("codes");
        let cd = cdir(&dir);
        let db = fz_open(cd.as_ptr(), 1, 0);
        assert!(!db.is_null());
        let mut out = [0u8; 16];
        // Missing key is -4, distinct from generic -2 and invalid -1.
        assert_eq!(fz_get(db, b"absent".as_ptr(), 6, out.as_mut_ptr(), 16), -4);
        // Empty value reads back as length 0, not an error.
        assert_eq!(fz_put(db, b"empty".as_ptr(), 5, std::ptr::null(), 0), 0);
        assert_eq!(fz_get(db, b"empty".as_ptr(), 5, out.as_mut_ptr(), 16), 0);
        assert_eq!(fz_put(db, b"k".as_ptr(), 1, b"value".as_ptr(), 5), 0);
        // Length query with null out and cap 0.
        assert_eq!(fz_get(db, b"k".as_ptr(), 1, std::ptr::null_mut(), 0), 5);
        assert_eq!(fz_get(db, b"k".as_ptr(), 1, out.as_mut_ptr(), 16), 5);
        assert_eq!(&out[..5], b"value");
        // Truncating copy still reports the full length.
        assert_eq!(fz_get(db, b"k".as_ptr(), 1, out.as_mut_ptr(), 2), 5);
        assert_eq!(&out[..2], b"va");
        assert_eq!(fz_delete(db, b"k".as_ptr(), 1), 0);
        assert_eq!(fz_get(db, b"k".as_ptr(), 1, out.as_mut_ptr(), 16), -4);
        assert_eq!(fz_flush(db), 0);
        assert_eq!(fz_destroy(db), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn keys_collect_and_range_round_trip() {
        let dir = temp_dir("keys");
        let cd = cdir(&dir);
        let db = fz_open(cd.as_ptr(), 1, 0);
        assert!(!db.is_null());
        for k in [b"a".as_slice(), b"b".as_slice(), b"c".as_slice()] {
            assert_eq!(fz_put(db, k.as_ptr(), k.len(), b"v".as_ptr(), 1), 0);
        }
        let mut len = 0usize;
        let p = fz_keys_collect(db, &mut len);
        assert!(!p.is_null() && len > 8);
        let buf = unsafe { slice::from_raw_parts(p, len) }.to_vec();
        fz_free(p, len);
        assert_eq!(u64::from_le_bytes(buf[0..8].try_into().unwrap()), 3);
        let mut len2 = 0usize;
        let p2 = fz_keys_range(db, b"b".as_ptr(), 1, b"c".as_ptr(), 1, &mut len2);
        assert!(!p2.is_null());
        let buf2 = unsafe { slice::from_raw_parts(p2, len2) }.to_vec();
        fz_free(p2, len2);
        assert_eq!(u64::from_le_bytes(buf2[0..8].try_into().unwrap()), 1);
        assert_eq!(&buf2[12..13], b"b");
        assert_eq!(fz_close(db), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn open_close_cycles_reclaim_and_reopen() {
        let dir = temp_dir("cycles");
        let cd = cdir(&dir);
        for i in 0..20 {
            let db = fz_open(cd.as_ptr(), 1, 0);
            assert!(!db.is_null(), "cycle {}", i);
            assert_eq!(fz_put(db, b"k".as_ptr(), 1, b"v".as_ptr(), 1), 0);
            assert_eq!(fz_close(db), 0);
        }
        let db = fz_open(cd.as_ptr(), 1, 0);
        let mut out = [0u8; 4];
        assert_eq!(fz_get(db, b"k".as_ptr(), 1, out.as_mut_ptr(), 4), 1);
        assert_eq!(fz_close(db), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_dir_opens_the_named_directory() {
        use std::os::unix::ffi::OsStrExt;
        let mut base = temp_dir("nonutf8");
        base.push(std::ffi::OsStr::from_bytes(b"dir-\xff\xfe"));
        let _ = std::fs::remove_dir_all(base.parent().unwrap());
        let mut cbytes = base.as_os_str().as_bytes().to_vec();
        cbytes.push(0);
        let db = fz_open(cbytes.as_ptr() as *const c_char, 1, 0);
        assert!(!db.is_null(), "non-UTF8 dir must open byte-exactly");
        assert_eq!(fz_put(db, b"k".as_ptr(), 1, b"v".as_ptr(), 1), 0);
        assert_eq!(fz_close(db), 0);
        assert!(base.exists(), "the byte-exact directory was created");
        // The lossy-mangled name must not have been created instead.
        let mangled = base.parent().unwrap().join("dir-\u{fffd}\u{fffd}");
        assert!(!mangled.exists());
        let _ = std::fs::remove_dir_all(base.parent().unwrap());
    }

    #[test]
    fn keyed_open_round_trip_and_wrong_key_fails() {
        let dir = temp_dir("keyed");
        let cd = cdir(&dir);
        let db = fz_open_keyed(cd.as_ptr(), 1, 0, b"correct horse battery".as_ptr(), 21);
        assert!(!db.is_null());
        assert_eq!(fz_put(db, b"k".as_ptr(), 1, b"v".as_ptr(), 1), 0);
        assert_eq!(fz_close(db), 0);
        let db = fz_open_keyed(cd.as_ptr(), 1, 0, b"correct horse battery".as_ptr(), 21);
        assert!(!db.is_null());
        let mut out = [0u8; 4];
        assert_eq!(fz_get(db, b"k".as_ptr(), 1, out.as_mut_ptr(), 4), 1);
        assert_eq!(fz_close(db), 0);
        assert!(fz_open_keyed(cd.as_ptr(), 1, 0, b"wrong key material!".as_ptr(), 19).is_null());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
