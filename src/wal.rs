use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crc32c::crc32c;
use parking_lot::{Condvar, Mutex};

use crate::core::{Entry, EntryRef, FazeError, Result};
use crate::encrypt::{self, EncryptionConfig, FileCipher};

const HEADER_SIZE: usize = 8;
const WAL_V4_FLAG: u32 = 1 << 31;
const WAL_STREAM_THRESHOLD: usize = 4 << 20;

#[derive(Clone, Debug, Default)]
pub struct Record {
    pub seq: u64,
    pub entries: Vec<Entry>,
}

pub struct RecordRef<'a> {
    pub seq: u64,
    pub entries: &'a [EntryRef<'a>],
}

fn clone_err(e: &FazeError) -> FazeError {
    match e {
        FazeError::Io(ioe) => FazeError::Io(io::Error::new(ioe.kind(), ioe.to_string())),
        FazeError::NotFound => FazeError::NotFound,
        FazeError::Conflict => FazeError::Conflict,
        FazeError::Closed => FazeError::Closed,
        FazeError::Busy => FazeError::Busy,
        FazeError::Locked(s) => FazeError::Locked(s.clone()),
        FazeError::Corrupt(s) => FazeError::Corrupt(s.clone()),
        FazeError::Format(s) => FazeError::Format(s.clone()),
        FazeError::Encrypted(s) => FazeError::Encrypted(s.clone()),
        FazeError::WrongKey(s) => FazeError::WrongKey(s.clone()),
        FazeError::Other(s) => FazeError::Other(s.clone()),
    }
}

#[inline]
fn fdatasync(f: &File) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    let rc = unsafe { libc::fsync(f.as_raw_fd()) };
    #[cfg(not(target_os = "macos"))]
    let rc = unsafe { libc::fdatasync(f.as_raw_fd()) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn transient_err(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(libc::ENOSPC) | Some(libc::EDQUOT) | Some(libc::ENFILE) | Some(libc::EMFILE)
    )
}

pub fn segment_path(dir: &Path) -> PathBuf {
    dir.join("wal.log")
}

pub fn wal_size(path: &Path) -> i64 {
    fs::metadata(path).map(|m| m.len() as i64).unwrap_or(0)
}

pub fn truncate_to(path: &Path, good_size: i64) -> Result<()> {
    let f = OpenOptions::new().write(true).open(path)?;
    f.set_len(good_size as u64)?;
    // Sync so a crash cannot resurrect the truncated tail.
    f.sync_all()?;
    Ok(())
}

struct SyncWaiter {
    res: Mutex<Option<Result<()>>>,
    cv: Condvar,
}

impl SyncWaiter {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            res: Mutex::new(None),
            cv: Condvar::new(),
        })
    }

    fn complete(&self, r: Result<()>) {
        let mut g = self.res.lock();
        *g = Some(r);
        self.cv.notify_one();
    }

    fn wait(&self) -> Result<()> {
        let mut g = self.res.lock();
        while g.is_none() {
            self.cv.wait(&mut g);
        }
        g.take().unwrap()
    }
}

struct WalBufState {
    buf: Vec<u8>,
    spare: Vec<u8>,
    size: i64,
    flush_at: i64,
    max_buf: usize,
    gc_delay: Duration,
    werr: Option<FazeError>,
    encbuf: Vec<u8>,
    q: Vec<Arc<SyncWaiter>>,
    stop: bool,
}

impl WalBufState {
    fn retain_cap(&self) -> usize {
        let mut rc = 256 << 10;
        if self.flush_at > 0 {
            let c = (self.flush_at as usize) * 2;
            if c > rc {
                rc = c;
            }
        }
        rc
    }
}

struct WalShared {
    mu: Mutex<WalBufState>,
    wake_cv: Condvar,
    lead_mu: Mutex<File>,
    sync: bool,
    enc: Option<FileCipher>,
    hdr: Vec<u8>,
    group_scratch: Mutex<Vec<Arc<SyncWaiter>>>,
}

pub struct WAL {
    shared: Arc<WalShared>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for WAL {
    fn drop(&mut self) {
        if self.worker.lock().is_some() {
            let _ = self.close_internal();
        }
    }
}

impl WAL {
    pub fn open(path: &Path, sync: bool, cfg: Option<&EncryptionConfig>) -> Result<Self> {
        let mut f = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .append(true)
            .open(path)?;
        let mut size = f.metadata()?.len() as i64;
        let mut enc: Option<FileCipher> = None;
        let mut hdr = Vec::new();
        if size > 0 {
            if size >= 16 {
                let mut prefix = [0u8; 16];
                use std::os::unix::fs::FileExt;
                f.read_exact_at(&mut prefix, 0)?;
                if encrypt::is_encrypted(&prefix) {
                    let c = cfg.ok_or_else(|| {
                        FazeError::Encrypted(format!("wal {}", path.display()))
                    })?;
                    let hl = encrypt::header_len(&prefix)?;
                    hdr = vec![0u8; hl];
                    f.read_exact_at(&mut hdr, 0)?;
                    enc = Some(c.open_file(&hdr, encrypt::SCOPE_WAL)?);
                }
            }
        } else if let Some(c) = cfg {
            let (fc, h) = c.new_file(encrypt::SCOPE_WAL)?;
            f.write_all(&h)?;
            f.sync_all()?;
            size = h.len() as i64;
            enc = Some(fc);
            hdr = h;
        }

        let flush_at = if !sync { 1 << 20 } else { 0 };
        let shared = Arc::new(WalShared {
            mu: Mutex::new(WalBufState {
                buf: Vec::with_capacity(64 << 10),
                spare: Vec::with_capacity(64 << 10),
                size,
                flush_at,
                max_buf: 4 << 20,
                gc_delay: Duration::ZERO,
                werr: None,
                encbuf: Vec::new(),
                q: Vec::new(),
                stop: false,
            }),
            wake_cv: Condvar::new(),
            lead_mu: Mutex::new(f),
            sync,
            enc,
            hdr,
            group_scratch: Mutex::new(Vec::new()),
        });

        let w_shared = Arc::clone(&shared);
        let worker = thread::Builder::new()
            .name("faze-wal-sync".into())
            .spawn(move || sync_loop(w_shared))
            .map_err(|e| FazeError::Other(format!("wal spawn sync thread: {}", e)))?;

        Ok(Self {
            shared,
            worker: Mutex::new(Some(worker)),
        })
    }

    pub fn encrypted(&self) -> bool {
        self.shared.enc.is_some()
    }

    pub fn size(&self) -> i64 {
        self.shared.mu.lock().size
    }

    pub fn set_flush_threshold(&self, n: i64) {
        let mut st = self.shared.mu.lock();
        if n > 0 && n * 2 > st.max_buf as i64 {
            st.max_buf = (n * 2) as usize;
        }
        st.flush_at = n;
    }

    pub fn set_group_commit_delay(&self, d: Duration) {
        self.shared.mu.lock().gc_delay = d;
    }

    pub fn append(&self, rec: RecordRef<'_>) -> Result<()> {
        if rec.entries.is_empty() {
            return Ok(());
        }
        // Reject anything that would truncate a u32 length field
        // or exceed the replay payload cap, before writing a byte.
        // The DB write path validates earlier; this guards direct
        // callers of this module. Stored values here are already
        // inline bytes or 16 byte value-log pointers.
        let encrypted = self.shared.enc.is_some();
        let mut payload = 0usize;
        for e in rec.entries {
            payload += crate::core::validate_entry_lengths(
                e.key.len(),
                e.value.len(),
                e.kind,
                false,
                encrypted,
            )?;
        }
        crate::core::validate_record_lengths(rec.entries.len(), payload, encrypted)?;
        let plen = wal_payload_len(rec.entries);
        let streamed = self.shared.enc.is_none() && plen >= WAL_STREAM_THRESHOLD;

        let wake = {
            let mut st = self.shared.mu.lock();
            if let Some(ref e) = st.werr {
                return Err(clone_err(e));
            }
            if st.buf.len() >= st.max_buf {
                drop(st);
                cycle(&self.shared)?;
                st = self.shared.mu.lock();
                if let Some(ref e) = st.werr {
                    return Err(clone_err(e));
                }
            }
            if streamed {
                drop(st);
                self.append_streamed(&rec, plen)?;
                false
            } else {
                append_locked(&mut st, &self.shared.enc, &rec)?;
                if !self.shared.sync {
                    st.flush_at <= 0 || (st.buf.len() as i64) >= st.flush_at
                } else {
                    false
                }
            }
        };

        if !self.shared.sync {
            if wake {
                self.shared.wake_cv.notify_one();
            }
            return Ok(());
        }
        commit_wait(&self.shared)
    }

    fn append_streamed(&self, rec: &RecordRef<'_>, plen: usize) -> Result<()> {
        let mut f = self.shared.lead_mu.lock();
        do_cycle(&self.shared, &mut f, false)?;
        let disk = {
            let st = self.shared.mu.lock();
            st.size - (st.buf.len() as i64)
        };

        // Pass 1: checksum in place
        let mut crc = crc32c(&rec.seq.to_le_bytes());
        let count_flag = WAL_V4_FLAG | (rec.entries.len() as u32);
        crc = crc32c::crc32c_append(crc, &count_flag.to_le_bytes());
        for e in rec.entries {
            let mut head = Vec::with_capacity(9 + e.key.len());
            head.push(e.kind);
            head.extend_from_slice(&(e.key.len() as u32).to_le_bytes());
            head.extend_from_slice(e.key);
            head.extend_from_slice(&(e.value.len() as u32).to_le_bytes());
            crc = crc32c::crc32c_append(crc, &head);
            crc = crc32c::crc32c_append(crc, e.value);
            crc = crc32c::crc32c_append(crc, &(e.write_time as u64).to_le_bytes());
        }

        // Pass 2: write straight to disk
        let mut hdr = [0u8; 8];
        hdr[0..4].copy_from_slice(&crc.to_le_bytes());
        hdr[4..8].copy_from_slice(&(plen as u32).to_le_bytes());
        if let Err(err) = f.write_all(&hdr) {
            return stream_failed(&self.shared, &mut f, disk, err);
        }
        let mut seq_flag = [0u8; 12];
        seq_flag[0..8].copy_from_slice(&rec.seq.to_le_bytes());
        seq_flag[8..12].copy_from_slice(&count_flag.to_le_bytes());
        if let Err(err) = f.write_all(&seq_flag) {
            return stream_failed(&self.shared, &mut f, disk, err);
        }
        for e in rec.entries {
            let mut head = Vec::with_capacity(9 + e.key.len());
            head.push(e.kind);
            head.extend_from_slice(&(e.key.len() as u32).to_le_bytes());
            head.extend_from_slice(e.key);
            head.extend_from_slice(&(e.value.len() as u32).to_le_bytes());
            if let Err(err) = f.write_all(&head) {
                return stream_failed(&self.shared, &mut f, disk, err);
            }
            if !e.value.is_empty() {
                if let Err(err) = f.write_all(e.value) {
                    return stream_failed(&self.shared, &mut f, disk, err);
                }
            }
            if let Err(err) = f.write_all(&(e.write_time as u64).to_le_bytes()) {
                return stream_failed(&self.shared, &mut f, disk, err);
            }
        }
        let mut st = self.shared.mu.lock();
        st.size += (HEADER_SIZE + plen) as i64;
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        commit_wait(&self.shared)
    }

    pub fn truncate_empty(&self) -> Result<()> {
        let mut f = self.shared.lead_mu.lock();
        {
            let mut st = self.shared.mu.lock();
            st.buf.clear();
            st.spare.clear();
            st.size = 0;
            st.werr = None;
        }
        f.set_len(0)?;
        if self.shared.enc.is_some() && !self.shared.hdr.is_empty() {
            f.write_all(&self.shared.hdr)?;
            let mut st = self.shared.mu.lock();
            st.size = self.shared.hdr.len() as i64;
        }
        f.seek(SeekFrom::Start(0))?;
        f.sync_all()?;
        Ok(())
    }

    pub fn close(&self) -> Result<()> {
        self.close_internal()
    }

    fn close_internal(&self) -> Result<()> {
        let jh = {
            let mut w = self.worker.lock();
            w.take()
        };
        let Some(jh) = jh else {
            return Ok(());
        };
        let mut err = commit_wait(&self.shared);
        {
            let mut st = self.shared.mu.lock();
            st.stop = true;
        }
        self.shared.wake_cv.notify_all();
        let _ = jh.join();
        let st = self.shared.mu.lock();
        if err.is_ok() {
            if let Some(ref e) = st.werr {
                err = Err(clone_err(e));
            }
        }
        drop(st);
        let f = self.shared.lead_mu.lock();
        let _ = f.sync_data();
        err
    }
}

fn wal_payload_len(entries: &[EntryRef<'_>]) -> usize {
    let mut n = 12usize;
    for e in entries {
        n += 17 + e.key.len() + e.value.len();
    }
    n
}

fn append_locked(
    st: &mut WalBufState,
    enc: &Option<FileCipher>,
    rec: &RecordRef<'_>,
) -> Result<()> {
    if let Some(fc) = enc {
        st.encbuf.clear();
        st.encbuf.extend_from_slice(&rec.seq.to_le_bytes());
        let nf = WAL_V4_FLAG | (rec.entries.len() as u32);
        st.encbuf.extend_from_slice(&nf.to_le_bytes());
        for e in rec.entries {
            st.encbuf.push(e.kind);
            st.encbuf
                .extend_from_slice(&(e.key.len() as u32).to_le_bytes());
            st.encbuf.extend_from_slice(e.key);
            st.encbuf
                .extend_from_slice(&(e.value.len() as u32).to_le_bytes());
            st.encbuf.extend_from_slice(e.value);
            st.encbuf
                .extend_from_slice(&(e.write_time as u64).to_le_bytes());
        }
        let off = st.size as u64;
        let start = st.buf.len();
        st.buf.extend_from_slice(&[0u8; HEADER_SIZE]);
        let aad = encrypt::record_aad(off);
        let blen = fc.seal_append(&st.encbuf, &aad, &mut st.buf) as u32;
        let crc = crc32c(&st.buf[start + HEADER_SIZE..]);
        st.buf[start..start + 4].copy_from_slice(&crc.to_le_bytes());
        st.buf[start + 4..start + 8].copy_from_slice(&blen.to_le_bytes());
        st.size += (st.buf.len() - start) as i64;
        let rcap = st.retain_cap();
        if st.encbuf.capacity() > rcap {
            st.encbuf = Vec::new();
        }
        return Ok(());
    }

    let start = st.buf.len();
    st.buf.extend_from_slice(&[0u8; HEADER_SIZE]);
    st.buf.extend_from_slice(&rec.seq.to_le_bytes());
    let nf = WAL_V4_FLAG | (rec.entries.len() as u32);
    st.buf.extend_from_slice(&nf.to_le_bytes());
    for e in rec.entries {
        st.buf.push(e.kind);
        st.buf.extend_from_slice(&(e.key.len() as u32).to_le_bytes());
        st.buf.extend_from_slice(e.key);
        st.buf
            .extend_from_slice(&(e.value.len() as u32).to_le_bytes());
        st.buf.extend_from_slice(e.value);
        st.buf
            .extend_from_slice(&(e.write_time as u64).to_le_bytes());
    }
    let payload = &st.buf[start + HEADER_SIZE..];
    let crc = crc32c(payload);
    let plen = payload.len() as u32;
    st.buf[start..start + 4].copy_from_slice(&crc.to_le_bytes());
    st.buf[start + 4..start + 8].copy_from_slice(&plen.to_le_bytes());
    st.size += (st.buf.len() - start) as i64;
    Ok(())
}

fn sync_loop(shared: Arc<WalShared>) {
    loop {
        {
            let mut st = shared.mu.lock();
            if st.stop {
                return;
            }
            if st.q.is_empty() && st.buf.is_empty() {
                shared.wake_cv.wait_for(&mut st, Duration::from_millis(50));
                if st.stop {
                    return;
                }
            }
        }
        let _ = cycle(&shared);
    }
}

fn cycle(shared: &Arc<WalShared>) -> Result<()> {
    let mut f = shared.lead_mu.lock();
    do_cycle(shared, &mut f, false)
}

fn do_cycle(shared: &Arc<WalShared>, f: &mut File, force: bool) -> Result<()> {
    let mut group = shared.group_scratch.lock();
    group.clear();
    let (pend, disk, mut werr, gc_delay) = {
        let mut st = shared.mu.lock();
        if !st.q.is_empty() {
            group.extend(st.q.drain(..));
        }
        let mut pend = std::mem::take(&mut st.spare);
        pend.clear();
        std::mem::swap(&mut pend, &mut st.buf);
        let retain = st.retain_cap();
        let pend_too_big = pend.len() > st.max_buf || pend.capacity() > retain;
        let disk = st.size - (pend.len() as i64);
        let werr = st.werr.as_ref().map(clone_err);
        let gc_delay = st.gc_delay;
        if pend_too_big {
            st.spare = Vec::new();
        }
        (pend, disk, werr, gc_delay)
    };

    let mut sticky = false;
    if werr.is_none() && !pend.is_empty() {
        if let Err(ioe) = f.write_all(&pend) {
            sticky = !recover_tail(shared, f, disk) || !transient_err(&ioe);
            werr = Some(FazeError::Io(ioe));
        }
    }
    // Return pend buffer as spare if within cap
    {
        let mut st = shared.mu.lock();
        let retain = st.retain_cap();
        if pend.capacity() <= retain && st.spare.capacity() < pend.capacity() {
            st.spare = pend;
            st.spare.clear();
        }
    }

    if werr.is_none() && !gc_delay.is_zero() && !group.is_empty() {
        thread::sleep(gc_delay);
        let (pend2, disk2) = {
            let mut st = shared.mu.lock();
            if !st.q.is_empty() {
                group.extend(st.q.drain(..));
            }
            let mut p2 = std::mem::take(&mut st.spare);
            p2.clear();
            std::mem::swap(&mut p2, &mut st.buf);
            let disk2 = st.size - (p2.len() as i64);
            (p2, disk2)
        };
        if !pend2.is_empty() {
            if let Err(ioe) = f.write_all(&pend2) {
                sticky = !recover_tail(shared, f, disk2) || !transient_err(&ioe);
                werr = Some(FazeError::Io(ioe));
            }
        }
        let mut st = shared.mu.lock();
        let retain = st.retain_cap();
        if pend2.capacity() <= retain && st.spare.capacity() < pend2.capacity() {
            st.spare = pend2;
            st.spare.clear();
        }
    }

    if werr.is_none() && (!group.is_empty() || force) {
        if let Err(ioe) = fdatasync(f) {
            sticky = !transient_err(&ioe);
            werr = Some(FazeError::Io(ioe));
        }
    }

    if let Some(ref e) = werr {
        if sticky {
            let mut st = shared.mu.lock();
            if st.werr.is_none() {
                st.werr = Some(clone_err(e));
            }
        }
    }

    for r in group.drain(..) {
        match werr {
            None => r.complete(Ok(())),
            Some(ref e) => r.complete(Err(clone_err(e))),
        }
    }

    match werr {
        None => Ok(()),
        Some(e) => Err(e),
    }
}

fn recover_tail(shared: &Arc<WalShared>, f: &mut File, disk: i64) -> bool {
    if f.set_len(disk as u64).is_err() {
        return false;
    }
    let mut st = shared.mu.lock();
    st.size = disk;
    true
}

fn stream_failed(
    shared: &Arc<WalShared>,
    f: &mut File,
    disk: i64,
    err: io::Error,
) -> Result<()> {
    let sticky = !recover_tail(shared, f, disk) || !transient_err(&err);
    let ferr = FazeError::Io(err);
    if sticky {
        let mut st = shared.mu.lock();
        if st.werr.is_none() {
            st.werr = Some(clone_err(&ferr));
        }
    }
    Err(ferr)
}

fn commit_wait(shared: &Arc<WalShared>) -> Result<()> {
    if let Some(mut f) = shared.lead_mu.try_lock() {
        return do_cycle(shared, &mut f, true);
    }
    let waiter = SyncWaiter::new();
    {
        let mut st = shared.mu.lock();
        st.q.push(Arc::clone(&waiter));
    }
    shared.wake_cv.notify_one();
    waiter.wait()?;
    let st = shared.mu.lock();
    match st.werr {
        Some(ref e) => Err(clone_err(e)),
        None => Ok(()),
    }
}

pub fn replay_each<F>(
    path: &Path,
    cfg: Option<&EncryptionConfig>,
    mut fn_cb: F,
) -> Result<i64>
where
    F: FnMut(Record) -> Result<()>,
{
    let f = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    let mut fc: Option<FileCipher> = None;
    let mut off: i64 = 0;
    let mut good_size: i64 = 0;
    let mut file_size = f.metadata().map(|m| m.len() as i64).unwrap_or(0);
    if file_size >= 16 {
        use std::os::unix::fs::FileExt;
        let mut prefix = [0u8; 16];
        if f.read_exact_at(&mut prefix, 0).is_ok() && encrypt::is_encrypted(&prefix) {
            let c = cfg.ok_or_else(|| {
                FazeError::Encrypted(format!("wal {}", path.display()))
            })?;
            let hl = encrypt::header_len(&prefix)?;
            let mut hdr = vec![0u8; hl];
            f.read_exact_at(&mut hdr, 0)?;
            fc = Some(c.open_file(&hdr, encrypt::SCOPE_WAL).map_err(|e| match e {
                FazeError::WrongKey(m) => FazeError::WrongKey(format!("wal {}: {}", path.display(), m)),
                FazeError::Encrypted(m) => FazeError::Encrypted(format!("wal {}: {}", path.display(), m)),
                other => other,
            })?);
            off = hl as i64;
            good_size = off;
        }
    }
    let mut r = BufReader::with_capacity(64 << 10, f);
    if off > 0 {
        r.seek(SeekFrom::Start(off as u64))?;
    }
    let mut buf: Vec<u8> = Vec::new();
    let mut plain_buf: Vec<u8> = Vec::new();
    let mut decoded = 0usize;
    loop {
        let mut hdr = [0u8; HEADER_SIZE];
        match r.read_exact(&mut hdr) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(good_size),
            Err(e) => return Err(e.into()),
        }
        let want = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
        let length = u32::from_le_bytes(hdr[4..8].try_into().unwrap()) as usize;
        if length == 0 || length > (1 << 30) {
            return Ok(good_size);
        }
        // A corrupt length header must not size the allocation: the
        // record has to fit in the bytes the file actually holds, or
        // it is a torn/corrupt tail by the replay policy. Re-stat
        // once before giving up in case the file grew after the
        // initial metadata read.
        if (length as i64) > file_size - off - HEADER_SIZE as i64 {
            file_size = r.get_ref().metadata().map(|m| m.len() as i64).unwrap_or(file_size);
            if (length as i64) > file_size - off - HEADER_SIZE as i64 {
                return Ok(good_size);
            }
        }
        buf.resize(length, 0);
        match r.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(good_size),
            Err(_) => return Ok(good_size),
        }
        if crc32c(&buf) != want {
            return Ok(good_size);
        }
        let data: &[u8] = if let Some(ref cipher) = fc {
            match cipher.open_into(&buf, &encrypt::record_aad(off as u64), &mut plain_buf) {
                Ok(()) => &plain_buf,
                Err(e) => {
                    if decoded == 0 {
                        return Err(match e {
                            FazeError::Encrypted(m) => FazeError::Encrypted(format!(
                                "wal {} first record: {}",
                                path.display(),
                                m
                            )),
                            FazeError::Corrupt(m) => FazeError::Corrupt(format!(
                                "wal {} first record: {}",
                                path.display(),
                                m
                            )),
                            other => other,
                        });
                    }
                    return Ok(good_size);
                }
            }
        } else {
            &buf
        };
        let rec = match decode_record(data) {
            Ok(rec) => rec,
            Err(_) => return Ok(good_size),
        };
        fn_cb(rec)?;
        decoded += 1;
        off += (HEADER_SIZE + length) as i64;
        good_size += (HEADER_SIZE + length) as i64;
    }
}

pub fn replay(path: &Path, cfg: Option<&EncryptionConfig>) -> Result<(Vec<Record>, i64)> {
    let mut recs = Vec::new();
    let good = replay_each(path, cfg, |rec| {
        recs.push(rec);
        Ok(())
    })?;
    Ok((recs, good))
}

fn decode_record(mut p: &[u8]) -> std::result::Result<Record, ()> {
    if p.len() < 12 {
        return Err(());
    }
    let seq = u64::from_le_bytes(p[0..8].try_into().unwrap());
    let mut n = u32::from_le_bytes(p[8..12].try_into().unwrap());
    let v4 = (n & WAL_V4_FLAG) != 0;
    n &= !WAL_V4_FLAG;
    p = &p[12..];
    if n as usize > p.len() / 9 {
        return Err(());
    }
    let mut entries = Vec::with_capacity(n as usize);
    for _ in 0..n {
        if p.len() < 9 {
            return Err(());
        }
        let kind = p[0];
        let klen = u32::from_le_bytes(p[1..5].try_into().unwrap()) as usize;
        p = &p[5..];
        if p.len() < klen + 4 {
            return Err(());
        }
        let key = p[..klen].to_vec();
        p = &p[klen..];
        let vlen = u32::from_le_bytes(p[0..4].try_into().unwrap()) as usize;
        p = &p[4..];
        if p.len() < vlen {
            return Err(());
        }
        let value = p[..vlen].to_vec();
        p = &p[vlen..];
        let mut write_time = 0i64;
        if v4 {
            if p.len() < 8 {
                return Err(());
            }
            write_time = u64::from_le_bytes(p[0..8].try_into().unwrap()) as i64;
            p = &p[8..];
        }
        entries.push(Entry {
            key,
            value,
            seq,
            kind,
            write_time,
        });
    }
    Ok(Record { seq, entries })
}
