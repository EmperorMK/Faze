use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crc32c::crc32c;
use parking_lot::Mutex;

use crate::core::{FazeError, Result, VLogPtr};
use crate::encrypt::{self, EncryptionConfig, FileCipher};

const FRAME_HDR_SIZE: usize = 8;
pub const MAX_FILE_BYTES: i64 = 32 << 20;

pub fn file_name(fid: u32) -> String {
    format!("vlog-{:06}.log", fid)
}

pub fn sync_dir(dir: &Path) -> Result<()> {
    let d = File::open(dir)?;
    d.sync_all()?;
    Ok(())
}

struct FileState {
    f: Arc<File>,
    fc: Option<Arc<FileCipher>>,
    hdr_len: i64,
    size: i64,
    /// Sum of plaintext value bytes in the file's full frames.
    /// Live-byte accounting counts plaintext value bytes, so this
    /// is the largest live count the file can honestly support;
    /// comparing live counts against raw file size mixes units
    /// (frame headers, encryption header, seal overhead) and
    /// leaves a residue that blocks reclamation forever.
    live_capacity: i64,
    borrows: usize,
}

struct VLogInner {
    files: HashMap<u32, FileState>,
    cur: u32,
    next_id: u32,
}

pub struct ValueLog {
    dir: PathBuf,
    max_file: i64,
    cfg: Option<Arc<EncryptionConfig>>,
    mu: Mutex<VLogInner>,
}

impl ValueLog {
    /// Post-validation byte size of every open vlog file, for open-time
    /// accounting clamps.
    pub fn file_sizes(&self) -> HashMap<u32, i64> {
        let inner = self.mu.lock();
        inner.files.iter().map(|(&fid, st)| (fid, st.size)).collect()
    }

    /// Plaintext value bytes held in full frames, per file: the
    /// unit live-byte accounting is kept in. See FileState.
    pub fn file_live_capacities(&self) -> HashMap<u32, i64> {
        let inner = self.mu.lock();
        inner
            .files
            .iter()
            .map(|(&fid, st)| (fid, st.live_capacity))
            .collect()
    }
    pub fn open(dir: &Path, cfg: Option<Arc<EncryptionConfig>>) -> Result<Self> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let s = name.to_string_lossy();
            if let Some(rest) = s.strip_prefix("vlog-").and_then(|r| r.strip_suffix(".log")) {
                let id: u32 = rest
                    .parse()
                    .map_err(|_| FazeError::Other(format!("faze: vlog: unrecognized file {}", s)))?;
                ids.push(id);
            }
        }
        ids.sort_unstable();
        let mut files = HashMap::with_capacity(ids.len());
        for &id in &ids {
            let mut st = Self::open_file(dir, id, cfg.as_deref())?;
            Self::validate(&mut st).map_err(|e| match e {
                FazeError::Corrupt(m) => FazeError::Corrupt(format!("vlog file {}: {}", id, m)),
                FazeError::Encrypted(m) => FazeError::Encrypted(format!("vlog file {}: {}", id, m)),
                FazeError::WrongKey(m) => FazeError::WrongKey(format!("vlog file {}: {}", id, m)),
                FazeError::Io(ioe) => FazeError::Other(format!("faze: vlog file {}: {}", id, ioe)),
                other => other,
            })?;
            files.insert(id, st);
        }
        let (cur, next_id) = if let Some(&last) = ids.last() {
            (last, last + 1)
        } else {
            (0, 1)
        };
        Ok(Self {
            dir: dir.to_path_buf(),
            max_file: MAX_FILE_BYTES,
            cfg,
            mu: Mutex::new(VLogInner {
                files,
                cur,
                next_id,
            }),
        })
    }

    fn open_file(dir: &Path, fid: u32, cfg: Option<&EncryptionConfig>) -> Result<FileState> {
        let path = dir.join(file_name(fid));
        let mut f = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&path)?;
        let size = f.metadata()?.len() as i64;
        let mut fc: Option<Arc<FileCipher>> = None;
        let mut hdr_len: i64 = 0;
        let mut final_size = size;
        if size > 0 {
            let mut prefix = [0u8; 16];
            if (size as usize) >= 16 {
                f.read_exact_at(&mut prefix, 0)?;
                if encrypt::is_encrypted(&prefix) {
                    let c = cfg.ok_or_else(|| {
                        FazeError::Encrypted(format!("vlog {}", path.display()))
                    })?;
                    let hl = encrypt::header_len(&prefix)?;
                    let mut hdr = vec![0u8; hl];
                    f.read_exact_at(&mut hdr, 0)?;
                    fc = Some(Arc::new(c.open_file(&hdr, encrypt::SCOPE_VLOG)?));
                    hdr_len = hl as i64;
                }
            }
        } else if let Some(c) = cfg {
            let (cipher, hdr) = c.new_file(encrypt::SCOPE_VLOG)?;
            f.write_all(&hdr)?;
            f.sync_all()?;
            hdr_len = hdr.len() as i64;
            final_size = hdr_len;
            fc = Some(Arc::new(cipher));
        }
        Ok(FileState {
            f: Arc::new(f),
            fc,
            hdr_len,
            size: final_size,
            live_capacity: 0,
            borrows: 0,
        })
    }

    fn validate(st: &mut FileState) -> Result<()> {
        let mut off = st.hdr_len;
        let mut capacity = 0i64;
        loop {
            let mut hdr = [0u8; FRAME_HDR_SIZE];
            let mut read_n = 0usize;
            while read_n < FRAME_HDR_SIZE {
                let n = st.f.read_at(&mut hdr[read_n..], (off + read_n as i64) as u64)?;
                if n == 0 {
                    break;
                }
                read_n += n;
            }
            if read_n < FRAME_HDR_SIZE {
                break;
            }
            let plen = u32::from_le_bytes(hdr[4..8].try_into().unwrap()) as i64;
            if off + FRAME_HDR_SIZE as i64 + plen > st.size {
                break;
            }
            let overhead = if st.fc.is_some() {
                (encrypt::NONCE_LEN + encrypt::TAG_LEN) as i64
            } else {
                0
            };
            capacity += (plen - overhead).max(0);
            off += FRAME_HDR_SIZE as i64 + plen;
        }
        st.live_capacity = capacity;
        if off < st.size {
            st.f.set_len(off as u64)?;
            st.f.sync_all()?;
            st.size = off;
        }
        Ok(())
    }

    pub fn append(&self, value: &[u8]) -> Result<VLogPtr> {
        // The frame length and the pointer length are both u32; an
        // encrypted frame carries the seal overhead inside its
        // length. Reject instead of truncating either field. The
        // DB write path validates earlier with the same limits;
        // this guards direct callers of this module.
        let overhead = if self.cfg.is_some() {
            encrypt::NONCE_LEN + encrypt::TAG_LEN
        } else {
            0
        };
        if value.len() > u32::MAX as usize - overhead {
            return Err(FazeError::Other(format!(
                "faze: value of {} bytes exceeds the {} byte limit for value-log storage",
                value.len(),
                u32::MAX as usize - overhead
            )));
        }
        let mut inner = self.mu.lock();
        if inner.cur == 0
            || inner
                .files
                .get(&inner.cur)
                .map(|s| s.size >= self.max_file)
                .unwrap_or(true)
        {
            self.roll_locked(&mut inner)?;
        }
        let fid = inner.cur;
        let off;
        let f_arc;
        let sealed_opt;
        {
            let st = inner.files.get(&fid).unwrap();
            off = st.size;
            f_arc = Arc::clone(&st.f);
            sealed_opt = st
                .fc
                .as_ref()
                .map(|fc| fc.seal(value, &encrypt::record_aad(off as u64)));
        }
        let payload: &[u8] = match sealed_opt.as_deref() {
            Some(s) => s,
            None => value,
        };
        let mut hdr = [0u8; FRAME_HDR_SIZE];
        hdr[0..4].copy_from_slice(&crc32c(payload).to_le_bytes());
        hdr[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        if let Err(e) = f_arc
            .write_all_at(&hdr, off as u64)
            .and_then(|_| f_arc.write_all_at(payload, off as u64 + FRAME_HDR_SIZE as u64))
            .and_then(|_| f_arc.sync_all())
        {
            let _ = f_arc.set_len(off as u64);
            let _ = f_arc.sync_all();
            return Err(FazeError::Other(format!("faze: vlog append: {}", e)));
        }
        let new_size = off + FRAME_HDR_SIZE as i64 + payload.len() as i64;
        if let Some(st) = inner.files.get_mut(&fid) {
            st.size = new_size;
            st.live_capacity += value.len() as i64;
        }
        if new_size >= self.max_file {
            let _ = self.roll_locked(&mut inner);
        }
        Ok(VLogPtr {
            fid,
            off: off as u64,
            len: value.len() as u32,
        })
    }

    fn roll_locked(&self, inner: &mut VLogInner) -> Result<()> {
        let id = inner.next_id;
        let st = Self::open_file(&self.dir, id, self.cfg.as_deref())?;
        // Sync the directory so the new file's entry is durable before any
        // WAL record pointing into it can be acknowledged.
        sync_dir(&self.dir)?;
        inner.files.insert(id, st);
        inner.cur = id;
        inner.next_id = id + 1;
        Ok(())
    }

    pub fn read(&self, p: VLogPtr) -> Result<Vec<u8>> {
        let (f, fc, file_size) = {
            let mut inner = self.mu.lock();
            let st = inner
                .files
                .get_mut(&p.fid)
                .ok_or_else(|| FazeError::Other(format!("faze: vlog: file {} is gone", p.fid)))?;
            st.borrows += 1;
            (Arc::clone(&st.f), st.fc.clone(), st.size)
        };
        let res = (|| {
            let expected = if fc.is_some() {
                (p.len as usize).saturating_add(encrypt::NONCE_LEN + encrypt::TAG_LEN)
            } else {
                p.len as usize
            };
            // A corrupt pointer must not size the allocation: the frame
            // has to fit in the bytes the file actually holds.
            let remaining = file_size
                .checked_sub(p.off as i64)
                .and_then(|r| r.checked_sub(FRAME_HDR_SIZE as i64));
            if remaining.map_or(true, |r| expected as i64 > r) {
                return Err(FazeError::Io(std::io::Error::from(
                    std::io::ErrorKind::UnexpectedEof,
                )));
            }
            let mut hdr = [0u8; FRAME_HDR_SIZE];
            let mut buf = Vec::<u8>::with_capacity(expected);
            let got = preadv_pair(
                f.as_raw_fd(),
                &mut hdr,
                buf.as_mut_ptr(),
                expected,
                p.off,
            )?;
            if got < FRAME_HDR_SIZE {
                return Err(FazeError::Io(std::io::Error::from(
                    std::io::ErrorKind::UnexpectedEof,
                )));
            }
            let want_crc = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
            let plen = u32::from_le_bytes(hdr[4..8].try_into().unwrap()) as usize;
            if (p.off as i64) + (FRAME_HDR_SIZE as i64) + (plen as i64) > file_size {
                return Err(FazeError::Io(std::io::Error::from(
                    std::io::ErrorKind::UnexpectedEof,
                )));
            }
            let got_payload = got - FRAME_HDR_SIZE;
            if got_payload >= plen {
                unsafe { buf.set_len(plen) };
            } else {
                buf.reserve(plen - buf.capacity().min(plen));
                if got_payload > 0 {
                    unsafe { buf.set_len(got_payload) };
                }
                let prev = buf.len();
                unsafe { buf.set_len(plen) };
                f.read_exact_at(
                    &mut buf[prev..],
                    p.off + FRAME_HDR_SIZE as u64 + prev as u64,
                )?;
            }
            if crc32c(&buf) != want_crc {
                return Err(FazeError::Corrupt(format!("vlog read {}@{}", p.fid, p.off)));
            }
            if let Some(cipher) = fc {
                buf = cipher.open(&buf, &encrypt::record_aad(p.off))?;
            }
            if buf.len() != p.len as usize {
                return Err(FazeError::Corrupt(format!("vlog read {}@{}", p.fid, p.off)));
            }
            Ok(buf)
        })();
        let mut inner = self.mu.lock();
        if let Some(st) = inner.files.get_mut(&p.fid) {
            st.borrows = st.borrows.saturating_sub(1);
        }
        res
    }

    pub fn active(&self) -> u32 {
        self.mu.lock().cur
    }

    pub fn files(&self) -> HashMap<u32, i64> {
        let inner = self.mu.lock();
        inner.files.iter().map(|(&id, st)| (id, st.size)).collect()
    }

    pub fn delete(&self, fid: u32) -> Result<()> {
        {
            let mut inner = self.mu.lock();
            if fid == inner.cur {
                return Err(FazeError::Other(format!(
                    "faze: vlog: refusing to delete active file {}",
                    fid
                )));
            }
            match inner.files.get(&fid) {
                None => return Ok(()),
                Some(st) if st.borrows > 0 => return Err(FazeError::Busy),
                Some(_) => {}
            }
            inner.files.remove(&fid);
        }
        let path = self.dir.join(file_name(fid));
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        sync_dir(&self.dir)
    }

    pub fn close(&self) {
        let mut inner = self.mu.lock();
        inner.files.clear();
    }
}

fn preadv_pair(
    fd: libc::c_int,
    hdr: &mut [u8; FRAME_HDR_SIZE],
    payload_ptr: *mut u8,
    payload_cap: usize,
    off: u64,
) -> std::io::Result<usize> {
    let want = FRAME_HDR_SIZE + payload_cap;
    let mut done = 0usize;
    while done < want {
        let n = if done < FRAME_HDR_SIZE {
            let h_rem = FRAME_HDR_SIZE - done;
            let mut vecs = [
                libc::iovec {
                    iov_base: unsafe { hdr.as_mut_ptr().add(done) } as *mut libc::c_void,
                    iov_len: h_rem,
                },
                libc::iovec {
                    iov_base: payload_ptr as *mut libc::c_void,
                    iov_len: payload_cap,
                },
            ];
            let cnt = if payload_cap > 0 { 2 } else { 1 };
            unsafe { libc::preadv(fd, vecs.as_mut_ptr(), cnt, (off + done as u64) as libc::off_t) }
        } else {
            let p_off = done - FRAME_HDR_SIZE;
            let p_rem = payload_cap - p_off;
            let mut v = libc::iovec {
                iov_base: unsafe { payload_ptr.add(p_off) } as *mut libc::c_void,
                iov_len: p_rem,
            };
            unsafe { libc::preadv(fd, &mut v, 1, (off + done as u64) as libc::off_t) }
        };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            break;
        }
        done += n as usize;
    }
    Ok(done)
}

/// Walk a vlog file's frame extents on disk and return the byte offset
/// where the last full frame ends. Read-only: a torn tail is reported,
/// never truncated (open's validate does that; `repair` does it with the
/// manifest rewritten alongside).
pub fn probe_file(dir: &Path, fid: u32, cfg: Option<&EncryptionConfig>) -> Result<i64> {
    Ok(probe_inner(dir, fid, cfg)?.0)
}

/// Plaintext value bytes in a vlog file's full frames: the unit
/// manifest live counts are kept in, and therefore the value they
/// may be clamped to. Read-only, same failure contract as
/// probe_file.
pub fn probe_live_capacity(dir: &Path, fid: u32, cfg: Option<&EncryptionConfig>) -> Result<i64> {
    Ok(probe_inner(dir, fid, cfg)?.1)
}

fn probe_inner(dir: &Path, fid: u32, cfg: Option<&EncryptionConfig>) -> Result<(i64, i64)> {
    let path = dir.join(file_name(fid));
    let f = OpenOptions::new().read(true).open(&path)?;
    let md = f.metadata()?;
    if !md.is_file() {
        // A directory (or device, fifo, ...) where the log should
        // be is a probe failure, not an empty file: on btrfs a
        // directory's st_size is 0, and reading it as empty would
        // let repair clamp live bytes to zero and invite GC of
        // referenced data.
        return Err(FazeError::Other(format!(
            "vlog {}: not a regular file",
            path.display()
        )));
    }
    let size = md.len() as i64;
    if size == 0 {
        return Ok((0, 0));
    }
    let mut hdr_len: i64 = 0;
    let mut encrypted = false;
    if size >= 16 {
        let mut prefix = [0u8; 16];
        f.read_exact_at(&mut prefix, 0)?;
        if encrypt::is_encrypted(&prefix) {
            let c = cfg
                .ok_or_else(|| FazeError::Encrypted(format!("vlog {}", path.display())))?;
            hdr_len = encrypt::header_len(&prefix)? as i64;
            // Validate the key against the header, not just its
            // presence: repair must fail on a wrong key instead of
            // treating the file as probed. Derivation is cached per
            // salt on the config, so this costs one KDF per store.
            let mut hdr = vec![0u8; hdr_len as usize];
            f.read_exact_at(&mut hdr, 0)?;
            c.open_file(&hdr, encrypt::SCOPE_VLOG)?;
            encrypted = true;
        }
    }
    let mut off = hdr_len;
    let mut capacity = 0i64;
    loop {
        let mut hdr = [0u8; FRAME_HDR_SIZE];
        let mut read_n = 0usize;
        while read_n < FRAME_HDR_SIZE {
            let n = f.read_at(&mut hdr[read_n..], (off + read_n as i64) as u64)?;
            if n == 0 {
                break;
            }
            read_n += n;
        }
        if read_n < FRAME_HDR_SIZE {
            break;
        }
        let plen = u32::from_le_bytes(hdr[4..8].try_into().unwrap()) as i64;
        if off + FRAME_HDR_SIZE as i64 + plen > size {
            break;
        }
        let overhead = if encrypted {
            (encrypt::NONCE_LEN + encrypt::TAG_LEN) as i64
        } else {
            0
        };
        capacity += (plen - overhead).max(0);
        off += FRAME_HDR_SIZE as i64 + plen;
    }
    Ok((off, capacity))
}
