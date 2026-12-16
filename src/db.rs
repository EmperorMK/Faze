use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering as AtomOrd};
use std::sync::{Arc, Once, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::{Condvar, Mutex, RwLock};
use rustc_hash::FxHashMap;

use crate::core::{Entry, FazeError, Result, VLogPtr, KIND_PUT, KIND_TOMB, KIND_VPUT};
use crate::encrypt::EncryptionConfig;
use crate::iter::{MergeIter, MergeSource, SourceIter, SstIterSource};
use crate::iterator::DbIterator;
use crate::manifest::{read_manifest, Manifest};
use crate::memtable::{Memtable, OwnedMemIter};
use crate::retention::RetentionRule;
use crate::snapshot::Snapshot;
use crate::sst::{Cache, Reader};
use crate::streams::STREAM_MARKER_FILE;
use crate::txn::Txn;
use crate::vlog::ValueLog;
use crate::wal::{self, WAL};

pub const FLUSH_BACKLOG_LIMIT: usize = 2;
const READER_RETIRED: u64 = 1u64 << 63;

pub type LoggerFn = Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Clone)]
pub struct Options {
    pub dir: PathBuf,
    pub memtable_size: i64,
    pub no_sync: bool,
    pub group_commit_delay: Duration,
    pub logger: Option<LoggerFn>,
    pub wal_buffer_kb: i64,
    pub block_size: usize,
    pub l0_trigger: usize,
    pub level_ratio: usize,
    pub max_level: usize,
    pub sst_max_size: i64,
    pub encryption: Option<Arc<EncryptionConfig>>,
    pub retention: Vec<RetentionRule>,
    pub retention_interval: Duration,
    pub max_batch_entries: usize,
    pub max_compaction_passes: usize,
    pub reader_cache_bytes: i64,
    pub block_cache_bytes: i64,
    pub max_open_readers: i64,
    pub stream_turns: isize,
    /// `Some(Duration::ZERO)` uses default (30 days), `None` disables stream max age.
    pub stream_max_age: Option<Duration>,
    pub memory_limit_bytes: i64,
    pub value_log_threshold: i64,
    /// WAL auto-checkpoint threshold in bytes. When wal.log passes this size the
    /// engine flushes every memtable to SSTs and truncates the WAL to zero
    /// without a restart. 0 uses the default (32 MiB); negative disables it.
    pub wal_checkpoint_bytes: i64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            dir: PathBuf::new(),
            memtable_size: 0,
            no_sync: false,
            group_commit_delay: Duration::ZERO,
            logger: None,
            wal_buffer_kb: 0,
            block_size: 0,
            l0_trigger: 0,
            level_ratio: 0,
            max_level: 0,
            sst_max_size: 0,
            encryption: None,
            retention: Vec::new(),
            retention_interval: Duration::ZERO,
            max_batch_entries: 0,
            max_compaction_passes: 0,
            reader_cache_bytes: 0,
            block_cache_bytes: 0,
            max_open_readers: 0,
            stream_turns: 0,
            stream_max_age: Some(Duration::ZERO),
            memory_limit_bytes: 0,
            value_log_threshold: 0,
            wal_checkpoint_bytes: 0,
        }
    }
}

impl Options {
    pub fn fill(&mut self) {
        if self.memtable_size <= 0 {
            self.memtable_size = 2 << 20;
        }
        if self.block_size <= 0 {
            self.block_size = 4096;
        }
        if self.l0_trigger <= 0 {
            self.l0_trigger = 4;
        }
        if self.level_ratio <= 0 {
            self.level_ratio = 4;
        }
        if self.max_level <= 0 {
            self.max_level = 5;
        }
        if self.sst_max_size <= 0 {
            self.sst_max_size = 16 << 20;
        }
        if self.retention_interval.is_zero() {
            self.retention_interval = Duration::from_secs(5 * 60);
        }
        if self.stream_turns == 0 {
            self.stream_turns = 200;
        }
        if let Some(ref mut d) = self.stream_max_age {
            if d.is_zero() {
                *d = Duration::from_secs(30 * 24 * 3600);
            }
        }
        if self.memory_limit_bytes < 0 {
            self.memory_limit_bytes = 0;
        }
        if self.block_cache_bytes == 0 {
            self.block_cache_bytes = 2 << 20;
        }
        if self.max_open_readers == 0 {
            self.max_open_readers = 64;
        }
        if self.value_log_threshold == 0 {
            self.value_log_threshold = 4 << 20;
        }
        if self.wal_checkpoint_bytes == 0 {
            self.wal_checkpoint_bytes = 32 << 20;
        }
        if self.max_batch_entries == 0 {
            self.max_batch_entries = 10000;
        }
        if self.max_compaction_passes == 0 {
            self.max_compaction_passes = 8;
        }
        if self.reader_cache_bytes <= 0 {
            self.reader_cache_bytes = 4 << 20;
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct LevelStat {
    pub level: usize,
    pub files: usize,
    pub bytes: i64,
}

#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub levels: Vec<LevelStat>,
    pub wal_bytes: i64,
    pub memtable_bytes: i64,
    pub visible_seq: u64,
    pub l0_files: usize,
    pub compact_pending: usize,
    pub oldest_snapshot_seq: u64,
    pub tombstones: i64,
    pub tombstone_bytes: i64,
    pub vlog_files: usize,
    pub vlog_bytes: i64,
    /// Cumulative background flush failures since open.
    pub flush_failures: u64,
    /// Cumulative background compaction failures since open.
    pub compaction_failures: u64,
    /// Most recent flush failure not yet followed by a successful
    /// flush or checkpoint. `Some` means flushing is currently
    /// stalled or backing off; the data is still in the WAL and
    /// memtables, but L0 will grow until this clears.
    pub last_flush_error: Option<String>,
    /// Most recent compaction failure not yet followed by a
    /// successful compaction pass. `Some` means compaction is
    /// currently stalled or backing off (for example a corrupt SST
    /// it cannot merge) and L0 will grow until this clears.
    pub last_compaction_error: Option<String>,
}

impl fmt::Display for Stats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "visible_seq={} memtable={}B wal={}B l0_files={} compact_pending={} oldest_snapshot_seq={} tombstones={} tombstone_bytes={}",
            self.visible_seq,
            self.memtable_bytes,
            self.wal_bytes,
            self.l0_files,
            self.compact_pending,
            self.oldest_snapshot_seq,
            self.tombstones,
            self.tombstone_bytes
        )?;
        for l in &self.levels {
            writeln!(f, "  L{}: {} files, {} bytes", l.level, l.files, l.bytes)?;
        }
        if self.flush_failures > 0 || self.compaction_failures > 0 {
            writeln!(
                f,
                "  flush_failures={} compaction_failures={}",
                self.flush_failures, self.compaction_failures
            )?;
        }
        if let Some(ref e) = self.last_flush_error {
            writeln!(f, "  last_flush_error={}", e)?;
        }
        if let Some(ref e) = self.last_compaction_error {
            writeln!(f, "  last_compaction_error={}", e)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct LevelFile {
    pub(crate) name: String,
    pub(crate) first: Vec<u8>,
    pub(crate) last: Vec<u8>,
}

pub(crate) struct LevelView {
    pub(crate) gen: i64,
    pub(crate) files: Vec<LevelFile>,
}

pub(crate) struct ReaderEntry {
    pub(crate) r: Arc<Reader>,
    db: Arc<DbInner>,
    refs: AtomicU64,
    last_use: AtomicI64,
    close_once: Once,
}

impl ReaderEntry {
    pub(crate) fn close_if_retired(&self) {
        self.close_once.call_once(|| {
            self.r.close();
        });
    }

    pub(crate) fn mark_retired_and_check(&self) -> bool {
        let prev = self.refs.fetch_add(READER_RETIRED, AtomOrd::AcqRel);
        prev == 0
    }
}

pub struct ReaderGuard {
    entry: Arc<ReaderEntry>,
}

impl ReaderGuard {
    #[inline]
    pub fn reader(&self) -> &Arc<Reader> {
        &self.entry.r
    }
}

impl Drop for ReaderGuard {
    fn drop(&mut self) {
        let prev = self.entry.refs.fetch_sub(1, AtomOrd::AcqRel);
        let n = prev - 1;
        if n == READER_RETIRED {
            self.entry.close_if_retired();
            return;
        }
        if n == 0
            && self.entry.db.opts.max_open_readers > 0
            && self.entry.db.reader_count.load(AtomOrd::Relaxed)
                > self.entry.db.opts.max_open_readers
        {
            let mut pool = self.entry.db.readers.write();
            self.entry.db.evict_readers_locked(&mut pool);
        }
    }
}

pub(crate) struct DbState {
    pub(crate) mem: Arc<Memtable>,
    pub(crate) imms: Vec<Arc<Memtable>>,
    pub(crate) levels: Vec<Vec<String>>,
    pub(crate) manifest: Manifest,
    pub(crate) vlog_live: Option<HashMap<u32, i64>>,
    pub(crate) mem_vlog_ref: i64,
}

pub(crate) struct CommitState {
    pub(crate) conflicts: FxHashMap<Box<[u8]>, u64>,
    pub(crate) conflict_max_seq: u64,
    pub(crate) prune_min_snap: u64,
    pub(crate) prune_next_len: usize,
    pub(crate) conflict_peak: usize,
}

pub(crate) struct Signal {
    pub(crate) mu: Mutex<bool>, // (pending or stop)
    pub(crate) cv: Condvar,
}

impl Signal {
    pub(crate) fn new() -> Self {
        Self {
            mu: Mutex::new(false),
            cv: Condvar::new(),
        }
    }

    pub(crate) fn notify(&self) {
        let mut g = self.mu.lock();
        *g = true;
        self.cv.notify_one();
    }

    pub(crate) fn wake_all(&self) {
        let _g = self.mu.lock();
        self.cv.notify_all();
    }
}

/// Background flush/compaction failure state. Failures used to be
/// swallowed (an eprintln at best) while the loops retried hot, so a
/// corrupt SST could stall compaction with L0 growing and no signal
/// an operator could see. Now every failure is counted, the latest
/// is kept for Stats until a success clears it, and retries back
/// off exponentially instead of spinning.
pub(crate) struct BgState {
    pub(crate) flush_failures: u64,
    pub(crate) compaction_failures: u64,
    pub(crate) last_flush_error: Option<String>,
    pub(crate) last_compaction_error: Option<String>,
    pub(crate) flush_backoff: Duration,
    pub(crate) compaction_backoff: Duration,
    pub(crate) flush_retry_at: Option<Instant>,
    pub(crate) compaction_retry_at: Option<Instant>,
}

impl BgState {
    pub(crate) fn new() -> Self {
        Self {
            flush_failures: 0,
            compaction_failures: 0,
            last_flush_error: None,
            last_compaction_error: None,
            flush_backoff: Duration::ZERO,
            compaction_backoff: Duration::ZERO,
            flush_retry_at: None,
            compaction_retry_at: None,
        }
    }
}

pub(crate) const BG_BACKOFF_MIN: Duration = Duration::from_millis(50);
pub(crate) const BG_BACKOFF_MAX: Duration = Duration::from_secs(30);

pub(crate) fn next_backoff(cur: Duration) -> Duration {
    if cur.is_zero() {
        BG_BACKOFF_MIN
    } else {
        (cur * 2).min(BG_BACKOFF_MAX)
    }
}

pub(crate) struct DbInner {
    pub(crate) weak_self: Weak<DbInner>,
    pub(crate) opts: Options,
    pub(crate) mu: RwLock<DbState>,
    pub(crate) sorted_views: Vec<RwLock<Option<Arc<LevelView>>>>,
    pub(crate) sorted_gen: Vec<AtomicI64>,
    pub(crate) readers: RwLock<FxHashMap<String, Arc<ReaderEntry>>>,
    pub(crate) reader_count: AtomicI64,
    pub(crate) block_cache: Option<Arc<Cache>>,
    pub(crate) reader_clock: AtomicI64,
    pub(crate) enc: Option<Arc<EncryptionConfig>>,
    pub(crate) lock_file: Mutex<Option<File>>,
    pub(crate) wal: RwLock<Option<Arc<WAL>>>,

    pub(crate) seq: AtomicU64,
    pub(crate) visible_seq: AtomicU64,
    /// Sequence numbers that completed ahead of the visible watermark
    /// (a lower seq is still in flight). Drained as the gap closes; empty
    /// in the common in-order case. See DbInner::complete_seq.
    pub(crate) visible_done: Mutex<BTreeSet<u64>>,
    pub(crate) commit_mu: Mutex<CommitState>,
    pub(crate) applying: AtomicI64,
    pub(crate) compact_lock: Mutex<()>,
    pub(crate) file_id: AtomicU64,
    pub(crate) snap_mu: Mutex<Vec<(u64, u64)>>,
    pub(crate) next_snap_id: AtomicU64,

    pub(crate) stream_seen: AtomicBool,
    pub(crate) vlog: Option<Arc<ValueLog>>,
    pub(crate) flush_mu: Mutex<()>,

    /// Write barrier for WAL truncation: writers hold the read guard across
    /// (WAL append, memtable insert); a checkpoint takes the write guard, so a
    /// truncation can never drop a record that has not landed in a memtable.
    pub(crate) ckpt_mu: RwLock<()>,
    pub(crate) ckpt_wanted: AtomicBool,
    /// Lock-free running estimate of wal.log's size, fed by the write path and
    /// reset after a truncation. The flush thread consults it to fire
    /// checkpoints without a mutex hit per write.
    pub(crate) wal_bytes_est: AtomicI64,

    pub(crate) bg: Mutex<BgState>,
    pub(crate) flush_sig: Signal,
    pub(crate) compact_sig: Signal,
    pub(crate) sweep_sig: Signal,
    pub(crate) stop_workers: AtomicBool,
    pub(crate) closed: AtomicBool,
}

struct Workers {
    sweep_jh: Option<JoinHandle<()>>,
    flush_jh: Option<JoinHandle<()>>,
    compact_jh: Option<JoinHandle<()>>,
}

fn clone_faze_err(e: &FazeError) -> FazeError {
    match e {
        FazeError::NotFound => FazeError::NotFound,
        FazeError::Conflict => FazeError::Conflict,
        FazeError::Closed => FazeError::Closed,
        FazeError::Busy => FazeError::Busy,
        FazeError::Locked(s) => FazeError::Locked(s.clone()),
        FazeError::Corrupt(s) => FazeError::Corrupt(s.clone()),
        FazeError::Format(s) => FazeError::Format(s.clone()),
        FazeError::Encrypted(s) => FazeError::Encrypted(s.clone()),
        FazeError::WrongKey(s) => FazeError::WrongKey(s.clone()),
        FazeError::Io(ioe) => FazeError::Io(std::io::Error::new(ioe.kind(), ioe.to_string())),
        FazeError::Other(s) => FazeError::Other(s.clone()),
    }
}

/// Close lifecycle. `Closing` exists so a concurrent second `close()`
/// waits for the teardown (worker joins, WAL/vlog close, unlock) to
/// finish and then returns the same result, instead of reporting
/// success while the directory is still locked and files are open.
enum CloseState {
    Open,
    Closing,
    Done(Option<FazeError>),
}

struct DbHandle {
    inner: Arc<DbInner>,
    workers: Mutex<Workers>,
    close_state: Mutex<CloseState>,
    close_cv: Condvar,
}

impl DbHandle {
    fn close(&self) -> Result<()> {
        {
            let mut st = self.close_state.lock();
            loop {
                match &*st {
                    CloseState::Open => {
                        *st = CloseState::Closing;
                        break;
                    }
                    CloseState::Closing => {
                        self.close_cv.wait(&mut st);
                    }
                    CloseState::Done(err) => {
                        return match err {
                            Some(e) => Err(clone_faze_err(e)),
                            None => Ok(()),
                        };
                    }
                }
            }
        }
        // A panicking teardown must not leave concurrent closers
        // waiting on a state that never reaches Done.
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.close_inner()));
        {
            let mut st = self.close_state.lock();
            *st = CloseState::Done(match &res {
                Ok(Ok(())) => None,
                Ok(Err(e)) => Some(clone_faze_err(e)),
                Err(_) => Some(FazeError::Other("faze: close panicked".into())),
            });
        }
        self.close_cv.notify_all();
        match res {
            Ok(r) => r,
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    fn close_inner(&self) -> Result<()> {
        self.inner.closed.store(true, AtomOrd::Release);
        self.inner.stop_workers.store(true, AtomOrd::Release);
        self.inner.sweep_sig.wake_all();
        self.inner.flush_sig.wake_all();
        self.inner.compact_sig.wake_all();

        let (sweep_jh, flush_jh, compact_jh) = {
            let mut w = self.workers.lock();
            (w.sweep_jh.take(), w.flush_jh.take(), w.compact_jh.take())
        };
        if let Some(jh) = sweep_jh {
            let _ = jh.join();
        }
        if let Some(jh) = flush_jh {
            let _ = jh.join();
        }
        let _ = self.inner.flush_oldest();
        if let Some(jh) = compact_jh {
            let _ = jh.join();
        }
        let _ = self.inner.run_compaction_forced();

        let _st = self.inner.mu.write();
        {
            let mut pool = self.inner.readers.write();
            for (_, e) in pool.iter() {
                e.r.close();
            }
            pool.clear();
            self.inner.reader_count.store(0, AtomOrd::Relaxed);
        }
        let mut first_err: Option<FazeError> = None;
        {
            let mut w_guard = self.inner.wal.write();
            if let Some(w) = w_guard.take() {
                if let Err(e) = w.close() {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        if let Some(ref vl) = self.inner.vlog {
            vl.close();
        }
        // Release the directory lock last: unlocking before the WAL
        // and vlog are closed lets a new opener replay and sweep
        // while this handle is still writing or syncing.
        {
            let mut lf_guard = self.inner.lock_file.lock();
            if let Some(lf) = lf_guard.take() {
                let _ = fcntl_lock(&lf, libc::F_UNLCK as libc::c_short);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl Drop for DbHandle {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[derive(Clone)]
pub struct DB {
    handle: Arc<DbHandle>,
}

impl DB {
    pub fn open(mut opts: Options) -> Result<Self> {
        opts.fill();
        fs::create_dir_all(&opts.dir)?;
        // Take the directory lock before reading any state. Reading
        // the manifest first races a concurrent opener or a closing
        // handle: the manifest snapshot can predate the other
        // handle's flush/compaction, and the orphan sweep below
        // would then delete SSTs that are live in the newer
        // manifest. On any later open error `lf` drops, which
        // releases the fcntl lock.
        let lf = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(opts.dir.join("LOCK"))?;
        if fcntl_lock(&lf, libc::F_WRLCK as libc::c_short).is_err() {
            return Err(FazeError::Locked(opts.dir.display().to_string()));
        }
        let mut m = read_manifest(&opts.dir, opts.encryption.as_deref())
            .map_err(|e| match e {
                FazeError::Corrupt(msg) => FazeError::Corrupt(format!("faze: manifest: {}", msg)),
                FazeError::Format(msg) => FazeError::Format(format!("faze: manifest: {}", msg)),
                FazeError::Encrypted(msg) => {
                    FazeError::Encrypted(format!("faze: manifest: {}", msg))
                }
                FazeError::WrongKey(msg) => {
                    FazeError::WrongKey(format!("faze: manifest: {}", msg))
                }
                other => FazeError::Other(format!("faze: manifest: {}", other)),
            })?;

        if m.levels.len() < opts.max_level {
            m.levels.resize_with(opts.max_level, Vec::new);
        }

        let streams_before_open = fs::metadata(opts.dir.join(STREAM_MARKER_FILE)).is_ok();

        let vlog_threshold_on = opts.value_log_threshold > 0;
        let mut vlog_live_opt: Option<HashMap<u32, i64>> = None;
        let vlog_opt = if vlog_threshold_on || dir_has_vlog_files(&opts.dir) {
            let vl = ValueLog::open(&opts.dir, opts.encryption.clone())?;
            let mut live_map = HashMap::with_capacity(m.vlog_live.len());
            for (k, &live) in &m.vlog_live {
                if let Ok(fid) = k.parse::<u32>() {
                    live_map.insert(fid, live);
                }
            }
            vlog_live_opt = Some(live_map);
            Some(Arc::new(vl))
        } else {
            None
        };

        for (lv, files) in m.levels.iter().enumerate() {
            for f in files {
                if let Err(e) = fs::metadata(opts.dir.join(f)) {
                    return Err(FazeError::Other(format!(
                        "faze: level {} file {}: {}",
                        lv, f, e
                    )));
                }
            }
        }

        let wal_path = wal::segment_path(&opts.dir);
        let mut mem = Arc::new(Memtable::new());
        let mut replay_flushed = false;
        let mut max_seq = m.max_seq;
        // The manifest's max_seq is the visible watermark at the
        // moment its vlog_live was copied, and a commit adds its
        // vlog reference under the state lock before completing its
        // sequence, so every record at or below max_seq already has
        // its reference counted in the manifest. Replay must only
        // add references for newer records: adding for all of them
        // double-counted every already-flushed (or merely
        // manifest-saved) record on each reopen, inflating live
        // bytes until the file could never be reclaimed.
        let manifest_max_seq = m.max_seq;
        let mut mem_vlog_ref = 0i64;
        let good = wal::replay_each(&wal_path, opts.encryption.as_deref(), |r| {
            for e in &r.entries {
                if e.kind == KIND_VPUT && e.value.len() == 16 {
                    if let Some(p) = VLogPtr::parse(&e.value) {
                        if e.seq > manifest_max_seq {
                            let map = vlog_live_opt.get_or_insert_with(HashMap::new);
                            *map.entry(p.fid).or_insert(0) += p.len as i64;
                        }
                        mem_vlog_ref += p.len as i64;
                    }
                }
                mem.put(&e.key, &e.value, e.seq, e.kind, e.write_time);
                // Bound open memory: flush the replaying memtable to an SST at
                // the configured cap instead of holding the whole WAL in RAM.
                if opts.memtable_size > 0 && mem.size_bytes() >= opts.memtable_size {
                    let fid = m.next_file_id;
                    m.next_file_id += 1;
                    let name = format!("{:08}.sst", fid);
                    write_replay_sst(&opts.dir, &name, opts.block_size, opts.encryption.as_deref(), &mem)?;
                    m.levels[0].insert(0, name);
                    replay_flushed = true;
                    mem = Arc::new(Memtable::new());
                    mem_vlog_ref = 0;
                }
            }
            if r.seq > max_seq {
                max_seq = r.seq;
            }
            Ok(())
        })?;
        // Clamp live vlog accounting to what the files actually hold: a tail
        // that never landed (fsync lying through a hard kill) otherwise leaves
        // live counts pointing past EOF, and reads of those pointers error
        // instead of falling back to an older version. Live counts are
        // plaintext value bytes, so clamp against plaintext capacity,
        // not raw file size: clamping to file size mixed units and
        // left frame and seal overhead in the count as a residue no
        // drop could subtract, blocking reclamation.
        if let Some(vl) = &vlog_opt {
            if let Some(live) = vlog_live_opt.as_mut() {
                let capacities = vl.file_live_capacities();
                let mut clamped: Vec<String> = Vec::new();
                live.retain(|&fid, bytes| match capacities.get(&fid) {
                    Some(&capacity) if capacity < *bytes => {
                        clamped.push(format!(
                            "vlog-{:06}.log: {} -> {} bytes",
                            fid, bytes, capacity
                        ));
                        *bytes = capacity;
                        true
                    }
                    Some(_) => true,
                    None => {
                        clamped.push(format!(
                            "vlog-{:06}.log: missing from disk, dropped {} phantom bytes",
                            fid, bytes
                        ));
                        false
                    }
                });
                for line in &clamped {
                    eprintln!("faze: open: clamped live vlog bytes ({})", line);
                }
            }
        }
        if replay_flushed {
            // Everything replayed is now durable in SSTs: record the WAL's
            // vlog refs and high-water seq in the manifest, then drop the WAL.
            if let Some(live) = vlog_live_opt.as_ref() {
                m.vlog_live = live.iter().map(|(&fid, &v)| (fid.to_string(), v)).collect();
            }
            if max_seq > m.max_seq {
                m.max_seq = max_seq;
            }
            crate::manifest::write_manifest(&opts.dir, &m, opts.encryption.as_deref())?;
            wal::truncate_to(&wal_path, 0)?;
        }
        if good < wal::wal_size(&wal_path) {
            wal::truncate_to(&wal_path, good)?;
        }

        let w = WAL::open(&wal_path, !opts.no_sync, opts.encryption.as_deref())?;
        if !opts.group_commit_delay.is_zero() {
            w.set_group_commit_delay(opts.group_commit_delay);
        }
        if opts.wal_buffer_kb > 0 {
            w.set_flush_threshold(opts.wal_buffer_kb << 10);
        }
        crate::vlog::sync_dir(&opts.dir)?;

        let num_levels = m.levels.len();
        let next_fid = m.next_file_id;
        let mut levels_clone = m.levels.clone();
        if levels_clone.len() < num_levels {
            levels_clone.resize_with(num_levels, Vec::new);
        }
        m.max_seq = max_seq;
        m.levels = levels_clone.clone();

        let enc = opts.encryption.clone();
        let block_cache = Cache::new(opts.block_cache_bytes);
        let sorted_views = (0..num_levels).map(|_| RwLock::new(None)).collect();
        let sorted_gen = (0..num_levels).map(|_| AtomicI64::new(0)).collect();

        let inner = Arc::new_cyclic(|weak| DbInner {
            weak_self: weak.clone(),
            opts,
            mu: RwLock::new(DbState {
                mem,
                imms: Vec::new(),
                levels: levels_clone,
                manifest: m,
                vlog_live: vlog_live_opt,
                mem_vlog_ref,
            }),
            sorted_views,
            sorted_gen,
            readers: RwLock::new(FxHashMap::default()),
            reader_count: AtomicI64::new(0),
            block_cache,
            reader_clock: AtomicI64::new(0),
            enc,
            lock_file: Mutex::new(Some(lf)),
            wal: RwLock::new(Some(Arc::new(w))),
            seq: AtomicU64::new(max_seq + 1),
            visible_seq: AtomicU64::new(max_seq),
            visible_done: Mutex::new(BTreeSet::new()),
            commit_mu: Mutex::new(CommitState {
                conflicts: FxHashMap::default(),
                conflict_max_seq: 0,
                prune_min_snap: 0,
                prune_next_len: 64,
                conflict_peak: 0,
            }),
            applying: AtomicI64::new(0),
            compact_lock: Mutex::new(()),
            file_id: AtomicU64::new(next_fid),
            snap_mu: Mutex::new(Vec::new()),
            next_snap_id: AtomicU64::new(1),
            stream_seen: AtomicBool::new(streams_before_open),
            vlog: vlog_opt,
            flush_mu: Mutex::new(()),
            ckpt_mu: RwLock::new(()),
            ckpt_wanted: AtomicBool::new(false),
            wal_bytes_est: AtomicI64::new(0),
            bg: Mutex::new(BgState::new()),
            flush_sig: Signal::new(),
            compact_sig: Signal::new(),
            sweep_sig: Signal::new(),
            stop_workers: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        });

        inner.logf(&format!(
            "recovery: wal corrupt tail truncated to {} bytes",
            good
        ));
        inner.sweep_orphans();
        inner.drop_empty_ssts();

        let s_inner = Arc::clone(&inner);
        let sweep_jh = std::thread::Builder::new()
            .name("faze-sweep".into())
            .spawn(move || s_inner.retention_loop())
            .map_err(|e| FazeError::Other(format!("spawn sweep thread: {}", e)))?;

        let f_inner = Arc::clone(&inner);
        let flush_jh = std::thread::Builder::new()
            .name("faze-flush".into())
            .spawn(move || f_inner.flush_loop())
            .map_err(|e| FazeError::Other(format!("spawn flush thread: {}", e)))?;

        let c_inner = Arc::clone(&inner);
        let compact_jh = std::thread::Builder::new()
            .name("faze-compact".into())
            .spawn(move || c_inner.compaction_loop())
            .map_err(|e| FazeError::Other(format!("spawn compact thread: {}", e)))?;

        Ok(Self {
            handle: Arc::new(DbHandle {
                inner,
                close_state: Mutex::new(CloseState::Open),
                close_cv: Condvar::new(),
                workers: Mutex::new(Workers {
                    sweep_jh: Some(sweep_jh),
                    flush_jh: Some(flush_jh),
                    compact_jh: Some(compact_jh),
                }),
            }),
        })
    }

    pub fn close(&self) -> Result<()> {
        self.handle.close()
    }

    #[inline]
    #[allow(dead_code)]
    pub(crate) fn inner(&self) -> &Arc<DbInner> {
        &self.handle.inner
    }

    pub fn recover(&self) -> Result<()> {
        self.handle.inner.recover()
    }

    /// Flush every memtable to SSTs and truncate the WAL to zero without a
    /// restart (a runtime checkpoint). Safe to call at any time; concurrent
    /// writes park for the duration.
    pub fn flush(&self) -> Result<()> {
        self.handle.inner.checkpoint()
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.handle.inner.put(key, value)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.handle.inner.delete(key)
    }

    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>> {
        self.handle.inner.get(key)
    }

    pub fn has(&self, key: &[u8]) -> Result<bool> {
        self.handle.inner.has(key)
    }

    pub fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Vec<Entry>> {
        self.handle.inner.scan(start, end)
    }

    pub fn keys(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Vec<Vec<u8>>> {
        self.handle.inner.keys(start, end)
    }

    pub fn stats(&self) -> Stats {
        self.handle.inner.stats()
    }

    pub fn new_txn(&self) -> Txn {
        Txn::new(Arc::clone(&self.handle.inner))
    }

    pub fn new_snapshot(&self) -> Snapshot {
        Snapshot::new(Arc::clone(&self.handle.inner))
    }

    pub fn new_iterator(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> DbIterator {
        DbIterator::new_db(Arc::clone(&self.handle.inner), start, end, false)
    }

    pub fn new_key_iterator(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> DbIterator {
        DbIterator::new_db(Arc::clone(&self.handle.inner), start, end, true)
    }

    /// Iterator over entries as stored: a separated value yields
    /// kind KIND_VPUT with its 16 byte value-log pointer instead
    /// of the resolved value. For audit and accounting tooling
    /// that needs the live pointer set; normal readers want
    /// new_iterator.
    pub fn new_raw_iterator(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> DbIterator {
        DbIterator::new_db_raw(Arc::clone(&self.handle.inner), start, end)
    }

    pub fn compact_full(&self) {
        self.handle.inner.compact_full();
    }

    pub fn delete_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<usize> {
        self.handle.inner.delete_range(start, end)
    }

    pub fn backup(&self, dst_dir: &Path) -> Result<()> {
        self.handle.inner.backup(dst_dir)
    }

    pub fn restore(backup_dir: &Path, db_dir: &Path, opts: Options) -> Result<Self> {
        crate::snapshot::restore_backup(backup_dir, db_dir, opts)
    }

    pub fn append(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.handle.inner.append_stream(key, value)
    }

    pub fn set_head(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.handle.inner.set_head_stream(key, value)
    }

    pub fn head(&self, key: &[u8]) -> Result<Vec<u8>> {
        self.handle.inner.head_stream(key)
    }

    pub fn read_turns(&self, key: &[u8], n: usize) -> Result<Vec<Vec<u8>>> {
        self.handle.inner.read_turns_stream(key, n)
    }

    pub fn delete_stream(&self, key: &[u8]) -> Result<usize> {
        self.handle.inner.delete_stream_records(key)
    }
}

impl DbInner {
    #[inline]
    pub(crate) fn logf(&self, msg: &str) {
        if let Some(ref logger) = self.opts.logger {
            logger(&format!("faze: {}", msg));
        }
    }

    #[inline]
    pub(crate) fn next_file_id(&self) -> String {
        let id = self.file_id.fetch_add(1, AtomOrd::Relaxed);
        format!("{:08}.sst", id)
    }

    #[inline]
    pub(crate) fn bump_level_gen(&self, lv: usize) {
        if lv >= 1 && lv < self.sorted_gen.len() {
            self.sorted_gen[lv].fetch_add(1, AtomOrd::AcqRel);
        }
    }

    /// Whether a value of this length is stored in the value log
    /// (the WAL/memtable/SST carry a 16 byte pointer instead).
    /// Empty values always stay inline: they are a real value, not
    /// a tombstone, and separating them would waste a vlog frame.
    #[inline]
    pub(crate) fn separates_value(&self, kind: u8, value_len: usize) -> bool {
        kind == KIND_PUT
            && value_len > 0
            && self.vlog.is_some()
            && (value_len as i64) >= self.opts.value_log_threshold
    }

    /// Validate one write's key/value lengths before anything is
    /// claimed or written. See core::validate_entry_lengths.
    pub(crate) fn validate_write(
        &self,
        key_len: usize,
        value_len: usize,
        kind: u8,
    ) -> Result<()> {
        let separated = self.separates_value(kind, value_len);
        let payload = crate::core::validate_entry_lengths(
            key_len,
            value_len,
            kind,
            separated,
            self.enc.is_some(),
        )?;
        crate::core::validate_record_lengths(1, payload, self.enc.is_some())
    }

    /// Validate a whole batch before any entry is written (in
    /// particular before any value-log append), so an oversize
    /// batch fails with nothing applied.
    pub(crate) fn validate_batch(&self, entries: &[Entry]) -> Result<()> {
        let mut payload = 0usize;
        for e in entries {
            let separated = self.separates_value(e.kind, e.value.len());
            let n = crate::core::validate_entry_lengths(
                e.key.len(),
                e.value.len(),
                e.kind,
                separated,
                self.enc.is_some(),
            )?;
            payload = payload
                .checked_add(n)
                .ok_or_else(|| FazeError::Other("faze: write batch is too large".into()))?;
        }
        crate::core::validate_record_lengths(entries.len(), payload, self.enc.is_some())
    }

    pub(crate) fn record_flush_error(&self, e: &FazeError) -> Duration {
        let mut bg = self.bg.lock();
        bg.flush_failures += 1;
        bg.last_flush_error = Some(e.to_string());
        bg.flush_backoff = next_backoff(bg.flush_backoff);
        bg.flush_retry_at = Some(Instant::now() + bg.flush_backoff);
        let backoff = bg.flush_backoff;
        drop(bg);
        self.logf(&format!(
            "flush failed (retrying after {:?}): {}",
            backoff, e
        ));
        eprintln!("faze: flush failed (retrying after {:?}): {}", backoff, e);
        backoff
    }

    pub(crate) fn record_compaction_error(&self, e: &FazeError) -> Duration {
        let mut bg = self.bg.lock();
        bg.compaction_failures += 1;
        bg.last_compaction_error = Some(e.to_string());
        bg.compaction_backoff = next_backoff(bg.compaction_backoff);
        bg.compaction_retry_at = Some(Instant::now() + bg.compaction_backoff);
        let backoff = bg.compaction_backoff;
        drop(bg);
        self.logf(&format!(
            "compaction failed (retrying after {:?}): {}",
            backoff, e
        ));
        eprintln!(
            "faze: compaction failed (retrying after {:?}): {}",
            backoff, e
        );
        backoff
    }

    pub(crate) fn clear_flush_error(&self) {
        let mut bg = self.bg.lock();
        bg.last_flush_error = None;
        bg.flush_backoff = Duration::ZERO;
        bg.flush_retry_at = None;
    }

    pub(crate) fn clear_compaction_error(&self) {
        let mut bg = self.bg.lock();
        bg.last_compaction_error = None;
        bg.compaction_backoff = Duration::ZERO;
        bg.compaction_retry_at = None;
    }

    /// Remaining flush backoff, zero when a retry may run now.
    pub(crate) fn flush_backoff_remaining(&self) -> Duration {
        let bg = self.bg.lock();
        match bg.flush_retry_at {
            Some(at) => at.saturating_duration_since(Instant::now()),
            None => Duration::ZERO,
        }
    }

    /// Remaining compaction backoff, zero when a retry may run now.
    pub(crate) fn compaction_backoff_remaining(&self) -> Duration {
        let bg = self.bg.lock();
        match bg.compaction_retry_at {
            Some(at) => at.saturating_duration_since(Instant::now()),
            None => Duration::ZERO,
        }
    }

    #[inline]
    pub(crate) fn register_snap(&self, seq: u64) -> u64 {
        let id = self.next_snap_id.fetch_add(1, AtomOrd::Relaxed);
        self.snap_mu.lock().push((id, seq));
        id
    }

    /// Capture the visible sequence and register a pin at it
    /// atomically with respect to min_active_seq. Loading the
    /// sequence first and registering afterwards left a window
    /// where compaction saw no pin, used the newer visible
    /// sequence as its floor, and dropped versions the snapshot
    /// was about to read. Holding snap_mu across both steps closes
    /// it: min_active_seq holds the same lock while it loads the
    /// visible sequence and scans the pins, so it either sees this
    /// pin or runs entirely before the capture, in which case the
    /// captured sequence is at or past the floor it used.
    pub(crate) fn pin_snapshot(&self) -> (u64, u64) {
        let id = self.next_snap_id.fetch_add(1, AtomOrd::Relaxed);
        let mut g = self.snap_mu.lock();
        let seq = self.visible_seq.load(AtomOrd::Acquire);
        g.push((id, seq));
        (id, seq)
    }

    #[inline]
    pub(crate) fn unregister_snap(&self, id: u64) {
        let mut g = self.snap_mu.lock();
        if let Some(pos) = g.iter().position(|&(sid, _)| sid == id) {
            g.swap_remove(pos);
        }
    }

    #[inline]
    pub(crate) fn min_active_seq(&self) -> u64 {
        let g = self.snap_mu.lock();
        let mut min = self.visible_seq.load(AtomOrd::Acquire);
        for &(_, s) in g.iter() {
            if s < min {
                min = s;
            }
        }
        min
    }

    pub(crate) fn sweep_orphans(&self) {
        let mut st = self.mu.write();
        let mut live = rustc_hash::FxHashSet::default();
        for files in &st.levels {
            for f in files {
                live.insert(f.as_str());
            }
        }
        let Ok(entries) = fs::read_dir(&self.opts.dir) else {
            return;
        };
        let mut removed = 0usize;
        let mut max_id = 0u64;
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !is_sst_filename(&name) {
                continue;
            }
            if let Ok(id) = name[..name.len() - 4].parse::<u64>() {
                if id > max_id {
                    max_id = id;
                }
            }
            if live.contains(name.as_str()) {
                continue;
            }
            if fs::remove_file(self.opts.dir.join(&name)).is_ok() {
                removed += 1;
            }
        }
        if removed > 0 {
            let _ = crate::vlog::sync_dir(&self.opts.dir);
        }
        if max_id + 1 > st.manifest.next_file_id {
            self.file_id.store(max_id + 1, AtomOrd::Relaxed);
        }
        let _ = &mut st;
    }

    /// Put a WAL handle back after a failed `recover`. If even that
    /// fails there is no safe way to keep serving writes, so mark
    /// the DB closed: operations fail with `Closed` and `close()`
    /// still runs the full teardown (it is gated by the handle's
    /// close state, not by this flag), after which the directory
    /// can be reopened.
    fn restore_wal_or_close(&self, wal_path: &Path) {
        match self.reopen_wal(wal_path) {
            Ok(w) => {
                *self.wal.write() = Some(Arc::new(w));
            }
            Err(e) => {
                self.logf(&format!(
                    "recover failed and the wal could not be reopened ({}); marking closed",
                    e
                ));
                self.closed.store(true, AtomOrd::Release);
            }
        }
    }

    pub fn recover(&self) -> Result<()> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        let _cm = self.commit_mu.lock();
        while self.applying.load(AtomOrd::Acquire) > 0 {
            std::thread::yield_now();
        }
        let _fm = self.flush_mu.lock();
        let mut st = self.mu.write();
        let wal_path = wal::segment_path(&self.opts.dir);

        // Failure contract: the pre-recover state (memtable, levels,
        // seq watermarks, vlog accounting) is left untouched and the
        // partially replayed memtable is discarded, so a failed
        // recover is retryable once the cause is fixed. The WAL
        // handle is always restored, or the DB is marked closed.
        // Previously a replay error returned with wal = None, which
        // bricked writes until reopen while reads kept serving the
        // un-reset state.
        let old_wal = self.wal.write().take();
        if let Some(old_wal) = old_wal {
            if let Err(e) = old_wal.close() {
                self.restore_wal_or_close(&wal_path);
                return Err(e);
            }
        }

        let mem = Arc::new(Memtable::new());
        let mut n = 0usize;
        let good = match wal::replay_each(&wal_path, self.enc.as_deref(), |r| {
            n += 1;
            for e in &r.entries {
                mem.put(&e.key, &e.value, e.seq, e.kind, e.write_time);
            }
            Ok(())
        }) {
            Ok(good) => good,
            Err(e) => {
                self.restore_wal_or_close(&wal_path);
                return Err(e);
            }
        };
        if good < wal::wal_size(&wal_path) {
            if let Err(err) = wal::truncate_to(&wal_path, good) {
                self.restore_wal_or_close(&wal_path);
                return Err(FazeError::Other(format!("faze: wal truncate: {}", err)));
            }
        }
        match self.reopen_wal(&wal_path) {
            Ok(w) => {
                *self.wal.write() = Some(Arc::new(w));
            }
            Err(e) => {
                self.closed.store(true, AtomOrd::Release);
                return Err(e);
            }
        }
        st.mem = mem;
        self.logf(&format!(
            "recover: {} wal records replayed, tail truncated to {} bytes",
            n, good
        ));
        Ok(())
    }

    fn reopen_wal(&self, wal_path: &Path) -> Result<WAL> {
        let w = WAL::open(wal_path, !self.opts.no_sync, self.enc.as_deref())?;
        if !self.opts.group_commit_delay.is_zero() {
            w.set_group_commit_delay(self.opts.group_commit_delay);
        }
        if self.opts.wal_buffer_kb > 0 {
            w.set_flush_threshold(self.opts.wal_buffer_kb << 10);
        }
        Ok(w)
    }

    /// Store a value. An empty value is a real value, distinct
    /// from a tombstone: `get` returns `Ok` with zero bytes and
    /// `has` returns true, through the WAL, memtable, SSTs, and
    /// compaction, exactly as a batch entry with KIND_PUT and an
    /// empty value always behaved. Use `delete` to remove a key.
    /// Oversize keys and values are rejected before anything is
    /// written; see ARCHITECTURE.md for the limits.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        self.validate_write(key.len(), value.len(), KIND_PUT)?;
        let read_seq = self.visible_seq.load(AtomOrd::Acquire);
        let seq = {
            let mut cm = self.commit_mu.lock();
            if let Some(&s) = cm.conflicts.get(key) {
                if s > read_seq {
                    return Err(FazeError::Conflict);
                }
            }
            self.prune_conflicts_locked(&mut cm);
            let seq = self.seq.fetch_add(1, AtomOrd::AcqRel);
            if let Some(slot) = cm.conflicts.get_mut(key) {
                *slot = seq;
            } else {
                cm.conflicts.insert(key.into(), seq);
            }
            if seq > cm.conflict_max_seq {
                cm.conflict_max_seq = seq;
            }
            self.applying.fetch_add(1, AtomOrd::AcqRel);
            seq
        };

        let res = self.arc_self().commit_single(key, value, seq, KIND_PUT, 0);
        self.applying.fetch_sub(1, AtomOrd::AcqRel);
        if let Err(err) = res {
            let mut cm = self.commit_mu.lock();
            if cm.conflicts.get(key) == Some(&seq) {
                cm.conflicts.remove(key);
            }
            return Err(err);
        }
        Ok(())
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        let t = Txn::new(self.arc_self());
        t.delete(key)?;
        t.commit()
    }

    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        let at = self.visible_seq.load(AtomOrd::Acquire);
        match self.get_value_only(key, at)? {
            Some(v) => Ok(v),
            None => Err(FazeError::NotFound),
        }
    }

    pub fn has(&self, key: &[u8]) -> Result<bool> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        let at = self.visible_seq.load(AtomOrd::Acquire);
        let st = self.mu.read();
        if let Some(e) = st.mem.get(key, at) {
            return Ok(!e.is_tomb());
        }
        for m in &st.imms {
            if let Some(e) = m.get(key, at) {
                return Ok(!e.is_tomb());
            }
        }
        for f in &st.levels[0] {
            let guard = self.reader(f)?;
            let r = guard.reader();
            if let Some(fk) = r.first_key() {
                if key < fk {
                    continue;
                }
            }
            if let Some(lk) = r.last_key() {
                if key > lk {
                    continue;
                }
            }
            if !r.may_contain(key) {
                continue;
            }
            if let Some(kind) = r.get_has(key, at)? {
                return Ok(kind != KIND_TOMB);
            }
        }
        for lv in 1..st.levels.len() {
            let view = self.get_or_build_sorted_level(lv, &st.levels[lv]);
            if let Some(view) = view {
                let files = &view.files;
                let idx = files.partition_point(|lf| lf.first.as_slice() <= key);
                for lf in files[..idx].iter().rev() {
                    if lf.last.as_slice() < key {
                        break;
                    }
                    let guard = self.reader(&lf.name)?;
                    let r = guard.reader();
                    if !r.may_contain(key) {
                        if lf.last.as_slice() > key {
                            break;
                        }
                        continue;
                    }
                    if let Some(kind) = r.get_has(key, at)? {
                        return Ok(kind != KIND_TOMB);
                    }
                    if lf.last.as_slice() > key {
                        break;
                    }
                }
                continue;
            }
            for f in &st.levels[lv] {
                let guard = self.reader(f)?;
                let r = guard.reader();
                if let Some(fk) = r.first_key() {
                    if key < fk {
                        continue;
                    }
                }
                if let Some(lk) = r.last_key() {
                    if key > lk {
                        continue;
                    }
                }
                if !r.may_contain(key) {
                    continue;
                }
                if let Some(kind) = r.get_has(key, at)? {
                    return Ok(kind != KIND_TOMB);
                }
            }
        }
        Ok(false)
    }

    pub(crate) fn deref_vlog_bytes(&self, kind: u8, val: &[u8], key: &[u8]) -> Result<Vec<u8>> {
        if kind != KIND_VPUT {
            return Ok(val.to_vec());
        }
        let Some(ptr) = VLogPtr::parse(val) else {
            return Err(FazeError::Corrupt(format!(
                "faze: value-log record for {:?}",
                String::from_utf8_lossy(key)
            )));
        };
        let Some(ref vl) = self.vlog else {
            return Err(FazeError::Corrupt(format!(
                "faze: value-log record for {:?}",
                String::from_utf8_lossy(key)
            )));
        };
        vl.read(ptr)
    }

    pub(crate) fn get_value_only(&self, key: &[u8], at: u64) -> Result<Option<Vec<u8>>> {
        let st = self.mu.read();
        // A vlog pointer that cannot be read (a tail that never landed,
        // a torn frame) must not sink the whole key: fall back to the
        // next-older readable version instead.
        let mut first_err: Option<FazeError> = None;
        if let Some(e) = st.mem.get(key, at) {
            if e.is_tomb() {
                return Ok(None);
            }
            match self.deref_vlog_bytes(e.kind, e.value, key) {
                Ok(v) => return Ok(Some(v)),
                Err(err) => first_err = Some(err),
            }
        }
        for m in &st.imms {
            if let Some(e) = m.get(key, at) {
                if e.is_tomb() {
                    if first_err.is_some() {
                        // An older tombstone cannot win over the newest
                        // value we failed to read: keep looking.
                        continue;
                    }
                    return Ok(None);
                }
                match self.deref_vlog_bytes(e.kind, e.value, key) {
                    Ok(v) => return Ok(Some(v)),
                    Err(err) => {
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    }
                }
            }
        }
        for f in &st.levels[0] {
            let guard = self.reader(f)?;
            let r = guard.reader();
            if let Some(fk) = r.first_key() {
                if key < fk {
                    continue;
                }
            }
            if let Some(lk) = r.last_key() {
                if key > lk {
                    continue;
                }
            }
            if !r.may_contain(key) {
                continue;
            }
            if let Some((kind, _seq, _wt, val_bytes)) = r.get(key, at)? {
                if kind == KIND_TOMB {
                    if first_err.is_none() {
                        return Ok(None);
                    }
                } else {
                    match self.deref_vlog_bytes(kind, &val_bytes, key) {
                        Ok(v) => return Ok(Some(v)),
                        Err(err) => {
                            if first_err.is_none() {
                                first_err = Some(err);
                            }
                        }
                    }
                }
            }
        }
        for lv in 1..st.levels.len() {
            let view = self.get_or_build_sorted_level(lv, &st.levels[lv]);
            if let Some(view) = view {
                let files = &view.files;
                let idx = files.partition_point(|lf| lf.first.as_slice() <= key);
                for lf in files[..idx].iter().rev() {
                    if lf.last.as_slice() < key {
                        break;
                    }
                    let guard = self.reader(&lf.name)?;
                    let r = guard.reader();
                    if !r.may_contain(key) {
                        if lf.last.as_slice() > key {
                            break;
                        }
                        continue;
                    }
                    if let Some((kind, _seq, _wt, val_bytes)) = r.get(key, at)? {
                        if kind == KIND_TOMB {
                            if first_err.is_none() {
                                return Ok(None);
                            }
                        } else {
                            match self.deref_vlog_bytes(kind, &val_bytes, key) {
                                Ok(v) => return Ok(Some(v)),
                                Err(err) => {
                                    if first_err.is_none() {
                                        first_err = Some(err);
                                    }
                                }
                            }
                        }
                    }
                    if lf.last.as_slice() > key {
                        break;
                    }
                }
                continue;
            }
            for f in &st.levels[lv] {
                let guard = self.reader(f)?;
                let r = guard.reader();
                if let Some(fk) = r.first_key() {
                    if key < fk {
                        continue;
                    }
                }
                if let Some(lk) = r.last_key() {
                    if key > lk {
                        continue;
                    }
                }
                if !r.may_contain(key) {
                    continue;
                }
                if let Some((kind, _seq, _wt, val_bytes)) = r.get(key, at)? {
                    if kind == KIND_TOMB {
                        if first_err.is_none() {
                            return Ok(None);
                        }
                    } else {
                        match self.deref_vlog_bytes(kind, &val_bytes, key) {
                            Ok(v) => return Ok(Some(v)),
                            Err(err) => {
                                if first_err.is_none() {
                                    first_err = Some(err);
                                }
                            }
                        }
                    }
                }
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(None)
    }

    pub(crate) fn scan_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        at: u64,
    ) -> Result<Vec<Entry>> {
        let start_b = start.unwrap_or(&[]);
        let mut srcs: Vec<MergeSource> = Vec::new();
        {
            let st = self.mu.read();
            let mut rank = 0usize;
            srcs.push(MergeSource {
                iter: SourceIter::Mem(OwnedMemIter::at(Arc::clone(&st.mem), start_b, at)),
                rank,
            });
            rank += 1;
            for m in st.imms.iter().rev() {
                srcs.push(MergeSource {
                    iter: SourceIter::Mem(OwnedMemIter::at(Arc::clone(m), start_b, at)),
                    rank,
                });
                rank += 1;
            }
            let mut l0 = st.levels[0].clone();
            l0.sort_unstable_by(|a, b| b.cmp(a));
            for f in &l0 {
                let guard = self.reader(f)?;
                let r = guard.reader();
                if let Some(last) = r.last_key() {
                    if start_b > last {
                        continue;
                    }
                }
                if let Some(end_b) = end {
                    if let Some(first) = r.first_key() {
                        if end_b < first {
                            continue;
                        }
                    }
                }
                let bit = r.seek_ge(start_b, at)?;
                srcs.push(MergeSource {
                    iter: SourceIter::Sst(SstIterSource::new(guard, bit)),
                    rank,
                });
                rank += 1;
            }
            for lv in 1..st.levels.len() {
                if let Some(view) = self.get_or_build_sorted_level(lv, &st.levels[lv]) {
                    let (lo, hi) = span_window(&view.files, start_b, end);
                    for lf in &view.files[lo..hi] {
                        let guard = self.reader(&lf.name)?;
                        let bit = guard.reader().seek_ge(start_b, at)?;
                        srcs.push(MergeSource {
                            iter: SourceIter::Sst(SstIterSource::new(guard, bit)),
                            rank,
                        });
                        rank += 1;
                    }
                    continue;
                }
                for f in &st.levels[lv] {
                    let guard = self.reader(f)?;
                    let r = guard.reader();
                    if let Some(last) = r.last_key() {
                        if start_b > last {
                            continue;
                        }
                    }
                    if let Some(end_b) = end {
                        if let Some(first) = r.first_key() {
                            if end_b < first {
                                continue;
                            }
                        }
                    }
                    let bit = r.seek_ge(start_b, at)?;
                    srcs.push(MergeSource {
                        iter: SourceIter::Sst(SstIterSource::new(guard, bit)),
                        rank,
                    });
                    rank += 1;
                }
            }
        }

        let mut m = MergeIter::new(srcs);
        let mut out = Vec::new();
        let mut last_key: Vec<u8> = Vec::new();
        let mut have_last = false;
        while m.advance() {
            let e = m.entry();
            if e.seq > at {
                continue;
            }
            if have_last && e.key == last_key.as_slice() {
                continue;
            }
            if let Some(end_b) = end {
                if e.key > end_b {
                    break;
                }
            }
            last_key.clear();
            last_key.extend_from_slice(e.key);
            have_last = true;
            if e.is_tomb() {
                continue;
            }
            if e.kind == KIND_VPUT {
                let key_owned = e.key.to_vec();
                let val_owned = self.deref_vlog_bytes(e.kind, e.value, &key_owned)?;
                out.push(Entry {
                    key: key_owned,
                    value: val_owned,
                    seq: e.seq,
                    kind: KIND_PUT,
                    write_time: e.write_time,
                });
            } else {
                out.push(e.to_owned());
            }
        }
        if let Some(err) = m.take_err() {
            return Err(err);
        }
        Ok(out)
    }

    pub fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Vec<Entry>> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        let at = self.visible_seq.load(AtomOrd::Acquire);
        self.scan_range(start, end, at)
    }

    pub fn keys(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Vec<Vec<u8>>> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        let mut it = DbIterator::new_db(self.arc_self(), start, end, true);
        let mut out = Vec::with_capacity(64);
        while it.next() {
            if let Some(e) = it.entry() {
                out.push(e.key.to_vec());
            }
        }
        if let Some(e) = it.take_err() {
            return Err(e);
        }
        Ok(out)
    }

    pub fn stats(&self) -> Stats {
        let st = self.mu.read();
        let wal_bytes = self
            .wal
            .read()
            .as_ref()
            .map(|w| w.size())
            .unwrap_or(0);
        let mut s = Stats {
            wal_bytes,
            memtable_bytes: st.mem.size_bytes(),
            visible_seq: self.visible_seq.load(AtomOrd::Acquire),
            l0_files: st.levels[0].len(),
            oldest_snapshot_seq: self.min_active_seq(),
            tombstones: 0,
            tombstone_bytes: 0,
            ..Default::default()
        };
        {
            let bg = self.bg.lock();
            s.flush_failures = bg.flush_failures;
            s.compaction_failures = bg.compaction_failures;
            s.last_flush_error = bg.last_flush_error.clone();
            s.last_compaction_error = bg.last_compaction_error.clone();
        }
        if let Some(ref vl) = self.vlog {
            let files = vl.files();
            s.vlog_files = files.len();
            for sz in files.values() {
                s.vlog_bytes += *sz;
            }
        }
        if st.levels[0].len() >= self.opts.l0_trigger {
            s.compact_pending += 1;
        }
        for lv in 1..st.levels.len() {
            if st.levels[lv].len() >= self.opts.level_ratio {
                s.compact_pending += 1;
            }
        }
        for (lv, files) in st.levels.iter().enumerate() {
            let mut ls = LevelStat {
                level: lv,
                files: files.len(),
                bytes: 0,
            };
            for f in files {
                if let Ok(md) = fs::metadata(self.opts.dir.join(f)) {
                    ls.bytes += md.len() as i64;
                }
            }
            s.levels.push(ls);
        }
        // Tombstones are counted from the store itself, not from a
        // process-local counter: a freshly opened database used to report
        // tombstones=0 no matter how many delete markers its files held,
        // which hid real deletes from operators. The memtable is scanned
        // under the state lock; SST files are immutable, so they are
        // scanned after the lock is released, and a file that compaction
        // removes mid-scan simply fails to open and is skipped.
        let files: Vec<String> = st.levels.iter().flatten().cloned().collect();
        let mut tomb_bytes: i64 = 0;
        let mut mit = st.mem.iter();
        while mit.advance() {
            let e = mit.entry();
            if e.kind == KIND_TOMB {
                s.tombstones += 1;
                tomb_bytes += (e.key.len() + e.value.len()) as i64;
            }
        }
        drop(st);
        for name in files {
            let r = match crate::sst::Reader::open(
                &self.opts.dir.join(&name),
                self.opts.encryption.as_deref(),
                0,
            ) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let mut it = r.iter_uncached();
            while it.next_with(&r) {
                let e = it.entry();
                if e.kind == KIND_TOMB {
                    s.tombstones += 1;
                    tomb_bytes += (e.key.len() + e.value.len()) as i64;
                }
            }
        }
        s.tombstone_bytes = tomb_bytes;
        s
    }

    pub(crate) fn get_or_build_sorted_level(
        &self,
        lv: usize,
        names: &[String],
    ) -> Option<Arc<LevelView>> {
        if lv == 0 || lv >= self.sorted_views.len() {
            return None;
        }
        let gen0 = self.sorted_gen[lv].load(AtomOrd::Acquire);
        {
            let guard = self.sorted_views[lv].read();
            if let Some(ref v) = *guard {
                if v.gen == gen0 {
                    return Some(Arc::clone(v));
                }
            }
        }
        let mut built = Vec::with_capacity(names.len());
        for name in names {
            let (first, last) = self.file_bounds(name).ok()?;
            built.push(LevelFile {
                name: name.clone(),
                first,
                last,
            });
        }
        built.sort_by(|a, b| a.first.cmp(&b.first));
        if self.sorted_gen[lv].load(AtomOrd::Acquire) != gen0 {
            return None;
        }
        let view = Arc::new(LevelView {
            gen: gen0,
            files: built,
        });
        let mut wguard = self.sorted_views[lv].write();
        if self.sorted_gen[lv].load(AtomOrd::Acquire) != gen0 {
            return None;
        }
        *wguard = Some(Arc::clone(&view));
        Some(view)
    }

    fn file_bounds(&self, name: &str) -> Result<(Vec<u8>, Vec<u8>)> {
        {
            let pool = self.readers.read();
            if let Some(e) = pool.get(name) {
                let first = e.r.first_key().map(|s| s.to_vec());
                let last = e.r.last_key().map(|s| s.to_vec());
                if let (Some(f), Some(l)) = (first, last) {
                    return Ok((f, l));
                }
            }
        }
        let r = Reader::open(&self.opts.dir.join(name), self.enc.as_deref(), -1)?;
        let res = match (r.first_key(), r.last_key()) {
            (Some(f), Some(l)) => Ok((f.to_vec(), l.to_vec())),
            _ => Err(FazeError::Other(format!(
                "sst {}: unreadable bounds",
                name
            ))),
        };
        r.close();
        res
    }

    pub(crate) fn reader(&self, name: &str) -> Result<ReaderGuard> {
        let tick = self.reader_clock.fetch_add(1, AtomOrd::Relaxed) + 1;
        {
            let pool = self.readers.read();
            if let Some(e) = pool.get(name) {
                e.refs.fetch_add(1, AtomOrd::AcqRel);
                e.last_use.store(tick, AtomOrd::Relaxed);
                return Ok(ReaderGuard {
                    entry: Arc::clone(e),
                });
            }
        }
        let fid = name
            .strip_suffix(".sst")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let path = self.opts.dir.join(name);
        let r = if let Some(ref sc) = self.block_cache {
            Reader::open_shared(&path, self.enc.as_deref(), fid, Some(Arc::clone(sc)))?
        } else {
            Reader::open(&path, self.enc.as_deref(), self.opts.reader_cache_bytes)?
        };
        let r_arc = Arc::new(r);

        let mut pool = self.readers.write();
        if let Some(old) = pool.get(name) {
            old.refs.fetch_add(1, AtomOrd::AcqRel);
            old.last_use.store(tick, AtomOrd::Relaxed);
            r_arc.close();
            return Ok(ReaderGuard {
                entry: Arc::clone(old),
            });
        }
        let entry = Arc::new(ReaderEntry {
            r: r_arc,
            db: self.arc_self(),
            refs: AtomicU64::new(1),
            last_use: AtomicI64::new(tick),
            close_once: Once::new(),
        });
        pool.insert(name.to_string(), Arc::clone(&entry));
        self.reader_count.fetch_add(1, AtomOrd::Relaxed);
        self.evict_readers_locked(&mut pool);
        Ok(ReaderGuard { entry })
    }

    pub(crate) fn evict_readers_locked(&self, pool: &mut FxHashMap<String, Arc<ReaderEntry>>) {
        let max = self.opts.max_open_readers;
        if max <= 0 || (pool.len() as i64) <= max {
            return;
        }
        let max_u = max as usize;
        let mut victims: Vec<(i64, String, Arc<ReaderEntry>)> = Vec::new();
        for (name, e) in pool.iter() {
            if e.refs.load(AtomOrd::Acquire) == 0 {
                victims.push((e.last_use.load(AtomOrd::Relaxed), name.clone(), Arc::clone(e)));
            }
        }
        victims.sort_by_key(|v| v.0);
        for (_, name, e) in victims {
            if pool.len() <= max_u {
                break;
            }
            pool.remove(&name);
            self.reader_count.fetch_sub(1, AtomOrd::Relaxed);
            e.r.close();
        }
    }

    /// Record that an entry being shadowed or expired by flush/compaction
    /// held a vlog reference. The decrement is only collected here; callers
    /// apply it with apply_vlog_drops after the manifest save that makes
    /// the new SST set durable. Dropping earlier could unlink a vlog file
    /// that the still-live SSTs (or a retry of the same flush/compaction)
    /// still point into. A count leaked by an error path is safe; a lost
    /// live reference is not.
    pub(crate) fn collect_vlog_drop(kind: u8, val: &[u8], drops: &mut Vec<VLogPtr>) {
        if kind == KIND_VPUT && val.len() == 16 {
            if let Some(p) = VLogPtr::parse(val) {
                drops.push(p);
            }
        }
    }

    /// Collect a drop unless a kept entry for the same key holds
    /// the identical pointer. Duplicate copies of one entry (WAL
    /// replay after flush, then a second flush) share a single
    /// counted reference, so dropping the duplicate must not
    /// decrement it while the kept copy still points there.
    pub(crate) fn collect_vlog_drop_unless_kept(
        kind: u8,
        val: &[u8],
        kept: &[VLogPtr],
        drops: &mut Vec<VLogPtr>,
    ) {
        if kind == KIND_VPUT && val.len() == 16 {
            if let Some(p) = VLogPtr::parse(val) {
                if !kept.contains(&p) {
                    drops.push(p);
                }
            }
        }
    }

    /// Apply collected vlog reference drops in one state-lock acquisition,
    /// deleting files whose live count reaches zero (the active file is
    /// kept at zero for retry_vlog_deletes to reclaim after it rolls).
    pub(crate) fn apply_vlog_drops(&self, drops: &[VLogPtr]) {
        if drops.is_empty() {
            return;
        }
        let mut dec: HashMap<u32, i64> = HashMap::new();
        for p in drops {
            *dec.entry(p.fid).or_insert(0) += p.len as i64;
        }
        let mut to_delete: Vec<u32> = Vec::new();
        {
            let mut st = self.mu.write();
            let Some(ref mut live_map) = st.vlog_live else {
                return;
            };
            let active = self.vlog.as_ref().map(|v| v.active()).unwrap_or(0);
            for (fid, d) in dec {
                let Some(&live) = live_map.get(&fid) else {
                    continue;
                };
                let new_live = live - d;
                if new_live > 0 {
                    live_map.insert(fid, new_live);
                } else if fid == active {
                    live_map.insert(fid, 0);
                } else {
                    live_map.remove(&fid);
                    to_delete.push(fid);
                }
            }
        }
        let Some(ref vl) = self.vlog else {
            return;
        };
        for fid in to_delete {
            if let Err(e) = vl.delete(fid) {
                eprintln!("faze: vlog delete {}: {}", fid, e);
                let mut st = self.mu.write();
                if let Some(ref mut live_map) = st.vlog_live {
                    live_map.insert(fid, 0);
                }
            }
        }
    }

    pub(crate) fn drop_vlog_ref(&self, p: VLogPtr) {
        self.apply_vlog_drops(&[p]);
    }

    pub(crate) fn retry_vlog_deletes(&self) {
        let fids: Vec<u32> = {
            let st = self.mu.read();
            let Some(ref live_map) = st.vlog_live else {
                return;
            };
            live_map
                .iter()
                .filter_map(|(&fid, &live)| if live == 0 { Some(fid) } else { None })
                .collect()
        };
        for fid in fids {
            self.drop_vlog_ref(VLogPtr {
                fid,
                off: 0,
                len: 0,
            });
        }
    }

    #[inline]
    pub(crate) fn arc_self(&self) -> Arc<DbInner> {
        self.weak_self.upgrade().expect("DbInner dropped")
    }
}

pub(crate) fn span_window(files: &[LevelFile], start: &[u8], end: Option<&[u8]>) -> (usize, usize) {
    let lo = files.partition_point(|lf| lf.last.as_slice() < start);
    let hi = match end {
        Some(end_b) => files.partition_point(|lf| lf.first.as_slice() <= end_b),
        None => files.len(),
    };
    if lo > hi {
        (hi, hi)
    } else {
        (lo, hi)
    }
}

fn dir_has_vlog_files(dir: &Path) -> bool {
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    for e in entries.flatten() {
        let name = e.file_name();
        let s = name.to_string_lossy();
        if s.starts_with("vlog-") && s.ends_with(".log") {
            return true;
        }
    }
    false
}

pub(crate) fn is_sst_filename(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".sst") else {
        return false;
    };
    !stem.is_empty() && stem.bytes().all(|b| b.is_ascii_digit())
}

pub(crate) fn fcntl_lock(f: &File, typ: libc::c_short) -> std::io::Result<()> {
    let fl = libc::flock {
        l_type: typ,
        l_whence: libc::SEEK_SET as libc::c_short,
        l_start: 0,
        l_len: 0,
        l_pid: 0,
    };
    // OFD locks on Linux: classic POSIX locks are per-process, so a
    // second DB::open in the same process would not conflict, and
    // closing its LOCK fd would silently release the first handle's
    // lock. OFD locks are per open-file-description and conflict
    // within a process too. macOS has no OFD locks; it keeps the
    // per-process POSIX semantics.
    #[cfg(target_os = "linux")]
    let cmd = libc::F_OFD_SETLK;
    #[cfg(not(target_os = "linux"))]
    let cmd = libc::F_SETLK;
    let rc = unsafe { libc::fcntl(f.as_raw_fd(), cmd, &fl) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[inline]
pub(crate) fn now_unix_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

// Writes one memtable to a fresh SST during WAL replay, so open never holds
// the whole WAL in RAM.
fn write_replay_sst(
    dir: &std::path::Path,
    name: &str,
    block_size: usize,
    enc: Option<&EncryptionConfig>,
    mem: &Memtable,
) -> Result<()> {
    let path = dir.join(name);
    let mut w = crate::sst::Writer::create(&path, block_size, enc)?;
    let mut it = mem.iter();
    while it.advance() {
        w.add(it.entry());
    }
    w.finish()?;
    crate::vlog::sync_dir(dir)
}
