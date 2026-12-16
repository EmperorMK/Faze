use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomOrd};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::core::{Entry, FazeError, Result};
use crate::db::{is_sst_filename, DbInner, Options, DB};
use crate::encrypt::EncryptionConfig;
use crate::manifest::{read_manifest, write_manifest, Manifest, MANIFEST_NAME, MANIFEST_VERSION};
use crate::memtable::Memtable;
use crate::streams::STREAM_MARKER_FILE;
use crate::vlog::{self, sync_dir};

pub struct Snapshot {
    db: Arc<DbInner>,
    seq: u64,
    snap_id: u64,
    released: AtomicBool,
}

impl Snapshot {
    pub(crate) fn new(db: Arc<DbInner>) -> Self {
        // Capture and register atomically: see DbInner::pin_snapshot.
        let (snap_id, seq) = db.pin_snapshot();
        Self {
            db,
            seq,
            snap_id,
            released: AtomicBool::new(false),
        }
    }

    #[inline]
    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>> {
        // After release the pin is gone and compaction may drop the
        // versions this snapshot would read, so reading on would
        // silently return unpinned results. Error instead.
        if self.released.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        match self.db.get_value_only(key, self.seq)? {
            Some(v) => Ok(v),
            None => Err(FazeError::NotFound),
        }
    }

    pub fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Vec<Entry>> {
        if self.released.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        self.db.scan_range(start, end, self.seq)
    }

    pub fn release(&self) {
        if !self.released.swap(true, AtomOrd::AcqRel) {
            self.db.unregister_snap(self.snap_id);
        }
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.release();
    }
}

/// Absolute form of `path` with `.`/`..` folded and the longest
/// existing ancestor resolved through symlinks, so overlap checks
/// compare the directories that would actually be touched even
/// when the destination does not exist yet.
fn absolutize(path: &Path) -> Result<PathBuf> {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut normalized = PathBuf::new();
    for c in joined.components() {
        match c {
            Component::RootDir => normalized.push("/"),
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            Component::Normal(part) => normalized.push(part),
            Component::Prefix(_) => {}
        }
    }
    for anc in normalized.ancestors() {
        if fs::symlink_metadata(anc).is_ok() {
            if let Ok(canon) = fs::canonicalize(anc) {
                let rest = normalized.strip_prefix(anc).unwrap_or(Path::new(""));
                return Ok(canon.join(rest));
            }
            break;
        }
    }
    Ok(normalized)
}

fn paths_overlap(a: &Path, b: &Path) -> bool {
    a == b || a.starts_with(b) || b.starts_with(a)
}

fn parent_dir(path: &Path) -> PathBuf {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

fn create_parent_dirs(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    Ok(())
}

static SIBLING_COUNTER: AtomicU64 = AtomicU64::new(0);

/// A not-yet-existing sibling path for staging or for parking a
/// replaced destination, on the same filesystem as the destination
/// so the final rename is atomic.
fn sibling_path(dst: &Path, tag: &str) -> PathBuf {
    let n = SIBLING_COUNTER.fetch_add(1, AtomOrd::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let name = dst
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "faze".to_string());
    parent_dir(dst).join(format!(
        ".{}.{}-{}-{}-{}",
        name,
        tag,
        std::process::id(),
        nanos,
        n
    ))
}

fn create_staging(dst: &Path) -> Result<PathBuf> {
    for _ in 0..16 {
        let staging = sibling_path(dst, "faze-tmp");
        match fs::create_dir(&staging) {
            Ok(()) => return Ok(staging),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Err(FazeError::Other(
        "faze: could not create a staging directory next to the destination".into(),
    ))
}

/// Move a fully written staging directory into place. An existing
/// destination (an empty directory, or a previous backup the
/// caller validated) is first renamed aside and removed only
/// after the staging directory lands, so a failure mid-swap can
/// put the old destination back and the destination is never a
/// half-written mix. The rename itself is the atomic step; the
/// parent sync and trash removal after it are best effort, since
/// the new destination is already in place either way.
fn install_staging(staging: &Path, dst: &Path) -> Result<()> {
    if fs::symlink_metadata(dst).is_ok() {
        let trash = sibling_path(dst, "faze-old");
        fs::rename(dst, &trash)?;
        if let Err(e) = fs::rename(staging, dst) {
            let _ = fs::rename(&trash, dst);
            return Err(e.into());
        }
        let _ = fs::remove_dir_all(&trash);
    } else {
        fs::rename(staging, dst)?;
    }
    let _ = sync_dir(&parent_dir(dst));
    Ok(())
}

fn copy_file_sync(src: &Path, dst: &Path) -> Result<()> {
    fs::copy(src, dst)?;
    File::open(dst)?.sync_all()?;
    Ok(())
}

fn is_vlog_filename(name: &str) -> bool {
    let Some(digits) = name
        .strip_prefix("vlog-")
        .and_then(|r| r.strip_suffix(".log"))
    else {
        return false;
    };
    !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && digits.parse::<u32>().is_ok()
}

/// SST names a backup manifest lists, rejecting anything that is
/// not a plain SST filename (a crafted manifest must not be able
/// to name paths outside the backup directory).
fn manifest_ssts(m: &Manifest) -> Result<HashSet<String>> {
    let mut out = HashSet::new();
    for level in &m.levels {
        for f in level {
            if !is_sst_filename(f) {
                return Err(FazeError::Corrupt(format!(
                    "faze: manifest lists unexpected file {:?}",
                    f
                )));
            }
            out.insert(f.clone());
        }
    }
    Ok(out)
}

/// The only names a backup directory may hold: the manifest, the
/// SSTs it lists, value-log files, and the stream marker. A WAL,
/// a LOCK, an unlisted SST, or anything else means the directory
/// is not a clean backup.
fn allowed_backup_name(name: &str, ssts: &HashSet<String>) -> bool {
    name == MANIFEST_NAME
        || name == STREAM_MARKER_FILE
        || ssts.contains(name)
        || is_vlog_filename(name)
}

/// Validate a backup destination before anything is written: it
/// must be absent, an empty directory, or a previous faze backup
/// (which the new backup atomically replaces). Anything else,
/// including a live data directory (its WAL and LOCK are not
/// backup files) or a directory with unrelated files, is refused
/// untouched rather than merged into or deleted.
fn validate_backup_destination(dst: &Path, enc: Option<&EncryptionConfig>) -> Result<()> {
    let md = match fs::symlink_metadata(dst) {
        Ok(md) => md,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    if md.file_type().is_symlink() || !md.is_dir() {
        return Err(FazeError::Other(format!(
            "faze: backup destination {} exists and is not a directory",
            dst.display()
        )));
    }
    let mut names = Vec::new();
    for entry in fs::read_dir(dst)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            return Err(FazeError::Other(format!(
                "faze: backup destination {} is not empty and not a previous backup (unexpected entry {}); refusing to replace it",
                dst.display(),
                entry.file_name().to_string_lossy()
            )));
        }
        names.push(entry.file_name().to_string_lossy().into_owned());
    }
    if names.is_empty() {
        return Ok(());
    }
    if !names.iter().any(|n| n == MANIFEST_NAME) {
        return Err(FazeError::Other(format!(
            "faze: backup destination {} is not empty and not a previous backup (no {}); refusing to replace it",
            dst.display(),
            MANIFEST_NAME
        )));
    }
    let m = read_manifest(dst, enc).map_err(|e| {
        FazeError::Other(format!(
            "faze: backup destination {} is not a readable previous backup ({}); refusing to replace it",
            dst.display(),
            e
        ))
    })?;
    let ssts = manifest_ssts(&m)?;
    for name in &names {
        if !allowed_backup_name(name, &ssts) {
            return Err(FazeError::Other(format!(
                "faze: backup destination {} is not a previous backup (unexpected file {}); refusing to replace it",
                dst.display(),
                name
            )));
        }
    }
    Ok(())
}

impl DbInner {
    /// Write a consistent backup to `dst_dir`. The backup is built
    /// in a staging directory next to the destination and renamed
    /// into place only when complete, so a crash or failure leaves
    /// any previous backup at the destination intact and never a
    /// half-copied mix. The destination must be absent, empty, or
    /// a previous backup, and must not overlap the data directory.
    pub fn backup(self: &Arc<Self>, dst_dir: &Path) -> Result<()> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        if dst_dir.file_name().is_none() {
            return Err(FazeError::Other(format!(
                "faze: backup destination {} has no directory name",
                dst_dir.display()
            )));
        }
        let src_abs = absolutize(&self.opts.dir)?;
        let dst_abs = absolutize(dst_dir)?;
        if paths_overlap(&src_abs, &dst_abs) {
            return Err(FazeError::Other(format!(
                "faze: backup destination {} overlaps the data directory {}",
                dst_dir.display(),
                self.opts.dir.display()
            )));
        }
        create_parent_dirs(dst_dir)?;
        validate_backup_destination(dst_dir, self.enc.as_deref())?;
        let staging = create_staging(dst_dir)?;
        if let Err(e) = self.backup_into(&staging) {
            let _ = fs::remove_dir_all(&staging);
            return Err(e);
        }
        if let Err(e) = install_staging(&staging, dst_dir) {
            let _ = fs::remove_dir_all(&staging);
            return Err(e);
        }
        Ok(())
    }

    fn backup_into(self: &Arc<Self>, dst_dir: &Path) -> Result<()> {
        let _cl = self.compact_lock.lock();
        self.flush_oldest()?;
        {
            let mut st = self.mu.write();
            let live = std::mem::replace(&mut st.mem, Arc::new(Memtable::new()));
            st.imms.insert(0, live);
            st.mem_vlog_ref = 0;
        }
        self.flush_oldest()?;

        let (files, max_seq, lv_copy, vlog_live_map, next_file_id) = {
            let st = self.mu.read();
            let mut files = Vec::with_capacity(16);
            for fs in &st.levels {
                files.extend(fs.iter().cloned());
            }
            let vlog_live_map = if self.vlog.is_some() {
                st.vlog_live
                    .as_ref()
                    .map(|m| m.iter().map(|(&k, &v)| (k.to_string(), v)).collect())
                    .unwrap_or_default()
            } else {
                HashMap::new()
            };
            let next_file_id = st
                .manifest
                .next_file_id
                .max(self.file_id.load(AtomOrd::Relaxed));
            (
                files,
                st.manifest.max_seq,
                st.levels.clone(),
                vlog_live_map,
                next_file_id,
            )
        };

        for f in &files {
            copy_file_sync(&self.opts.dir.join(f), &dst_dir.join(f))?;
        }

        if let Some(ref vl) = self.vlog {
            for fid in vl.files().keys() {
                let name = vlog::file_name(*fid);
                copy_file_sync(&self.opts.dir.join(&name), &dst_dir.join(&name))?;
            }
        }

        // Carry the stream marker so a restored store resumes
        // sweeping immediately instead of waiting for a new stream
        // write or the first-sweep heal.
        if self.stream_seen.load(AtomOrd::Acquire)
            || fs::metadata(self.opts.dir.join(STREAM_MARKER_FILE)).is_ok()
        {
            let f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(dst_dir.join(STREAM_MARKER_FILE))?;
            f.sync_all()?;
        }

        let bm = Manifest {
            version: MANIFEST_VERSION,
            next_file_id,
            levels: lv_copy,
            max_seq,
            vlog_live: vlog_live_map,
        };
        // Manifest last, synced by write_manifest: a staging
        // directory without it is never installed, and an installed
        // backup always has its manifest.
        write_manifest(dst_dir, &bm, self.enc.as_deref())?;
        sync_dir(dst_dir)
    }
}

/// Restore a backup into `db_dir` and open it. Only the files a
/// backup is expected to hold are copied, after validating the
/// backup holds all of them and nothing else; the copy is staged
/// next to the destination and renamed into place, so the
/// destination is never a half-restored mix. The destination must
/// be absent or empty (an existing store is refused, never merged
/// into or cleared) and must not overlap the backup. When opening
/// the restored store fails, the destination is removed again so
/// the restore can be retried; the backup is never modified.
pub fn restore_backup(backup_dir: &Path, db_dir: &Path, mut opts: Options) -> Result<DB> {
    if db_dir.file_name().is_none() {
        return Err(FazeError::Other(format!(
            "faze: restore destination {} has no directory name",
            db_dir.display()
        )));
    }
    let backup_abs = absolutize(backup_dir)?;
    let dst_abs = absolutize(db_dir)?;
    if paths_overlap(&backup_abs, &dst_abs) {
        return Err(FazeError::Other(format!(
            "faze: restore destination {} overlaps the backup directory {}",
            db_dir.display(),
            backup_dir.display()
        )));
    }
    match fs::metadata(backup_dir) {
        Ok(md) if md.is_dir() => {}
        Ok(_) => {
            return Err(FazeError::Other(format!(
                "faze: backup {} is not a directory",
                backup_dir.display()
            )))
        }
        Err(e) => return Err(e.into()),
    }
    let manifest_md = fs::symlink_metadata(backup_dir.join(MANIFEST_NAME)).map_err(|_| {
        FazeError::Other(format!(
            "faze: {} is not a faze backup (no {})",
            backup_dir.display(),
            MANIFEST_NAME
        ))
    })?;
    if !manifest_md.file_type().is_file() {
        return Err(FazeError::Other(format!(
            "faze: {} is not a faze backup ({} is not a regular file)",
            backup_dir.display(),
            MANIFEST_NAME
        )));
    }
    let manifest = read_manifest(backup_dir, opts.encryption.as_deref())?;
    let ssts = manifest_ssts(&manifest)?;

    let mut present: Vec<String> = Vec::new();
    for entry in fs::read_dir(backup_dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !entry.file_type()?.is_file() {
            return Err(FazeError::Other(format!(
                "faze: unexpected entry in backup: {}",
                name
            )));
        }
        if !allowed_backup_name(&name, &ssts) {
            return Err(FazeError::Other(format!(
                "faze: unexpected file in backup: {}",
                name
            )));
        }
        present.push(name);
    }
    present.sort();
    let present_set: HashSet<&str> = present.iter().map(|s| s.as_str()).collect();
    for f in &ssts {
        if !present_set.contains(f.as_str()) {
            return Err(FazeError::Corrupt(format!(
                "faze: backup is missing SST {} listed in its manifest",
                f
            )));
        }
    }
    for (fid, &live) in &manifest.vlog_live {
        let fid: u32 = fid.parse().map_err(|_| {
            FazeError::Corrupt(format!(
                "faze: backup manifest has unexpected vlog id {:?}",
                fid
            ))
        })?;
        if live > 0 && !present_set.contains(vlog::file_name(fid).as_str()) {
            return Err(FazeError::Corrupt(format!(
                "faze: backup is missing {} with {} live bytes in its manifest",
                vlog::file_name(fid),
                live
            )));
        }
    }

    match fs::symlink_metadata(db_dir) {
        Ok(md) => {
            if md.file_type().is_symlink() || !md.is_dir() {
                return Err(FazeError::Other(format!(
                    "faze: restore destination {} exists and is not a directory",
                    db_dir.display()
                )));
            }
            if fs::read_dir(db_dir)?.next().is_some() {
                return Err(FazeError::Other(format!(
                    "faze: restore destination {} exists and is not empty; refusing to overwrite it",
                    db_dir.display()
                )));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }

    create_parent_dirs(db_dir)?;
    let staging = create_staging(db_dir)?;
    let staged = (|| -> Result<()> {
        for name in &present {
            copy_file_sync(&backup_dir.join(name), &staging.join(name))?;
        }
        sync_dir(&staging)
    })();
    if let Err(e) = staged {
        let _ = fs::remove_dir_all(&staging);
        return Err(e);
    }
    if let Err(e) = install_staging(&staging, db_dir) {
        let _ = fs::remove_dir_all(&staging);
        return Err(e);
    }

    opts.dir = db_dir.to_path_buf();
    match DB::open(opts) {
        Ok(db) => Ok(db),
        Err(e) => {
            let _ = fs::remove_dir_all(db_dir);
            let _ = sync_dir(&parent_dir(db_dir));
            Err(e)
        }
    }
}
