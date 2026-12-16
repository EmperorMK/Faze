use std::collections::HashMap;
use std::fs::{self, File};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering as AtomOrd};
use std::sync::Arc;

use crate::core::{Entry, FazeError, Result};
use crate::db::{DbInner, Options, DB};
use crate::manifest::{write_manifest, Manifest};
use crate::memtable::Memtable;
use crate::vlog;

pub struct Snapshot {
    db: Arc<DbInner>,
    seq: u64,
    snap_id: u64,
    released: AtomicBool,
}

impl Snapshot {
    pub(crate) fn new(db: Arc<DbInner>) -> Self {
        let seq = db.visible_seq.load(AtomOrd::Acquire);
        let snap_id = db.register_snap(seq);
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

impl DbInner {
    pub fn backup(self: &Arc<Self>, dst_dir: &Path) -> Result<()> {
        fs::create_dir_all(dst_dir)?;
        let _cl = self.compact_lock.lock();
        self.flush_oldest();
        {
            let mut st = self.mu.write();
            let live = std::mem::replace(&mut st.mem, Arc::new(Memtable::new()));
            st.imms.insert(0, live);
            st.mem_vlog_ref = 0;
        }
        self.flush_oldest();

        let (files, max_seq, lv_copy, vlog_live_map) = {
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
            (files, st.manifest.max_seq, st.levels.clone(), vlog_live_map)
        };

        for f in &files {
            let src_p = self.opts.dir.join(f);
            let dst_p = dst_dir.join(f);
            fs::copy(&src_p, &dst_p)?;
            File::open(&dst_p)?.sync_all()?;
        }

        if let Some(ref vl) = self.vlog {
            for fid in vl.files().keys() {
                let name = vlog::file_name(*fid);
                fs::copy(self.opts.dir.join(&name), dst_dir.join(&name))?;
            }
        }

        let bm = Manifest {
            version: 1,
            next_file_id: 0,
            levels: lv_copy,
            max_seq,
            vlog_live: vlog_live_map,
        };
        write_manifest(dst_dir, &bm, self.enc.as_deref())
    }
}

pub fn restore_backup(backup_dir: &Path, db_dir: &Path, mut opts: Options) -> Result<DB> {
    fs::create_dir_all(db_dir)?;
    for entry in fs::read_dir(backup_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if entry.file_type()?.is_dir() {
            return Err(FazeError::Other(format!(
                "faze: unexpected dir in backup: {}",
                name.to_string_lossy()
            )));
        }
        fs::copy(entry.path(), db_dir.join(name))?;
    }
    opts.dir = db_dir.to_path_buf();
    DB::open(opts)
}
