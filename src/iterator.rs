use std::sync::atomic::{AtomicBool, Ordering as AtomOrd};
use std::sync::Arc;

use parking_lot::Mutex;
use rustc_hash::FxHashSet;

use crate::core::{Entry, EntryRef, FazeError, KIND_PUT, KIND_VPUT};
use crate::db::DbInner;
use crate::iter::{MergeIter, MergeSource, SourceIter, SstIterSource};
use crate::memtable::OwnedMemIter;
use crate::txn::ReadSet;

#[derive(Clone, Copy, PartialEq, Eq)]
enum CurSource {
    None,
    Storage,
    Overlay(usize),
}

pub struct DbIterator {
    db: Option<Arc<DbInner>>,
    m: Option<MergeIter>,
    at: u64,
    end: Option<Vec<u8>>,
    err: Option<FazeError>,

    last: Vec<u8>,
    have: bool,

    overlay: Vec<Entry>,
    ov_idx: usize,
    hide: FxHashSet<Vec<u8>>,

    has_pend: bool,
    pend_vlog: Option<Vec<u8>>,
    cur_vlog: Option<Vec<u8>>,
    cur_src: CurSource,

    keys_only: bool,
    /// Raw stored entries: value-log pointers are yielded
    /// unresolved (kind KIND_VPUT, 16 byte pointer value) instead
    /// of being dereferenced or emptied. For audit tooling that
    /// accounts live pointers; normal readers never want this.
    raw_vlog: bool,
    /// Set for transaction iterators: every key yielded is
    /// recorded in the transaction's read set.
    read_tracker: Option<Arc<Mutex<ReadSet>>>,
    snap_id: u64,
    pinned: AtomicBool,
}

impl DbIterator {
    pub(crate) fn closed_err(err: FazeError) -> Self {
        Self {
            db: None,
            m: None,
            at: 0,
            end: None,
            err: Some(err),
            last: Vec::new(),
            have: false,
            overlay: Vec::new(),
            ov_idx: 0,
            hide: FxHashSet::default(),
            has_pend: false,
            pend_vlog: None,
            cur_vlog: None,
            cur_src: CurSource::None,
            keys_only: false,
            raw_vlog: false,
            read_tracker: None,
            snap_id: 0,
            pinned: AtomicBool::new(false),
        }
    }

    pub(crate) fn new_db(
        db: Arc<DbInner>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        keys_only: bool,
    ) -> Self {
        if db.closed.load(AtomOrd::Acquire) {
            return Self::closed_err(FazeError::Closed);
        }
        // Pin before assembling, atomically with the sequence
        // capture: registering after assembly left a window where
        // compaction could drop versions this iterator reads.
        let (snap_id, at) = db.pin_snapshot();
        let mut it = Self::assemble(Arc::clone(&db), start, end, at, keys_only, Vec::new(), FxHashSet::default());
        if it.err.is_none() {
            it.snap_id = snap_id;
            it.pinned.store(true, AtomOrd::Release);
        } else {
            db.unregister_snap(snap_id);
        }
        it
    }

    pub(crate) fn new_db_raw(
        db: Arc<DbInner>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Self {
        let mut it = Self::new_db(db, start, end, true);
        it.raw_vlog = true;
        it
    }

    pub(crate) fn new_txn(
        db: Arc<DbInner>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        at: u64,
        overlay: Vec<Entry>,
        hide: FxHashSet<Vec<u8>>,
        read_tracker: Arc<Mutex<ReadSet>>,
    ) -> Self {
        if db.closed.load(AtomOrd::Acquire) {
            return Self::closed_err(FazeError::Closed);
        }
        // Pin before assembling; the transaction pin covers the
        // sequence until here, this pin covers the iterator's life.
        let snap_id = db.register_snap(at);
        let mut it = Self::assemble(Arc::clone(&db), start, end, at, false, overlay, hide);
        it.read_tracker = Some(read_tracker);
        if it.err.is_none() {
            it.snap_id = snap_id;
            it.pinned.store(true, AtomOrd::Release);
        } else {
            db.unregister_snap(snap_id);
        }
        it
    }

    fn assemble(
        db: Arc<DbInner>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        at: u64,
        keys_only: bool,
        overlay: Vec<Entry>,
        hide: FxHashSet<Vec<u8>>,
    ) -> Self {
        let start_b = start.unwrap_or(&[]);
        let mut srcs: Vec<MergeSource> = Vec::new();
        let mut init_err: Option<FazeError> = None;

        {
            let st = db.mu.read();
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

            let mut add_files = |files: &[String]| -> bool {
                for f in files {
                    match db.reader(f) {
                        Ok(guard) => match guard.reader().seek_ge(start_b, at) {
                            Ok(bit) => {
                                srcs.push(MergeSource {
                                    iter: SourceIter::Sst(SstIterSource::new(guard, bit)),
                                    rank,
                                });
                                rank += 1;
                            }
                            Err(e) => {
                                init_err = Some(e);
                                return false;
                            }
                        },
                        Err(e) => {
                            init_err = Some(e);
                            return false;
                        }
                    }
                }
                true
            };

            let mut l0 = st.levels[0].clone();
            l0.sort_unstable_by(|a, b| b.cmp(a));
            if add_files(&l0) {
                for lv in 1..st.levels.len() {
                    if let Some(view) = db.get_or_build_sorted_level(lv, &st.levels[lv]) {
                        let (lo, hi) = crate::db::span_window(&view.files, start_b, end);
                        let names: Vec<String> = view.files[lo..hi]
                            .iter()
                            .map(|lf| lf.name.clone())
                            .collect();
                        if !add_files(&names) {
                            break;
                        }
                    } else if !add_files(&st.levels[lv]) {
                        break;
                    }
                }
            }
        }

        let m = if init_err.is_none() {
            Some(MergeIter::new(srcs))
        } else {
            None
        };

        Self {
            db: Some(db),
            m,
            at,
            end: end.map(|e| e.to_vec()),
            err: init_err,
            last: Vec::new(),
            have: false,
            overlay,
            ov_idx: 0,
            hide,
            has_pend: false,
            pend_vlog: None,
            cur_vlog: None,
            cur_src: CurSource::None,
            keys_only,
            raw_vlog: false,
            read_tracker: None,
            snap_id: 0,
            pinned: AtomicBool::new(false),
        }
    }

    /// The sequence this iterator reads at. Entries it yields have
    /// seq <= this value, and its snapshot pin stays registered until
    /// close/drop, which keeps conflict records for later writes
    /// from being pruned. Conditional deletes key off this.
    pub(crate) fn seq(&self) -> u64 {
        self.at
    }

    pub fn next(&mut self) -> bool {
        if self.err.is_some() || self.m.is_none() {
            self.cur_src = CurSource::None;
            return false;
        }
        if !self.has_pend {
            self.cur_src = CurSource::None;
            self.fetch();
        }
        let take_overlay = if self.ov_idx < self.overlay.len() {
            if !self.has_pend {
                true
            } else {
                let m = self.m.as_ref().unwrap();
                self.overlay[self.ov_idx].key.as_slice() < m.entry().key
            }
        } else {
            false
        };

        if take_overlay {
            let idx = self.ov_idx;
            self.ov_idx += 1;
            self.last.clear();
            self.last.extend_from_slice(&self.overlay[idx].key);
            self.have = true;
            self.cur_vlog = None;
            self.cur_src = CurSource::Overlay(idx);
            self.record_read();
            return true;
        }
        if !self.has_pend {
            self.cur_src = CurSource::None;
            return false;
        }
        self.has_pend = false;
        self.cur_vlog = self.pend_vlog.take();
        {
            let m = self.m.as_ref().unwrap();
            let k = m.entry().key;
            self.last.clear();
            self.last.extend_from_slice(k);
            self.have = true;
        }
        self.cur_src = CurSource::Storage;
        self.record_read();
        true
    }

    fn record_read(&self) {
        if let Some(tracker) = &self.read_tracker {
            tracker.lock().record_key(&self.last);
        }
    }

    fn fetch(&mut self) -> bool {
        let Some(ref mut m) = self.m else {
            return false;
        };
        let Some(ref db) = self.db else {
            return false;
        };
        loop {
            if !m.advance() {
                if let Some(e) = m.take_err() {
                    self.err = Some(e);
                }
                return false;
            }
            let e = m.entry();
            if e.seq > self.at {
                continue;
            }
            if self.have && e.key == self.last.as_slice() {
                continue;
            }
            if let Some(ref end_b) = self.end {
                if e.key >= end_b.as_slice() {
                    return false;
                }
            }
            if !self.hide.is_empty() && self.hide.contains(e.key) {
                continue;
            }
            if e.is_tomb() {
                self.last.clear();
                self.last.extend_from_slice(e.key);
                self.have = true;
                continue;
            }
            if e.kind == KIND_VPUT && !self.keys_only && !self.raw_vlog {
                match db.deref_vlog_bytes(e.kind, e.value, e.key) {
                    Ok(v) => self.pend_vlog = Some(v),
                    Err(err) => {
                        self.err = Some(err);
                        return false;
                    }
                }
            } else {
                self.pend_vlog = None;
            }
            self.has_pend = true;
            return true;
        }
    }

    #[inline]
    pub fn entry(&self) -> Option<EntryRef<'_>> {
        match self.cur_src {
            CurSource::None => None,
            CurSource::Overlay(idx) => {
                let e = &self.overlay[idx];
                Some(EntryRef {
                    key: &e.key,
                    value: if self.keys_only { &[] } else { &e.value },
                    seq: e.seq,
                    kind: e.kind,
                    write_time: e.write_time,
                })
            }
            CurSource::Storage => {
                let mut e = self.m.as_ref()?.entry();
                if self.raw_vlog {
                    // Stored form, pointer unresolved.
                } else if self.keys_only {
                    e.value = &[];
                } else if let Some(ref v) = self.cur_vlog {
                    e.value = v;
                    e.kind = KIND_PUT;
                }
                Some(e)
            }
        }
    }

    #[inline]
    pub fn err(&self) -> Option<&FazeError> {
        self.err.as_ref()
    }

    #[inline]
    pub fn take_err(&mut self) -> Option<FazeError> {
        self.err.take()
    }

    pub fn close(&mut self) {
        self.cur_src = CurSource::None;
        self.has_pend = false;
        self.pend_vlog = None;
        self.cur_vlog = None;
        self.m = None;
        if self.pinned.swap(false, AtomOrd::AcqRel) {
            if let Some(ref db) = self.db {
                db.unregister_snap(self.snap_id);
            }
        }
    }
}

impl Drop for DbIterator {
    fn drop(&mut self) {
        self.close();
    }
}
