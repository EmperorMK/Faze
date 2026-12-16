use std::sync::atomic::{AtomicBool, Ordering as AtomOrd};
use std::sync::Arc;

use parking_lot::Mutex;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::core::{Entry, FazeError, Result, KIND_PUT, KIND_TOMB};
use crate::db::DbInner;
use crate::iterator::DbIterator;

/// One predicate read: every key in the range was observed (or, for
/// an iterator, will be observed) at the transaction's read
/// sequence, so a concurrent write to any key in the range,
/// including an insert of a key that did not exist, conflicts at
/// commit. `scan` ranges are inclusive at the end, iterator ranges
/// half-open, matching each API's bounds.
#[derive(Clone)]
pub(crate) struct ReadRange {
    pub(crate) start: Option<Vec<u8>>,
    pub(crate) end: Option<Vec<u8>>,
    pub(crate) end_inclusive: bool,
}

impl ReadRange {
    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        if let Some(start) = &self.start {
            if key < start.as_slice() {
                return false;
            }
        }
        if let Some(end) = &self.end {
            if self.end_inclusive {
                if key > end.as_slice() {
                    return false;
                }
            } else if key >= end.as_slice() {
                return false;
            }
        }
        true
    }
}

/// Keys and ranges a transaction has read. Shared with iterators
/// the transaction hands out, so keys they yield land in the read
/// set even though the iterator outlives the call that created it.
/// Lock order: TxnInner first, then this, never the reverse.
#[derive(Default)]
pub(crate) struct ReadSet {
    pub(crate) keys: FxHashSet<Vec<u8>>,
    pub(crate) ranges: Vec<ReadRange>,
}

impl ReadSet {
    pub(crate) fn record_key(&mut self, key: &[u8]) {
        if !self.keys.contains(key) {
            self.keys.insert(key.to_vec());
        }
    }
}

struct TxnInner {
    writes: FxHashMap<Vec<u8>, Entry>,
    /// Set once the transaction is finished: a commit attempt (successful
    /// or not), a rollback, or a commit against a closed DB. A finished
    /// transaction rejects every further operation instead of silently
    /// doing nothing, so a retried commit can never report success for
    /// writes that were never applied.
    done: bool,
    /// The finishing commit failed with a conflict. Retrying commit
    /// reports Conflict again (the original outcome) rather than Closed.
    failed_conflict: bool,
}

pub struct Txn {
    db: Arc<DbInner>,
    read_seq: u64,
    snap_id: u64,
    registered: AtomicBool,
    inner: Mutex<TxnInner>,
    read_set: Arc<Mutex<ReadSet>>,
}

impl Txn {
    pub(crate) fn new(db: Arc<DbInner>) -> Self {
        // Capture and register atomically: see DbInner::pin_snapshot.
        let (snap_id, read_seq) = db.pin_snapshot();
        Self {
            db,
            read_seq,
            snap_id,
            registered: AtomicBool::new(true),
            inner: Mutex::new(TxnInner {
                writes: FxHashMap::default(),
                done: false,
                failed_conflict: false,
            }),
            read_set: Arc::new(Mutex::new(ReadSet::default())),
        }
    }

    fn unregister(&self) {
        if self.registered.swap(false, AtomOrd::AcqRel) {
            self.db.unregister_snap(self.snap_id);
        }
    }

    /// Mark the transaction finished and release its snapshot pin.
    fn finish(&self, failed_conflict: bool) {
        {
            let mut inner = self.inner.lock();
            inner.done = true;
            if failed_conflict {
                inner.failed_conflict = true;
            }
            inner.writes.clear();
        }
        {
            let mut reads = self.read_set.lock();
            reads.keys.clear();
            reads.ranges.clear();
        }
        self.unregister();
    }

    fn check_open(&self) -> Result<()> {
        if self.inner.lock().done {
            return Err(FazeError::Closed);
        }
        if self.db.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn buffer(&self, key: &[u8], value: &[u8], kind: u8) -> Result<()> {
        // Reject oversize at buffer time, before the transaction
        // carries a write that can never commit. The batch total
        // is validated again at commit.
        self.db.validate_write(key.len(), value.len(), kind)?;
        let e = Entry {
            key: key.to_vec(),
            value: value.to_vec(),
            seq: 0,
            kind,
            write_time: 0,
        };
        let mut inner = self.inner.lock();
        if inner.done {
            return Err(FazeError::Closed);
        }
        if let Some(slot) = inner.writes.get_mut(key) {
            *slot = e;
        } else {
            inner.writes.insert(key.to_vec(), e);
        }
        Ok(())
    }

    /// Buffer a write. An empty value is a real value, distinct
    /// from a tombstone, matching DB::put and batch entries.
    pub fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.buffer(key, value, KIND_PUT)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.buffer(key, &[], KIND_TOMB)
    }

    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>> {
        self.check_open()?;
        {
            let inner = self.inner.lock();
            if let Some(e) = inner.writes.get(key) {
                let is_tomb = e.is_tomb();
                let val = if is_tomb { Vec::new() } else { e.value.clone() };
                self.read_set.lock().record_key(key);
                return if is_tomb {
                    Err(FazeError::NotFound)
                } else {
                    Ok(val)
                };
            }
        }
        let val = self.db.get_value_only(key, self.read_seq)?;
        self.read_set.lock().record_key(key);
        match val {
            Some(v) => Ok(v),
            None => Err(FazeError::NotFound),
        }
    }

    pub fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Vec<Entry>> {
        self.check_open()?;
        let base = self.db.scan_range(start, end, self.read_seq)?;
        let inner = self.inner.lock();
        // Predicate read over the whole inclusive range, so an
        // insert into a gap conflicts at commit (no phantoms),
        // plus the exact keys observed below.
        let mut reads = self.read_set.lock();
        reads.ranges.push(ReadRange {
            start: start.map(|s| s.to_vec()),
            end: end.map(|e| e.to_vec()),
            end_inclusive: true,
        });
        let mut writes: Vec<Entry> = Vec::with_capacity(inner.writes.len());
        for e in inner.writes.values() {
            if let Some(s) = start {
                if e.key.as_slice() < s {
                    continue;
                }
            }
            if let Some(end_b) = end {
                if e.key.as_slice() > end_b {
                    continue;
                }
            }
            writes.push(e.clone());
        }
        writes.sort_by(|a, b| a.key.cmp(&b.key));

        let mut out = Vec::with_capacity(base.len() + writes.len());
        let mut i = 0usize;
        let mut j = 0usize;
        while i < base.len() || j < writes.len() {
            if j >= writes.len() {
                reads.record_key(&base[i].key);
                out.push(base[i].clone());
                i += 1;
                continue;
            }
            if i < base.len() {
                match base[i].key.cmp(&writes[j].key) {
                    std::cmp::Ordering::Less => {
                        reads.record_key(&base[i].key);
                        out.push(base[i].clone());
                        i += 1;
                        continue;
                    }
                    std::cmp::Ordering::Equal => {
                        reads.record_key(&base[i].key);
                        i += 1;
                    }
                    std::cmp::Ordering::Greater => {}
                }
            }
            let e = writes[j].clone();
            reads.record_key(&e.key);
            j += 1;
            if !e.is_tomb() {
                out.push(e);
            }
        }
        Ok(out)
    }

    pub fn iterator(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<DbIterator> {
        self.check_open()?;
        let mut hide = FxHashSet::default();
        let mut overlay = Vec::new();
        {
            let inner = self.inner.lock();
            for (k, e) in &inner.writes {
                if let Some(s) = start {
                    if k.as_slice() < s {
                        continue;
                    }
                }
                if let Some(end_b) = end {
                    if k.as_slice() >= end_b {
                        continue;
                    }
                }
                hide.insert(k.clone());
                if !e.is_tomb() {
                    overlay.push(e.clone());
                }
            }
        }
        overlay.sort_by(|a, b| a.key.cmp(&b.key));
        // Predicate read over the iterator's half-open range,
        // recorded at creation: a concurrent insert or update
        // anywhere in the range conflicts at commit, even in a
        // part the caller has not consumed yet. That is
        // conservative (a partial iteration can conflict on a key
        // it never reached) but never misses a phantom. Keys the
        // iterator yields are also recorded exactly, through the
        // shared read set.
        self.read_set.lock().ranges.push(ReadRange {
            start: start.map(|s| s.to_vec()),
            end: end.map(|e| e.to_vec()),
            end_inclusive: false,
        });
        Ok(DbIterator::new_txn(
            Arc::clone(&self.db),
            start,
            end,
            self.read_seq,
            overlay,
            hide,
            Arc::clone(&self.read_set),
        ))
    }

    pub fn delete_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<()> {
        let mut it = self.iterator(start, end)?;
        while it.next() {
            if let Some(e) = it.entry() {
                let key = e.key.to_vec();
                self.buffer(&key, &[], KIND_TOMB)?;
            }
        }
        if let Some(e) = it.take_err() {
            return Err(e);
        }
        Ok(())
    }

    /// True when any write key, read key, or read range was
    /// claimed by a write after this transaction's read sequence.
    /// The conflict map retains every claim newer than the oldest
    /// snapshot pin, and this transaction's pin is registered, so
    /// no claim that could conflict here has been pruned. Range
    /// validation scans the retained claims once.
    fn has_conflict(
        &self,
        cm: &crate::db::CommitState,
        entries: &[Entry],
        reads: &ReadSet,
    ) -> bool {
        for e in entries {
            if let Some(&s) = cm.conflicts.get(e.key.as_slice()) {
                if s > self.read_seq {
                    return true;
                }
            }
        }
        for k in &reads.keys {
            if let Some(&s) = cm.conflicts.get(k.as_slice()) {
                if s > self.read_seq {
                    return true;
                }
            }
        }
        if !reads.ranges.is_empty() {
            for (k, &s) in &cm.conflicts {
                if s > self.read_seq && reads.ranges.iter().any(|r| r.contains(k)) {
                    return true;
                }
            }
        }
        false
    }

    /// Commit the transaction. A commit attempt finishes the
    /// transaction whether it succeeds or fails: the snapshot pin is
    /// released on every path, and any later operation errors (a
    /// retried commit after a conflict reports Conflict again, every
    /// other use after finishing reports Closed). Nothing is applied
    /// by a retried commit.
    ///
    /// Read-only transactions validate their reads too: committing
    /// one whose read keys or ranges changed underneath it returns
    /// Conflict, so a caller can rely on the reads still being
    /// current at commit. Reads recorded after commit (an iterator
    /// consumed past it) are not validated; consume iterators
    /// before committing.
    pub fn commit(&self) -> Result<()> {
        let (mut entries, reads) = {
            let mut inner = self.inner.lock();
            if inner.done {
                return Err(if inner.failed_conflict {
                    FazeError::Conflict
                } else {
                    FazeError::Closed
                });
            }
            // From here the attempt owns the outcome: mark finished and
            // drain before validation so no failure path can leave a
            // half-open transaction behind.
            inner.done = true;
            if self.db.closed.load(AtomOrd::Acquire) {
                drop(inner);
                self.unregister();
                return Err(FazeError::Closed);
            }
            let mut entries: Vec<Entry> = inner.writes.drain().map(|(_, v)| v).collect();
            entries.sort_by(|a, b| a.key.cmp(&b.key));
            let reads = std::mem::take(&mut *self.read_set.lock());
            (entries, reads)
        };

        if entries.is_empty() {
            // Read-only commit: validate the read set and ranges
            // instead of reporting success over stale reads.
            let conflict = {
                let cm = self.db.commit_mu.lock();
                self.has_conflict(&cm, &entries, &reads)
            };
            if conflict {
                self.finish(true);
                return Err(FazeError::Conflict);
            }
            self.finish(false);
            return Ok(());
        }

        // Whole-batch size check before claiming a sequence or
        // conflict records: an oversize batch applies nothing.
        if let Err(e) = self.db.validate_batch(&entries) {
            self.finish(false);
            return Err(e);
        }

        let seq = {
            let mut cm = self.db.commit_mu.lock();
            if self.has_conflict(&cm, &entries, &reads) {
                drop(cm);
                self.finish(true);
                return Err(FazeError::Conflict);
            }
            let seq = self.db.seq.fetch_add(1, AtomOrd::AcqRel);
            for e in &mut entries {
                e.seq = seq;
            }
            self.db.prune_conflicts_locked(&mut cm);
            for e in &entries {
                if let Some(slot) = cm.conflicts.get_mut(e.key.as_slice()) {
                    *slot = seq;
                } else {
                    cm.conflicts.insert(e.key.as_slice().into(), seq);
                }
            }
            if seq > cm.conflict_max_seq {
                cm.conflict_max_seq = seq;
            }
            self.db.applying.fetch_add(1, AtomOrd::AcqRel);
            seq
        };

        let rollback_keys: Vec<Vec<u8>> = entries.iter().map(|e| e.key.clone()).collect();
        let res = self.db.commit_batch(entries, seq);
        self.db.applying.fetch_sub(1, AtomOrd::AcqRel);
        if let Err(err) = res {
            let mut cm = self.db.commit_mu.lock();
            for k in &rollback_keys {
                if cm.conflicts.get(k.as_slice()) == Some(&seq) {
                    cm.conflicts.remove(k.as_slice());
                }
            }
            drop(cm);
            self.finish(false);
            return Err(err);
        }

        self.finish(false);
        Ok(())
    }

    pub fn rollback(&self) -> Result<()> {
        if self.inner.lock().done {
            return Err(FazeError::Closed);
        }
        self.finish(false);
        Ok(())
    }
}

impl Drop for Txn {
    fn drop(&mut self) {
        self.unregister();
    }
}
