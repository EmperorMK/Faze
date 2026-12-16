use std::sync::atomic::{AtomicBool, Ordering as AtomOrd};
use std::sync::Arc;

use parking_lot::Mutex;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::core::{Entry, FazeError, Result, KIND_PUT, KIND_TOMB};
use crate::db::DbInner;
use crate::iterator::DbIterator;

struct TxnInner {
    writes: FxHashMap<Vec<u8>, Entry>,
    reads: FxHashSet<Vec<u8>>,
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
}

impl Txn {
    pub(crate) fn new(db: Arc<DbInner>) -> Self {
        let read_seq = db.visible_seq.load(AtomOrd::Acquire);
        let snap_id = db.register_snap(read_seq);
        Self {
            db,
            read_seq,
            snap_id,
            registered: AtomicBool::new(true),
            inner: Mutex::new(TxnInner {
                writes: FxHashMap::default(),
                reads: FxHashSet::default(),
                done: false,
                failed_conflict: false,
            }),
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
            inner.reads.clear();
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
    pub(crate) fn buffer(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let kind = if value.is_empty() { KIND_TOMB } else { KIND_PUT };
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

    pub fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.buffer(key, value)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.buffer(key, &[])
    }

    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>> {
        self.check_open()?;
        {
            let mut inner = self.inner.lock();
            if let Some(e) = inner.writes.get(key) {
                let is_tomb = e.is_tomb();
                let val = if is_tomb { Vec::new() } else { e.value.clone() };
                if !inner.reads.contains(key) {
                    inner.reads.insert(key.to_vec());
                }
                return if is_tomb {
                    Err(FazeError::NotFound)
                } else {
                    Ok(val)
                };
            }
        }
        let val = self.db.get_value_only(key, self.read_seq)?;
        {
            let mut inner = self.inner.lock();
            if !inner.reads.contains(key) {
                inner.reads.insert(key.to_vec());
            }
        }
        match val {
            Some(v) => Ok(v),
            None => Err(FazeError::NotFound),
        }
    }

    pub fn scan(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Vec<Entry>> {
        self.check_open()?;
        let base = self.db.scan_range(start, end, self.read_seq)?;
        let mut inner = self.inner.lock();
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
                if !inner.reads.contains(base[i].key.as_slice()) {
                    inner.reads.insert(base[i].key.clone());
                }
                out.push(base[i].clone());
                i += 1;
                continue;
            }
            if i < base.len() {
                match base[i].key.cmp(&writes[j].key) {
                    std::cmp::Ordering::Less => {
                        if !inner.reads.contains(base[i].key.as_slice()) {
                            inner.reads.insert(base[i].key.clone());
                        }
                        out.push(base[i].clone());
                        i += 1;
                        continue;
                    }
                    std::cmp::Ordering::Equal => {
                        if !inner.reads.contains(base[i].key.as_slice()) {
                            inner.reads.insert(base[i].key.clone());
                        }
                        i += 1;
                    }
                    std::cmp::Ordering::Greater => {}
                }
            }
            let e = writes[j].clone();
            if !inner.reads.contains(e.key.as_slice()) {
                inner.reads.insert(e.key.clone());
            }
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
        Ok(DbIterator::new_txn(
            Arc::clone(&self.db),
            start,
            end,
            self.read_seq,
            overlay,
            hide,
        ))
    }

    pub fn delete_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<()> {
        let mut it = self.iterator(start, end)?;
        while it.next() {
            if let Some(e) = it.entry() {
                let key = e.key.to_vec();
                self.buffer(&key, &[])?;
            }
        }
        if let Some(e) = it.take_err() {
            return Err(e);
        }
        Ok(())
    }

    /// Commit the transaction. A commit attempt finishes the
    /// transaction whether it succeeds or fails: the snapshot pin is
    /// released on every path, and any later operation errors (a
    /// retried commit after a conflict reports Conflict again, every
    /// other use after finishing reports Closed). Nothing is applied
    /// by a retried commit.
    pub fn commit(&self) -> Result<()> {
        let (mut entries, read_set) = {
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
            if inner.writes.is_empty() {
                drop(inner);
                self.unregister();
                return Ok(());
            }
            let mut entries: Vec<Entry> = inner.writes.drain().map(|(_, v)| v).collect();
            entries.sort_by(|a, b| a.key.cmp(&b.key));
            let read_set: Vec<Vec<u8>> = inner.reads.drain().collect();
            (entries, read_set)
        };

        let seq = {
            let mut cm = self.db.commit_mu.lock();
            for e in &entries {
                if let Some(&s) = cm.conflicts.get(e.key.as_slice()) {
                    if s > self.read_seq {
                        drop(cm);
                        self.finish(true);
                        return Err(FazeError::Conflict);
                    }
                }
            }
            for k in &read_set {
                if let Some(&s) = cm.conflicts.get(k.as_slice()) {
                    if s > self.read_seq {
                        drop(cm);
                        self.finish(true);
                        return Err(FazeError::Conflict);
                    }
                }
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
