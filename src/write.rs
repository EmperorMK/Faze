use std::collections::HashMap;
use std::sync::atomic::Ordering as AtomOrd;
use std::sync::Arc;
use std::time::Duration;

use crate::core::{Entry, EntryRef, FazeError, Result, VLogPtr, KIND_VPUT};
use crate::db::{now_unix_nanos, DbInner, DbState, FLUSH_BACKLOG_LIMIT};
use crate::manifest::write_manifest;
use crate::memtable::Memtable;
use crate::sst;
use crate::wal::RecordRef;

impl DbInner {
    pub(crate) fn commit_single(
        self: &Arc<Self>,
        key: &[u8],
        value: &[u8],
        seq: u64,
        kind: u8,
        write_time: i64,
    ) -> Result<()> {
        let res = self.commit_single_inner(key, value, seq, kind, write_time);
        if res.is_err() {
            // The seq was claimed but nothing landed in a memtable. Mark it
            // complete so a burned seq cannot stall the visible watermark.
            self.complete_seq(seq);
        }
        res
    }

    fn commit_single_inner(
        self: &Arc<Self>,
        key: &[u8],
        value: &[u8],
        seq: u64,
        kind: u8,
        write_time: i64,
    ) -> Result<()> {
        // Reject oversize before the value-log append, so a failed
        // write leaves nothing behind anywhere.
        self.validate_write(key.len(), value.len(), kind)?;
        let now = if write_time == 0 {
            now_unix_nanos()
        } else {
            write_time
        };
        let vptr_buf;
        let mut separated_ptr: Option<VLogPtr> = None;
        let rec_entry = if self.separates_value(kind, value.len()) {
            let vl = self.vlog.as_ref().unwrap();
            let p = vl
                .append(value)
                .map_err(|e| FazeError::Other(format!("faze: vlog append: {}", e)))?;
            vptr_buf = p.encode();
            separated_ptr = Some(p);
            EntryRef {
                key,
                value: &vptr_buf,
                seq,
                kind: KIND_VPUT,
                write_time: now,
            }
        } else {
            EntryRef {
                key,
                value,
                seq,
                kind,
                write_time: now,
            }
        };

        let (rotated, backlog) = {
            // Hold the checkpoint barrier across (WAL append, memtable insert):
            // a WAL truncation may never drop a record that has not landed in a
            // memtable yet.
            let _bar = self.ckpt_mu.read();
            {
                let w_opt = self.wal.read();
                let w = w_opt.as_ref().ok_or(FazeError::Closed)?;
                w.append(RecordRef {
                    seq,
                    entries: std::slice::from_ref(&rec_entry),
                })?;
                self.wal_bytes_est.fetch_add(
                    (12 + 17 + rec_entry.key.len() + rec_entry.value.len()) as i64,
                    AtomOrd::Relaxed,
                );
            }

            let mut st = self.mu.write();
            st.mem.put(
                rec_entry.key,
                rec_entry.value,
                rec_entry.seq,
                rec_entry.kind,
                rec_entry.write_time,
            );
            if let Some(p) = separated_ptr {
                let map = st.vlog_live.get_or_insert_with(HashMap::new);
                *map.entry(p.fid).or_insert(0) += p.len as i64;
                st.mem_vlog_ref += p.len as i64;
            }
            // Complete the seq while still holding the state lock:
            // a manifest save copies vlog_live and reads the visible
            // watermark under the same lock, so the pair it persists
            // is exact. That exactness is what lets WAL replay skip
            // references at or below the manifest max_seq instead of
            // double-counting them.
            self.complete_seq(seq);
            if st.mem.size_bytes() >= self.opts.memtable_size
                || st.mem_vlog_ref >= self.opts.memtable_size
            {
                let full = std::mem::replace(&mut st.mem, Arc::new(Memtable::new()));
                st.imms.insert(0, full);
                st.mem_vlog_ref = 0;
                (true, st.imms.len())
            } else {
                (false, 0)
            }
        };

        if rotated {
            if backlog >= FLUSH_BACKLOG_LIMIT
                && self.flush_backoff_remaining().is_zero()
            {
                let _ = self.flush_oldest();
            } else {
                self.signal_flush();
            }
            self.maybe_compact();
        }
        self.maybe_signal_checkpoint();
        Ok(())
    }

    pub(crate) fn commit_batch(self: &Arc<Self>, entries: Vec<Entry>, seq: u64) -> Result<()> {
        let res = self.commit_batch_inner(entries, seq);
        if res.is_err() {
            // See commit_single: a burned seq must not stall the watermark.
            self.complete_seq(seq);
        }
        res
    }

    fn commit_batch_inner(self: &Arc<Self>, mut entries: Vec<Entry>, seq: u64) -> Result<()> {
        // Validate the whole batch before any value-log append, so
        // an oversize batch applies nothing at all.
        self.validate_batch(&entries)?;
        let now = now_unix_nanos();
        let mut ptrs: Vec<VLogPtr> = Vec::new();
        for e in &mut entries {
            if e.write_time == 0 {
                e.write_time = now;
            }
            if self.separates_value(e.kind, e.value.len()) {
                let vl = self.vlog.as_ref().unwrap();
                let p = vl
                    .append(&e.value)
                    .map_err(|err| FazeError::Other(format!("faze: vlog append: {}", err)))?;
                e.value = p.encode().to_vec();
                e.kind = KIND_VPUT;
                ptrs.push(p);
            }
        }
        let refs: Vec<EntryRef<'_>> = entries.iter().map(|e| e.as_ref()).collect();
        let (rotated, backlog) = {
            // Checkpoint barrier: see commit_single.
            let _bar = self.ckpt_mu.read();
            {
                let w_opt = self.wal.read();
                let w = w_opt.as_ref().ok_or(FazeError::Closed)?;
                w.append(RecordRef {
                    seq,
                    entries: &refs,
                })?;
                let plen: usize =
                    12 + refs.iter().map(|e| 17 + e.key.len() + e.value.len()).sum::<usize>();
                self.wal_bytes_est
                    .fetch_add(plen as i64, AtomOrd::Relaxed);
            }

            let mut st = self.mu.write();
            for e in &entries {
                st.mem.put(&e.key, &e.value, e.seq, e.kind, e.write_time);
            }
            for p in &ptrs {
                let map = st.vlog_live.get_or_insert_with(HashMap::new);
                *map.entry(p.fid).or_insert(0) += p.len as i64;
                st.mem_vlog_ref += p.len as i64;
            }
            // See commit_single: complete under the state lock so
            // manifest max_seq and vlog_live stay an exact pair.
            self.complete_seq(seq);
            if st.mem.size_bytes() >= self.opts.memtable_size
                || st.mem_vlog_ref >= self.opts.memtable_size
            {
                let full = std::mem::replace(&mut st.mem, Arc::new(Memtable::new()));
                st.imms.insert(0, full);
                st.mem_vlog_ref = 0;
                (true, st.imms.len())
            } else {
                (false, 0)
            }
        };

        if rotated {
            if backlog >= FLUSH_BACKLOG_LIMIT
                && self.flush_backoff_remaining().is_zero()
            {
                let _ = self.flush_oldest();
            } else {
                self.signal_flush();
            }
            self.maybe_compact();
        }
        self.maybe_signal_checkpoint();
        Ok(())
    }

    /// Mark a claimed sequence number complete and advance the visible
    /// watermark over the contiguous completed prefix. Sequence numbers are
    /// claimed under commit_mu but applied (WAL append, memtable insert)
    /// afterwards and possibly out of order, so visible_seq must be a
    /// watermark, not a maximum: publishing seq 11 while seq 10 is still in
    /// flight would let a snapshot at 11 gain write 10 retroactively.
    /// Every claimed seq reaches here exactly once, on success after the
    /// memtable insert and on error from the commit wrappers, so a burned
    /// seq never stalls the watermark.
    pub(crate) fn complete_seq(&self, seq: u64) {
        let mut done = self.visible_done.lock();
        let mut cur = self.visible_seq.load(AtomOrd::Acquire);
        if seq <= cur {
            return;
        }
        if seq > cur + 1 {
            done.insert(seq);
            return;
        }
        cur = seq;
        while done.remove(&(cur + 1)) {
            cur += 1;
        }
        self.visible_seq.store(cur, AtomOrd::Release);
    }

    /// Flush every immutable memtable to L0. Failures are recorded
    /// for Stats (count, last error, backoff) and returned, never
    /// swallowed: the memtables and WAL still hold the data, but
    /// the caller and the operator both need to know flushing is
    /// stalled. A success that actually flushed clears the error.
    pub(crate) fn flush_oldest(self: &Arc<Self>) -> Result<()> {
        match self.flush_oldest_inner() {
            Ok(true) => {
                self.clear_flush_error();
                Ok(())
            }
            Ok(false) => Ok(()),
            Err(e) => {
                self.record_flush_error(&e);
                Err(e)
            }
        }
    }

    fn flush_oldest_inner(self: &Arc<Self>) -> Result<bool> {
        let _fm = self.flush_mu.lock();
        let mut did_work = false;
        loop {
            let (oldest, name) = {
                let mut st = self.mu.write();
                let Some(oldest) = st.imms.last().cloned() else {
                    drop(st);
                    // A previous flush may have failed only the
                    // manifest save, leaving the in-memory set ahead
                    // of disk with no memtable left to flush. Save
                    // the manifest now so the retry heals the gap
                    // and the recorded error can clear.
                    let flush_error_pending =
                        self.bg.lock().last_flush_error.is_some();
                    if !did_work && flush_error_pending {
                        let mut st = self.mu.write();
                        self.save_manifest_locked(&mut st).map_err(|e| {
                            FazeError::Other(format!("faze: flush manifest: {}", e))
                        })?;
                        return Ok(true);
                    }
                    return Ok(did_work);
                };
                if oldest.is_empty() {
                    st.imms.pop();
                    continue;
                }
                (oldest, self.next_file_id())
            };

            let drops = self
                .write_sst(&name, &oldest)
                .map_err(|e| FazeError::Other(format!("faze: flush {}: {}", name, e)))?;

            let pending = {
                let mut st = self.mu.write();
                if let Some(pos) = st.imms.iter().position(|m| Arc::ptr_eq(m, &oldest)) {
                    st.imms.remove(pos);
                }
                st.levels[0].insert(0, name.clone());
                // On a manifest failure the in-memory set is ahead
                // of disk, but the WAL is not truncated and the
                // source memtable contents are in the new SST, so a
                // crash recovers from the WAL and the next successful
                // manifest save heals the gap. The error is surfaced
                // and retried with backoff, not hidden.
                self.save_manifest_locked(&mut st)
                    .map_err(|e| FazeError::Other(format!("faze: flush manifest: {}", e)))?;
                !st.imms.is_empty() || st.mem.size_bytes() > 0
            };
            did_work = true;
            // The new SST set is durable in the manifest; only now may the
            // shadowed versions' vlog references be dropped.
            self.apply_vlog_drops(&drops);

            if !pending {
                // Same rule as the checkpoint barrier: a WAL truncation may
                // never drop a record that has not landed in a memtable yet.
                // Between the pending check above and this call a commit can
                // append a new record, so only truncate when no writer holds
                // the barrier; otherwise the next drain retries.
                if let Some(_bar) = self.ckpt_mu.try_write() {
                    let w_opt = self.wal.read();
                    if let Some(ref w) = *w_opt {
                        w.truncate_empty().map_err(|e| {
                            FazeError::Other(format!("faze: wal truncate: {}", e))
                        })?;
                        self.wal_bytes_est.store(0, AtomOrd::Relaxed);
                    }
                }
            }
        }
    }

    /// When the WAL estimate passes the checkpoint threshold, ask the flush
    /// thread to run a checkpoint (flush every memtable to SSTs, truncate the
    /// WAL). Lock-free on the write path.
    #[inline]
    fn maybe_signal_checkpoint(&self) {
        if self.opts.wal_checkpoint_bytes <= 0 {
            return;
        }
        if self.wal_bytes_est.load(AtomOrd::Relaxed) >= self.opts.wal_checkpoint_bytes {
            self.ckpt_wanted.store(true, AtomOrd::Release);
            self.signal_flush();
        }
    }

    /// Runtime WAL checkpoint: flush every memtable to SSTs, record the
    /// manifest's vlog refs and high-water seq, then truncate wal.log to zero,
    /// all without a restart. While it runs, writers park on the checkpoint
    /// barrier, so once the last SST lands every WAL record is durable in an
    /// SST and the WAL can be dropped safely. Fired by the flush thread when
    /// the WAL passes opts.wal_checkpoint_bytes and directly through Db::flush.
    pub fn checkpoint(self: &Arc<Self>) -> Result<()> {
        match self.checkpoint_inner() {
            Ok(()) => {
                self.clear_flush_error();
                Ok(())
            }
            Err(e) => {
                self.record_flush_error(&e);
                Err(e)
            }
        }
    }

    fn checkpoint_inner(self: &Arc<Self>) -> Result<()> {
        let w_opt = self.wal.read();
        let Some(_w) = w_opt.as_ref() else {
            return Ok(());
        };
        let _bar = self.ckpt_mu.write();
        let _fm = self.flush_mu.lock();
        loop {
            let (oldest, name) = {
                let mut st = self.mu.write();
                if st.mem.size_bytes() > 0 {
                    let full = std::mem::replace(&mut st.mem, Arc::new(Memtable::new()));
                    st.imms.insert(0, full);
                    st.mem_vlog_ref = 0;
                }
                match st.imms.last().cloned() {
                    Some(oldest) => {
                        if oldest.is_empty() {
                            st.imms.pop();
                            continue;
                        }
                        (Some(oldest), self.next_file_id())
                    }
                    None => (None, String::new()),
                }
            };
            let Some(oldest) = oldest else {
                break;
            };
            let drops = self.write_sst(&name, &oldest)?;
            {
                let mut st = self.mu.write();
                if let Some(pos) = st.imms.iter().position(|m| Arc::ptr_eq(m, &oldest)) {
                    st.imms.remove(pos);
                }
                st.levels[0].insert(0, name.clone());
                self.save_manifest_locked(&mut st)?;
            }
            self.apply_vlog_drops(&drops);
        }
        {
            let mut st = self.mu.write();
            self.save_manifest_locked(&mut st)?;
        }
        // Everything is durable in SSTs and the manifest is written: drop the
        // WAL. Writers were parked for the whole span above, so no record can
        // sit in the WAL without a memtable copy behind it.
        if let Some(ref w) = *w_opt {
            w.truncate_empty()?;
        }
        self.wal_bytes_est.store(0, AtomOrd::Relaxed);
        Ok(())
    }

    /// Write a memtable out as one SST. Returns the vlog references held by
    /// shadowed older versions that were not written; the caller applies
    /// them with apply_vlog_drops only after the manifest save that makes
    /// this SST part of the durable live set.
    pub(crate) fn write_sst(self: &Arc<Self>, name: &str, m: &Memtable) -> Result<Vec<VLogPtr>> {
        let path = self.opts.dir.join(name);
        let mut w = match sst::Writer::create(&path, self.opts.block_size, self.enc.as_deref()) {
            Ok(w) => w,
            Err(e) => {
                let _ = std::fs::remove_file(&path);
                return Err(e);
            }
        };
        let min_snap = self.min_active_seq();
        let mut it = m.iter();
        let mut prev: Vec<u8> = Vec::new();
        let mut have_prev = false;
        let mut prev_seq = 0u64;
        let mut drop_rest = false;
        let mut drops: Vec<VLogPtr> = Vec::new();
        let mut kept_ptrs: Vec<VLogPtr> = Vec::new();
        while it.advance() {
            let e = it.entry();
            if !have_prev || e.key != prev.as_slice() {
                prev.clear();
                prev.extend_from_slice(e.key);
                have_prev = true;
                prev_seq = e.seq;
                drop_rest = false;
                kept_ptrs.clear();
            } else {
                if drop_rest || prev_seq <= min_snap {
                    Self::collect_vlog_drop_unless_kept(
                        e.kind,
                        e.value,
                        &kept_ptrs,
                        &mut drops,
                    );
                    drop_rest = true;
                    continue;
                }
                prev_seq = e.seq;
            }
            if e.kind == crate::core::KIND_VPUT {
                if let Some(ptr) = VLogPtr::parse(e.value) {
                    kept_ptrs.push(ptr);
                }
            }
            w.add(e);
        }
        // A failed flush must not leave a partial SST behind for
        // every retry to pile up beside the live files.
        if let Err(e) = w.finish().and_then(|()| crate::vlog::sync_dir(&self.opts.dir)) {
            let _ = std::fs::remove_file(&path);
            return Err(e);
        }
        Ok(drops)
    }

    pub(crate) fn save_manifest_locked(&self, st: &mut DbState) -> Result<()> {
        st.manifest.levels = st.levels.clone();
        st.manifest.next_file_id = self.file_id.load(AtomOrd::Relaxed);
        let vs = self.visible_seq.load(AtomOrd::Acquire);
        if vs > st.manifest.max_seq {
            st.manifest.max_seq = vs;
        }
        if self.vlog.is_some() {
            if let Some(ref live) = st.vlog_live {
                st.manifest.vlog_live = live
                    .iter()
                    .map(|(&fid, &v)| (fid.to_string(), v))
                    .collect();
            }
        }
        write_manifest(&self.opts.dir, &st.manifest, self.enc.as_deref())
    }

    #[inline]
    pub(crate) fn signal_flush(&self) {
        self.flush_sig.notify();
    }

    /// Sleep out a failure backoff, waking early only to stop.
    /// New work signals do not cut the backoff short: that is what
    /// turned a persistent failure into a hot retry loop. Returns
    /// true when the worker should stop.
    fn wait_backoff(&self, sig: &crate::db::Signal, backoff: Duration) -> bool {
        let deadline = std::time::Instant::now() + backoff;
        let mut g = sig.mu.lock();
        loop {
            if self.stop_workers.load(AtomOrd::Acquire) {
                return true;
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            sig.cv.wait_for(&mut g, remaining);
        }
    }

    pub(crate) fn flush_loop(self: Arc<Self>) {
        loop {
            {
                let mut g = self.flush_sig.mu.lock();
                while !*g && !self.stop_workers.load(AtomOrd::Acquire) {
                    self.flush_sig.cv.wait(&mut g);
                }
                if self.stop_workers.load(AtomOrd::Acquire) {
                    return;
                }
                *g = false;
            }
            loop {
                let flush_res = self.flush_oldest();
                self.maybe_compact();
                let ckpt_res = if self.ckpt_wanted.swap(false, AtomOrd::AcqRel) {
                    let res = self.checkpoint();
                    if res.is_err() {
                        // Keep the checkpoint wanted so the backoff
                        // retry below re-attempts it instead of
                        // forgetting the WAL still needs truncating.
                        self.ckpt_wanted.store(true, AtomOrd::Release);
                    }
                    res
                } else {
                    Ok(())
                };
                if flush_res.is_ok() && ckpt_res.is_ok() {
                    break;
                }
                // Persistent failure: back off exponentially and
                // retry on this thread, so a stalled flush heals
                // on its own when the cause clears, without
                // spinning or depending on future writes to signal.
                let backoff = self.flush_backoff_remaining();
                if self.wait_backoff(&self.flush_sig, backoff) {
                    return;
                }
                if self.mu.read().imms.is_empty()
                    && !self.ckpt_wanted.load(AtomOrd::Acquire)
                    && self.bg.lock().last_flush_error.is_none()
                {
                    break;
                }
            }
        }
    }

    #[inline]
    pub(crate) fn maybe_compact(&self) {
        self.compact_sig.notify();
    }

    pub(crate) fn compaction_loop(self: Arc<Self>) {
        loop {
            {
                let mut g = self.compact_sig.mu.lock();
                while !*g && !self.stop_workers.load(AtomOrd::Acquire) {
                    self.compact_sig.cv.wait(&mut g);
                }
                if self.stop_workers.load(AtomOrd::Acquire) {
                    return;
                }
                *g = false;
            }
            loop {
                match self.run_compaction() {
                    Ok(()) => break,
                    Err(_) => {
                        // Already recorded for Stats with its
                        // backoff. Wait it out, then retry while
                        // compaction is still pending, so a corrupt
                        // SST stalls visibly instead of hot-looping
                        // and L0 growth is bounded by the backoff.
                        let backoff = self.compaction_backoff_remaining();
                        if self.wait_backoff(&self.compact_sig, backoff) {
                            return;
                        }
                        if !self.compaction_pending()
                            && self.bg.lock().last_compaction_error.is_none()
                        {
                            break;
                        }
                    }
                }
            }
        }
    }
}
