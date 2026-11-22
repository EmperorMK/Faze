use std::collections::HashMap;
use std::sync::atomic::Ordering as AtomOrd;
use std::sync::Arc;

use crate::core::{Entry, EntryRef, FazeError, Result, VLogPtr, KIND_TOMB, KIND_VPUT};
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
        let now = if write_time == 0 {
            now_unix_nanos()
        } else {
            write_time
        };
        if kind == KIND_TOMB {
            self.tomb_count.fetch_add(1, AtomOrd::Relaxed);
            self.tomb_bytes
                .fetch_add((key.len() + value.len()) as i64, AtomOrd::Relaxed);
        }
        let vptr_buf;
        let mut separated_ptr: Option<VLogPtr> = None;
        let rec_entry = if kind != KIND_TOMB
            && self.vlog.is_some()
            && (value.len() as i64) >= self.opts.value_log_threshold
        {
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

        self.advance_visible_seq(seq);
        if rotated {
            if backlog >= FLUSH_BACKLOG_LIMIT {
                self.flush_oldest();
            } else {
                self.signal_flush();
            }
            self.maybe_compact();
        }
        self.maybe_signal_checkpoint();
        Ok(())
    }

    pub(crate) fn commit_batch(self: &Arc<Self>, mut entries: Vec<Entry>, seq: u64) -> Result<()> {
        let now = now_unix_nanos();
        let mut ptrs: Vec<VLogPtr> = Vec::new();
        for e in &mut entries {
            if e.write_time == 0 {
                e.write_time = now;
            }
            if e.kind == KIND_TOMB {
                self.tomb_count.fetch_add(1, AtomOrd::Relaxed);
                self.tomb_bytes
                    .fetch_add((e.key.len() + e.value.len()) as i64, AtomOrd::Relaxed);
            }
            if !e.is_tomb()
                && self.vlog.is_some()
                && (e.value.len() as i64) >= self.opts.value_log_threshold
            {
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

        self.advance_visible_seq(seq);
        if rotated {
            if backlog >= FLUSH_BACKLOG_LIMIT {
                self.flush_oldest();
            } else {
                self.signal_flush();
            }
            self.maybe_compact();
        }
        self.maybe_signal_checkpoint();
        Ok(())
    }

    #[inline]
    fn advance_visible_seq(&self, seq: u64) {
        let mut cur = self.visible_seq.load(AtomOrd::Acquire);
        while seq > cur {
            match self.visible_seq.compare_exchange_weak(
                cur,
                seq,
                AtomOrd::AcqRel,
                AtomOrd::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    pub(crate) fn flush_oldest(self: &Arc<Self>) {
        let _fm = self.flush_mu.lock();
        loop {
            let (oldest, name) = {
                let mut st = self.mu.write();
                let Some(oldest) = st.imms.last().cloned() else {
                    return;
                };
                if oldest.is_empty() {
                    st.imms.pop();
                    continue;
                }
                (oldest, self.next_file_id())
            };

            if let Err(e) = self.write_sst(&name, &oldest) {
                eprintln!("faze: flush {}: {}", name, e);
                return;
            }

            let pending = {
                let mut st = self.mu.write();
                if let Some(pos) = st.imms.iter().position(|m| Arc::ptr_eq(m, &oldest)) {
                    st.imms.remove(pos);
                }
                st.levels[0].insert(0, name.clone());
                if let Err(e) = self.save_manifest_locked(&mut st) {
                    eprintln!("faze: manifest: {}", e);
                    return;
                }
                !st.imms.is_empty() || st.mem.size_bytes() > 0
            };

            if !pending {
                // Same rule as the checkpoint barrier: a WAL truncation may
                // never drop a record that has not landed in a memtable yet.
                // Between the pending check above and this call a commit can
                // append a new record, so only truncate when no writer holds
                // the barrier; otherwise the next drain retries.
                if self.ckpt_mu.try_write().is_some() {
                    self.wal_bytes_est.store(0, AtomOrd::Relaxed);
                    let w_opt = self.wal.read();
                    if let Some(ref w) = *w_opt {
                        if let Err(e) = w.truncate_empty() {
                            eprintln!("faze: wal truncate: {}", e);
                        }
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
            self.write_sst(&name, &oldest)?;
            {
                let mut st = self.mu.write();
                if let Some(pos) = st.imms.iter().position(|m| Arc::ptr_eq(m, &oldest)) {
                    st.imms.remove(pos);
                }
                st.levels[0].insert(0, name.clone());
                self.save_manifest_locked(&mut st)?;
            }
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

    pub(crate) fn write_sst(self: &Arc<Self>, name: &str, m: &Memtable) -> Result<()> {
        let path = self.opts.dir.join(name);
        let mut w = sst::Writer::create(&path, self.opts.block_size, self.enc.as_deref())?;
        let min_snap = self.min_active_seq();
        let mut it = m.iter();
        let mut prev: Vec<u8> = Vec::new();
        let mut have_prev = false;
        let mut prev_seq = 0u64;
        let mut drop_rest = false;
        while it.advance() {
            let e = it.entry();
            if !have_prev || e.key != prev.as_slice() {
                prev.clear();
                prev.extend_from_slice(e.key);
                have_prev = true;
                prev_seq = e.seq;
                drop_rest = false;
            } else {
                if drop_rest || prev_seq <= min_snap {
                    self.drop_vlog_ref_entry(e.kind, e.value);
                    drop_rest = true;
                    continue;
                }
                prev_seq = e.seq;
            }
            w.add(e);
        }
        w.finish()?;
        crate::vlog::sync_dir(&self.opts.dir)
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
            self.flush_oldest();
            self.maybe_compact();
            if self.ckpt_wanted.swap(false, AtomOrd::AcqRel) {
                if let Err(e) = self.checkpoint() {
                    eprintln!("faze: wal checkpoint: {}", e);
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
            self.run_compaction();
        }
    }
}
