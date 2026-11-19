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

        {
            let w_opt = self.wal.read();
            let w = w_opt.as_ref().ok_or(FazeError::Closed)?;
            w.append(RecordRef {
                seq,
                entries: std::slice::from_ref(&rec_entry),
            })?;
        }

        let (rotated, backlog) = {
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
        {
            let w_opt = self.wal.read();
            let w = w_opt.as_ref().ok_or(FazeError::Closed)?;
            w.append(RecordRef {
                seq,
                entries: &refs,
            })?;
        }
        let (rotated, backlog) = {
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
                let w_opt = self.wal.read();
                if let Some(ref w) = *w_opt {
                    if let Err(e) = w.truncate_empty() {
                        eprintln!("faze: wal truncate: {}", e);
                    }
                }
            }
        }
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
