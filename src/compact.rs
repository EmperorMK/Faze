use std::collections::HashSet;
use std::fs;
use std::sync::atomic::Ordering as AtomOrd;
use std::sync::Arc;

use crate::core::{Result, VLogPtr};
use crate::db::{now_unix_nanos, DbInner, ReaderGuard};
use crate::iter::{MergeIter, MergeSource, SourceIter, SstIterSource};
use crate::memtable::Memtable;
use crate::sst;

impl DbInner {
    /// Background compaction entry point. A failed pass stops the
    /// run immediately instead of hot-retrying up to
    /// max_compaction_passes times against the same corrupt file,
    /// and a run that starts inside a failure backoff does not
    /// retry at all. The compaction loop waits the backoff out.
    pub(crate) fn run_compaction(self: &Arc<Self>) -> Result<()> {
        if !self.compaction_backoff_remaining().is_zero() {
            return Err(crate::core::FazeError::Other(
                "faze: compaction backing off after a failure".into(),
            ));
        }
        self.run_compaction_inner()
    }

    /// Compaction for close: one attempt regardless of backoff,
    /// still stopping at the first failure.
    pub(crate) fn run_compaction_forced(self: &Arc<Self>) -> Result<()> {
        self.run_compaction_inner()
    }

    fn run_compaction_inner(self: &Arc<Self>) -> Result<()> {
        for _ in 0..self.opts.max_compaction_passes {
            if !self.compact_one()? {
                // A previous compaction may have failed only the
                // manifest save, leaving nothing pending. Save the
                // manifest so the retry heals the gap and the
                // recorded error can clear.
                let compaction_error_pending =
                    self.bg.lock().last_compaction_error.is_some();
                if compaction_error_pending {
                    let mut st = self.mu.write();
                    self.save_manifest_locked(&mut st).map_err(|e| {
                        crate::core::FazeError::Other(format!(
                            "faze: compaction manifest: {}",
                            e
                        ))
                    })?;
                    drop(st);
                    self.clear_compaction_error();
                }
                return Ok(());
            }
        }
        Ok(())
    }

    pub(crate) fn compaction_pending(&self) -> bool {
        let st = self.mu.read();
        if st.levels.len() > 1 && st.levels[0].len() >= self.opts.l0_trigger {
            return true;
        }
        let bottom_from = st.levels.len().saturating_sub(1);
        (1..bottom_from).any(|lv| st.levels[lv].len() >= self.opts.level_ratio)
    }

    pub(crate) fn compact_one(self: &Arc<Self>) -> Result<bool> {
        // Use the actual manifest levels, not opts.max_level: a
        // database created with more levels and reopened with a
        // smaller max_level still has data in the deeper levels,
        // and they must keep compacting (and keep their
        // tombstones) until they are truly the bottom.
        let (l0, num_levels) = {
            let st = self.mu.read();
            (st.levels[0].len(), st.levels.len())
        };
        if num_levels > 1 && l0 >= self.opts.l0_trigger {
            if l0 > 4 * self.opts.l0_trigger {
                self.logf(&format!(
                    "WARN: l0 holds {} file(s), 4x the L0Trigger of {}; writes are outrunning compaction and tombstones will stall at the top",
                    l0, self.opts.l0_trigger
                ));
            }
            self.compact(0, l0)?;
            return Ok(true);
        }
        let bottom_from = num_levels.saturating_sub(1);
        for lv in 1..bottom_from {
            let n = self.mu.read().levels[lv].len();
            if n >= self.opts.level_ratio {
                self.compact(lv, 1)?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Merge `take` oldest files from level `from` into the next
    /// level. Failures are recorded for Stats (count, last error,
    /// backoff) and returned, never swallowed.
    pub(crate) fn compact(self: &Arc<Self>, from: usize, take: usize) -> Result<()> {
        match self.compact_inner(from, take) {
            Ok(true) => {
                self.clear_compaction_error();
                Ok(())
            }
            Ok(false) => Ok(()),
            Err(e) => {
                self.record_compaction_error(&e);
                Err(e)
            }
        }
    }

    fn compact_inner(self: &Arc<Self>, from: usize, take: usize) -> Result<bool> {
        self.logf(&format!(
            "compaction: merging {} file(s) from level {}",
            take, from
        ));
        let _cl = self.compact_lock.lock();

        let (src_files, next, num_levels) = {
            let st = self.mu.read();
            if from + 1 >= st.levels.len() {
                return Err(crate::core::FazeError::Other(format!(
                    "faze: compaction from level {} has no destination level ({} level(s) in the manifest)",
                    from,
                    st.levels.len()
                )));
            }
            let mut src_files = st.levels[from].clone();
            // Oldest first (file ids are zero-padded, so name order is age
            // order). A partial compaction must merge the oldest files: L0 is
            // searched before deeper levels, so leaving an old L0 file behind
            // would let its stale values and tombstones shadow the newer
            // output just merged down. For deeper levels the files are
            // range-disjoint, so oldest-first is simply the safe default.
            src_files.sort_unstable();
            if src_files.len() > take {
                src_files.truncate(take);
            }
            let next = st.levels[from + 1].clone();
            (src_files, next, st.levels.len())
        };
        if src_files.is_empty() {
            return Ok(false);
        }

        let mut guards: Vec<ReaderGuard> = Vec::with_capacity(src_files.len() + next.len());
        for f in &src_files {
            let g = self.reader(f).map_err(|e| {
                crate::core::FazeError::Other(format!(
                    "faze: compaction cannot open {}: {}",
                    f, e
                ))
            })?;
            guards.push(g);
        }
        let (next_guards, picked_names) = self.pick_overlapping(&next, &src_files)?;
        guards.extend(next_guards);

        let min_snap = self.min_active_seq();
        // Bottom means the destination is the deepest level that
        // actually exists in the manifest. Trusting
        // opts.max_level here dropped tombstones one level too
        // early when a database was reopened with a smaller
        // max_level, resurrecting older values still sitting in
        // the deeper levels below.
        let bottom = from + 1 >= num_levels - 1;
        let (outputs, drops) = self.merge_into(guards, min_snap, bottom)?;

        let removed: HashSet<String> = {
            let mut st = self.mu.write();
            let src_set: HashSet<&str> = src_files.iter().map(|s| s.as_str()).collect();
            let picked_set: HashSet<&str> = picked_names.iter().map(|s| s.as_str()).collect();
            let mut removed = HashSet::with_capacity(src_set.len() + picked_set.len());
            for f in &src_files {
                removed.insert(f.clone());
            }
            let mut kept = Vec::with_capacity(st.levels[from + 1].len());
            let old_next = std::mem::take(&mut st.levels[from + 1]);
            for f in old_next {
                if picked_set.contains(f.as_str()) {
                    removed.insert(f);
                } else {
                    kept.push(f);
                }
            }
            kept.extend(outputs);
            kept.sort_unstable();
            st.levels[from + 1] = kept;
            let old_from = std::mem::take(&mut st.levels[from]);
            let mut kept0 = Vec::with_capacity(old_from.len());
            for f in old_from {
                if !src_set.contains(f.as_str()) {
                    kept0.push(f);
                }
            }
            st.levels[from] = kept0;
            self.bump_level_gen(from + 1);
            if from >= 1 {
                self.bump_level_gen(from);
            }
            // On a manifest failure the in-memory set is ahead of
            // disk and the source files are not deleted, so a crash
            // recovers the old set from the manifest and the next
            // successful save heals the gap. Surface it and let
            // the backoff retry handle it.
            self.save_manifest_locked(&mut st).map_err(|e| {
                crate::core::FazeError::Other(format!("faze: compaction manifest: {}", e))
            })?;
            removed
        };
        // Reached only when the manifest save above succeeded: the
        // merged output is now the durable live set, so the
        // shadowed entries' vlog references may be dropped.
        self.apply_vlog_drops(&drops);

        let dead: Vec<_> = {
            let mut pool = self.readers.write();
            let mut dead = Vec::new();
            for f in &removed {
                if let Some(e) = pool.remove(f) {
                    self.reader_count.fetch_sub(1, AtomOrd::Relaxed);
                    if e.mark_retired_and_check() {
                        dead.push(e);
                    }
                }
            }
            dead
        };
        for e in dead {
            e.close_if_retired();
        }
        for f in &removed {
            let _ = fs::remove_file(self.opts.dir.join(f));
        }
        self.maybe_compact();
        Ok(true)
    }

    pub fn compact_full(self: &Arc<Self>) {
        {
            let mut st = self.mu.write();
            let live = std::mem::replace(&mut st.mem, Arc::new(Memtable::new()));
            st.imms.insert(0, live);
            st.mem_vlog_ref = 0;
        }
        let _ = self.flush_oldest();
        // Actual manifest levels again: a full compaction must
        // reach the real bottom even when reopened with a smaller
        // max_level than the database was created with.
        let max_from = self.mu.read().levels.len().saturating_sub(1);
        for from in 0..max_from {
            loop {
                let n = self.mu.read().levels[from].len();
                if n == 0 {
                    break;
                }
                if self.compact(from, n).is_err() {
                    // Recorded for Stats; do not hot-retry the same
                    // failing merge inside an explicit full pass.
                    return;
                }
                let after = self.mu.read().levels[from].len();
                if after >= n {
                    break;
                }
            }
        }
    }

    fn pick_overlapping(
        self: &Arc<Self>,
        next: &[String],
        src_files: &[String],
    ) -> Result<(Vec<ReaderGuard>, Vec<String>)> {
        if next.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut lo: Option<Vec<u8>> = None;
        let mut hi: Option<Vec<u8>> = None;
        for f in src_files {
            let guard = self.reader(f)?;
            let r = guard.reader();
            let mut it = r.iter_uncached();
            if it.next_with(r) {
                let k = it.entry().key;
                if lo.as_ref().map_or(true, |cur| k < cur.as_slice()) {
                    lo = Some(k.to_vec());
                }
            }
            if let Some(last) = r.last_key() {
                if hi.as_ref().map_or(true, |cur| last > cur.as_slice()) {
                    hi = Some(last.to_vec());
                }
            }
        }
        let (Some(lo), Some(hi)) = (lo, hi) else {
            return Ok((Vec::new(), Vec::new()));
        };

        let mut out_guards = Vec::new();
        let mut picked = Vec::new();
        for f in next {
            let guard = self.reader(f)?;
            let r = guard.reader();
            let mut it = r.iter_uncached();
            let mut overlap = false;
            if it.next_with(r) {
                let k = it.entry().key;
                if k <= hi.as_slice() {
                    if let Some(last) = r.last_key() {
                        overlap = last >= lo.as_slice();
                    }
                }
            }
            if overlap {
                picked.push(f.clone());
                out_guards.push(guard);
            }
        }
        Ok((out_guards, picked))
    }

    /// Merge the guarded source files into new SSTs. Returns the output
    /// file names plus the vlog references held by entries that were
    /// shadowed, tombstoned at the bottom level, or age-expired; the caller
    /// applies those drops only after the manifest save that makes the
    /// output the durable live set.
    fn merge_into(
        self: &Arc<Self>,
        guards: Vec<ReaderGuard>,
        min_snap: u64,
        bottom: bool,
    ) -> Result<(Vec<String>, Vec<VLogPtr>)> {
        let mut srcs = Vec::with_capacity(guards.len());
        for (i, guard) in guards.into_iter().enumerate() {
            let bit = guard.reader().iter_uncached();
            srcs.push(MergeSource {
                iter: SourceIter::Sst(SstIterSource::new(guard, bit)),
                rank: i,
            });
        }
        let mut m = MergeIter::new(srcs);
        let mut outputs: Vec<String> = Vec::new();
        let mut writer: Option<(sst::Writer, String)> = None;
        let mut bytes = 0i64;
        let mut last_key: Vec<u8> = Vec::new();
        let mut have_last = false;
        let mut drop_rest = false;
        let mut prev_seq = 0u64;
        let mut drops: Vec<VLogPtr> = Vec::new();
        // Value-log pointers kept for the current key. The same
        // entry can exist in two files at once (a WAL record
        // replayed into the memtable after its flush already
        // landed, then flushed again), sharing one counted
        // reference. Dropping the duplicate copy must not
        // decrement that reference while the kept copy still
        // points into the file.
        let mut kept_ptrs: Vec<VLogPtr> = Vec::new();
        let now = now_unix_nanos();

        let finish_writer =
            |w_opt: &mut Option<(sst::Writer, String)>, outs: &mut Vec<String>| -> Result<()> {
                if let Some((mut w, name)) = w_opt.take() {
                    w.finish()?;
                    outs.push(name);
                    crate::vlog::sync_dir(&self.opts.dir)?;
                }
                Ok(())
            };

        while m.advance() {
            let e = m.entry();
            let is_new_key = !have_last || e.key != last_key.as_slice();
            if is_new_key {
                last_key.clear();
                last_key.extend_from_slice(e.key);
                have_last = true;
                drop_rest = false;
                prev_seq = e.seq;
                kept_ptrs.clear();
                if bottom && e.is_tomb() {
                    Self::collect_vlog_drop(e.kind, e.value, &mut drops);
                    drop_rest = true;
                    continue;
                }
                if bottom && self.age_expired_at(e.key, e.write_time, None, now) {
                    Self::collect_vlog_drop(e.kind, e.value, &mut drops);
                    drop_rest = true;
                    continue;
                }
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

            if writer.is_none() || (is_new_key && bytes >= self.opts.sst_max_size) {
                if let Err(err) = finish_writer(&mut writer, &mut outputs) {
                    self.remove_merge_outputs(&writer, &outputs);
                    return Err(err);
                }
                let name = self.next_file_id();
                let w = match sst::Writer::create(
                    &self.opts.dir.join(&name),
                    self.opts.block_size,
                    self.enc.as_deref(),
                ) {
                    Ok(w) => w,
                    Err(err) => {
                        let _ = fs::remove_file(self.opts.dir.join(&name));
                        self.remove_merge_outputs(&writer, &outputs);
                        return Err(err);
                    }
                };
                writer = Some((w, name));
                bytes = 0;
            }
            if let Some((ref mut w, _)) = writer {
                w.add(e);
                bytes += (e.key.len() + e.value.len() + 24) as i64;
            }
        }
        if let Some(err) = m.take_err() {
            // A corrupt source must not leave a partial output
            // behind for every backed-off retry to pile up.
            self.remove_merge_outputs(&writer, &outputs);
            return Err(err);
        }
        if let Err(err) = finish_writer(&mut writer, &mut outputs) {
            self.remove_merge_outputs(&writer, &outputs);
            return Err(err);
        }
        Ok((outputs, drops))
    }

    fn remove_merge_outputs(
        &self,
        writer: &Option<(sst::Writer, String)>,
        outputs: &[String],
    ) {
        if let Some((_, name)) = writer {
            let _ = fs::remove_file(self.opts.dir.join(name));
        }
        for name in outputs {
            let _ = fs::remove_file(self.opts.dir.join(name));
        }
    }

    pub(crate) fn prune_conflicts_locked(&self, cm: &mut crate::db::CommitState) {
        let n = cm.conflicts.len();
        if n == 0 {
            return;
        }
        let min_snap = self.min_active_seq();
        if min_snap == 0 {
            return;
        }
        if n > cm.conflict_peak {
            cm.conflict_peak = n;
        }
        if min_snap >= cm.conflict_max_seq {
            cm.conflicts.clear();
            cm.conflicts.shrink_to(64);
            cm.conflict_peak = 0;
            cm.prune_min_snap = min_snap;
            cm.prune_next_len = 64;
            return;
        }
        if min_snap <= cm.prune_min_snap && n < cm.prune_next_len {
            return;
        }
        cm.conflicts.retain(|_, &mut s| s > min_snap);
        let rem = cm.conflicts.len();
        if rem == 0 || (cm.conflict_peak > 256 && rem <= cm.conflict_peak / 4) {
            cm.conflicts.shrink_to(rem.max(16));
            cm.conflict_peak = rem;
        }
        cm.prune_min_snap = min_snap;
        cm.prune_next_len = rem / 4 + 64;
    }
}
