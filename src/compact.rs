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
    pub(crate) fn run_compaction(self: &Arc<Self>) {
        for _ in 0..self.opts.max_compaction_passes {
            if !self.compact_one() {
                return;
            }
        }
    }

    pub(crate) fn compact_one(self: &Arc<Self>) -> bool {
        let l0 = self.mu.read().levels[0].len();
        if l0 >= self.opts.l0_trigger {
            if l0 > 4 * self.opts.l0_trigger {
                self.logf(&format!(
                    "WARN: l0 holds {} file(s), 4x the L0Trigger of {}; writes are outrunning compaction and tombstones will stall at the top",
                    l0, self.opts.l0_trigger
                ));
            }
            self.compact(0, l0);
            return true;
        }
        let max_lv = self.opts.max_level.saturating_sub(1);
        for lv in 1..max_lv {
            let n = self.mu.read().levels[lv].len();
            if n >= self.opts.level_ratio {
                self.compact(lv, 1);
                return true;
            }
        }
        false
    }

    pub(crate) fn compact(self: &Arc<Self>, from: usize, take: usize) {
        self.logf(&format!(
            "compaction: merging {} file(s) from level {}",
            take, from
        ));
        let _cl = self.compact_lock.lock();

        let (src_files, next) = {
            let st = self.mu.read();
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
            let next = if from + 1 < st.levels.len() {
                st.levels[from + 1].clone()
            } else {
                Vec::new()
            };
            (src_files, next)
        };

        let mut guards: Vec<ReaderGuard> = Vec::with_capacity(src_files.len() + next.len());
        for f in &src_files {
            match self.reader(f) {
                Ok(g) => guards.push(g),
                Err(_) => return,
            }
        }
        let Ok((next_guards, picked_names)) = self.pick_overlapping(&next, &src_files) else {
            return;
        };
        guards.extend(next_guards);

        let min_snap = self.min_active_seq();
        let bottom = from + 1 >= self.opts.max_level - 1;
        let Ok((outputs, drops)) = self.merge_into(guards, min_snap, bottom) else {
            return;
        };

        let removed: HashSet<String> = {
            let mut st = self.mu.write();
            let src_set: HashSet<&str> = src_files.iter().map(|s| s.as_str()).collect();
            let picked_set: HashSet<&str> = picked_names.iter().map(|s| s.as_str()).collect();
            let mut removed = HashSet::with_capacity(src_set.len() + picked_set.len());
            for f in &src_files {
                removed.insert(f.clone());
            }
            if from + 1 < st.levels.len() {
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
            }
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
            if let Err(e) = self.save_manifest_locked(&mut st) {
                eprintln!("faze: compaction manifest: {}", e);
                return;
            }
            removed
        };
        // Reached only when the manifest save above succeeded (it returns
        // early otherwise): the merged output is now the durable live set,
        // so the shadowed entries' vlog references may be dropped.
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
    }

    pub fn compact_full(self: &Arc<Self>) {
        {
            let mut st = self.mu.write();
            let live = std::mem::replace(&mut st.mem, Arc::new(Memtable::new()));
            st.imms.insert(0, live);
            st.mem_vlog_ref = 0;
        }
        self.flush_oldest();
        let max_from = self.opts.max_level.saturating_sub(1);
        for from in 0..max_from {
            loop {
                let n = self.mu.read().levels[from].len();
                if n == 0 {
                    break;
                }
                self.compact(from, n);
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
                    if e.is_tomb() {
                    }
                    Self::collect_vlog_drop(e.kind, e.value, &mut drops);
                    drop_rest = true;
                    continue;
                }
                prev_seq = e.seq;
            }

            if writer.is_none() || (is_new_key && bytes >= self.opts.sst_max_size) {
                finish_writer(&mut writer, &mut outputs)?;
                let name = self.next_file_id();
                let w = sst::Writer::create(
                    &self.opts.dir.join(&name),
                    self.opts.block_size,
                    self.enc.as_deref(),
                )?;
                writer = Some((w, name));
                bytes = 0;
            }
            if let Some((ref mut w, _)) = writer {
                w.add(e);
                bytes += (e.key.len() + e.value.len() + 24) as i64;
            }
        }
        if let Some(err) = m.take_err() {
            return Err(err);
        }
        finish_writer(&mut writer, &mut outputs)?;
        Ok((outputs, drops))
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
