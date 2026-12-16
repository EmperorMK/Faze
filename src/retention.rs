use std::collections::HashMap;
use std::fs;
use std::sync::atomic::Ordering as AtomOrd;
use std::sync::Arc;
use std::time::Duration;

use crate::core::{Entry, FazeError, Result, KIND_TOMB};
use crate::db::{now_unix_nanos, DbInner};
use crate::iterator::DbIterator;
use crate::manifest::write_manifest;
use crate::sst::Reader;

pub type GroupFn = Arc<dyn for<'a> Fn(&'a [u8]) -> &'a [u8] + Send + Sync>;

#[derive(Clone, Default)]
pub struct RetentionRule {
    pub prefix: Vec<u8>,
    pub max_age: Duration,
    pub keep_newest: usize,
    pub group_fn: Option<GroupFn>,
}

pub(crate) fn prefix_end(p: &[u8]) -> Option<Vec<u8>> {
    let mut end = p.to_vec();
    for i in (0..end.len()).rev() {
        if end[i] < 0xff {
            end[i] += 1;
            end.truncate(i + 1);
            return Some(end);
        }
    }
    None
}

impl DbInner {
    pub(crate) fn retention_loop(self: Arc<Self>) {
        let interval = self.opts.retention_interval;
        loop {
            {
                let mut g = self.sweep_sig.mu.lock();
                if self.stop_workers.load(AtomOrd::Acquire) {
                    return;
                }
                self.sweep_sig.cv.wait_for(&mut g, interval);
                if self.stop_workers.load(AtomOrd::Acquire) {
                    return;
                }
            }
            for rule in &self.opts.retention {
                if let Err(e) = self.apply_retention(rule) {
                    self.logf(&format!("retention: {}", e));
                }
            }
            if self.stream_seen.load(AtomOrd::Acquire) {
                if let Err(e) = self.stream_sweep() {
                    self.logf(&format!("streams: {}", e));
                }
            }
            self.retry_vlog_deletes();
            self.maybe_compact();
        }
    }

    pub(crate) fn apply_retention(self: &Arc<Self>, rule: &RetentionRule) -> Result<()> {
        if rule.max_age.is_zero() && rule.keep_newest == 0 {
            return Ok(());
        }
        let end = prefix_end(&rule.prefix);
        let now = now_unix_nanos();
        let max_age_ns = rule.max_age.as_nanos() as i64;
        let mut it = DbIterator::new_db(
            Arc::clone(self),
            if rule.prefix.is_empty() {
                None
            } else {
                Some(&rule.prefix)
            },
            end.as_deref(),
            true,
        );
        // The iterator pin at scan_seq stays registered until the
        // deletes below are done: that is what keeps conflict records
        // for rewrites after the scan from being pruned before the
        // conditional delete checks them.
        let scan_seq = it.seq();
        let mut expired: Vec<Vec<u8>> = Vec::new();
        let mut ranked: Vec<Vec<u8>> = Vec::new();
        while it.next() {
            let e = it.entry().unwrap();
            if max_age_ns > 0 && e.write_time > 0 && now - e.write_time > max_age_ns {
                expired.push(e.key.to_vec());
                continue;
            }
            if rule.keep_newest > 0 {
                ranked.push(e.key.to_vec());
            }
        }
        if let Some(e) = it.take_err() {
            return Err(e);
        }

        if rule.keep_newest > 0 {
            ranked.sort_unstable_by(|a, b| b.cmp(a));
            if let Some(ref gfn) = rule.group_fn {
                let mut counts: HashMap<Vec<u8>, usize> = HashMap::with_capacity(16);
                for k in ranked {
                    let g = gfn(&k);
                    let cnt = counts.entry(g.to_vec()).or_insert(0);
                    *cnt += 1;
                    if *cnt > rule.keep_newest {
                        expired.push(k);
                    }
                }
            } else if ranked.len() > rule.keep_newest {
                expired.extend(ranked.drain(rule.keep_newest..));
            }
        }
        if expired.is_empty() {
            return Ok(());
        }
        let n = self.delete_keys_batch(&expired, scan_seq)?;
        drop(it);
        self.logf(&format!(
            "retention: prefix {:?} expired {} key(s), deleted {}",
            String::from_utf8_lossy(&rule.prefix),
            expired.len(),
            n
        ));
        Ok(())
    }

    /// Delete every key in [start, end) as of the scan that finds
    /// them. A key rewritten after the scan started is left alone:
    /// the delete is conditional on the scanned version still being
    /// current, so a concurrent fresh write is never tombstoned by
    /// a range delete that began before it. Returns how many keys
    /// were actually deleted.
    pub fn delete_range(
        self: &Arc<Self>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<usize> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        let mut it = DbIterator::new_db(Arc::clone(self), start, end, true);
        let scan_seq = it.seq();
        let mut n = 0usize;
        let mut chunk: Vec<Vec<u8>> = Vec::new();
        let max_batch = self.opts.max_batch_entries.max(1);

        while it.next() {
            if let Some(e) = it.entry() {
                chunk.push(e.key.to_vec());
                if chunk.len() >= max_batch {
                    n += self.delete_keys_batch(&chunk, scan_seq)?;
                    chunk.clear();
                }
            }
        }
        if let Some(e) = it.take_err() {
            return Err(e);
        }
        if !chunk.is_empty() {
            n += self.delete_keys_batch(&chunk, scan_seq)?;
        }
        drop(it);
        self.maybe_compact();
        Ok(n)
    }

    /// Tombstone keys, but only the versions that were current at
    /// scan_seq. A key claimed by a write with seq > scan_seq (a
    /// rewrite that landed or is still in flight after the scan
    /// that selected the key) is skipped, not deleted, and the rest
    /// of the batch still succeeds. The caller must hold a snapshot
    /// pin at scan_seq across the call so conflict records for those
    /// rewrites cannot be pruned before the check. Returns how many
    /// keys were actually deleted.
    pub(crate) fn delete_keys_batch(
        self: &Arc<Self>,
        keys: &[Vec<u8>],
        scan_seq: u64,
    ) -> Result<usize> {
        let mut n = 0usize;
        let max_batch = self.opts.max_batch_entries.max(1);
        for chunk in keys.chunks(max_batch) {
            let claimed = {
                let mut cm = self.commit_mu.lock();
                let live: Vec<&Vec<u8>> = chunk
                    .iter()
                    .filter(|k| {
                        cm.conflicts
                            .get(k.as_slice())
                            .map_or(true, |&s| s <= scan_seq)
                    })
                    .collect();
                if live.is_empty() {
                    None
                } else {
                    let seq = self.seq.fetch_add(1, AtomOrd::AcqRel);
                    let entries: Vec<Entry> = live
                        .iter()
                        .map(|k| Entry {
                            key: (*k).clone(),
                            value: Vec::new(),
                            seq,
                            kind: KIND_TOMB,
                            write_time: 0,
                        })
                        .collect();
                    self.prune_conflicts_locked(&mut cm);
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
                    self.applying.fetch_add(1, AtomOrd::AcqRel);
                    Some((entries, seq))
                }
            };
            let Some((entries, seq)) = claimed else {
                continue;
            };
            let count = entries.len();
            let rollback_keys: Vec<Vec<u8>> =
                entries.iter().map(|e| e.key.clone()).collect();
            let res = self.commit_batch(entries, seq);
            self.applying.fetch_sub(1, AtomOrd::AcqRel);
            if let Err(err) = res {
                let mut cm = self.commit_mu.lock();
                for k in &rollback_keys {
                    if cm.conflicts.get(k.as_slice()) == Some(&seq) {
                        cm.conflicts.remove(k.as_slice());
                    }
                }
                return Err(err);
            }
            n += count;
        }
        if n > 0 {
            self.maybe_compact();
        }
        Ok(n)
    }

    pub(crate) fn drop_empty_ssts(&self) {
        let mut st = self.mu.write();
        let orig = st.levels.clone();
        let mut removed = Vec::new();
        for lv in 0..st.levels.len() {
            let mut kept = Vec::with_capacity(st.levels[lv].len());
            let files = std::mem::take(&mut st.levels[lv]);
            for f in files {
                match Reader::open(
                    &self.opts.dir.join(&f),
                    self.enc.as_deref(),
                    self.opts.reader_cache_bytes,
                ) {
                    Ok(r) => {
                        let empty = r.count() == 0;
                        r.close();
                        if empty {
                            removed.push(f);
                            continue;
                        }
                        kept.push(f);
                    }
                    Err(_) => kept.push(f),
                }
            }
            st.levels[lv] = kept;
            self.bump_level_gen(lv);
        }
        if removed.is_empty() {
            return;
        }
        st.manifest.levels = st.levels.clone();
        if let Err(e) = write_manifest(&self.opts.dir, &st.manifest, self.enc.as_deref()) {
            st.levels = orig.clone();
            st.manifest.levels = orig;
            for lv in 1..st.levels.len() {
                self.bump_level_gen(lv);
            }
            self.logf(&format!("open: empty-sst cleanup: manifest: {}", e));
            return;
        }
        for f in &removed {
            let _ = fs::remove_file(self.opts.dir.join(f));
        }
        self.logf(&format!(
            "open: removed {} empty sst file(s)",
            removed.len()
        ));
    }

    #[inline]
    pub(crate) fn age_expired_at(
        &self,
        key: &[u8],
        wt: i64,
        rule: Option<&RetentionRule>,
        now: i64,
    ) -> bool {
        if wt <= 0 {
            return false;
        }
        let rule = match rule {
            Some(r) => r,
            None => match self.retention_rule_for(key) {
                Some(r) => r,
                None => return false,
            },
        };
        if rule.max_age.is_zero() {
            return false;
        }
        now - wt > rule.max_age.as_nanos() as i64
    }

    fn retention_rule_for(&self, key: &[u8]) -> Option<&RetentionRule> {
        for r in &self.opts.retention {
            if r.prefix.is_empty() || key.starts_with(&r.prefix) {
                return Some(r);
            }
        }
        None
    }
}
