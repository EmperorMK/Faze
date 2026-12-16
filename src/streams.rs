use std::collections::HashMap;
use std::fs::OpenOptions;
use std::sync::atomic::Ordering as AtomOrd;
use std::sync::Arc;

use crate::core::{FazeError, Result, KIND_PUT};
use crate::db::{now_unix_nanos, DbInner};
use crate::iterator::DbIterator;
use crate::retention::{age_exceeded, prefix_end};
use crate::vlog::sync_dir;

pub const STREAM_MARKER_FILE: &str = "faze.streams";
pub const STREAM_TAG: &[u8] = b"\xff\xffT";
pub const STREAM_HEAD_SEQ: u64 = 0;

#[inline]
fn stream_head_key(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(key.len() + STREAM_TAG.len() + 8);
    out.extend_from_slice(key);
    out.extend_from_slice(STREAM_TAG);
    out.extend_from_slice(&STREAM_HEAD_SEQ.to_be_bytes());
    out
}

#[inline]
fn stream_turn_key(key: &[u8], seq: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(key.len() + STREAM_TAG.len() + 8);
    out.extend_from_slice(key);
    out.extend_from_slice(STREAM_TAG);
    out.extend_from_slice(&seq.to_be_bytes());
    out
}

#[inline]
fn stream_space(key: &[u8]) -> (Vec<u8>, Option<Vec<u8>>) {
    let mut start = Vec::with_capacity(key.len() + STREAM_TAG.len());
    start.extend_from_slice(key);
    start.extend_from_slice(STREAM_TAG);
    let end = prefix_end(&start);
    (start, end)
}

/// Split a key into (stream name, is_head) when it is exactly a
/// stream record: a non-empty name with no tag bytes, the tag, and
/// exactly the 8-byte sequence suffix, nothing after it. That is
/// the only shape append/set_head have ever written, so existing
/// stores sweep exactly as before, while an ordinary key that
/// merely contains the tag bytes (extra bytes after the sequence,
/// a truncated suffix, an empty name) is not a turn and is never
/// expired, listed, or deleted as one. A key that matches the
/// exact shape is in the reserved stream namespace by definition:
/// it is indistinguishable from a record an older build wrote, so
/// no discriminator can both sweep old stores and spare it.
#[inline]
fn stream_record_parts(key: &[u8]) -> Option<(&[u8], bool)> {
    let pos = key.windows(STREAM_TAG.len()).position(|w| w == STREAM_TAG)?;
    if pos == 0 {
        return None;
    }
    let rest = &key[pos + STREAM_TAG.len()..];
    if rest.len() != 8 {
        return None;
    }
    let seq_num = u64::from_be_bytes(rest[0..8].try_into().unwrap());
    Some((&key[..pos], seq_num == STREAM_HEAD_SEQ))
}

fn check_stream_name(key: &[u8]) -> Result<()> {
    if key.is_empty() {
        return Err(FazeError::Other("faze: stream name is empty".into()));
    }
    if key.windows(STREAM_TAG.len()).any(|w| w == STREAM_TAG) {
        return Err(FazeError::Other(
            "faze: stream name contains the reserved stream tag (0xff 0xff 'T')".into(),
        ));
    }
    Ok(())
}

impl DbInner {
    /// Make the stream marker durable before the stream record it
    /// covers is committed, and fail the write when it cannot be.
    /// The old order (commit, then a fire-and-forget marker write)
    /// let a crash or a failed write leave turn records in a store
    /// whose reopen never swept them. A marker left behind by a
    /// write that then fails is harmless: the sweep finds no turns
    /// and does nothing.
    pub(crate) fn ensure_stream_marker(&self) -> Result<()> {
        if self.stream_seen.load(AtomOrd::Acquire) {
            return Ok(());
        }
        let f = OpenOptions::new()
            .create(true)
            .write(true)
            .open(self.opts.dir.join(STREAM_MARKER_FILE))?;
        f.sync_all()?;
        drop(f);
        sync_dir(&self.opts.dir)?;
        self.stream_seen.store(true, AtomOrd::Release);
        Ok(())
    }

    pub fn append_stream(self: &Arc<Self>, key: &[u8], value: &[u8]) -> Result<()> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        check_stream_name(key)?;
        if value.is_empty() {
            return Err(FazeError::Other("faze: empty turn record".into()));
        }
        // Validate with the full turn key length before claiming a
        // sequence, so an oversize stream name or turn record
        // fails without burning one. The seq bytes are fixed width,
        // so a placeholder seq gives the exact key length.
        self.validate_write(
            stream_turn_key(key, 0).len(),
            value.len(),
            KIND_PUT,
        )?;
        self.ensure_stream_marker()?;
        let (seq, turn_key) = {
            let mut cm = self.commit_mu.lock();
            self.prune_conflicts_locked(&mut cm);
            let seq = self.seq.fetch_add(1, AtomOrd::AcqRel);
            let turn_key = stream_turn_key(key, seq);
            // Record the claim like every other write path, so a
            // transaction that read this key (or a range covering
            // it) before the append conflicts at commit instead of
            // missing the phantom turn.
            if let Some(slot) = cm.conflicts.get_mut(turn_key.as_slice()) {
                *slot = seq;
            } else {
                cm.conflicts.insert(turn_key.as_slice().into(), seq);
            }
            if seq > cm.conflict_max_seq {
                cm.conflict_max_seq = seq;
            }
            self.applying.fetch_add(1, AtomOrd::AcqRel);
            (seq, turn_key)
        };
        let res = self.commit_single(&turn_key, value, seq, KIND_PUT, 0);
        self.applying.fetch_sub(1, AtomOrd::AcqRel);
        if let Err(err) = res {
            let mut cm = self.commit_mu.lock();
            if cm.conflicts.get(turn_key.as_slice()) == Some(&seq) {
                cm.conflicts.remove(turn_key.as_slice());
            }
            return Err(err);
        }
        Ok(())
    }

    pub fn set_head_stream(self: &Arc<Self>, key: &[u8], value: &[u8]) -> Result<()> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        check_stream_name(key)?;
        self.ensure_stream_marker()?;
        self.put(&stream_head_key(key), value)
    }

    pub fn head_stream(&self, key: &[u8]) -> Result<Vec<u8>> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        self.get(&stream_head_key(key))
    }

    pub fn read_turns_stream(self: &Arc<Self>, key: &[u8], n: usize) -> Result<Vec<Vec<u8>>> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        check_stream_name(key)?;
        let (start, end) = stream_space(key);
        let mut it = DbIterator::new_db(Arc::clone(self), Some(&start), end.as_deref(), false);
        let mut turns = Vec::new();
        while it.next() {
            let e = it.entry().unwrap();
            // Only exact turn records of this stream: the head and
            // any lookalike key sharing the prefix stay out.
            match stream_record_parts(e.key) {
                Some((name, false)) if name == key => {}
                _ => continue,
            }
            turns.push(e.value.to_vec());
        }
        if let Some(e) = it.take_err() {
            return Err(e);
        }
        if n > 0 && turns.len() > n {
            let drop_cnt = turns.len() - n;
            turns.drain(..drop_cnt);
        }
        Ok(turns)
    }

    pub fn delete_stream_records(self: &Arc<Self>, key: &[u8]) -> Result<usize> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        check_stream_name(key)?;
        let (start, end) = stream_space(key);
        // Delete exact head/turn records only, not every key that
        // shares the prefix: a lookalike key in the stream space
        // is ordinary data. Chunked like delete_range, and
        // conditional on the scan version, so a record rewritten
        // after the scan started survives.
        let mut it = DbIterator::new_db(Arc::clone(self), Some(&start), end.as_deref(), true);
        let scan_seq = it.seq();
        let max_batch = self.opts.max_batch_entries.max(1);
        let mut n = 0usize;
        let mut chunk: Vec<Vec<u8>> = Vec::new();
        while it.next() {
            let e = it.entry().unwrap();
            match stream_record_parts(e.key) {
                Some((name, _)) if name == key => {}
                _ => continue,
            }
            chunk.push(e.key.to_vec());
            if chunk.len() >= max_batch {
                n += self.delete_keys_batch(&chunk, scan_seq)?;
                chunk.clear();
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

    pub(crate) fn stream_sweep(self: &Arc<Self>) -> Result<()> {
        let max_age = self.opts.stream_max_age.filter(|d| !d.is_zero());
        let cap_on = self.opts.stream_turns > 0;
        let age_on = max_age.is_some();
        if !age_on && !cap_on {
            return Ok(());
        }
        let turn_cap = self.opts.stream_turns as usize;
        struct Group {
            turns: Vec<Vec<u8>>,
            times: Vec<i64>,
        }
        let mut groups: HashMap<Vec<u8>, Group> = HashMap::new();
        let now = now_unix_nanos();
        let mut it = DbIterator::new_db(Arc::clone(self), None, None, true);
        // Pin held until after the conditional delete below; see
        // delete_keys_batch.
        let scan_seq = it.seq();
        while it.next() {
            let e = it.entry().unwrap();
            let Some((name, is_head)) = stream_record_parts(e.key) else {
                continue;
            };
            if is_head {
                continue;
            }
            let g = groups.entry(name.to_vec()).or_insert_with(|| Group {
                turns: Vec::new(),
                times: Vec::new(),
            });
            g.turns.push(e.key.to_vec());
            g.times.push(e.write_time);
        }
        if let Some(e) = it.take_err() {
            return Err(e);
        }

        if groups.is_empty() {
            return Ok(());
        }
        // Turn records exist but the marker did not (lost to a
        // crash under an older build, or a backup taken without
        // one): restore it so later passes and reopens keep
        // sweeping. A marker failure must not stop this sweep, so
        // log it and keep sweeping in-process; the next open's
        // first pass retries the marker.
        if !self.stream_seen.load(AtomOrd::Acquire) {
            if let Err(e) = self.ensure_stream_marker() {
                self.logf(&format!("streams: marker: {}", e));
                self.stream_seen.store(true, AtomOrd::Release);
            }
        }
        let mut expired: Vec<Vec<u8>> = Vec::new();
        for g in groups.into_values() {
            // Turns arrive in key order, which for one stream is
            // embedded-sequence order: oldest first. The cap drops
            // from the front.
            let mut alive: Vec<Vec<u8>> = Vec::with_capacity(g.turns.len());
            for (k, wt) in g.turns.into_iter().zip(g.times.into_iter()) {
                if let Some(max_age) = max_age {
                    if age_exceeded(now, wt, max_age) {
                        expired.push(k);
                        continue;
                    }
                }
                alive.push(k);
            }
            if cap_on && alive.len() > turn_cap {
                let drop_cnt = alive.len() - turn_cap;
                expired.extend(alive.into_iter().take(drop_cnt));
            }
        }
        if expired.is_empty() {
            return Ok(());
        }
        let n = self.delete_keys_batch(&expired, scan_seq)?;
        drop(it);
        self.logf(&format!(
            "streams: expired {} turn(s), deleted {}",
            expired.len(),
            n
        ));
        Ok(())
    }
}
