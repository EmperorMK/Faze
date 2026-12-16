use std::collections::HashMap;
use std::fs;
use std::sync::atomic::Ordering as AtomOrd;
use std::sync::Arc;

use crate::core::{FazeError, Result, KIND_PUT};
use crate::db::{now_unix_nanos, DbInner};
use crate::iterator::DbIterator;
use crate::retention::prefix_end;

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

#[inline]
fn stream_record_parts(key: &[u8]) -> Option<(&[u8], bool)> {
    let pos = key.windows(STREAM_TAG.len()).position(|w| w == STREAM_TAG)?;
    let rest = &key[pos + STREAM_TAG.len()..];
    if rest.len() < 8 {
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
    fn note_stream_write(&self) {
        if self.stream_seen.swap(true, AtomOrd::AcqRel) {
            return;
        }
        let _ = fs::write(self.opts.dir.join(STREAM_MARKER_FILE), &[]);
    }

    pub fn append_stream(self: &Arc<Self>, key: &[u8], value: &[u8]) -> Result<()> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        check_stream_name(key)?;
        if value.is_empty() {
            return Err(FazeError::Other("faze: empty turn record".into()));
        }
        let seq = {
            let _cm = self.commit_mu.lock();
            let seq = self.seq.fetch_add(1, AtomOrd::AcqRel);
            self.applying.fetch_add(1, AtomOrd::AcqRel);
            seq
        };
        let turn_key = stream_turn_key(key, seq);
        let res = self.commit_single(&turn_key, value, seq, KIND_PUT, 0);
        self.applying.fetch_sub(1, AtomOrd::AcqRel);
        res?;
        self.note_stream_write();
        Ok(())
    }

    pub fn set_head_stream(self: &Arc<Self>, key: &[u8], value: &[u8]) -> Result<()> {
        if self.closed.load(AtomOrd::Acquire) {
            return Err(FazeError::Closed);
        }
        check_stream_name(key)?;
        self.put(&stream_head_key(key), value)?;
        self.note_stream_write();
        Ok(())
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
            if let Some((_, is_head)) = stream_record_parts(e.key) {
                if is_head {
                    continue;
                }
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
        self.delete_range(Some(&start), end.as_deref())
    }

    pub(crate) fn stream_sweep(self: &Arc<Self>) -> Result<()> {
        let max_age_ns = self
            .opts
            .stream_max_age
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(0);
        let age_on = max_age_ns > 0;
        let cap_on = self.opts.stream_turns > 0;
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
        let mut expired: Vec<Vec<u8>> = Vec::new();
        for g in groups.into_values() {
            let mut alive: Vec<Vec<u8>> = Vec::with_capacity(g.turns.len());
            for (k, wt) in g.turns.into_iter().zip(g.times.into_iter()) {
                if age_on && wt > 0 && now - wt > max_age_ns {
                    expired.push(k);
                    continue;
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
