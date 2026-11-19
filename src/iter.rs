use std::cmp::Ordering;
use std::sync::Arc;

use crate::core::{compare_key_seq, EntryRef, FazeError};
use crate::db::ReaderGuard;
use crate::memtable::OwnedMemIter;
use crate::sst::BlockIterCore;

pub struct SstIterSource {
    _guard: ReaderGuard,
    iter: BlockIterCore,
}

impl SstIterSource {
    pub fn new(guard: ReaderGuard, iter: BlockIterCore) -> Self {
        Self { _guard: guard, iter }
    }

    #[inline]
    pub fn advance(&mut self) -> bool {
        self.iter.next_with(self._guard.reader())
    }

    #[inline]
    pub fn valid(&self) -> bool {
        self.iter.valid()
    }

    #[inline]
    pub fn entry(&self) -> EntryRef<'_> {
        self.iter.entry()
    }

    #[inline]
    pub fn take_err(&mut self) -> Option<FazeError> {
        self.iter.take_err()
    }
}

pub enum SourceIter {
    Mem(OwnedMemIter),
    Sst(SstIterSource),
    DirectSst {
        r: Arc<crate::sst::Reader>,
        iter: BlockIterCore,
    },
}

impl SourceIter {
    #[inline]
    pub fn advance(&mut self) -> bool {
        match self {
            SourceIter::Mem(it) => it.advance(),
            SourceIter::Sst(it) => it.advance(),
            SourceIter::DirectSst { r, iter } => iter.next_with(r),
        }
    }

    #[inline]
    pub fn entry(&self) -> EntryRef<'_> {
        match self {
            SourceIter::Mem(it) => it.entry(),
            SourceIter::Sst(it) => it.entry(),
            SourceIter::DirectSst { iter, .. } => iter.entry(),
        }
    }

    #[inline]
    pub fn take_err(&mut self) -> Option<FazeError> {
        match self {
            SourceIter::Mem(_) => None,
            SourceIter::Sst(it) => it.take_err(),
            SourceIter::DirectSst { iter, .. } => iter.take_err(),
        }
    }
}

pub struct MergeSource {
    pub iter: SourceIter,
    pub rank: usize,
}

/// Zero-copy lazy-advance k-way merge iterator over sorted (key asc, seq desc) sources.
///
/// The current top entry stays alive and borrowed directly from `srcs[heap[0]]`
/// until the *next* call to `advance()`.
pub struct MergeIter {
    srcs: Vec<MergeSource>,
    heap: Vec<usize>,
    need_advance_top: bool,
    err: Option<FazeError>,
}

impl MergeIter {
    pub fn new(mut srcs: Vec<MergeSource>) -> Self {
        let mut heap = Vec::with_capacity(srcs.len());
        let mut err = None;
        for (idx, s) in srcs.iter_mut().enumerate() {
            if s.iter.advance() {
                heap.push(idx);
            } else if let Some(e) = s.iter.take_err() {
                if err.is_none() {
                    err = Some(e);
                }
            }
        }
        let mut m = Self {
            srcs,
            heap,
            need_advance_top: false,
            err,
        };
        m.heapify();
        m
    }

    #[inline]
    fn cmp_slots(&self, a_idx: usize, b_idx: usize) -> Ordering {
        let a = &self.srcs[a_idx];
        let b = &self.srcs[b_idx];
        let ae = a.iter.entry();
        let be = b.iter.entry();
        match compare_key_seq(ae.key, ae.seq, be.key, be.seq) {
            Ordering::Equal => a.rank.cmp(&b.rank),
            ord => ord,
        }
    }

    fn heapify(&mut self) {
        let n = self.heap.len();
        if n <= 1 {
            return;
        }
        for i in (0..n / 2).rev() {
            self.sift_down(i);
        }
    }

    #[inline]
    fn sift_down(&mut self, mut i: usize) {
        let n = self.heap.len();
        loop {
            let left = 2 * i + 1;
            if left >= n {
                break;
            }
            let mut smallest = left;
            let right = left + 1;
            if right < n && self.cmp_slots(self.heap[right], self.heap[left]) == Ordering::Less {
                smallest = right;
            }
            if self.cmp_slots(self.heap[i], self.heap[smallest]) != Ordering::Greater {
                break;
            }
            self.heap.swap(i, smallest);
            i = smallest;
        }
    }

    #[inline]
    pub fn advance(&mut self) -> bool {
        if self.err.is_some() {
            return false;
        }
        if self.need_advance_top {
            self.need_advance_top = false;
            if !self.heap.is_empty() {
                let top_src_idx = self.heap[0];
                if self.srcs[top_src_idx].iter.advance() {
                    self.sift_down(0);
                } else {
                    if let Some(e) = self.srcs[top_src_idx].iter.take_err() {
                        self.err = Some(e);
                        self.heap.clear();
                        return false;
                    }
                    self.heap.swap_remove(0);
                    if !self.heap.is_empty() {
                        self.sift_down(0);
                    }
                }
            }
        }
        if self.heap.is_empty() {
            return false;
        }
        self.need_advance_top = true;
        true
    }

    #[inline]
    pub fn entry(&self) -> EntryRef<'_> {
        let top_src_idx = self.heap[0];
        self.srcs[top_src_idx].iter.entry()
    }

    #[inline]
    pub fn take_err(&mut self) -> Option<FazeError> {
        self.err.take()
    }

    #[inline]
    pub fn has_err(&self) -> bool {
        self.err.is_some()
    }
}
