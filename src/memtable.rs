use std::alloc::{alloc, alloc_zeroed, dealloc, Layout};
use std::cmp::Ordering;
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicI64, AtomicPtr, AtomicU32, AtomicU64, Ordering as AtomOrd};

use parking_lot::RwLock;

use crate::core::{EntryRef, Result};

const MAX_LEVEL: usize = 16;
const NIL_NODE: u32 = u32::MAX;
const HEAD_ID: u32 = 0;

const NODE_BLOCK_SHIFT: u32 = 9;
const NODE_BLOCK_SIZE: usize = 1 << NODE_BLOCK_SHIFT; // 512
const NODE_BLOCK_MASK: u32 = (NODE_BLOCK_SIZE as u32) - 1;

const FIRST_SLAB_CAP: usize = 4 << 10;
const SLAB_CAP: usize = 64 << 10;
const NODE_FIXED: usize = 48;

#[repr(C)]
struct ArenaNode {
    seq: u64,
    write_time: i64,
    key_off: u32,
    key_len: u32,
    val_off: u32,
    val_len: u32,
    next0: AtomicU32,
    tower_off: u32,
    slab_idx: u32,
    kind: u8,
    height: u8,
    _pad: u16,
}

const _: () = assert!(std::mem::size_of::<ArenaNode>() == NODE_FIXED);

struct RawSlab {
    ptr: NonNull<u8>,
    cap: usize,
    used: u32,
}

unsafe impl Send for RawSlab {}
unsafe impl Sync for RawSlab {}

impl RawSlab {
    fn new(cap: usize) -> Self {
        let layout = Layout::from_size_align(cap.max(1), 8).unwrap();
        let raw = unsafe { alloc(layout) };
        let ptr = NonNull::new(raw).expect("slab allocation failed");
        Self { ptr, cap, used: 0 }
    }

    #[inline]
    unsafe fn write_bytes(&self, off: u32, src: &[u8]) {
        if !src.is_empty() {
            unsafe {
                ptr::copy_nonoverlapping(src.as_ptr(), self.ptr.as_ptr().add(off as usize), src.len());
            }
        }
    }

    #[inline]
    unsafe fn slice<'a>(&self, off: u32, len: u32) -> &'a [u8] {
        if len == 0 {
            return &[];
        }
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr().add(off as usize), len as usize) }
    }
}

impl Drop for RawSlab {
    fn drop(&mut self) {
        let layout = Layout::from_size_align(self.cap.max(1), 8).unwrap();
        unsafe { dealloc(self.ptr.as_ptr(), layout) };
    }
}

struct NodeBlock {
    ptr: NonNull<ArenaNode>,
}

unsafe impl Send for NodeBlock {}
unsafe impl Sync for NodeBlock {}

impl NodeBlock {
    fn new() -> Self {
        let layout = Layout::array::<ArenaNode>(NODE_BLOCK_SIZE).unwrap();
        let raw = unsafe { alloc_zeroed(layout) as *mut ArenaNode };
        let ptr = NonNull::new(raw).expect("node block allocation failed");
        Self { ptr }
    }

    #[inline]
    unsafe fn get(&self, idx: usize) -> &ArenaNode {
        unsafe { &*self.ptr.as_ptr().add(idx) }
    }
}

impl Drop for NodeBlock {
    fn drop(&mut self) {
        let layout = Layout::array::<ArenaNode>(NODE_BLOCK_SIZE).unwrap();
        unsafe { dealloc(self.ptr.as_ptr() as *mut u8, layout) };
    }
}

struct PtrList<T> {
    items: Vec<*const T>,
}

unsafe impl<T> Send for PtrList<T> {}
unsafe impl<T> Sync for PtrList<T> {}

struct WriterState {
    rng_state: u64,
    blocks: Vec<Box<NodeBlock>>,
    slabs: Vec<Box<RawSlab>>,
    retired_block_lists: Vec<Box<PtrList<NodeBlock>>>,
    retired_slab_lists: Vec<Box<PtrList<RawSlab>>>,
    tower: Vec<u32>,
    n_nodes: u32,
    prev_buf: [u32; MAX_LEVEL],
}

impl WriterState {
    #[inline]
    fn next_rand(&mut self) -> u64 {
        // Fast splitmix64 / xorshift64*
        let mut x = self.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng_state = x;
        x.wrapping_mul(0x2545F4914F6CDD1D)
    }

    #[inline]
    fn random_height(&mut self) -> usize {
        // p = 1/4: 2 zero bits per level
        let mut r = self.next_rand();
        let mut level = 1;
        while level < MAX_LEVEL && (r & 3) == 0 {
            level += 1;
            r >>= 2;
        }
        level
    }

    fn tower_append(&mut self, v: u32, n: usize) -> u32 {
        let off = self.tower.len() as u32;
        self.tower.resize(self.tower.len() + n, v);
        off
    }
}

pub struct Memtable {
    rw: RwLock<WriterState>,
    size: AtomicI64,
    count: AtomicI64,
    max_seq: AtomicU64,
    blocks_ptr: AtomicPtr<PtrList<NodeBlock>>,
    slabs_ptr: AtomicPtr<PtrList<RawSlab>>,
}

unsafe impl Send for Memtable {}
unsafe impl Sync for Memtable {}

impl Drop for Memtable {
    fn drop(&mut self) {
        let bp = *self.blocks_ptr.get_mut();
        if !bp.is_null() {
            unsafe { drop(Box::from_raw(bp)) };
        }
        let sp = *self.slabs_ptr.get_mut();
        if !sp.is_null() {
            unsafe { drop(Box::from_raw(sp)) };
        }
    }
}

impl Default for Memtable {
    fn default() -> Self {
        Self::new()
    }
}

impl Memtable {
    pub fn new() -> Self {
        let head_block = Box::new(NodeBlock::new());
        let head_block_ptr: *const NodeBlock = &*head_block;

        unsafe {
            let head = head_block.ptr.as_ptr().add(HEAD_ID as usize);
            (*head).height = MAX_LEVEL as u8;
            (*head).next0 = AtomicU32::new(NIL_NODE);
            (*head).tower_off = 0;
        }

        let init_blocks_list = Box::new(PtrList {
            items: vec![head_block_ptr],
        });
        let blocks_raw = Box::into_raw(init_blocks_list);

        let init_slabs_list = Box::new(PtrList {
            items: Vec::new(),
        });
        let slabs_raw = Box::into_raw(init_slabs_list);

        let tower = vec![NIL_NODE; MAX_LEVEL - 1];

        let state = WriterState {
            rng_state: 0x9e3779b97f4a7c15,
            blocks: vec![head_block],
            slabs: Vec::with_capacity(8),
            retired_block_lists: Vec::new(),
            retired_slab_lists: Vec::new(),
            tower,
            n_nodes: 1,
            prev_buf: [0; MAX_LEVEL],
        };

        Self {
            rw: RwLock::new(state),
            size: AtomicI64::new(0),
            count: AtomicI64::new(0),
            max_seq: AtomicU64::new(0),
            blocks_ptr: AtomicPtr::new(blocks_raw),
            slabs_ptr: AtomicPtr::new(slabs_raw),
        }
    }

    #[inline]
    pub fn size_bytes(&self) -> i64 {
        self.size.load(AtomOrd::Relaxed)
    }

    #[inline]
    pub fn len(&self) -> i64 {
        self.count.load(AtomOrd::Relaxed)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn max_seq(&self) -> u64 {
        self.max_seq.load(AtomOrd::Relaxed)
    }

    #[inline]
    unsafe fn node<'a>(blocks: &[*const NodeBlock], id: u32) -> &'a ArenaNode {
        let blk = unsafe { &*blocks[(id >> NODE_BLOCK_SHIFT) as usize] };
        unsafe { blk.get((id & NODE_BLOCK_MASK) as usize) }
    }

    #[inline]
    unsafe fn key_of<'a>(slabs: &[*const RawSlab], nd: &ArenaNode) -> &'a [u8] {
        if nd.key_len == 0 {
            return &[];
        }
        let s = unsafe { &*slabs[nd.slab_idx as usize] };
        unsafe { s.slice(nd.key_off, nd.key_len) }
    }

    #[inline]
    unsafe fn entry_of<'a>(slabs: &[*const RawSlab], nd: &ArenaNode) -> EntryRef<'a> {
        if (nd.slab_idx as usize) < slabs.len() && (nd.key_len > 0 || nd.val_len > 0) {
            let s = unsafe { &*slabs[nd.slab_idx as usize] };
            let key = unsafe { s.slice(nd.key_off, nd.key_len) };
            let value = unsafe { s.slice(nd.val_off, nd.val_len) };
            EntryRef {
                key,
                value,
                seq: nd.seq,
                kind: nd.kind,
                write_time: nd.write_time,
            }
        } else {
            EntryRef {
                key: &[],
                value: &[],
                seq: nd.seq,
                kind: nd.kind,
                write_time: nd.write_time,
            }
        }
    }

    #[inline]
    unsafe fn cmp_exact(
        blocks: &[*const NodeBlock],
        slabs: &[*const RawSlab],
        id: u32,
        k: &[u8],
        seq: u64,
    ) -> Ordering {
        let nd = unsafe { Self::node(blocks, id) };
        let nk = unsafe { Self::key_of(slabs, nd) };
        match nk.cmp(k) {
            Ordering::Equal => seq.cmp(&nd.seq), // higher seq sorts first (smaller)
            ord => ord,
        }
    }

    /// Break condition for SeekGE(key, at): true when node >= (key, seq <= at).
    #[inline]
    unsafe fn ge_target(
        blocks: &[*const NodeBlock],
        slabs: &[*const RawSlab],
        id: u32,
        key: &[u8],
        at: u64,
    ) -> bool {
        let nd = unsafe { Self::node(blocks, id) };
        let nk = unsafe { Self::key_of(slabs, nd) };
        match nk.cmp(key) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => nd.seq <= at,
        }
    }

    pub fn put(&self, key: &[u8], value: &[u8], seq: u64, kind: u8, write_time: i64) {
        let mut st = self.rw.write();
        let blocks = unsafe { &(*self.blocks_ptr.load(AtomOrd::Relaxed)).items };
        let slabs = unsafe { &(*self.slabs_ptr.load(AtomOrd::Relaxed)).items };

        let mut cur = HEAD_ID;
        for i in (1..MAX_LEVEL).rev() {
            loop {
                let toff = unsafe { Self::node(blocks, cur) }.tower_off;
                let nx = st.tower[(toff + (i as u32 - 1)) as usize];
                if nx == NIL_NODE || unsafe { Self::cmp_exact(blocks, slabs, nx, key, seq) } != Ordering::Less {
                    break;
                }
                cur = nx;
            }
            st.prev_buf[i] = cur;
        }
        loop {
            let n0 = unsafe { Self::node(blocks, cur) }.next0.load(AtomOrd::Relaxed);
            if n0 == NIL_NODE || unsafe { Self::cmp_exact(blocks, slabs, n0, key, seq) } != Ordering::Less {
                break;
            }
            cur = n0;
        }
        st.prev_buf[0] = cur;
        let next0_cur = unsafe { Self::node(blocks, cur) }.next0.load(AtomOrd::Relaxed);
        if next0_cur != NIL_NODE
            && unsafe { Self::cmp_exact(blocks, slabs, next0_cur, key, seq) } == Ordering::Equal
        {
            return; // duplicate (key, seq)
        }

        let level = st.random_height();
        let kl = key.len();
        let vl = value.len();
        let total = kl + vl;

        let mut s_idx = 0u32;
        let mut off = 0u32;
        if total > 0 {
            let slabs_len = st.slabs.len();
            let need_new = match st.slabs.last_mut() {
                Some(last) => {
                    let rem = last.cap as u32 - last.used;
                    if rem as usize >= total {
                        s_idx = (slabs_len - 1) as u32;
                        off = last.used;
                        last.used += total as u32;
                        false
                    } else {
                        true
                    }
                }
                None => true,
            };
            if need_new {
                let base_cap = if st.slabs.is_empty() {
                    FIRST_SLAB_CAP
                } else {
                    SLAB_CAP
                };
                let cap = base_cap.max(total);
                let mut slab = Box::new(RawSlab::new(cap));
                slab.used = total as u32;
                let slab_ptr: *const RawSlab = &*slab;
                st.slabs.push(slab);
                let mut new_items = Vec::with_capacity(st.slabs.len());
                for s in &st.slabs {
                    new_items.push(&**s as *const RawSlab);
                }
                let new_list = Box::into_raw(Box::new(PtrList { items: new_items }));
                let old_list = self.slabs_ptr.swap(new_list, AtomOrd::Release);
                if !old_list.is_null() {
                    st.retired_slab_lists.push(unsafe { Box::from_raw(old_list) });
                }
                s_idx = (st.slabs.len() - 1) as u32;
                off = 0;
                unsafe {
                    (*slab_ptr).write_bytes(0, key);
                    (*slab_ptr).write_bytes(kl as u32, value);
                }
            } else {
                let slab_ptr: *const RawSlab = &*st.slabs[s_idx as usize];
                unsafe {
                    (*slab_ptr).write_bytes(off, key);
                    (*slab_ptr).write_bytes(off + kl as u32, value);
                }
            }
        }

        let id = st.n_nodes;
        st.n_nodes += 1;
        let blk_idx = (id >> NODE_BLOCK_SHIFT) as usize;
        if blk_idx >= st.blocks.len() {
            let nb = Box::new(NodeBlock::new());
            st.blocks.push(nb);
            let mut new_items = Vec::with_capacity(st.blocks.len());
            for b in &st.blocks {
                new_items.push(&**b as *const NodeBlock);
            }
            let new_list = Box::into_raw(Box::new(PtrList { items: new_items }));
            let old_list = self.blocks_ptr.swap(new_list, AtomOrd::Release);
            if !old_list.is_null() {
                st.retired_block_lists.push(unsafe { Box::from_raw(old_list) });
            }
        }

        let to = if level > 1 {
            st.tower_append(NIL_NODE, level - 1)
        } else {
            0
        };

        let blocks_after = unsafe { &(*self.blocks_ptr.load(AtomOrd::Relaxed)).items };
        let prev0_nd = unsafe { Self::node(blocks_after, st.prev_buf[0]) };
        let old0 = prev0_nd.next0.load(AtomOrd::Relaxed);

        let nd_ptr = unsafe {
            st.blocks[blk_idx]
                .ptr
                .as_ptr()
                .add((id & NODE_BLOCK_MASK) as usize)
        };
        unsafe {
            (*nd_ptr).seq = seq;
            (*nd_ptr).write_time = write_time;
            (*nd_ptr).kind = kind;
            (*nd_ptr).height = level as u8;
            (*nd_ptr).slab_idx = s_idx;
            (*nd_ptr).key_off = off;
            (*nd_ptr).key_len = kl as u32;
            (*nd_ptr).val_off = off + kl as u32;
            (*nd_ptr).val_len = vl as u32;
            (*nd_ptr).tower_off = to;
            (*nd_ptr).next0.store(old0, AtomOrd::Relaxed);
        }

        for i in 1..level {
            let p_id = st.prev_buf[i];
            let p_toff = unsafe { Self::node(blocks_after, p_id) }.tower_off;
            let nx = st.tower[(p_toff + (i as u32 - 1)) as usize];
            st.tower[(to + (i as u32 - 1)) as usize] = nx;
            st.tower[(p_toff + (i as u32 - 1)) as usize] = id;
        }
        prev0_nd.next0.store(id, AtomOrd::Release);

        self.size.fetch_add(
            (NODE_FIXED + 4 * (level - 1) + kl + vl) as i64,
            AtomOrd::Relaxed,
        );
        self.count.fetch_add(1, AtomOrd::Relaxed);
        let mut ms = self.max_seq.load(AtomOrd::Relaxed);
        while seq > ms {
            match self
                .max_seq
                .compare_exchange_weak(ms, seq, AtomOrd::Relaxed, AtomOrd::Relaxed)
            {
                Ok(_) => break,
                Err(cur_ms) => ms = cur_ms,
            }
        }
    }

    pub fn get(&self, key: &[u8], at: u64) -> Option<EntryRef<'_>> {
        let st = self.rw.read();
        let blocks = unsafe { &(*self.blocks_ptr.load(AtomOrd::Acquire)).items };
        let slabs = unsafe { &(*self.slabs_ptr.load(AtomOrd::Acquire)).items };

        let mut cur = HEAD_ID;
        for i in (1..MAX_LEVEL).rev() {
            loop {
                let toff = unsafe { Self::node(blocks, cur) }.tower_off;
                let nx = st.tower[(toff + (i as u32 - 1)) as usize];
                if nx == NIL_NODE || unsafe { Self::ge_target(blocks, slabs, nx, key, at) } {
                    break;
                }
                cur = nx;
            }
        }
        loop {
            let n0 = unsafe { Self::node(blocks, cur) }.next0.load(AtomOrd::Acquire);
            if n0 == NIL_NODE || unsafe { Self::ge_target(blocks, slabs, n0, key, at) } {
                break;
            }
            cur = n0;
        }
        let mut n = unsafe { Self::node(blocks, cur) }.next0.load(AtomOrd::Acquire);
        while n != NIL_NODE {
            let nd = unsafe { Self::node(blocks, n) };
            let nk = unsafe { Self::key_of(slabs, nd) };
            if nk != key {
                return None;
            }
            if nd.seq <= at {
                return Some(unsafe { Self::entry_of(slabs, nd) });
            }
            n = nd.next0.load(AtomOrd::Acquire);
        }
        None
    }

    pub fn iter(&self) -> MemIter<'_> {
        let _st = self.rw.read();
        let blocks = unsafe { &(*self.blocks_ptr.load(AtomOrd::Acquire)).items };
        let first = unsafe { Self::node(blocks, HEAD_ID) }.next0.load(AtomOrd::Acquire);
        MemIter {
            m: self,
            first,
            cur: NIL_NODE,
            started: false,
        }
    }

    pub fn iter_at(&self, start: &[u8], at: u64) -> MemIter<'_> {
        let st = self.rw.read();
        let blocks = unsafe { &(*self.blocks_ptr.load(AtomOrd::Acquire)).items };
        let slabs = unsafe { &(*self.slabs_ptr.load(AtomOrd::Acquire)).items };

        let mut cur = HEAD_ID;
        for i in (1..MAX_LEVEL).rev() {
            loop {
                let toff = unsafe { Self::node(blocks, cur) }.tower_off;
                let nx = st.tower[(toff + (i as u32 - 1)) as usize];
                if nx == NIL_NODE || unsafe { Self::ge_target(blocks, slabs, nx, start, at) } {
                    break;
                }
                cur = nx;
            }
        }
        loop {
            let n0 = unsafe { Self::node(blocks, cur) }.next0.load(AtomOrd::Acquire);
            if n0 == NIL_NODE || unsafe { Self::ge_target(blocks, slabs, n0, start, at) } {
                break;
            }
            cur = n0;
        }
        let first = unsafe { Self::node(blocks, cur) }.next0.load(AtomOrd::Acquire);
        MemIter {
            m: self,
            first,
            cur: NIL_NODE,
            started: false,
        }
    }
}

pub struct MemIter<'a> {
    m: &'a Memtable,
    first: u32,
    cur: u32,
    started: bool,
}

impl<'a> MemIter<'a> {
    #[inline]
    pub fn advance(&mut self) -> bool {
        if !self.started {
            self.started = true;
            self.cur = self.first;
            return self.cur != NIL_NODE;
        }
        if self.cur == NIL_NODE {
            return false;
        }
        let blocks = unsafe { &(*self.m.blocks_ptr.load(AtomOrd::Acquire)).items };
        self.cur = unsafe { Memtable::node(blocks, self.cur) }
            .next0
            .load(AtomOrd::Acquire);
        self.cur != NIL_NODE
    }

    #[inline]
    pub fn valid(&self) -> bool {
        self.started && self.cur != NIL_NODE
    }

    #[inline]
    pub fn entry(&self) -> EntryRef<'a> {
        let blocks = unsafe { &(*self.m.blocks_ptr.load(AtomOrd::Acquire)).items };
        let slabs = unsafe { &(*self.m.slabs_ptr.load(AtomOrd::Acquire)).items };
        let nd = unsafe { Memtable::node(blocks, self.cur) };
        unsafe { Memtable::entry_of(slabs, nd) }
    }

    #[inline]
    pub fn err(&self) -> Option<&crate::core::FazeError> {
        None
    }
}

/// Owned-Arc variant of MemIter so MergeIter doesn't carry borrow lifetimes across DB guards.
pub struct OwnedMemIter {
    m: std::sync::Arc<Memtable>,
    first: u32,
    cur: u32,
    started: bool,
}

impl OwnedMemIter {
    pub fn new(m: std::sync::Arc<Memtable>) -> Self {
        let first = {
            let _st = m.rw.read();
            let blocks = unsafe { &(*m.blocks_ptr.load(AtomOrd::Acquire)).items };
            unsafe { Memtable::node(blocks, HEAD_ID) }.next0.load(AtomOrd::Acquire)
        };
        Self {
            m,
            first,
            cur: NIL_NODE,
            started: false,
        }
    }

    pub fn at(m: std::sync::Arc<Memtable>, start: &[u8], at: u64) -> Self {
        let first = {
            let st = m.rw.read();
            let blocks = unsafe { &(*m.blocks_ptr.load(AtomOrd::Acquire)).items };
            let slabs = unsafe { &(*m.slabs_ptr.load(AtomOrd::Acquire)).items };
            let mut cur = HEAD_ID;
            for i in (1..MAX_LEVEL).rev() {
                loop {
                    let toff = unsafe { Memtable::node(blocks, cur) }.tower_off;
                    let nx = st.tower[(toff + (i as u32 - 1)) as usize];
                    if nx == NIL_NODE || unsafe { Memtable::ge_target(blocks, slabs, nx, start, at) } {
                        break;
                    }
                    cur = nx;
                }
            }
            loop {
                let n0 = unsafe { Memtable::node(blocks, cur) }.next0.load(AtomOrd::Acquire);
                if n0 == NIL_NODE || unsafe { Memtable::ge_target(blocks, slabs, n0, start, at) } {
                    break;
                }
                cur = n0;
            }
            unsafe { Memtable::node(blocks, cur) }.next0.load(AtomOrd::Acquire)
        };
        Self {
            m,
            first,
            cur: NIL_NODE,
            started: false,
        }
    }

    #[inline]
    pub fn advance(&mut self) -> bool {
        if !self.started {
            self.started = true;
            self.cur = self.first;
            return self.cur != NIL_NODE;
        }
        if self.cur == NIL_NODE {
            return false;
        }
        let blocks = unsafe { &(*self.m.blocks_ptr.load(AtomOrd::Acquire)).items };
        self.cur = unsafe { Memtable::node(blocks, self.cur) }
            .next0
            .load(AtomOrd::Acquire);
        self.cur != NIL_NODE
    }

    #[inline]
    pub fn valid(&self) -> bool {
        self.started && self.cur != NIL_NODE
    }

    #[inline]
    pub fn entry(&self) -> EntryRef<'_> {
        let blocks = unsafe { &(*self.m.blocks_ptr.load(AtomOrd::Acquire)).items };
        let slabs = unsafe { &(*self.m.slabs_ptr.load(AtomOrd::Acquire)).items };
        let nd = unsafe { Memtable::node(blocks, self.cur) };
        unsafe { Memtable::entry_of(slabs, nd) }
    }

    #[inline]
    pub fn err(&self) -> Option<Result<()>> {
        None
    }
}
