use std::cmp::Ordering;
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering as AtomOrd};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use crc32c::crc32c;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;

use crate::core::{compare_key_seq, EntryRef, FazeError, Result};
use crate::encrypt::{self, EncryptionConfig, FileCipher};

const MAGIC: [u8; 8] = *b"FLINTSST";
const VERSION: u64 = 4;
const FOOTER_SIZE: usize = 8 + 8 * 9; // 80 bytes
const FLAG_ENCRYPTED: u64 = 1 << 0;
const BLOOM_BITS_PER_KEY: usize = 10;
const SST_STREAM_THRESHOLD: usize = 4 << 20;
pub const DEFAULT_READER_CACHE: i64 = 4 << 20;

const CACHE_SHARDS: usize = 8;
const DEFAULT_BLOCK_CACHE_BYTES: usize = 2 << 20;
const MIN_SHARD_CAP: usize = 64 << 10;

#[inline]
pub fn encode_uvarint(dst: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        dst.push((x as u8) | 0x80);
        x >>= 7;
    }
    dst.push(x as u8);
}

#[inline]
pub fn uvarint_len(mut x: u64) -> usize {
    let mut n = 1;
    while x >= 0x80 {
        x >>= 7;
        n += 1;
    }
    n
}

#[inline]
pub fn decode_uvarint(b: &[u8]) -> Option<(u64, usize)> {
    if b.is_empty() {
        return None;
    }
    let b0 = b[0];
    if b0 < 0x80 {
        return Some((b0 as u64, 1));
    }
    let mut x = (b0 & 0x7f) as u64;
    let mut s = 7u32;
    let max = b.len().min(10);
    for i in 1..max {
        let byte = b[i];
        if byte < 0x80 {
            if i == 9 && byte > 1 {
                return None;
            }
            x |= (byte as u64) << s;
            return Some((x, i + 1));
        }
        x |= ((byte & 0x7f) as u64) << s;
        s += 7;
    }
    None
}

#[inline]
fn hash_key(key: &[u8]) -> u64 {
    const OFFSET64: u64 = 14695981039346656037;
    const PRIME64: u64 = 1099511628211;
    let mut h = OFFSET64;
    for &c in key {
        h ^= c as u64;
        h = h.wrapping_mul(PRIME64);
    }
    h
}

fn build_bloom(hashes: &[u64]) -> Vec<u8> {
    let n = hashes.len();
    let mut bits = n * BLOOM_BITS_PER_KEY;
    if bits < 64 {
        bits = 64;
    }
    let nbytes = (bits + 7) / 8;
    let nbits = (nbytes * 8) as u64;
    let mut out = vec![0u8; 1 + nbytes];
    const K: usize = 6;
    out[0] = K as u8;
    let f = &mut out[1..];
    for &h in hashes {
        let h1 = h;
        let h2 = h.wrapping_mul(0x9E3779B97F4A7C15) | 1;
        for i in 0..K {
            let idx = (h1.wrapping_add((i as u64).wrapping_mul(h2)) % nbits) as usize;
            f[idx / 8] |= 1 << (idx % 8);
        }
    }
    out
}

#[derive(Clone, Debug)]
struct IndexEntry {
    key_start: u32,
    key_end: u32,
    offset: i64,
    size: u32,
}

#[derive(Clone, Debug)]
struct WriterIndexEntry {
    last_key: Vec<u8>,
    offset: i64,
    size: u32,
}

pub struct Writer {
    f: Option<File>,
    block_size: usize,
    buf: Vec<u8>,
    out_buf: Vec<u8>,
    index: Vec<WriterIndexEntry>,
    count: u64,
    min_seq: u64,
    max_seq: u64,
    first: bool,
    prev_key: Vec<u8>,
    prev_seq: u64,
    hashes: Vec<u64>,
    offset: i64,
    err: Option<FazeError>,
    fc: Option<FileCipher>,
}

impl Writer {
    pub fn create(path: &Path, block_size: usize, cfg: Option<&EncryptionConfig>) -> Result<Self> {
        let bs = if block_size == 0 { 4096 } else { block_size };
        let mut f = File::create(path)?;
        let mut offset = 0i64;
        let mut fc = None;
        if let Some(c) = cfg {
            let (cipher, hdr) = c.new_file(encrypt::SCOPE_SST)?;
            f.write_all(&hdr)?;
            offset = hdr.len() as i64;
            fc = Some(cipher);
        }
        Ok(Self {
            f: Some(f),
            block_size: bs,
            buf: Vec::with_capacity(bs + 256),
            out_buf: Vec::with_capacity(bs + 512),
            index: Vec::new(),
            count: 0,
            min_seq: u64::MAX,
            max_seq: 0,
            first: true,
            prev_key: Vec::new(),
            prev_seq: 0,
            hashes: Vec::new(),
            offset,
            err: None,
            fc,
        })
    }

    pub fn add(&mut self, e: EntryRef<'_>) {
        if self.err.is_some() {
            return;
        }
        let was_first = self.first;
        if self.first {
            self.first = false;
        } else if compare_key_seq(e.key, e.seq, &self.prev_key, self.prev_seq) == Ordering::Less {
            self.err = Some(FazeError::Other("sst: entries added out of order".into()));
            return;
        }

        let enc_len = uvarint_len(e.key.len() as u64)
            + e.key.len()
            + 1
            + uvarint_len(e.seq)
            + 8
            + uvarint_len(e.value.len() as u64)
            + e.value.len();

        // Block lengths and index sizes are u32. Reject a single
        // entry that cannot fit in one block instead of truncating
        // its length field; the DB write path rejects these far
        // earlier, this guards direct callers of this module.
        let block_limit = u32::MAX as usize
            - 8
            - if self.fc.is_some() {
                crate::core::SEALED_OVERHEAD
            } else {
                0
            };
        if enc_len > block_limit {
            self.err = Some(FazeError::Other(format!(
                "sst: entry of {} encoded bytes exceeds the {} byte block limit",
                enc_len, block_limit
            )));
            return;
        }
        if !self.buf.is_empty() && self.buf.len() + enc_len > block_limit {
            let last_k = self.prev_key.clone();
            self.flush_block(&last_k);
            if self.err.is_some() {
                return;
            }
        }

        if enc_len >= SST_STREAM_THRESHOLD && self.fc.is_none() {
            if !self.buf.is_empty() {
                let last_k = self.prev_key.clone();
                self.flush_block(&last_k);
                if self.err.is_some() {
                    return;
                }
            }
            let new_key = was_first || self.prev_key.as_slice() != e.key;
            self.prev_key.clear();
            self.prev_key.extend_from_slice(e.key);
            self.prev_seq = e.seq;
            if new_key {
                self.hashes.push(hash_key(e.key));
            }
            let mut hdr = Vec::with_capacity(32 + e.key.len());
            encode_uvarint(&mut hdr, e.key.len() as u64);
            hdr.extend_from_slice(e.key);
            hdr.push(e.kind);
            encode_uvarint(&mut hdr, e.seq);
            hdr.extend_from_slice(&(e.write_time as u64).to_le_bytes());
            encode_uvarint(&mut hdr, e.value.len() as u64);

            let crc = crc32c::crc32c_append(crc32c(&hdr), e.value);
            let mut out = [0u8; 8];
            out[0..4].copy_from_slice(&crc.to_le_bytes());
            out[4..8].copy_from_slice(&((hdr.len() + e.value.len()) as u32).to_le_bytes());
            let total = 8 + hdr.len() + e.value.len();
            if let Some(ref mut f) = self.f {
                if let Err(err) = f
                    .write_all(&out)
                    .and_then(|_| f.write_all(&hdr))
                    .and_then(|_| f.write_all(e.value))
                {
                    self.err = Some(err.into());
                    return;
                }
            }
            self.index.push(WriterIndexEntry {
                last_key: e.key.to_vec(),
                offset: self.offset,
                size: total as u32,
            });
            self.offset += total as i64;
            self.count += 1;
            if e.seq < self.min_seq {
                self.min_seq = e.seq;
            }
            if e.seq > self.max_seq {
                self.max_seq = e.seq;
            }
            return;
        }

        let new_key = was_first || self.prev_key.as_slice() != e.key;
        self.prev_key.clear();
        self.prev_key.extend_from_slice(e.key);
        self.prev_seq = e.seq;
        if new_key {
            self.hashes.push(hash_key(e.key));
        }

        encode_uvarint(&mut self.buf, e.key.len() as u64);
        self.buf.extend_from_slice(e.key);
        self.buf.push(e.kind);
        encode_uvarint(&mut self.buf, e.seq);
        self.buf
            .extend_from_slice(&(e.write_time as u64).to_le_bytes());
        encode_uvarint(&mut self.buf, e.value.len() as u64);
        self.buf.extend_from_slice(e.value);

        self.count += 1;
        if e.seq < self.min_seq {
            self.min_seq = e.seq;
        }
        if e.seq > self.max_seq {
            self.max_seq = e.seq;
        }
        if self.buf.len() >= self.block_size {
            self.flush_block(e.key);
        }
    }

    fn flush_block(&mut self, last_key: &[u8]) {
        let block_limit = u32::MAX as usize
            - 8
            - if self.fc.is_some() {
                crate::core::SEALED_OVERHEAD
            } else {
                0
            };
        if self.buf.len() > block_limit {
            self.err = Some(FazeError::Other(format!(
                "sst: block of {} bytes exceeds the {} byte limit",
                self.buf.len(),
                block_limit
            )));
            return;
        }
        self.out_buf.clear();
        if let Some(ref fc) = self.fc {
            let mut sealed = Vec::new();
            fc.seal_into(
                &self.buf,
                &encrypt::block_aad(encrypt::BLOCK_DATA, self.offset as u64),
                &mut sealed,
            );
            let crc = crc32c(&sealed);
            self.out_buf.extend_from_slice(&crc.to_le_bytes());
            self.out_buf
                .extend_from_slice(&(sealed.len() as u32).to_le_bytes());
            self.out_buf.extend_from_slice(&sealed);
        } else {
            let crc = crc32c(&self.buf);
            self.out_buf.extend_from_slice(&crc.to_le_bytes());
            self.out_buf
                .extend_from_slice(&(self.buf.len() as u32).to_le_bytes());
            self.out_buf.extend_from_slice(&self.buf);
        }
        if let Some(ref mut f) = self.f {
            if let Err(err) = f.write_all(&self.out_buf) {
                self.err = Some(err.into());
                return;
            }
        }
        let sz = self.out_buf.len() as u32;
        self.index.push(WriterIndexEntry {
            last_key: last_key.to_vec(),
            offset: self.offset,
            size: sz,
        });
        self.offset += sz as i64;
        self.buf.clear();
    }

    pub fn finish(&mut self) -> Result<()> {
        if let Some(err) = self.err.take() {
            self.f.take();
            return Err(err);
        }
        if !self.buf.is_empty() {
            let last_k = std::mem::take(&mut self.prev_key);
            self.flush_block(&last_k);
            if let Some(err) = self.err.take() {
                self.f.take();
                return Err(err);
            }
        }

        let mut idx = Vec::with_capacity(64 * self.index.len().max(1));
        encode_uvarint(&mut idx, self.index.len() as u64);
        for ie in &self.index {
            encode_uvarint(&mut idx, ie.last_key.len() as u64);
            idx.extend_from_slice(&ie.last_key);
        }
        for ie in &self.index {
            idx.extend_from_slice(&(ie.offset as u64).to_le_bytes());
            idx.extend_from_slice(&ie.size.to_le_bytes());
        }
        let idx_payload = if let Some(ref fc) = self.fc {
            fc.seal(&idx, &encrypt::block_aad(encrypt::BLOCK_INDEX, self.offset as u64))
        } else {
            idx
        };
        if idx_payload.len() > u32::MAX as usize {
            self.f.take();
            return Err(FazeError::Other(format!(
                "sst: index of {} bytes exceeds the {} byte limit",
                idx_payload.len(),
                u32::MAX
            )));
        }
        let mut idx_out = Vec::with_capacity(idx_payload.len() + 8);
        idx_out.extend_from_slice(&crc32c(&idx_payload).to_le_bytes());
        idx_out.extend_from_slice(&(idx_payload.len() as u32).to_le_bytes());
        idx_out.extend_from_slice(&idx_payload);
        let index_offset = self.offset as u64;
        {
            let f = self.f.as_mut().expect("writer file closed");
            f.write_all(&idx_out)?;
        }
        self.offset += idx_out.len() as i64;

        let mut bloom_offset = 0u64;
        let mut bloom_len = 0u64;
        if !self.hashes.is_empty() {
            let mut bloom = build_bloom(&self.hashes);
            if let Some(ref fc) = self.fc {
                bloom = fc.seal(
                    &bloom,
                    &encrypt::block_aad(encrypt::BLOCK_BLOOM, self.offset as u64),
                );
            }
            let mut bout = Vec::with_capacity(bloom.len() + 8);
            bout.extend_from_slice(&crc32c(&bloom).to_le_bytes());
            bout.extend_from_slice(&(bloom.len() as u32).to_le_bytes());
            bout.extend_from_slice(&bloom);
            if bloom.len() > u32::MAX as usize {
                self.f.take();
                return Err(FazeError::Other(format!(
                    "sst: bloom filter of {} bytes exceeds the {} byte limit",
                    bloom.len(),
                    u32::MAX
                )));
            }
            bloom_offset = self.offset as u64;
            bloom_len = bloom.len() as u64;
            let f = self.f.as_mut().expect("writer file closed");
            f.write_all(&bout)?;
            self.offset += bout.len() as i64;
        }

        let mut foot = Vec::with_capacity(FOOTER_SIZE);
        foot.extend_from_slice(&MAGIC);
        foot.extend_from_slice(&VERSION.to_le_bytes());
        foot.extend_from_slice(&index_offset.to_le_bytes());
        foot.extend_from_slice(&self.count.to_le_bytes());
        foot.extend_from_slice(&self.min_seq.to_le_bytes());
        foot.extend_from_slice(&self.max_seq.to_le_bytes());
        foot.extend_from_slice(&bloom_offset.to_le_bytes());
        foot.extend_from_slice(&bloom_len.to_le_bytes());
        let flags: u64 = if self.fc.is_some() { FLAG_ENCRYPTED } else { 0 };
        foot.extend_from_slice(&flags.to_le_bytes());
        foot.extend_from_slice(&0u64.to_le_bytes());

        let mut f = self.f.take().unwrap();
        f.write_all(&foot)?;
        f.sync_all()?;
        Ok(())
    }
}

// ---------- Shared Sharded LRU Cache ----------

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct CacheKey {
    fid: u64,
    off: i64,
}

struct CacheSlot {
    key: CacheKey,
    b: Bytes,
    prev: u32,
    next: u32,
}

const NONE_IDX: u32 = u32::MAX;

struct CacheShard {
    map: FxHashMap<CacheKey, u32>,
    slots: Vec<CacheSlot>,
    free: Vec<u32>,
    head: u32, // LRU
    tail: u32, // MRU
    total: usize,
    cap: usize,
}

impl CacheShard {
    fn new(cap: usize) -> Self {
        Self {
            map: FxHashMap::default(),
            slots: Vec::new(),
            free: Vec::new(),
            head: NONE_IDX,
            tail: NONE_IDX,
            total: 0,
            cap,
        }
    }

    fn detach(&mut self, idx: u32) {
        let p = self.slots[idx as usize].prev;
        let n = self.slots[idx as usize].next;
        if p != NONE_IDX {
            self.slots[p as usize].next = n;
        } else {
            self.head = n;
        }
        if n != NONE_IDX {
            self.slots[n as usize].prev = p;
        } else {
            self.tail = p;
        }
        self.slots[idx as usize].prev = NONE_IDX;
        self.slots[idx as usize].next = NONE_IDX;
    }

    fn push_tail(&mut self, idx: u32) {
        let old_tail = self.tail;
        self.slots[idx as usize].prev = old_tail;
        self.slots[idx as usize].next = NONE_IDX;
        if old_tail != NONE_IDX {
            self.slots[old_tail as usize].next = idx;
        } else {
            self.head = idx;
        }
        self.tail = idx;
    }

    fn get(&mut self, k: CacheKey) -> Option<Bytes> {
        let &idx = self.map.get(&k)?;
        if idx != self.tail {
            self.detach(idx);
            self.push_tail(idx);
        }
        Some(self.slots[idx as usize].b.clone())
    }

    fn put(&mut self, k: CacheKey, b: Bytes) {
        if b.len() > self.cap || self.map.contains_key(&k) {
            return;
        }
        self.total += b.len();
        let idx = if let Some(fidx) = self.free.pop() {
            self.slots[fidx as usize] = CacheSlot {
                key: k,
                b,
                prev: NONE_IDX,
                next: NONE_IDX,
            };
            fidx
        } else {
            let idx = self.slots.len() as u32;
            self.slots.push(CacheSlot {
                key: k,
                b,
                prev: NONE_IDX,
                next: NONE_IDX,
            });
            idx
        };
        self.push_tail(idx);
        self.map.insert(k, idx);

        while self.total > self.cap && self.head != NONE_IDX {
            let old_idx = self.head;
            self.detach(old_idx);
            let old_key = self.slots[old_idx as usize].key;
            let len = self.slots[old_idx as usize].b.len();
            self.slots[old_idx as usize].b = Bytes::new();
            self.map.remove(&old_key);
            self.total -= len;
            self.free.push(old_idx);
        }
    }
}

pub struct Cache {
    shards: [Mutex<CacheShard>; CACHE_SHARDS],
}

#[inline]
fn shard_of(fid: u64, off: i64) -> usize {
    let mut h = fid ^ (off as u64);
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    (h as usize) & (CACHE_SHARDS - 1)
}

impl Cache {
    pub fn new(mut cache_bytes: i64) -> Option<Arc<Self>> {
        if cache_bytes < 0 {
            return None;
        }
        if cache_bytes == 0 {
            cache_bytes = DEFAULT_BLOCK_CACHE_BYTES as i64;
        }
        let per = ((cache_bytes as usize) / CACHE_SHARDS).max(MIN_SHARD_CAP);
        Some(Arc::new(Self {
            shards: std::array::from_fn(|_| Mutex::new(CacheShard::new(per))),
        }))
    }

    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.lock().map.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn bytes(&self) -> usize {
        self.shards.iter().map(|s| s.lock().total).sum()
    }

    #[inline]
    fn get(&self, fid: u64, off: i64) -> Option<Bytes> {
        self.shards[shard_of(fid, off)]
            .lock()
            .get(CacheKey { fid, off })
    }

    #[inline]
    fn put(&self, fid: u64, off: i64, b: Bytes) {
        self.shards[shard_of(fid, off)]
            .lock()
            .put(CacheKey { fid, off }, b);
    }
}

// ---------- Per-Reader FIFO Cache ----------

struct BlockCache {
    blocks: FxHashMap<i64, Bytes>,
    order: std::collections::VecDeque<i64>,
    total: usize,
    cap: usize,
}

impl BlockCache {
    fn new(cache_bytes: i64) -> Self {
        let cap = if cache_bytes <= 0 {
            DEFAULT_READER_CACHE as usize
        } else {
            cache_bytes as usize
        };
        Self {
            blocks: FxHashMap::default(),
            order: std::collections::VecDeque::new(),
            total: 0,
            cap,
        }
    }

    fn get(&self, off: i64) -> Option<Bytes> {
        self.blocks.get(&off).cloned()
    }

    fn put(&mut self, off: i64, b: Bytes) {
        if b.len() > self.cap || self.blocks.contains_key(&off) {
            return;
        }
        self.total += b.len();
        self.order.push_back(off);
        self.blocks.insert(off, b);
        while self.total > self.cap {
            if let Some(oldest) = self.order.pop_front() {
                if let Some(blk) = self.blocks.remove(&oldest) {
                    self.total -= blk.len();
                }
            } else {
                break;
            }
        }
    }
}

static UNCLOSED_READERS: AtomicUsize = AtomicUsize::new(0);

pub fn unclosed_readers() -> usize {
    UNCLOSED_READERS.load(AtomOrd::Relaxed)
}

pub struct Reader {
    f: File,
    file_len: u64,
    index_payload: Vec<u8>,
    index: Vec<IndexEntry>,
    count: u64,
    min_seq: u64,
    max_seq: u64,
    ver: u64,
    bloom_off: i64,
    bloom_len: u64,
    bloom: OnceLock<Option<Vec<u8>>>,
    first_key: OnceLock<Option<Vec<u8>>>,
    fc: Option<FileCipher>,
    cache: Option<Mutex<BlockCache>>,
    shared: Option<Arc<Cache>>,
    fid: u64,
    closed: std::sync::atomic::AtomicBool,
}

impl Drop for Reader {
    fn drop(&mut self) {
        if !*self.closed.get_mut() {
            UNCLOSED_READERS.fetch_add(1, AtomOrd::Relaxed);
        }
    }
}

impl Reader {
    pub fn open(path: &Path, cfg: Option<&EncryptionConfig>, cache_bytes: i64) -> Result<Self> {
        let f = File::open(path)?;
        let size = f.metadata()?.len() as i64;
        if size < FOOTER_SIZE as i64 {
            return Err(FazeError::Corrupt(format!("sst: {} too small", path.display())));
        }
        let mut tail = [0u8; FOOTER_SIZE];
        f.read_exact_at(&mut tail, (size - FOOTER_SIZE as i64) as u64)?;
        let lf = &tail[FOOTER_SIZE - 64..];
        let legacy = lf[..8] == MAGIC;
        let foot: &[u8];
        let ver: u64;
        if legacy {
            foot = lf;
            ver = u64::from_le_bytes(foot[8..16].try_into().unwrap());
            if ver >= 3 {
                return Err(FazeError::Corrupt(format!(
                    "sst: {} truncated footer",
                    path.display()
                )));
            }
            if ver > VERSION {
                return Err(FazeError::Format(format!(
                    "sst: {} format version {} is newer than this build ({})",
                    path.display(),
                    ver,
                    VERSION
                )));
            }
            if ver == 0 {
                return Err(FazeError::Corrupt(format!(
                    "sst: {} bad format version",
                    path.display()
                )));
            }
        } else {
            foot = &tail;
            if foot[..8] != MAGIC {
                return Err(FazeError::Corrupt(format!(
                    "sst: {} bad magic",
                    path.display()
                )));
            }
            ver = u64::from_le_bytes(foot[8..16].try_into().unwrap());
            if ver > VERSION {
                return Err(FazeError::Format(format!(
                    "sst: {} format version {} is newer than this build ({})",
                    path.display(),
                    ver,
                    VERSION
                )));
            }
            if ver == 0 {
                return Err(FazeError::Corrupt(format!(
                    "sst: {} bad format version",
                    path.display()
                )));
            }
        }

        let index_offset = u64::from_le_bytes(foot[16..24].try_into().unwrap());
        let count = u64::from_le_bytes(foot[24..32].try_into().unwrap());
        let min_seq = u64::from_le_bytes(foot[32..40].try_into().unwrap());
        let max_seq = u64::from_le_bytes(foot[40..48].try_into().unwrap());
        let mut bloom_off = 0i64;
        let mut bloom_len = 0u64;
        if ver >= 2 {
            bloom_off = u64::from_le_bytes(foot[48..56].try_into().unwrap()) as i64;
            bloom_len = u64::from_le_bytes(foot[56..64].try_into().unwrap());
        }
        let mut fc: Option<FileCipher> = None;
        if ver >= 3 {
            let flags = u64::from_le_bytes(foot[64..72].try_into().unwrap());
            if (flags & FLAG_ENCRYPTED) != 0 {
                let c = cfg.ok_or_else(|| {
                    FazeError::Encrypted(format!("sst: {}", path.display()))
                })?;
                let mut prefix = [0u8; 16];
                f.read_exact_at(&mut prefix, 0)?;
                let hl = encrypt::header_len(&prefix)?;
                let mut hdr = vec![0u8; hl];
                f.read_exact_at(&mut hdr, 0)?;
                fc = Some(c.open_file(&hdr, encrypt::SCOPE_SST).map_err(|e| match e {
                    FazeError::WrongKey(m) => {
                        FazeError::WrongKey(format!("sst: {}: {}", path.display(), m))
                    }
                    FazeError::Encrypted(m) => {
                        FazeError::Encrypted(format!("sst: {}: {}", path.display(), m))
                    }
                    other => other,
                })?);
            }
        }

        let index_payload =
            read_checksummed(&f, index_offset as i64, size as u64, fc.as_ref(), encrypt::BLOCK_INDEX)
            .map_err(|e| match e {
                FazeError::Corrupt(m) => {
                    FazeError::Corrupt(format!("sst: {} index: {}", path.display(), m))
                }
                other => other,
            })?;

        let mut pos = 0usize;
        let (idx_count, n) = decode_uvarint(&index_payload[pos..])
            .ok_or_else(|| FazeError::Corrupt(format!("sst: {} bad index", path.display())))?;
        pos += n;
        if idx_count > index_payload.len() as u64 {
            return Err(FazeError::Corrupt(format!(
                "sst: {} bad index",
                path.display()
            )));
        }
        let mut metas = Vec::with_capacity(idx_count as usize);
        for _ in 0..idx_count {
            let (kl, n) = decode_uvarint(&index_payload[pos..])
                .ok_or_else(|| FazeError::Corrupt(format!("sst: {} bad index", path.display())))?;
            pos += n;
            let kl_u = kl as usize;
            if pos + kl_u > index_payload.len() {
                return Err(FazeError::Corrupt(format!(
                    "sst: {} bad index",
                    path.display()
                )));
            }
            metas.push(IndexEntry {
                key_start: pos as u32,
                key_end: (pos + kl_u) as u32,
                offset: 0,
                size: 0,
            });
            pos += kl_u;
        }
        for m in &mut metas {
            if index_payload.len() - pos < 12 {
                return Err(FazeError::Corrupt(format!(
                    "sst: {} short index tail",
                    path.display()
                )));
            }
            m.offset = u64::from_le_bytes(index_payload[pos..pos + 8].try_into().unwrap()) as i64;
            m.size = u32::from_le_bytes(index_payload[pos + 8..pos + 12].try_into().unwrap());
            pos += 12;
        }

        let cache = if cache_bytes >= 0 {
            Some(Mutex::new(BlockCache::new(cache_bytes)))
        } else {
            None
        };

        Ok(Self {
            f,
            file_len: size as u64,
            index_payload,
            index: metas,
            count,
            min_seq,
            max_seq,
            ver,
            bloom_off,
            bloom_len,
            bloom: if bloom_len == 0 {
                let o = OnceLock::new();
                let _ = o.set(None);
                o
            } else {
                OnceLock::new()
            },
            first_key: OnceLock::new(),
            fc,
            cache,
            shared: None,
            fid: 0,
            closed: std::sync::atomic::AtomicBool::new(false),
        })
    }

    pub fn open_shared(
        path: &Path,
        cfg: Option<&EncryptionConfig>,
        fid: u64,
        shared: Option<Arc<Cache>>,
    ) -> Result<Self> {
        let Some(sc) = shared else {
            return Self::open(path, cfg, 0);
        };
        let mut r = Self::open(path, cfg, -1)?;
        r.shared = Some(sc);
        r.fid = fid;
        Ok(r)
    }

    #[inline]
    fn index_key(&self, i: usize) -> &[u8] {
        let ie = &self.index[i];
        &self.index_payload[ie.key_start as usize..ie.key_end as usize]
    }

    pub fn close(&self) {
        self.closed.store(true, AtomOrd::Release);
    }

    #[inline]
    pub fn count(&self) -> u64 {
        self.count
    }

    #[inline]
    pub fn seq_range(&self) -> (u64, u64) {
        (self.min_seq, self.max_seq)
    }

    #[inline]
    pub fn num_blocks(&self) -> usize {
        self.index.len()
    }

    #[inline]
    pub fn last_key(&self) -> Option<&[u8]> {
        if self.index.is_empty() {
            None
        } else {
            Some(self.index_key(self.index.len() - 1))
        }
    }

    pub fn first_key(&self) -> Option<&[u8]> {
        self.first_key
            .get_or_init(|| {
                if self.index.is_empty() {
                    return None;
                }
                let b = self.block(0).ok()?;
                let (kl, n) = decode_uvarint(&b)?;
                let kl = kl as usize;
                if kl > b.len() - n {
                    return None;
                }
                Some(b[n..n + kl].to_vec())
            })
            .as_deref()
    }

    #[inline]
    pub fn may_contain(&self, key: &[u8]) -> bool {
        let Some(bloom) = self
            .bloom
            .get_or_init(|| {
                read_checksummed(&self.f, self.bloom_off, self.file_len, self.fc.as_ref(), encrypt::BLOCK_BLOOM).ok()
            })
            .as_deref()
        else {
            return true;
        };
        if bloom.len() < 2 {
            return true;
        }
        let k = bloom[0] as usize;
        let f = &bloom[1..];
        let nbits = (f.len() * 8) as u64;
        if nbits == 0 || k == 0 {
            return true;
        }
        let h = hash_key(key);
        let h1 = h;
        let h2 = h.wrapping_mul(0x9E3779B97F4A7C15) | 1;
        for i in 0..k {
            let idx = (h1.wrapping_add((i as u64).wrapping_mul(h2)) % nbits) as usize;
            if (f[idx / 8] & (1 << (idx % 8))) == 0 {
                return false;
            }
        }
        true
    }

    #[inline]
    pub fn find_block(&self, key: &[u8]) -> usize {
        self.index
            .partition_point(|ie| &self.index_payload[ie.key_start as usize..ie.key_end as usize] < key)
    }

    pub fn block(&self, i: usize) -> Result<Bytes> {
        let off = self.index[i].offset;
        if let Some(ref shared) = self.shared {
            if let Some(b) = shared.get(self.fid, off) {
                return Ok(b);
            }
            let b = Bytes::from(read_checksummed(
                &self.f,
                off,
                self.file_len,
                self.fc.as_ref(),
                encrypt::BLOCK_DATA,
            )?);
            shared.put(self.fid, off, b.clone());
            return Ok(b);
        }
        if let Some(ref cache) = self.cache {
            if let Some(b) = cache.lock().get(off) {
                return Ok(b);
            }
        }
        let b = Bytes::from(read_checksummed(
            &self.f,
            off,
            self.file_len,
            self.fc.as_ref(),
            encrypt::BLOCK_DATA,
        )?);
        if let Some(ref cache) = self.cache {
            cache.lock().put(off, b.clone());
        }
        Ok(b)
    }

    fn cached_block(&self, i: usize) -> Option<Bytes> {
        let off = self.index[i].offset;
        if let Some(ref shared) = self.shared {
            return shared.get(self.fid, off);
        }
        if let Some(ref cache) = self.cache {
            return cache.lock().get(off);
        }
        None
    }

    /// Returns `(kind, seq, write_time, value_bytes)` if found with seq <= at.
    pub fn get(&self, key: &[u8], at: u64) -> Result<Option<(u8, u64, i64, Bytes)>> {
        let mut i = self.find_block(key);
        let has_time = self.ver >= 4;
        while i < self.index.len() {
            let b = self.block(i)?;
            if let Some((kind, seq, wt, vs, ve)) = decode_get_checked(&b, key, at, has_time)? {
                return Ok(Some((kind, seq, wt, b.slice(vs..ve))));
            }
            if self.index_key(i) != key {
                break;
            }
            i += 1;
        }
        Ok(None)
    }

    pub fn get_has(&self, key: &[u8], at: u64) -> Result<Option<u8>> {
        let mut i = self.find_block(key);
        let has_time = self.ver >= 4;
        while i < self.index.len() {
            let b = self.block(i)?;
            if let Some((kind, _, _, _, _)) = decode_get_checked(&b, key, at, has_time)? {
                return Ok(Some(kind));
            }
            if self.index_key(i) != key {
                break;
            }
            i += 1;
        }
        Ok(None)
    }

    pub fn iter(&self) -> BlockIterCore {
        BlockIterCore::new(0, false)
    }

    pub fn iter_uncached(&self) -> BlockIterCore {
        BlockIterCore::new(0, true)
    }

    pub fn seek_ge(&self, start: &[u8], at: u64) -> Result<BlockIterCore> {
        let mut block_idx = self.find_block(start);
        let has_time = self.ver >= 4;
        loop {
            if block_idx >= self.index.len() {
                return Ok(BlockIterCore::new(block_idx, false));
            }
            let b = self.block(block_idx)?;
            let mut pos = 0usize;
            while pos < b.len() {
                let Some((e, n)) = decode_entry_borrowed(&b[pos..], has_time) else {
                    return Err(FazeError::Corrupt("sst: bad block".into()));
                };
                if e.key >= start {
                    if e.seq <= at {
                        return Ok(BlockIterCore::positioned(block_idx, b, pos));
                    }
                    pos += n;
                    continue;
                }
                pos += n;
            }
            block_idx += 1;
        }
    }
}

/// Read a block header and validate its claimed length against the
/// bytes the file actually holds, so a corrupt length cannot size an
/// allocation (up to 4 GiB from a u32 header) ahead of the read.
fn checked_block_len(f: &File, off: i64, file_len: u64) -> Result<(u32, usize)> {
    if off < 0 {
        return Err(FazeError::Corrupt(format!("sst: negative block offset {}", off)));
    }
    let mut hdr = [0u8; 8];
    f.read_exact_at(&mut hdr, off as u64)?;
    let want_crc = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
    let length = u32::from_le_bytes(hdr[4..8].try_into().unwrap()) as usize;
    let payload_start = (off as u64).saturating_add(8);
    if (length as u64) > file_len.saturating_sub(payload_start) {
        return Err(FazeError::Corrupt(format!(
            "sst: block at {} claims {} bytes, file holds {}",
            off,
            length,
            file_len.saturating_sub(payload_start)
        )));
    }
    Ok((want_crc, length))
}

fn read_checksummed(
    f: &File,
    off: i64,
    file_len: u64,
    fc: Option<&FileCipher>,
    kind: u8,
) -> Result<Vec<u8>> {
    let (want_crc, length) = checked_block_len(f, off, file_len)?;
    let mut payload = vec![0u8; length];
    f.read_exact_at(&mut payload, off as u64 + 8)?;
    if crc32c(&payload) != want_crc {
        return Err(FazeError::Corrupt("sst: checksum mismatch".into()));
    }
    if let Some(cipher) = fc {
        return cipher.open(&payload, &encrypt::block_aad(kind, off as u64));
    }
    Ok(payload)
}

fn read_checksummed_into(
    f: &File,
    off: i64,
    file_len: u64,
    fc: Option<&FileCipher>,
    kind: u8,
    dst: &mut Vec<u8>,
) -> Result<()> {
    let (want_crc, length) = checked_block_len(f, off, file_len)?;
    dst.resize(length, 0);
    f.read_exact_at(dst, off as u64 + 8)?;
    if crc32c(dst) != want_crc {
        return Err(FazeError::Corrupt("sst: checksum mismatch".into()));
    }
    if let Some(cipher) = fc {
        let plain = cipher.open(dst, &encrypt::block_aad(kind, off as u64))?;
        *dst = plain;
    }
    Ok(())
}

/// Decodes winning `(kind, seq, write_time, val_start, val_end)` in
/// block `b`. A block that does not decode is corruption, not a miss:
/// returning `Ok(None)` here would let a point get fall through to an
/// older level and serve stale data while a scan of the same block
/// errors. `Ok(None)` means only that no version of `key` at or below
/// `at` is present in the part of the block that precedes any greater
/// key.
#[inline]
pub fn decode_get_checked(
    b: &[u8],
    key: &[u8],
    at: u64,
    has_time: bool,
) -> Result<Option<(u8, u64, i64, usize, usize)>> {
    fn bad() -> FazeError {
        FazeError::Corrupt("sst: bad block decode".into())
    }
    let mut best: Option<(u8, u64, i64, usize, usize)> = None;
    let mut pos = 0usize;
    while pos < b.len() {
        let (kl, n) = decode_uvarint(&b[pos..]).ok_or_else(bad)?;
        let key_start = pos + n;
        let kl_u = kl as usize;
        if kl_u > b.len() - key_start {
            return Err(bad());
        }
        let kslice = &b[key_start..key_start + kl_u];
        match kslice.cmp(key) {
            Ordering::Less => {
                pos = skip_entry(b, key_start + kl_u, has_time).ok_or_else(bad)?;
                continue;
            }
            Ordering::Greater => break,
            Ordering::Equal => {}
        }
        let mut p = key_start + kl_u;
        if p >= b.len() {
            return Err(bad());
        }
        let kind = b[p];
        p += 1;
        let (seq, sn) = decode_uvarint(&b[p..]).ok_or_else(bad)?;
        p += sn;
        let mut wt = 0i64;
        if has_time {
            if p + 8 > b.len() {
                return Err(bad());
            }
            wt = u64::from_le_bytes(b[p..p + 8].try_into().unwrap()) as i64;
            p += 8;
        }
        let (vl, vn) = decode_uvarint(&b[p..]).ok_or_else(bad)?;
        p += vn;
        let vl_u = vl as usize;
        if vl_u > b.len() - p {
            return Err(bad());
        }
        let val_start = p;
        let val_end = p + vl_u;
        pos = val_end;
        if seq <= at && best.map_or(true, |b_prev| seq > b_prev.1) {
            best = Some((kind, seq, wt, val_start, val_end));
        }
    }
    Ok(best)
}

/// Lossy wrapper kept for API compatibility: an undecodable block
/// reads as a miss here. Engine reads use `decode_get_checked`.
#[inline]
pub fn decode_get(
    b: &[u8],
    key: &[u8],
    at: u64,
    has_time: bool,
) -> Option<(u8, u64, i64, usize, usize)> {
    decode_get_checked(b, key, at, has_time).ok().flatten()
}

#[inline]
fn skip_entry(b: &[u8], mut pos: usize, has_time: bool) -> Option<usize> {
    if pos >= b.len() {
        return None;
    }
    pos += 1; // kind
    let (_, n) = decode_uvarint(&b[pos..])?;
    pos += n;
    if has_time {
        if pos + 8 > b.len() {
            return None;
        }
        pos += 8;
    }
    let (vl, n) = decode_uvarint(&b[pos..])?;
    pos += n;
    let vl_u = vl as usize;
    if vl_u > b.len() - pos {
        return None;
    }
    Some(pos + vl_u)
}

#[inline]
fn decode_entry_borrowed(b: &[u8], has_time: bool) -> Option<(EntryRef<'_>, usize)> {
    let mut pos = 0usize;
    let (kl, n) = decode_uvarint(&b[pos..])?;
    pos += n;
    let kl_u = kl as usize;
    if kl_u > b.len() - pos {
        return None;
    }
    let key = &b[pos..pos + kl_u];
    pos += kl_u;
    if pos >= b.len() {
        return None;
    }
    let kind = b[pos];
    pos += 1;
    let (seq, n) = decode_uvarint(&b[pos..])?;
    pos += n;
    let mut wt = 0i64;
    if has_time {
        if pos + 8 > b.len() {
            return None;
        }
        wt = u64::from_le_bytes(b[pos..pos + 8].try_into().unwrap()) as i64;
        pos += 8;
    }
    let (vl, n) = decode_uvarint(&b[pos..])?;
    pos += n;
    let vl_u = vl as usize;
    if vl_u > b.len() - pos {
        return None;
    }
    let value = &b[pos..pos + vl_u];
    pos += vl_u;
    Some((
        EntryRef {
            key,
            value,
            seq,
            kind,
            write_time: wt,
        },
        pos,
    ))
}

#[inline]
fn decode_entry_ranges(b: &[u8], pos: usize, has_time: bool) -> Option<(usize, usize, usize, usize, u8, u64, i64, usize)> {
    let mut p = pos;
    let (kl, n) = decode_uvarint(&b[p..])?;
    p += n;
    let kl_u = kl as usize;
    if kl_u > b.len() - p {
        return None;
    }
    let ks = p;
    let ke = p + kl_u;
    p = ke;
    if p >= b.len() {
        return None;
    }
    let kind = b[p];
    p += 1;
    let (seq, n) = decode_uvarint(&b[p..])?;
    p += n;
    let mut wt = 0i64;
    if has_time {
        if p + 8 > b.len() {
            return None;
        }
        wt = u64::from_le_bytes(b[p..p + 8].try_into().unwrap()) as i64;
        p += 8;
    }
    let (vl, n) = decode_uvarint(&b[p..])?;
    p += n;
    let vl_u = vl as usize;
    if vl_u > b.len() - p {
        return None;
    }
    let vs = p;
    let ve = p + vl_u;
    Some((ks, ke, vs, ve, kind, seq, wt, ve))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ActiveBuf {
    None,
    Bytes,
    BufA,
    BufB,
}

pub struct BlockIterCore {
    block_idx: usize,
    pos: usize,
    has_loaded: bool,
    uncached: bool,
    active: ActiveBuf,
    cur_bytes: Bytes,
    buf_a: Vec<u8>,
    buf_b: Vec<u8>,
    flip: bool,
    valid: bool,
    ks: usize,
    ke: usize,
    vs: usize,
    ve: usize,
    kind: u8,
    seq: u64,
    wt: i64,
    err: Option<FazeError>,
}

impl BlockIterCore {
    fn new(block_idx: usize, uncached: bool) -> Self {
        Self {
            block_idx,
            pos: 0,
            has_loaded: false,
            uncached,
            active: ActiveBuf::None,
            cur_bytes: Bytes::new(),
            buf_a: Vec::new(),
            buf_b: Vec::new(),
            flip: false,
            valid: false,
            ks: 0,
            ke: 0,
            vs: 0,
            ve: 0,
            kind: 0,
            seq: 0,
            wt: 0,
            err: None,
        }
    }

    fn positioned(block_idx: usize, b: Bytes, pos: usize) -> Self {
        Self {
            block_idx,
            pos,
            has_loaded: true,
            uncached: false,
            active: ActiveBuf::Bytes,
            cur_bytes: b,
            buf_a: Vec::new(),
            buf_b: Vec::new(),
            flip: false,
            valid: false,
            ks: 0,
            ke: 0,
            vs: 0,
            ve: 0,
            kind: 0,
            seq: 0,
            wt: 0,
            err: None,
        }
    }

    fn load_block(&mut self, r: &Reader, i: usize) -> Result<()> {
        if !self.uncached {
            let b = r.block(i)?;
            self.cur_bytes = b;
            self.active = ActiveBuf::Bytes;
            self.pos = 0;
            self.has_loaded = true;
            return Ok(());
        }
        if let Some(b) = r.cached_block(i) {
            self.cur_bytes = b;
            self.active = ActiveBuf::Bytes;
            self.pos = 0;
            self.has_loaded = true;
            return Ok(());
        }
        self.flip = !self.flip;
        let ie = &r.index[i];
        if self.flip {
            read_checksummed_into(
                &r.f,
                ie.offset,
                r.file_len,
                r.fc.as_ref(),
                encrypt::BLOCK_DATA,
                &mut self.buf_b,
            )?;
            self.active = ActiveBuf::BufB;
        } else {
            read_checksummed_into(
                &r.f,
                ie.offset,
                r.file_len,
                r.fc.as_ref(),
                encrypt::BLOCK_DATA,
                &mut self.buf_a,
            )?;
            self.active = ActiveBuf::BufA;
        }
        self.pos = 0;
        self.has_loaded = true;
        Ok(())
    }

    #[inline]
    fn active_slice(&self) -> &[u8] {
        match self.active {
            ActiveBuf::None => &[],
            ActiveBuf::Bytes => &self.cur_bytes,
            ActiveBuf::BufA => &self.buf_a,
            ActiveBuf::BufB => &self.buf_b,
        }
    }

    #[inline]
    pub fn next_with(&mut self, r: &Reader) -> bool {
        if self.err.is_some() || self.block_idx >= r.index.len() {
            self.valid = false;
            return false;
        }
        if !self.has_loaded {
            if let Err(e) = self.load_block(r, self.block_idx) {
                self.err = Some(e);
                self.valid = false;
                return false;
            }
        }
        let has_time = r.ver >= 4;
        loop {
            let cur_len = self.active_slice().len();
            if self.pos >= cur_len {
                self.block_idx += 1;
                if self.block_idx >= r.index.len() {
                    self.valid = false;
                    return false;
                }
                if let Err(e) = self.load_block(r, self.block_idx) {
                    self.err = Some(e);
                    self.valid = false;
                    return false;
                }
                continue;
            }
            let slice = self.active_slice();
            let Some((ks, ke, vs, ve, kind, seq, wt, next_pos)) =
                decode_entry_ranges(slice, self.pos, has_time)
            else {
                self.err = Some(FazeError::Corrupt("sst: bad block decode".into()));
                self.valid = false;
                return false;
            };
            self.pos = next_pos;
            self.ks = ks;
            self.ke = ke;
            self.vs = vs;
            self.ve = ve;
            self.kind = kind;
            self.seq = seq;
            self.wt = wt;
            self.valid = true;
            return true;
        }
    }

    #[inline]
    pub fn valid(&self) -> bool {
        self.valid
    }

    #[inline]
    pub fn entry(&self) -> EntryRef<'_> {
        let s = self.active_slice();
        EntryRef {
            key: &s[self.ks..self.ke],
            value: &s[self.vs..self.ve],
            seq: self.seq,
            kind: self.kind,
            write_time: self.wt,
        }
    }

    pub fn take_err(&mut self) -> Option<FazeError> {
        self.err.take()
    }
}

pub fn verify_file(path: &Path, cfg: Option<&EncryptionConfig>) -> Result<()> {
    let r = Reader::open(path, cfg, 0)?;
    let n = r.index.len();
    for (i, ie) in r.index.iter().enumerate() {
        read_checksummed(&r.f, ie.offset, r.file_len, r.fc.as_ref(), encrypt::BLOCK_DATA)
            .map_err(|e| {
            let msg = format!("sst: {} block {}/{}: {}", path.display(), i, n, e);
            match e {
                FazeError::Corrupt(_) => FazeError::Corrupt(msg),
                FazeError::Encrypted(_) => FazeError::Encrypted(msg),
                FazeError::WrongKey(_) => FazeError::WrongKey(msg),
                FazeError::Io(ioe) => FazeError::Io(ioe),
                other => other,
            }
        })?;
    }
    // CRC alone does not prove a block decodes; walk every entry so a
    // CRC-valid but undecodable block fails verify the same way scans
    // and point gets fail on it.
    let mut it = r.iter();
    while it.next_with(&r) {}
    if let Some(e) = it.take_err() {
        let msg = format!("sst: {}: {}", path.display(), e);
        r.close();
        return Err(match e {
            FazeError::Corrupt(_) => FazeError::Corrupt(msg),
            FazeError::Encrypted(_) => FazeError::Encrypted(msg),
            FazeError::WrongKey(_) => FazeError::WrongKey(msg),
            other => other,
        });
    }
    if r.bloom_len > 0 {
        read_checksummed(&r.f, r.bloom_off, r.file_len, r.fc.as_ref(), encrypt::BLOCK_BLOOM)
            .map_err(|e| {
            let msg = format!("sst: {} bloom: {}", path.display(), e);
            match e {
                FazeError::Corrupt(_) => FazeError::Corrupt(msg),
                FazeError::Encrypted(_) => FazeError::Encrypted(msg),
                other => other,
            }
        })?;
    }
    r.close();
    Ok(())
}
