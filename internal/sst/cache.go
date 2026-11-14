package sst

import (
	"container/list"
	"sync"
)

// Cache is a shared, bounded, sharded LRU cache of crc-verified data
// blocks. One DB-wide Cache replaces a per-reader cache: N open readers
// share one bounded pool instead of N private ones, so a large database
// no longer multiplies ReaderCacheBytes by the number of open files.
// Blocks are keyed by (fileID, block offset). A returned slice stays
// valid even after eviction: the cache never reuses buffers, so an
// iterator holding a block keeps it alive.
type Cache struct {
	shards [cacheShards]cacheShard
}

const (
	cacheShards = 8
	// defaultBlockCacheBytes is the shared DB-wide block cache size.
	defaultBlockCacheBytes = 32 << 20
	// minShardCap keeps tiny configured caches from degenerating into
	// pure misses.
	minShardCap = 64 << 10
)

// NewCache builds a shared block cache holding at most cacheBytes of
// block payloads. cacheBytes <= 0 means the default (32 MiB); a
// negative value returns nil, which callers treat as "no shared cache"
// and fall back to private per-reader caches.
func NewCache(cacheBytes int64) *Cache {
	if cacheBytes < 0 {
		return nil
	}
	if cacheBytes == 0 {
		cacheBytes = defaultBlockCacheBytes
	}
	per := int(cacheBytes) / cacheShards
	if per < minShardCap {
		per = minShardCap
	}
	c := &Cache{}
	for i := range c.shards {
		c.shards[i] = cacheShard{ll: list.New(), blocks: make(map[cacheKey]*list.Element), cap: per}
	}
	return c
}

// Len reports how many blocks the cache currently holds.
func (c *Cache) Len() int {
	n := 0
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		n += len(s.blocks)
		s.mu.Unlock()
	}
	return n
}

// Bytes reports how many block bytes the cache currently holds.
func (c *Cache) Bytes() int {
	n := 0
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		n += s.total
		s.mu.Unlock()
	}
	return n
}

type cacheKey struct {
	fid uint64
	off int64
}

type cacheShard struct {
	mu     sync.Mutex
	ll     *list.List // front = least recently used
	blocks map[cacheKey]*list.Element
	total  int
	cap    int
}

type cacheEntry struct {
	key cacheKey
	b   []byte
}

// shardOf mixes the key so related offsets spread across shards.
func shardOf(fid uint64, off int64) int {
	h := fid ^ uint64(off)
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return int(h) & (cacheShards - 1)
}

func (s *cacheShard) get(k cacheKey) ([]byte, bool) {
	s.mu.Lock()
	el, ok := s.blocks[k]
	if !ok {
		s.mu.Unlock()
		return nil, false
	}
	s.ll.MoveToBack(el)
	s.mu.Unlock()
	return el.Value.(*cacheEntry).b, true
}

func (s *cacheShard) put(k cacheKey, b []byte) {
	if len(b) > s.cap {
		return // too big to cache; read fresh next time
	}
	s.mu.Lock()
	if _, ok := s.blocks[k]; ok {
		s.mu.Unlock()
		return
	}
	el := s.ll.PushBack(&cacheEntry{key: k, b: b})
	s.blocks[k] = el
	s.total += len(b)
	for s.total > s.cap && s.ll.Len() > 0 {
		old := s.ll.Front()
		e := old.Value.(*cacheEntry)
		s.ll.Remove(old)
		delete(s.blocks, e.key)
		s.total -= len(e.b)
	}
	s.mu.Unlock()
}

func (c *Cache) get(fid uint64, off int64) ([]byte, bool) {
	s := &c.shards[shardOf(fid, off)]
	return s.get(cacheKey{fid, off})
}

func (c *Cache) put(fid uint64, off int64, b []byte) {
	s := &c.shards[shardOf(fid, off)]
	s.put(cacheKey{fid, off}, b)
}
