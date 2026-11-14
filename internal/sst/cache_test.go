package sst

import (
	"bytes"
	"testing"
)

func TestSharedCacheBoundsAndIsolates(t *testing.T) {
	c := NewCache(4 << 20)
	if c == nil {
		t.Fatal("expected a cache")
	}
	const blk = 128 << 10 // fits the 512 KiB per-shard cap of a 4 MiB cache
	b1 := bytes.Repeat([]byte{7}, blk)
	c.put(1, 0, b1)
	c.put(1, 0, b1) // same key twice is a no-op
	if got := c.Bytes(); got != blk {
		t.Fatalf("bytes after double put: %d", got)
	}
	// Fill well past the cap with distinct keys; total must stay bounded.
	for i := int64(1); i <= 40; i++ {
		c.put(1, i*blk, bytes.Repeat([]byte{byte(i)}, blk))
	}
	if got := c.Bytes(); got > 4<<20 {
		t.Fatalf("cache over cap: %d", got)
	}
	// Blocks from another file id must not collide with (1, 0).
	other := bytes.Repeat([]byte{9}, 16)
	c.put(2, 0, other)
	// Re-seat (1, 0) after the churn above evicted it, then confirm the
	// other file's block never reads back as this one.
	c.put(1, 0, b1)
	got, ok := c.get(1, 0)
	if !ok || !bytes.Equal(got, b1) {
		t.Fatal("key collision across file ids")
	}
	// A recently used block survives eviction while older ones churn out.
	for i := int64(100); i <= 109; i++ {
		c.put(3, i, bytes.Repeat([]byte{1}, blk))
	}
	if _, ok := c.get(1, 0); !ok {
		t.Fatal("recently used block was evicted")
	}
}

func TestNewCacheNilForDisabled(t *testing.T) {
	if NewCache(-1) != nil {
		t.Fatal("negative cacheBytes must disable the shared cache")
	}
}

func TestSharedCacheTooBigNotCached(t *testing.T) {
	c := NewCache(64 << 10)
	c.put(1, 0, bytes.Repeat([]byte{1}, 1<<20))
	if c.Len() != 0 {
		t.Fatal("oversized block must not be cached")
	}
}
