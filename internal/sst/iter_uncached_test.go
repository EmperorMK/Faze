package sst

import (
	"bytes"
	"fmt"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
)

// Streaming a whole file (compaction, verify) must not park every cold
// block in the caches sized for a read working set.
func TestIterUncachedKeepsCacheCold(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/uncached.sst"
	w, err := NewWriter(path, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	val := bytes.Repeat([]byte("v"), 512)
	for i := 0; i < 200; i++ {
		w.Add(core.Entry{Key: []byte(fmt.Sprintf("key%04d", i)), Value: val, Seq: uint64(i + 1)})
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	r, err := Open(path, nil, 0) // default private cache
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	it := r.IterUncached()
	n := 0
	for it.Next() {
		n++
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	it.Close()
	if n != 200 {
		t.Fatalf("uncached iter walked %d entries, want 200", n)
	}
	if len(r.cache.blocks) != 0 {
		t.Fatalf("uncached iter cached %d blocks, want 0", len(r.cache.blocks))
	}

	// A block the read path already cached must still be a free hit.
	if _, err := r.Block(0); err != nil {
		t.Fatal(err)
	}
	if len(r.cache.blocks) != 1 {
		t.Fatalf("cached Block(0) left %d cached blocks, want 1", len(r.cache.blocks))
	}
	it = r.IterUncached()
	n = 0
	for it.Next() {
		n++
	}
	it.Close()
	if n != 200 {
		t.Fatalf("second uncached walk got %d entries, want 200", n)
	}

	// The normal iterator still fills the cache.
	it = r.Iter()
	n = 0
	for it.Next() {
		n++
	}
	it.Close()
	if n != 200 || len(r.cache.blocks) == 0 {
		t.Fatalf("cached iter: %d entries, %d blocks cached", n, len(r.cache.blocks))
	}
}

// mergeIter's contract: the entry returned by Next() stays valid until
// the next Next() call. Holding the current entry without copying and
// advancing once must therefore never clobber it, boundary or not.
func TestIterUncachedEntrySurvivesAdvance(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/alias.sst"
	w, err := NewWriter(path, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	val := bytes.Repeat([]byte("v"), 512)
	for i := 0; i < 400; i++ {
		w.Add(core.Entry{Key: []byte(fmt.Sprintf("key%04d", i)), Value: val, Seq: uint64(i + 1)})
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	r, err := Open(path, nil, -1) // no private cache: every load is an uncached miss
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	it := r.IterUncached()
	if !it.Next() {
		t.Fatal("empty iter")
	}
	idx := 0
	crossings := 0
	prevBlock := -1
	for {
		prev := it.Entry()
		expected := fmt.Sprintf("key%04d", idx)
		if !it.Next() {
			break
		}
		blk := r.FindBlock([]byte(expected))
		if blk != prevBlock {
			if prevBlock >= 0 {
				crossings++
			}
			prevBlock = blk
		}
		idx++
		if string(prev.Key) != expected {
			t.Fatalf("held entry clobbered across advance at %d: got %q want %q", idx, prev.Key, expected)
		}
	}
	if crossings < 5 {
		t.Fatalf("test crossed only %d block boundaries, need several to be meaningful", crossings)
	}
}
