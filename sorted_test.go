package faze

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/sst"
)

// deepDB builds a store whose levels hold many small files: a tiny
// memtable and SST cap force splits, and CompactFull drains everything
// to the bottom level.
func deepDB(t *testing.T) (*DB, func()) {
	t.Helper()
	dir, err := os.MkdirTemp("", "fazesorted")
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{
		Dir:          dir,
		MemTableSize: 32 << 10,
		L0Trigger:    4,
		SSTMaxSize:   32 << 10,
	}
	d, err := Open(opts)
	if err != nil {
		os.RemoveAll(dir)
		t.Fatal(err)
	}
	done := func() {
		d.Close()
		os.RemoveAll(dir)
	}
	val := []byte("v")
	for i := 0; i < 3000; i++ {
		key := []byte(fmt.Sprintf("k%06d", i))
		if err := d.Put(key, val); err != nil {
			done()
			t.Fatal(err)
		}
	}
	d.CompactFull()
	return d, done
}

// TestSortedLevelView checks the invariant the sorted view is built on:
// every level's files sort by first key and do not overlap, and the
// cached spans match a fresh read of each file.
func TestSortedLevelView(t *testing.T) {
	d, done := deepDB(t)
	defer done()

	total := 0
	for lv := 1; lv < len(d.levels); lv++ {
		if len(d.levels[lv]) == 0 {
			continue
		}
		d.mu.RLock()
		gen0 := atomic.LoadInt64(&d.sortedGen[lv])
		names := append([]string(nil), d.levels[lv]...)
		d.mu.RUnlock()
		files, ok := d.sortedLevel(lv, names, gen0)
		if !ok {
			t.Fatalf("level %d: sorted view unavailable", lv)
		}
		if len(files) != len(d.levels[lv]) {
			t.Fatalf("level %d: view holds %d files, level holds %d", lv, len(files), len(d.levels[lv]))
		}
		total += len(files)
		var prev *levelFile
		for i := range files {
			f := files[i]
			r, err := sst.Open(filepath.Join(d.opts.Dir, f.name), d.enc, -1)
			if err != nil {
				t.Fatalf("level %d: %s: %v", lv, f.name, err)
			}
			if !bytes.Equal(f.first, r.FirstKey()) || !bytes.Equal(f.last, r.LastKey()) {
				t.Fatalf("level %d: %s: cached bounds %q..%q do not match the file %q..%q",
					lv, f.name, f.first, f.last, r.FirstKey(), r.LastKey())
			}
			r.Close()
			if prev != nil && (core.Entry{Key: prev.last}).CompareKey(f.first) > 0 {
				t.Fatalf("level %d: %s (%q..%q) overlaps %s (%q..%q)",
					lv, prev.name, prev.first, prev.last, f.name, f.first, f.last)
			}
			prev = &files[i]
		}
	}
	if total == 0 {
		t.Fatal("expected files below L0; the test shape changed")
	}
}

// TestSortedGetBoundaries drives Get through the binary-search path:
// every file's first and last key, absent keys below, between and above
// the written range, and the whole store again after a reopen.
func TestSortedGetBoundaries(t *testing.T) {
	d, _ := deepDB(t)
	dir := d.opts.Dir

	for lv := 1; lv < len(d.levels); lv++ {
		d.mu.RLock()
		gen0 := atomic.LoadInt64(&d.sortedGen[lv])
		names := append([]string(nil), d.levels[lv]...)
		d.mu.RUnlock()
		files, ok := d.sortedLevel(lv, names, gen0)
		if !ok {
			t.Fatalf("level %d: no sorted view", lv)
		}
		for _, f := range files {
			for _, key := range [][]byte{f.first, f.last} {
				v, err := d.Get(key)
				if err != nil || !bytes.Equal(v, []byte("v")) {
					t.Fatalf("level %d: Get(%q) = %q, %v", lv, key, v, err)
				}
			}
		}
	}
	for _, key := range []string{"a000000", "k000000x", "k000123x", "m999999", "z999999"} {
		if _, err := d.Get([]byte(key)); err == nil {
			t.Fatalf("Get(%q) unexpectedly hit", key)
		}
	}
	d.Close()

	// Reopen: the sorted view must rebuild from the manifest alone.
	d2, err := Open(Options{Dir: dir, MemTableSize: 32 << 10, L0Trigger: 4, SSTMaxSize: 32 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		d2.Close()
		os.RemoveAll(dir)
	}()
	if v, err := d2.Get([]byte("k001500")); err != nil || !bytes.Equal(v, []byte("v")) {
		t.Fatalf("reopened Get(k001500) = %q, %v", v, err)
	}
	if _, err := d2.Get([]byte("m999999")); err == nil {
		t.Fatal("reopened Get(m999999) unexpectedly hit")
	}
}

// TestSortedScanAndIterator checks the span window against ground truth:
// a full scan must return exactly the written keys once each, and a
// bounded scan and iterator must agree.
func TestSortedScanAndIterator(t *testing.T) {
	d, done := deepDB(t)
	defer done()

	all, err := d.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for _, e := range all {
		k := string(e.Key)
		if seen[k] {
			t.Fatalf("duplicate key %q in full scan", k)
		}
		seen[k] = true
	}
	if len(all) != 3000 || len(seen) != 3000 {
		t.Fatalf("full scan returned %d unique of %d entries, want 3000", len(seen), len(all))
	}

	start, end := []byte("k001000"), []byte("k001900")
	got, err := d.Scan(start, end)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 901 { // Scan's end is inclusive: k001000..k001900
		t.Fatalf("bounded scan returned %d entries, want 901", len(got))
	}
	for i, e := range got {
		want := fmt.Sprintf("k%06d", 1000+i)
		if string(e.Key) != want {
			t.Fatalf("bounded scan entry %d = %q, want %q", i, e.Key, want)
		}
	}

	it := d.NewIterator(start, end)
	defer it.Close()
	n := 0
	for it.Next() {
		if string(it.Entry().Key) != fmt.Sprintf("k%06d", 1000+n) {
			t.Fatalf("iterator entry %d = %q", n, it.Entry().Key)
		}
		n++
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if n != 900 {
		t.Fatalf("iterator returned %d entries, want 900", n)
	}
}
