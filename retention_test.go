package faze

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/memtable"
)

// writeOld commits an entry with a WriteTime in the past (the test
// helper for age-expiry; Put stamps now).
func writeOld(t *testing.T, d *DB, key string, val string, age time.Duration) {
	t.Helper()
	seq := d.seq.Add(1)
	ents := []core.Entry{{
		Key:       []byte(key),
		Value:     []byte(val),
		Seq:       seq,
		Kind:      core.KindPut,
		WriteTime: time.Now().Add(-age).UnixNano(),
	}}
	if err := d.commit(ents, seq); err != nil {
		t.Fatal(err)
	}
}

func sstFiles(t *testing.T, dir string) []string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".sst") {
			out = append(out, e.Name())
		}
	}
	return out
}

func dirBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var n int64
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		if i, err := e.Info(); err == nil {
			n += i.Size()
		}
	}
	return n
}

func sessGroup(key []byte) []byte {
	// "sess\x00<id>\x00..." -> "sess\x00<id>"
	if i := bytes.IndexByte(key, 0); i >= 0 {
		if j := bytes.IndexByte(key[i+1:], 0); j >= 0 {
			return key[:i+1+j+1]
		}
	}
	return key
}

// TestDeleteRangePrefix: DeleteRange removes a whole prefix and leaves
// the rest of the store untouched.
func TestDeleteRangePrefix(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	defer d.Close()
	for i := 0; i < 30; i++ {
		key := fmt.Sprintf("sess\x00s1\x00t\x00%04d", i)
		if err := d.Put([]byte(key), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Put([]byte("keep\x00me"), []byte("kept")); err != nil {
		t.Fatal(err)
	}
	n, err := d.DeleteRange([]byte("sess\x00"), []byte("sess\x00\xff"))
	if err != nil {
		t.Fatal(err)
	}
	if n != 30 {
		t.Fatalf("deleted %d, want 30", n)
	}
	if _, err := d.Get([]byte("sess\x00s1\x00t\x000000")); err != ErrNotFound {
		t.Fatalf("range key survived: %v", err)
	}
	v, err := d.Get([]byte("keep\x00me"))
	if err != nil || string(v) != "kept" {
		t.Fatalf("out-of-range key lost: %q %v", v, err)
	}
	ents, err := d.Scan(nil, nil)
	if err != nil || len(ents) != 1 {
		t.Fatalf("scan: %d ents %v", len(ents), err)
	}
	if st := d.Stats(); st.Tombstones != 30 {
		t.Fatalf("tombstones %d, want 30 (one commit, one seq)", st.Tombstones)
	}
}

// TestRetentionMaxAge: the sweeper drops keys older than MaxAge and
// keeps recent ones.
func TestRetentionMaxAge(t *testing.T) {
	d := openTest(t, t.TempDir(), &Options{
		Retention: []RetentionRule{{
			Prefix: []byte("old\x00"),
			MaxAge: 24 * time.Hour,
		}},
	})
	defer d.Close()
	for i := 0; i < 10; i++ {
		writeOld(t, d, fmt.Sprintf("old\x00%02d", i), "stale", 48*time.Hour)
	}
	for i := 0; i < 5; i++ {
		if err := d.Put([]byte(fmt.Sprintf("old\x00fresh%02d", i)), []byte("fresh")); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Put([]byte("other\x00key"), []byte("untouched")); err != nil {
		t.Fatal(err)
	}
	d.mu.RLock()
	rules := d.opts.Retention
	d.mu.RUnlock()
	if err := d.applyRetention(&rules[0]); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if _, err := d.Get([]byte(fmt.Sprintf("old\x00%02d", i))); err != ErrNotFound {
			t.Fatalf("stale key %d survived: %v", i, err)
		}
	}
	for i := 0; i < 5; i++ {
		if _, err := d.Get([]byte(fmt.Sprintf("old\x00fresh%02d", i))); err != nil {
			t.Fatalf("fresh key %d lost: %v", i, err)
		}
	}
	if _, err := d.Get([]byte("other\x00key")); err != nil {
		t.Fatalf("out-of-prefix key lost: %v", err)
	}
}

// TestRetentionKeepNewest: exactly N keys survive per group, the
// highest-ranked ones.
func TestRetentionKeepNewest(t *testing.T) {
	d := openTest(t, t.TempDir(), &Options{
		Retention: []RetentionRule{{
			Prefix:     []byte("sess\x00"),
			KeepNewest: 3,
			GroupFn:    sessGroup,
		}},
	})
	defer d.Close()
	for _, sess := range []string{"s1", "s2"} {
		for i := 0; i < 8; i++ {
			key := fmt.Sprintf("sess\x00%s\x00t\x00%04d", sess, i)
			if err := d.Put([]byte(key), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
	}
	d.mu.RLock()
	rules := d.opts.Retention
	d.mu.RUnlock()
	if err := d.applyRetention(&rules[0]); err != nil {
		t.Fatal(err)
	}
	for _, sess := range []string{"s1", "s2"} {
		for i := 0; i < 8; i++ {
			key := fmt.Sprintf("sess\x00%s\x00t\x00%04d", sess, i)
			_, err := d.Get([]byte(key))
			keep := i >= 5 // the 3 highest turn numbers
			if keep && err != nil {
				t.Fatalf("%s: kept key lost: %v", key, err)
			}
			if !keep && err != ErrNotFound {
				t.Fatalf("%s: over-cap key survived: %v", key, err)
			}
		}
	}
}

// TestRetentionSweeperRuns: the background sweeper applies rules on its
// interval without anyone calling applyRetention.
func TestRetentionSweeperRuns(t *testing.T) {
	d := openTest(t, t.TempDir(), &Options{
		RetentionInterval: 20 * time.Millisecond,
		Retention: []RetentionRule{{
			Prefix: []byte("tmp\x00"),
			MaxAge: time.Nanosecond,
		}},
	})
	defer d.Close()
	for i := 0; i < 5; i++ {
		if err := d.Put([]byte(fmt.Sprintf("tmp\x00%02d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		alive := 0
		for i := 0; i < 5; i++ {
			if _, err := d.Get([]byte(fmt.Sprintf("tmp\x00%02d", i))); err == nil {
				alive++
			}
		}
		if alive == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("sweeper never expired the prefix")
}

// TestEmptyFlushWritesNoFile: flushing an empty memtable writes no SST.
func TestEmptyFlushWritesNoFile(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	defer d.Close()
	if err := d.Put([]byte("a"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	d.imms = append([]*memtable.Memtable{memtable.New()}, d.imms...)
	d.mu.Unlock()
	before := len(sstFiles(t, d.opts.Dir))
	d.flushOldest()
	after := len(sstFiles(t, d.opts.Dir))
	if after != before {
		t.Fatalf("empty flush wrote a file: %d -> %d", before, after)
	}
}

// TestCompactionDrainsL0: one nudge drains the backlog down the levels
// instead of stopping after the first hop.
func TestCompactionDrainsL0(t *testing.T) {
	d := openTest(t, t.TempDir(), &Options{
		MemTableSize: 2048,
		L0Trigger:    2,
		LevelRatio:   4,
	})
	defer d.Close()
	for i := 0; i < 60; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%04d", i)), []byte(strings.Repeat("x", 64))); err != nil {
			t.Fatal(err)
		}
	}
	// Flushes run on a background goroutine: wait for the flusher to
	// drain the rotated memtables, then pin compaction so the property
	// is ours to prove.
	deadline := time.Now().Add(10 * time.Second)
	for {
		d.mu.RLock()
		pending := len(d.imms)
		d.mu.RUnlock()
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("flusher never drained: %d memtables pending", pending)
		}
		time.Sleep(2 * time.Millisecond)
	}
	d.compactMu()
	d.compactUn()
	d.runCompaction()
	st := d.Stats()
	if st.L0Files >= d.opts.L0Trigger {
		t.Fatalf("L0 still at %d after one drain", st.L0Files)
	}
	if st.CompactPending > 0 {
		t.Fatalf("levels still pending after one drain: %+v", st.Levels)
	}
}

// TestBottomTombstoneShrinksDir: delete everything, compact to the
// bottom, and the directory actually gets smaller.
func TestBottomTombstoneShrinksDir(t *testing.T) {
	dir := t.TempDir()
	d := openTest(t, dir, &Options{MemTableSize: 4096})
	for i := 0; i < 200; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%04d", i)), []byte(strings.Repeat("y", 256))); err != nil {
			t.Fatal(err)
		}
	}
	d.Close()
	d2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	before := dirBytes(t, dir)
	for i := 0; i < 200; i++ {
		if err := d2.Delete([]byte(fmt.Sprintf("k%04d", i))); err != nil {
			t.Fatal(err)
		}
	}
	d2.CompactFull()
	after := dirBytes(t, dir)
	if _, err := d2.Get([]byte("k0100")); err != ErrNotFound {
		t.Fatalf("key survived full compaction: %v", err)
	}
	if after >= before {
		t.Fatalf("dir did not shrink: before %d, after %d", before, after)
	}
}

// TestIteratorBasics: range bounds, tombstones skipped, live keys only.
func TestIteratorBasics(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	defer d.Close()
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		if err := d.Put([]byte(k), []byte("v-"+k)); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Delete([]byte("c")); err != nil {
		t.Fatal(err)
	}
	it := d.NewIterator([]byte("b"), []byte("e")) // [b, e)
	defer it.Close()
	var got []string
	for it.Next() {
		got = append(got, string(it.Entry().Key))
	}
	if it.Err() != nil {
		t.Fatal(it.Err())
	}
	if want := []string{"b", "d"}; !equalStr(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	// Overwrite visible through the iterator.
	if err := d.Put([]byte("b"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	it2 := d.NewIterator([]byte("b"), []byte("c"))
	defer it2.Close()
	if !it2.Next() {
		t.Fatal("no entry")
	}
	if string(it2.Entry().Value) != "v2" {
		t.Fatalf("stale value: %q", it2.Entry().Value)
	}
	if it2.Next() {
		t.Fatalf("end bound leaked: %s", it2.Entry().Key)
	}
}

// TestTxnIteratorOverlay: buffered writes win over storage.
func TestTxnIteratorOverlay(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	defer d.Close()
	for _, k := range []string{"a", "b", "c"} {
		if err := d.Put([]byte(k), []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	tx := d.NewTxn()
	defer tx.Rollback()
	tx.Set([]byte("b"), []byte("new"))
	tx.Delete([]byte("c"))
	tx.Set([]byte("z"), []byte("txn-only"))
	it := tx.Iterator([]byte("a"), nil)
	defer it.Close()
	var got []string
	for it.Next() {
		got = append(got, fmt.Sprintf("%s=%s", it.Entry().Key, it.Entry().Value))
	}
	if it.Err() != nil {
		t.Fatal(it.Err())
	}
	want := []string{"a=old", "b=new", "z=txn-only"}
	if !equalStr(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// TestPreV4Compat: a store written by v0.9.0 (SST v3, WAL without
// write times) opens unchanged, every key readable, and pre-v4 entries
// are never age-expired.
func TestPreV4Compat(t *testing.T) {
	src := "testdata/pre-v4"
	dir := t.TempDir()
	ents, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range ents {
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	opts := Options{
		Dir: dir,
		Retention: []RetentionRule{{
			Prefix: []byte("sess\x00"),
			MaxAge: time.Nanosecond, // expires anything with a known time
		}},
		RetentionInterval: 50 * time.Millisecond,
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("open pre-v4 store: %v", err)
	}
	defer d.Close()
	// Flushed keys...
	v, err := d.Get([]byte("sess\x00s1\x00t\x00000000"))
	if err != nil || !bytes.HasPrefix(v, []byte("old-turn-")) {
		t.Fatalf("flushed pre-v4 key: %q %v", v, err)
	}
	// ...and WAL-replayed keys.
	v, err = d.Get([]byte("sess\x00s1\x00t\x00999999"))
	if err != nil || string(v) != "late-turn-1-in-wal" {
		t.Fatalf("wal-replayed pre-v4 key: %q %v", v, err)
	}
	// Write v4 data alongside, reopen, still whole.
	if err := d.Put([]byte("sess\x00s1\x00t\x00999999"), []byte("new-turn")); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	if v, err := d2.Get([]byte("sess\x00s1\x00t\x00999999")); err != nil || string(v) != "new-turn" {
		t.Fatalf("v4 write on pre-v4 store: %q %v", v, err)
	}
	if v, err := d2.Get([]byte("sess\x00s2\x00t\x00000000")); err != nil || !bytes.HasPrefix(v, []byte("old-turn-")) {
		t.Fatalf("pre-v4 key lost after reopen: %q %v", v, err)
	}
}

func equalStr(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
