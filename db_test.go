package faze

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
)

func openTest(t *testing.T, dir string, opts *Options) *DB {
	t.Helper()
	o := Options{Dir: dir}
	if opts != nil {
		o = *opts
	}
	o.Dir = dir
	d, err := Open(o)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestBasicPutGetDelete(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	defer d.Close()
	for i := 0; i < 100; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	v, err := d.Get([]byte("k042"))
	if err != nil || string(v) != "v42" {
		t.Fatalf("get: %q %v", v, err)
	}
	if err := d.Delete([]byte("k042")); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Get([]byte("k042")); err != ErrNotFound {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
	v, _ = d.Get([]byte("k041"))
	if string(v) != "v41" {
		t.Fatalf("sibling clobbered: %q", v)
	}
}

func TestOverwriteReturnsNewest(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	defer d.Close()
	d.Put([]byte("x"), []byte("1"))
	d.Put([]byte("x"), []byte("2"))
	d.Put([]byte("x"), []byte("3"))
	v, _ := d.Get([]byte("x"))
	if string(v) != "3" {
		t.Fatalf("want 3, got %q", v)
	}
}

func TestScanRangeAndDeletes(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	defer d.Close()
	for i := 0; i < 50; i++ {
		d.Put([]byte(fmt.Sprintf("key%02d", i)), []byte("v"))
	}
	d.Delete([]byte("key10"))
	d.Delete([]byte("key20"))
	ents, err := d.Scan([]byte("key05"), []byte("key25"))
	if err != nil {
		t.Fatal(err)
	}
	want := 21 - 2 // key05..key25 inclusive minus the two deletes
	if len(ents) != want {
		t.Fatalf("scan got %d, want %d", len(ents), want)
	}
	sort.Slice(ents, func(i, j int) bool { return core.Compare(ents[i], ents[j]) < 0 })
	if string(ents[0].Key) != "key05" || string(ents[len(ents)-1].Key) != "key25" {
		t.Fatalf("scan bounds wrong: %s..%s", ents[0].Key, ents[len(ents)-1].Key)
	}
}

func TestRecoveryFromWALAfterUncleanClose(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Dir: dir, MemTableSize: 1 << 20}
	d := openTest(t, dir, &opts)
	for i := 0; i < 500; i++ {
		d.Put([]byte(fmt.Sprintf("k%04d", i)), []byte(fmt.Sprintf("v%d", i)))
	}
	// Simulate a crash: never Close, just drop the handle (data is in the
	// WAL and possibly one flushed SST).
	ents1, _ := d.Scan(nil, nil)
	walBytes := d.Stats().WALBytes
	_ = walBytes
	// Reopen: recovery replays the WAL.
	d2, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	ents2, _ := d2.Scan(nil, nil)
	if len(ents1) != len(ents2) {
		t.Fatalf("recovery lost keys: %d before, %d after", len(ents1), len(ents2))
	}
	v, err := d2.Get([]byte("k0499"))
	if err != nil || string(v) != "v499" {
		t.Fatalf("recovery mismatch: %q %v", v, err)
	}
	// Sequence numbers must continue, not restart.
	d2.Put([]byte("after"), []byte("recovery"))
	v, _ = d2.Get([]byte("after"))
	if string(v) != "recovery" {
		t.Fatal("post-recovery write failed")
	}
}

func TestTornWALTailRecovers(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Dir: dir, NoSync: true, MemTableSize: 1 << 30}
	d := openTest(t, dir, &opts)
	for i := 0; i < 100; i++ {
		d.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("v"))
	}
	// Simulate a crash mid-write: close out the WAL (which drains the
	// async write queue, the pebble-style batched writer), then chop the
	// tail off the file. With NoSync set the last few commits live in
	// the queue until it drains, so the size must be read after Close.
	walPath := filepath.Join(dir, "wal.log")
	d.wal.Close()
	d.closed.Store(true)
	st, _ := os.Stat(walPath)
	size := st.Size()
	if err := os.Truncate(walPath, size-3); err != nil { // chop the tail
		t.Fatal(err)
	}
	d2, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen with torn tail: %v", err)
	}
	defer d2.Close()
	ents, _ := d2.Scan(nil, nil)
	// The torn final record is lost by design: a half-written commit must
	// never surface. Everything before it must survive.
	if len(ents) < 99 {
		t.Fatalf("torn tail lost too much: got %d, want >= 99", len(ents))
	}
}

func TestFlushAndCompaction(t *testing.T) {
	dir := t.TempDir()
	// Tiny thresholds so flush and compaction really run.
	opts := Options{Dir: dir, NoSync: true, MemTableSize: 8 << 10,
		L0Trigger: 2, LevelRatio: 2, MaxLevel: 4, SSTMaxSize: 32 << 10}
	d := openTest(t, dir, &opts)
	defer d.Close()
	for i := 0; i < 20000; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%06d", i)), []byte(fmt.Sprintf("payload-%04d", i))); err != nil {
			t.Fatal(err)
		}
	}
	// Overwrite half, delete a slice, to force shadowing and tombstones.
	for i := 0; i < 10000; i += 2 {
		d.Put([]byte(fmt.Sprintf("k%06d", i)), []byte(fmt.Sprintf("updated-%d", i)))
	}
	for i := 10000; i < 11000; i++ {
		d.Delete([]byte(fmt.Sprintf("k%06d", i)))
	}
	st := d.Stats()
	total := 0
	for _, l := range st.Levels {
		total += l.Files
	}
	if total < 2 {
		t.Fatalf("expected multiple SST files, got %d", total)
	}
	ents, err := d.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 19000 {
		t.Fatalf("after compaction: %d keys, want 19000", len(ents))
	}
	v, _ := d.Get([]byte("k000002"))
	if string(v) != "updated-2" {
		t.Fatalf("overwrite lost across levels: %q", v)
	}
	if _, err := d.Get([]byte("k010500")); err != ErrNotFound {
		t.Fatalf("deleted key resurrected: %v", err)
	}
	// Reopen: manifest + files round-trip.
	d.Close()
	d2 := openTest(t, dir, &opts)
	defer d2.Close()
	ents2, _ := d2.Scan(nil, nil)
	if len(ents2) != len(ents) {
		t.Fatalf("reopen changed the tree: %d vs %d", len(ents2), len(ents))
	}
	v, _ = d2.Get([]byte("k000002"))
	if string(v) != "updated-2" {
		t.Fatalf("reopen lost overwrite: %q", v)
	}
}

func TestSnapshotIsolationAndTxnConflicts(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	defer d.Close()
	d.Put([]byte("a"), []byte("1"))
	d.Put([]byte("b"), []byte("1"))

	// A snapshot holds its view across later writes.
	snap := d.NewSnapshot()
	d.Put([]byte("a"), []byte("2"))
	v, err := snap.Get([]byte("a"))
	if err != nil || string(v) != "1" {
		t.Fatalf("snapshot saw the future: %q %v", v, err)
	}
	v2, _ := d.Get([]byte("a"))
	if string(v2) != "2" {
		t.Fatalf("live read stale: %q", v2)
	}
	snap.Release()

	// OCC: two writers on the same key, first commit wins.
	t1, t2 := d.NewTxn(), d.NewTxn()
	t1.Get([]byte("a"))
	t2.Get([]byte("a"))
	t1.Set([]byte("a"), []byte("t1"))
	t2.Set([]byte("a"), []byte("t2"))
	if err := t1.Commit(); err != nil {
		t.Fatalf("t1 should commit first: %v", err)
	}
	if err := t2.Commit(); err != ErrConflict {
		t.Fatalf("t2 should conflict, got %v", err)
	}
	// Read-only transactions never conflict.
	t3, t4 := d.NewTxn(), d.NewTxn()
	t3.Get([]byte("a"))
	t4.Set([]byte("b"), []byte("x"))
	t4.Commit()
	if err := t3.Commit(); err != nil {
		t.Fatalf("read-only txn conflicted: %v", err)
	}
	// Reads inside a txn see its own writes, not other commits.
	t5 := d.NewTxn()
	t5.Set([]byte("c"), []byte("mine"))
	v, err = t5.Get([]byte("c"))
	if err != nil || string(v) != "mine" {
		t.Fatalf("read-your-writes broken: %q %v", v, err)
	}
	v, err = d.Get([]byte("c"))
	if err != ErrNotFound {
		t.Fatalf("uncommitted write leaked: %v", err)
	}
	t5.Commit()
	v, _ = d.Get([]byte("c"))
	if string(v) != "mine" {
		t.Fatalf("commit invisible: %q", v)
	}
}

func TestBackupRestoreRoundTrip(t *testing.T) {
	dir := t.TempDir()
	backup := filepath.Join(t.TempDir(), "backup")
	opts := Options{Dir: dir, NoSync: true, MemTableSize: 4 << 10}
	d := openTest(t, dir, &opts)
	defer d.Close()
	for i := 0; i < 3000; i++ {
		d.Put([]byte(fmt.Sprintf("bk%05d", i)), []byte(fmt.Sprintf("v%d", i)))
	}
	d.Delete([]byte("bk00100"))
	d.Delete([]byte("bk00200"))
	if err := d.Backup(backup); err != nil {
		t.Fatal(err)
	}
	// More writes after the backup: they must not appear in the restore.
	d.Put([]byte("later"), []byte("only-live"))

	d2, err := Restore(backup, filepath.Join(t.TempDir(), "restored"), Options{Dir: "x"})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	ents, _ := d2.Scan(nil, nil)
	if len(ents) != 2998 {
		t.Fatalf("restore has %d keys, want 2998", len(ents))
	}
	if _, err := d2.Get([]byte("bk00100")); err != ErrNotFound {
		t.Fatal("restore resurrected a deleted key")
	}
	if _, err := d2.Get([]byte("later")); err != ErrNotFound {
		t.Fatal("restore saw a post-backup write")
	}
	v, _ := d2.Get([]byte("bk00101"))
	if string(v) != "v101" {
		t.Fatalf("restore mismatch: %q", v)
	}
}

func TestConcurrentWritersAndReaders(t *testing.T) {
	d := openTest(t, t.TempDir(), &Options{Dir: "x", NoSync: true, MemTableSize: 8 << 10, L0Trigger: 2})
	defer d.Close()
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				k := []byte(fmt.Sprintf("w%d-%05d", id, i))
				if err := d.Put(k, k); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				snap := d.NewSnapshot()
				ents, err := snap.Scan(nil, nil)
				if err != nil {
					t.Error(err)
				}
				_ = ents
				snap.Release()
				d.Get([]byte("w0-00001"))
			}
		}()
	}
	wg.Wait()
	ents, _ := d.Scan(nil, nil)
	if len(ents) != 4000 {
		t.Fatalf("concurrent writes lost data: %d keys, want 4000", len(ents))
	}
}
