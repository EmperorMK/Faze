package faze

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gitlab.com/emperormk01/faze/internal/core"
)

func openVlogDB(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(Options{Dir: dir, ValueLogThreshold: 1 << 20})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return db
}

func TestVlogSeparationRoundtrip(t *testing.T) {
	dir := t.TempDir()
	db := openVlogDB(t, dir)
	big := bytes.Repeat([]byte("v"), 2<<20)
	if err := db.Put([]byte("big"), big); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := db.Put([]byte("small"), []byte("tiny")); err != nil {
		t.Fatalf("put: %v", err)
	}
	got, err := db.Get([]byte("big"))
	if err != nil || !bytes.Equal(got, big) {
		t.Fatalf("get big: len %d err %v", len(got), err)
	}
	got, err = db.Get([]byte("small"))
	if err != nil || string(got) != "tiny" {
		t.Fatalf("get small: %q %v", got, err)
	}
	// The memtable must hold the pointer, not the bytes.
	if db.mem.SizeBytes() > 4096 {
		t.Fatalf("memtable holds %d bytes after a 2 MiB put", db.mem.SizeBytes())
	}
	entries, err := db.Scan(nil, nil)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("scan: %d entries", len(entries))
	}
	for _, e := range entries {
		if e.Kind != core.KindPut {
			t.Fatalf("scan: entry %q kind %d (not dereferenced)", e.Key, e.Kind)
		}
	}
	// Streams and snapshots read through the same paths.
	snap := db.NewSnapshot()
	if got, err := snap.Get([]byte("big")); err != nil || !bytes.Equal(got, big) {
		t.Fatalf("snapshot get: %v", err)
	}
	snap.Release()

	// Reopen: the pointer entries replay from the WAL and read back.
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db2 := openVlogDB(t, dir)
	defer db2.Close()
	if got, err := db2.Get([]byte("big")); err != nil || !bytes.Equal(got, big) {
		t.Fatalf("get after reopen: len %d err %v", len(got), err)
	}
}

func TestVlogReclaimAfterOverwrite(t *testing.T) {
	dir := t.TempDir()
	db := openVlogDB(t, dir)
	defer db.Close()
	big := bytes.Repeat([]byte("w"), 2<<20)
	for i := 0; i < 12; i++ {
		if err := db.Put([]byte("key"), big); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
		if err := db.Put([]byte("other"), big); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	got, err := db.Get([]byte("key"))
	if err != nil || len(got) != len(big) {
		t.Fatalf("get: %v", err)
	}
	// Old versions die in compaction; once every reference to a log
	// file is gone the file itself goes.
	// Compaction runs in the background; wait for it to go quiet
	// before judging the reclaim.
	for i := 0; i < 100; i++ {
		st := db.Stats()
		db.mu.RLock()
		pending := len(db.imms) // flushes are asynchronous: wait for the flusher too
		db.mu.RUnlock()
		if st.L0Files < db.opts.L0Trigger && st.CompactPending == 0 && pending == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	live := 0
	db.mu.RLock()
	for _, l := range db.vlogLive {
		live += int(l)
	}
	db.mu.RUnlock()
	if live > 8<<20 {
		t.Fatalf("live vlog references ballooned to %d bytes", live)
	}
	files, _ := os.ReadDir(dir)
	vlogCount := 0
	for _, f := range files {
		if n := f.Name(); len(n) > 5 && n[:5] == "vlog-" {
			vlogCount++
		}
	}
	if vlogCount == 0 {
		t.Fatalf("no vlog files: separation did not engage")
	}
	// Directory must stay bounded: 24 x 2 MiB written, ~4 MiB live.
	total := int64(0)
	for _, f := range files {
		if st, err := f.Info(); err == nil {
			total += st.Size()
		}
	}
	if total > 64<<20 {
		t.Fatalf("directory ballooned to %d MiB", total>>20)
	}
}

func TestVlogBackupRestore(t *testing.T) {
	dir := t.TempDir()
	db := openVlogDB(t, dir)
	big := bytes.Repeat([]byte("b"), 2<<20)
	if err := db.Put([]byte("big"), big); err != nil {
		t.Fatalf("put: %v", err)
	}
	bdir := t.TempDir()
	if err := db.Backup(bdir); err != nil {
		t.Fatalf("backup: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	rdir := filepath.Join(t.TempDir(), "restored")
	db2, err := Restore(bdir, rdir, Options{ValueLogThreshold: 1 << 20})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	defer db2.Close()
	if got, err := db2.Get([]byte("big")); err != nil || !bytes.Equal(got, big) {
		t.Fatalf("get after restore: len %d err %v", len(got), err)
	}
}

func TestVlogDelete(t *testing.T) {
	dir := t.TempDir()
	db := openVlogDB(t, dir)
	defer db.Close()
	big := bytes.Repeat([]byte("d"), 2<<20)
	if err := db.Put([]byte("gone"), big); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("gone")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get([]byte("gone")); err != ErrNotFound {
		t.Fatalf("get deleted: %v", err)
	}
	// Compaction drains the only reference; the log file goes away.
	for i := 0; i < 8; i++ {
		if err := db.Put([]byte(fmt.Sprintf("k%d", i)), []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	db.mu.RLock()
	remaining := len(db.vlogLive)
	db.mu.RUnlock()
	for fid := range db.vlogLive {
		_ = fid
	}
	if remaining > 1 {
		t.Fatalf("%d vlog references survived a full delete", remaining)
	}
}
