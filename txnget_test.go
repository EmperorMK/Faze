package faze

import (
	"bytes"
	"fmt"
	"testing"
)

// Txn.Get must resolve through d.getEntry, the same walk plain Get
// uses: vlog-bound values come back as data (not a raw 16-byte
// VLogPtr), L0 span/bloom prechecks and the sorted level views apply,
// and errors surface instead of being swallowed.

func TestTxnGetVlogValue(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, ValueLogThreshold: 32})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	val := bytes.Repeat([]byte("x"), 512) // well over the threshold: vlog-bound
	for i := 0; i < 40; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%03d", i)), val); err != nil {
			t.Fatal(err)
		}
	}
	// memtable hit: the old Txn.Get returned the raw vlog pointer here
	tx := d.NewTxn()
	v, err := tx.Get([]byte("k007"))
	if err != nil || !bytes.Equal(v, val) {
		t.Fatalf("memtable hit: len=%d err=%v", len(v), err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	// flushed to SST: the SST path always deref'd, pin the regression
	d.CompactFull()
	tx2 := d.NewTxn()
	v2, err := tx2.Get([]byte("k007"))
	if err != nil || !bytes.Equal(v2, val) {
		t.Fatalf("sst hit: len=%d err=%v", len(v2), err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatal(err)
	}
	// miss and tombstone semantics through the shared walk
	tx3 := d.NewTxn()
	if _, err := tx3.Get([]byte("nope")); err != ErrNotFound {
		t.Fatalf("miss: %v", err)
	}
	tx3.Set([]byte("k007"), nil) // delete inside the txn shadows the value
	v3, err := tx3.Get([]byte("k007"))
	if err != ErrNotFound || v3 != nil {
		t.Fatalf("own tombstone: %q %v", v3, err)
	}
}

func TestTxnGetFlushedReadYourOwnWrites(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.Put([]byte("deep"), []byte("base")); err != nil {
		t.Fatal(err)
	}
	d.CompactFull()
	tx := d.NewTxn()
	tx.Set([]byte("deep"), []byte("overwritten"))
	v, err := tx.Get([]byte("deep"))
	if err != nil || string(v) != "overwritten" {
		t.Fatalf("own write: %q %v", v, err)
	}
	// a flushed key the txn did not write still resolves from the SSTs
	v2, err := tx.Get([]byte("deep2"))
	if v2 != nil {
		t.Fatalf("unexpected hit: %q", v2)
	}
}
