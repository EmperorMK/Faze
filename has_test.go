package faze

import (
	"bytes"
	"testing"
)

func TestHas(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir, func(o *Options) { o.ValueLogThreshold = 1 << 20 })
	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	// 2 MiB value: vlog-backed, the memtable holds only the pointer.
	big := bytes.Repeat([]byte("v"), 2<<20)
	if err := db.Put([]byte("big"), big); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("gone"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("gone")); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]bool{"a": true, "big": true, "gone": false, "missing": false} {
		got, err := db.Has([]byte(k))
		if err != nil || got != want {
			t.Fatalf("has %q: got %v want %v err %v", k, got, want, err)
		}
	}
	// Flush to L0 and reopen: the walk goes through SSTs, including
	// the vlog-backed value, and the delete still shadows.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := Open(Options{Dir: dir, ValueLogThreshold: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for k, want := range map[string]bool{"a": true, "big": true, "gone": false, "missing": false} {
		got, err := db.Has([]byte(k))
		if err != nil || got != want {
			t.Fatalf("reopened has %q: got %v want %v err %v", k, got, want, err)
		}
	}
}
