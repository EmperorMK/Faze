package faze

import (
	"bytes"
	"fmt"
	"testing"
)

// TestKeysOnlyWalk verifies the keys-only pass: keys resolve exactly
// like a full iterator, values are never materialized (value-log
// pointers stay unread), and DeleteRange over the same walk still
// removes everything.
func TestKeysOnlyWalk(t *testing.T) {
	d := openTest(t, t.TempDir(), &Options{
		ValueLogThreshold: 1 << 10, // separate anything over 1 KiB
		MemTableSize:      64 << 10,
		SSTMaxSize:        64 << 10,
	})
	defer d.Close()

	val := bytes.Repeat([]byte("v"), 8<<10) // 8 KiB: always vlog-bound
	for i := 0; i < 400; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%04d", i)), val); err != nil {
			t.Fatalf("put: %v", err)
		}
	}

	it := d.NewKeyIterator(nil, nil)
	defer it.Close()
	n := 0
	for it.Next() {
		e := it.Entry()
		if want := fmt.Sprintf("k%04d", n); string(e.Key) != want {
			t.Fatalf("key %d: got %q want %q", n, e.Key, want)
		}
		if len(e.Value) != 0 {
			t.Fatalf("keys-only pass materialized a value (%d bytes) for %q", len(e.Value), e.Key)
		}
		n++
	}
	if err := it.Err(); err != nil {
		t.Fatalf("iterate: %v", err)
	}
	if n != 400 {
		t.Fatalf("iterated %d keys, want 400", n)
	}

	keys, err := d.Keys(nil, nil)
	if err != nil {
		t.Fatalf("Keys: %v", err)
	}
	if len(keys) != 400 {
		t.Fatalf("Keys returned %d, want 400", len(keys))
	}
	if got, err := d.Get([]byte("k0000")); err != nil || !bytes.Equal(got, val) {
		t.Fatalf("value lost after keys-only walk: %v", err)
	}

	if _, err := d.DeleteRange(nil, nil); err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	if keys, err := d.Keys(nil, nil); err != nil || len(keys) != 0 {
		t.Fatalf("after DeleteRange: %d keys (err %v)", len(keys), err)
	}
}
