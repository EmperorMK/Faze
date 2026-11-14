package faze

import (
	"bytes"
	"fmt"
	"testing"
	"time"
)

// The background flusher must drain rotated memtables without writer
// help, without letting the immutable backlog grow past the
// backpressure limit, and every write must survive close and reopen.
func TestBackgroundFlushDrainsAndBackpressures(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, MemTableSize: 16 << 10, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	const n = 4000
	for i := 0; i < n; i++ {
		if err := d.Put([]byte(fmt.Sprintf("r%06d", i)), bytes.Repeat([]byte("x"), 32)); err != nil {
			t.Fatal(err)
		}
		d.mu.RLock()
		backlog := len(d.imms)
		d.mu.RUnlock()
		if backlog > 2 {
			t.Fatalf("immutable backlog %d exceeds the backpressure limit", backlog)
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		d.mu.RLock()
		backlog := len(d.imms)
		d.mu.RUnlock()
		if backlog == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("flusher never drained: %d memtables pending", backlog)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if v, err := d.Get([]byte("r003999")); err != nil || len(v) != 32 {
		t.Fatalf("read after drain: %q %v", v, err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(Options{Dir: dir, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	for _, i := range []int{0, 1, n / 2, n - 1} {
		key := []byte(fmt.Sprintf("r%06d", i))
		if v, err := d2.Get(key); err != nil || len(v) != 32 {
			t.Fatalf("reopened read %s: %q %v", key, v, err)
		}
	}
}
