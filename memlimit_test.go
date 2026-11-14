package faze

import (
	"runtime/debug"
	"testing"
)

// MemoryLimitBytes hands the Go runtime a soft ceiling at open; 0 and
// negative leave the runtime's own setting alone.
func TestMemoryLimitOption(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(prev)

	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, MemoryLimitBytes: 128 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if got := debug.SetMemoryLimit(-1); got != 128<<20 {
		t.Fatalf("memory limit %d, want %d", got, 128<<20)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// Back to the previous setting so the default-open half starts clean.
	debug.SetMemoryLimit(prev)

	dir2 := t.TempDir()
	d2, err := Open(Options{Dir: dir2})
	if err != nil {
		t.Fatal(err)
	}
	if got := debug.SetMemoryLimit(-1); got != prev {
		t.Fatalf("default open changed the limit to %d, want %d", got, prev)
	}
	d2.Close()
}
