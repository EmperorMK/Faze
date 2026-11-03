package faze

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

// TestRandomizedModel: millions-of-ops-style randomized equivalence
// testing against a reference map (the bbolt/pebble discipline),
// scaled to the suite: random puts, deletes, gets and range scans,
// with reopen cycles to exercise recovery, all checked against a
// plain in-memory map. Deterministic seed so a failure reproduces.
func TestRandomizedModel(t *testing.T) {
	if testing.Short() {
		t.Skip("model test skipped in -short")
	}
	rng := rand.New(rand.NewSource(7))
	const (
		ops     = 100000
		keySpan = 800
	)
	key := func() string { return fmt.Sprintf("k%05d", rng.Intn(keySpan)) }

	open := func(dir string) *DB {
		d, err := Open(Options{Dir: dir, MemTableSize: 128 << 10, NoSync: true})
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		return d
	}
	dir := t.TempDir()
	d := open(dir)
	ref := map[string]string{}

	verifyScan := func(start, end string) {
		want := []string{}
		for k := range ref {
			if start <= k && k <= end {
				want = append(want, k)
			}
		}
		sort.Strings(want)
		got, err := d.Scan([]byte(start), []byte(end))
		if err != nil {
			t.Fatalf("scan [%s,%s]: %v", start, end, err)
		}
		if len(got) != len(want) {
			t.Fatalf("scan [%s,%s]: %d entries, want %d", start, end, len(got), len(want))
		}
		for i, e := range got {
			if string(e.Key) != want[i] || ref[want[i]] != string(e.Value) {
				t.Fatalf("scan [%s,%s] at %d: got %s=%s want %s=%s",
					start, end, i, e.Key, e.Value, want[i], ref[want[i]])
			}
		}
	}

	for i := 0; i < ops; i++ {
		k := key()
		switch r := rng.Intn(100); {
		case r < 60:
			v := fmt.Sprintf("v%07d", i)
			if err := d.Put([]byte(k), []byte(v)); err != nil {
				t.Fatalf("put: %v", err)
			}
			ref[k] = v
		case r < 75:
			if err := d.Delete([]byte(k)); err != nil {
				t.Fatalf("delete: %v", err)
			}
			delete(ref, k)
		case r < 90:
			v, err := d.Get([]byte(k))
			if want, ok := ref[k]; ok {
				if err != nil || string(v) != want {
					t.Fatalf("get %s: got %q %v want %q", k, v, err, want)
				}
			} else if err != ErrNotFound {
				t.Fatalf("get %s: got %v want ErrNotFound", k, err)
			}
		default:
			a := rng.Intn(keySpan)
			verifyScan(fmt.Sprintf("k%05d", a), fmt.Sprintf("k%05d", a+rng.Intn(24)))
		}
		if i%25000 == 24999 {
			if err := d.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			d = open(dir)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// Final full-state verify on a fresh open (recovery path included).
	d = open(dir)
	defer d.Close()
	verifyScan("", "k99999")
}
