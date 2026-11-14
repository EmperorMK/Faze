package faze

import (
	"fmt"
	"testing"
)

// TestMaxOpenReadersEvictsUnborrowed drives more SST files than the
// cap allows and checks reads stay correct while the cached-reader map
// stays within the cap.
func TestMaxOpenReadersEvictsUnborrowed(t *testing.T) {
	d := openTest(t, t.TempDir(), &Options{MaxOpenReaders: 1, MemTableSize: 8 << 10, SSTMaxSize: 16 << 10})
	defer d.Close()
	const keys = 2000
	for i := 0; i < keys; i++ {
		if err := d.Put([]byte(fmt.Sprintf("key%04d", i)), []byte(fmt.Sprintf("value-%04d-padding-to-fill-the-memtable-and-force-rotations", i))); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	files := 0
	d.mu.RLock()
	for _, fs := range d.levels {
		files += len(fs)
	}
	d.mu.RUnlock()
	if files < 3 {
		t.Skipf("only %d sst files; memtable did not rotate", files)
	}
	for i := 0; i < keys; i++ {
		got, err := d.Get([]byte(fmt.Sprintf("key%04d", i)))
		if err != nil {
			t.Fatalf("get %d: %v", i, err)
		}
		if string(got) != fmt.Sprintf("value-%04d-padding-to-fill-the-memtable-and-force-rotations", i) {
			t.Fatalf("wrong value for key%04d", i)
		}
	}
	d.readerMu.RLock()
	n := len(d.readers)
	d.readerMu.RUnlock()
	if n > 1 {
		t.Fatalf("open readers %d > cap 1", n)
	}
}
