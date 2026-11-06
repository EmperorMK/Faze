package faze

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"gitlab.com/emperormk01/faze/internal/wal"
)

// Recover after a torn tail: the junk bytes appended to the log are cut
// away, everything before them survives, and the fresh log takes writes
// that survive a restart.
func TestRecoverDropsTornTailAndKeepsData(t *testing.T) {
	dir := t.TempDir()
	d := openTest(t, dir, nil)
	for i := 0; i < 20; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%02d", i)), []byte(fmt.Sprintf("v%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	walPath := wal.SegmentPath(dir)
	before, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(walPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("torn-frame-junk-0123456789abcdef")); err != nil {
		t.Fatal(err)
	}
	f.Close()

	if err := d.Recover(); err != nil {
		t.Fatalf("recover: %v", err)
	}
	for i := 0; i < 20; i++ {
		v, err := d.Get([]byte(fmt.Sprintf("k%02d", i)))
		if err != nil || string(v) != fmt.Sprintf("v%02d", i) {
			t.Fatalf("get k%02d after recover: %q %v", i, v, err)
		}
	}
	after, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() {
		t.Fatalf("torn tail survived: wal is %d bytes, want %d", after.Size(), before.Size())
	}
	if err := d.Put([]byte("post"), []byte("recover")); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	v, err := d2.Get([]byte("post"))
	if err != nil || string(v) != "recover" {
		t.Fatalf("post-recover write after reopen: %q %v", v, err)
	}
}

// Recover with data split across flushed SSTs and the live log: both
// halves must come back readable.
func TestRecoverKeepsFlushedData(t *testing.T) {
	dir := t.TempDir()
	d := openTest(t, dir, &Options{MemTableSize: 1 << 12})
	defer d.Close()
	for i := 0; i < 300; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprintf("v%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Recover(); err != nil {
		t.Fatalf("recover: %v", err)
	}
	for i := 0; i < 300; i++ {
		v, err := d.Get([]byte(fmt.Sprintf("k%03d", i)))
		if err != nil || string(v) != fmt.Sprintf("v%03d", i) {
			t.Fatalf("get k%03d after recover: %q %v", i, v, err)
		}
	}
}

func TestRecoverAfterClose(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	if err := d.Put([]byte("a"), []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Recover(); !errors.Is(err, ErrClosed) {
		t.Fatalf("recover after close: %v, want ErrClosed", err)
	}
}

// Recover while writers are mid-commit: the drain must let every
// in-flight write land on the fresh log, and none of them may error.
func TestRecoverUnderConcurrentWrites(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	defer d.Close()
	var wg sync.WaitGroup
	fail := make(chan error, 4)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				if err := d.Put([]byte(fmt.Sprintf("g%d-k%02d", g, i)), []byte("v")); err != nil {
					fail <- err
					return
				}
			}
		}(g)
	}
	time.Sleep(20 * time.Millisecond)
	if err := d.Recover(); err != nil {
		t.Fatalf("recover: %v", err)
	}
	wg.Wait()
	close(fail)
	for err := range fail {
		t.Fatal(err)
	}
	for g := 0; g < 4; g++ {
		for i := 0; i < 40; i++ {
			if _, err := d.Get([]byte(fmt.Sprintf("g%d-k%02d", g, i))); err != nil {
				t.Fatalf("get g%d k%02d: %v", g, i, err)
			}
		}
	}
}
