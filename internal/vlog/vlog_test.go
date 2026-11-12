package vlog

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/encrypt"
)

func newTestLog(t *testing.T) (*Log, string) {
	t.Helper()
	dir := t.TempDir()
	l, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return l, dir
}

func TestAppendRead(t *testing.T) {
	l, _ := newTestLog(t)
	defer l.Close()
	vals := [][]byte{[]byte("small"), bytes.Repeat([]byte("x"), 1<<20), nil}
	var ptrs []core.VLogPtr
	for _, v := range vals {
		p, err := l.Append(v)
		if err != nil {
			t.Fatalf("append: %v", err)
		}
		ptrs = append(ptrs, p)
	}
	for i, p := range ptrs {
		got, err := l.Read(p)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if !bytes.Equal(got, vals[i]) {
			t.Fatalf("read %d: %d bytes, want %d", i, len(got), len(vals[i]))
		}
	}
}

func TestReopenKeepsData(t *testing.T) {
	l, dir := newTestLog(t)
	var ptrs []core.VLogPtr
	for i := 0; i < 5; i++ {
		p, err := l.Append([]byte(fmt.Sprintf("value-%d", i)))
		if err != nil {
			t.Fatalf("append: %v", err)
		}
		ptrs = append(ptrs, p)
	}
	l.Close()

	l2, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l2.Close()
	for i, p := range ptrs {
		got, err := l2.Read(p)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if string(got) != fmt.Sprintf("value-%d", i) {
			t.Fatalf("read %d: got %q", i, got)
		}
	}
}

func TestTornTailTruncated(t *testing.T) {
	l, dir := newTestLog(t)
	var last core.VLogPtr
	for i := 0; i < 3; i++ {
		p, err := l.Append([]byte(fmt.Sprintf("value-%d", i)))
		if err != nil {
			t.Fatalf("append: %v", err)
		}
		last = p
	}
	l.Close()

	// Corrupt the tail: chop the file mid-frame.
	path := filepath.Join(dir, FileName(last.FID))
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, info.Size()-3); err != nil {
		t.Fatal(err)
	}

	l2, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("reopen after tear: %v", err)
	}
	defer l2.Close()
	// The intact prefix survives; the torn record is gone (in the
	// engine the WAL record that references it is torn too, so no
	// pointer dangles after replay).
	for i := 0; i < 2; i++ {
		p := core.VLogPtr{FID: last.FID, Off: uint64(i * 15), Len: uint32(len(fmt.Sprintf("value-%d", i)))}
		got, err := l2.Read(p)
		if err != nil {
			t.Fatalf("read %d lost: %v", i, err)
		}
		if string(got) != fmt.Sprintf("value-%d", i) {
			t.Fatalf("read %d: got %q", i, got)
		}
	}
	if _, err := l2.Read(last); err == nil {
		t.Fatalf("torn record read succeeded")
	}
}

func TestRollover(t *testing.T) {
	l, dir := newTestLog(t)
	defer l.Close()
	l.maxFile = 64 // force a roll every other append
	var ptrs []core.VLogPtr
	for i := 0; i < 6; i++ {
		p, err := l.Append(bytes.Repeat([]byte("y"), 40))
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		ptrs = append(ptrs, p)
	}
	if l.Active() == ptrs[0].FID {
		t.Fatalf("no rollover: all appends in file %d", ptrs[0].FID)
	}
	for i, p := range ptrs {
		got, err := l.Read(p)
		if err != nil || len(got) != 40 {
			t.Fatalf("read %d after roll: %v", i, err)
		}
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) < 2 {
		t.Fatalf("expected several files, got %d", len(entries))
	}
}

func TestDelete(t *testing.T) {
	l, dir := newTestLog(t)
	defer l.Close()
	p, err := l.Append([]byte("dead"))
	if err != nil {
		t.Fatal(err)
	}
	l.rollLocked() // move the active file on
	if err := l.Delete(p.FID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, FileName(p.FID))); !os.IsNotExist(err) {
		t.Fatalf("file still on disk")
	}
	if err := l.Delete(p.FID); err != nil {
		t.Fatalf("second delete: %v", err)
	}
}

func TestEncryptedRoundtrip(t *testing.T) {
	cfg, err := encrypt.NewConfig(bytes.Repeat([]byte("k"), 32))
	if err != nil {
		t.Fatal(err)
	}
	defer cfg.Zero()
	dir := t.TempDir()
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	vals := [][]byte{[]byte("secret-small"), bytes.Repeat([]byte("s"), 70000)}
	var ptrs []core.VLogPtr
	for _, v := range vals {
		p, err := l.Append(v)
		if err != nil {
			t.Fatalf("append: %v", err)
		}
		ptrs = append(ptrs, p)
	}
	l.Close()

	// Reopening without the key is refused.
	if _, err := Open(dir, nil); err == nil {
		t.Fatalf("plaintext open of encrypted log succeeded")
	}
	l2, err := Open(dir, cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l2.Close()
	for i, p := range ptrs {
		got, err := l2.Read(p)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if !bytes.Equal(got, vals[i]) {
			t.Fatalf("read %d mismatch", i)
		}
	}
}

func TestCorruptPayloadFails(t *testing.T) {
	l, _ := newTestLog(t)
	defer l.Close()
	p, err := l.Append([]byte("integrity"))
	if err != nil {
		t.Fatal(err)
	}
	st := l.files[p.FID]
	buf := make([]byte, 9)
	if _, err := st.f.ReadAt(buf, int64(p.Off)+frameHdrSize); err != nil {
		t.Fatal(err)
	}
	buf[0] ^= 0xff
	if _, err := st.f.WriteAt(buf, int64(p.Off)+frameHdrSize); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Read(p); err == nil {
		t.Fatalf("corrupt payload read succeeded")
	}
}
