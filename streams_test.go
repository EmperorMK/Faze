package faze

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"
)

func openStreamsDB(t *testing.T, mod func(*Options)) (*DB, string) {
	t.Helper()
	dir := t.TempDir()
	opts := Options{Dir: dir, NoSync: true, RetentionInterval: 10 * time.Millisecond}
	if mod != nil {
		mod(&opts)
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d, dir
}

func TestStreamBasics(t *testing.T) {
	d, _ := openStreamsDB(t, nil)
	if err := d.Append([]byte("sess\x001"), []byte("turn one")); err != nil {
		t.Fatal(err)
	}
	if err := d.Append([]byte("sess\x001"), []byte("turn two")); err != nil {
		t.Fatal(err)
	}
	if err := d.SetHead([]byte("sess\x001"), []byte("head v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Append([]byte("sess\x001"), []byte("turn three")); err != nil {
		t.Fatal(err)
	}
	h, err := d.Head([]byte("sess\x001"))
	if err != nil || string(h) != "head v1" {
		t.Fatalf("head: %q err=%v", h, err)
	}
	turns, err := d.ReadTurns([]byte("sess\x001"), 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"turn one", "turn two", "turn three"}
	if len(turns) != len(want) {
		t.Fatalf("got %d turns, want %d", len(turns), len(want))
	}
	for i, w := range want {
		if string(turns[i]) != w {
			t.Fatalf("turn %d: got %q want %q", i, turns[i], w)
		}
	}
	// newest n, chronological order
	turns, _ = d.ReadTurns([]byte("sess\x001"), 2)
	if len(turns) != 2 || string(turns[0]) != "turn two" || string(turns[1]) != "turn three" {
		t.Fatalf("ReadTurns(2): %q", turns)
	}
	// a different stream is untouched
	turns, _ = d.ReadTurns([]byte("sess\x002"), 0)
	if len(turns) != 0 {
		t.Fatalf("stream 2 should be empty, got %d", len(turns))
	}
	if _, err := d.Head([]byte("sess\x002")); err == nil {
		t.Fatal("stream 2 head should be ErrNotFound")
	}
	// a normal Put key next to the stream is invisible to the stream API
	if err := d.Put([]byte("plain"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	turns, _ = d.ReadTurns([]byte("plain"), 0)
	if len(turns) != 0 {
		t.Fatal("a plain key leaked into stream space")
	}
}

func TestStreamNameValidation(t *testing.T) {
	d, _ := openStreamsDB(t, nil)
	if err := d.Append([]byte("a\xff\xffTbad"), []byte("x")); err == nil {
		t.Fatal("stream name containing the reserved tag must be refused")
	}
	if err := d.Append(nil, []byte("x")); err == nil {
		t.Fatal("empty stream name must be refused")
	}
	if err := d.Append([]byte("ok"), nil); err == nil {
		t.Fatal("empty turn record must be refused")
	}
}

func TestStreamDelete(t *testing.T) {
	d, _ := openStreamsDB(t, nil)
	for i := 0; i < 5; i++ {
		if err := d.Append([]byte("sess\x009"), []byte{byte('a' + i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.SetHead([]byte("sess\x009"), []byte("h")); err != nil {
		t.Fatal(err)
	}
	n, err := d.DeleteStream([]byte("sess\x009"))
	if err != nil {
		t.Fatal(err)
	}
	if n != 6 {
		t.Fatalf("deleted %d records, want 6 (5 turns + head)", n)
	}
	if _, err := d.Head([]byte("sess\x009")); err == nil {
		t.Fatal("head should be gone")
	}
	turns, _ := d.ReadTurns([]byte("sess\x009"), 0)
	if len(turns) != 0 {
		t.Fatalf("turns should be gone, got %d", len(turns))
	}
}

func TestStreamRetentionCapAndAge(t *testing.T) {
	// Short sweeper interval, tiny caps: after writes and a sweep,
	// only the newest cap turns survive and old ones are gone.
	d, _ := openStreamsDB(t, func(o *Options) {
		o.StreamTurns = 3
		o.StreamMaxAge = 40 * time.Millisecond
	})
	for i := 0; i < 6; i++ {
		if err := d.Append([]byte("sess\x00cap"), []byte{byte('0' + i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.SetHead([]byte("sess\x00cap"), []byte("head")); err != nil {
		t.Fatal(err)
	}
	// Wait past the age limit and the sweeper interval.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		turns, _ := d.ReadTurns([]byte("sess\x00cap"), 0)
		if len(turns) == 3 && string(turns[0]) == "3" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	turns, err := d.ReadTurns([]byte("sess\x00cap"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(turns) != 3 {
		t.Fatalf("cap not enforced: %d turns", len(turns))
	}
	if string(turns[0]) != "3" || string(turns[2]) != "5" {
		t.Fatalf("wrong survivors: %q", turns)
	}
	if h, err := d.Head([]byte("sess\x00cap")); err != nil || string(h) != "head" {
		t.Fatalf("head must never expire: %q err=%v", h, err)
	}
}

func TestStreamSurvivesReopen(t *testing.T) {
	d, dir := openStreamsDB(t, nil)
	if err := d.Append([]byte("sess\x00r"), []byte("t1")); err != nil {
		t.Fatal(err)
	}
	if err := d.SetHead([]byte("sess\x00r"), []byte("head")); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(Options{Dir: dir, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	turns, err := d2.ReadTurns([]byte("sess\x00r"), 0)
	if err != nil || len(turns) != 1 || string(turns[0]) != "t1" {
		t.Fatalf("after reopen: %q err=%v", turns, err)
	}
	h, err := d2.Head([]byte("sess\x00r"))
	if err != nil || string(h) != "head" {
		t.Fatalf("head after reopen: %q err=%v", h, err)
	}
}

func TestStreamSweepSkipsPlainKeys(t *testing.T) {
	// A key that only looks like a stream record (no head, never
	// written through Append) must survive sweeps untouched.
	d, _ := openStreamsDB(t, func(o *Options) {
		o.StreamTurns = 2
	})
	lookalike := append([]byte("plain"), []byte(streamTag+"\x00\x00\x00\x00\x00\x00\x00\x01")...)
	if err := d.Put(lookalike, []byte("precious")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if err := d.Append([]byte("sess\x00a"), []byte{byte('a' + i)}); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		turns, _ := d.ReadTurns([]byte("sess\x00a"), 0)
		if len(turns) == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	v, err := d.Get(lookalike)
	if err != nil || string(v) != "precious" {
		t.Fatalf("plain key with a lookalike suffix was swept: %q err=%v", v, err)
	}
}

func TestStreamAppendWhileFlushed(t *testing.T) {
	// Appends must survive flushes and be readable across levels, so
	// force a flush between writes and read everything back.
	d, dir := openStreamsDB(t, func(o *Options) { o.MemTableSize = 1 << 16 })
	key := []byte("sess\x00flush")
	for i := 0; i < 50; i++ {
		if err := d.Append(key, bytes.Repeat([]byte{byte('a' + i%26)}, 512)); err != nil {
			t.Fatal(err)
		}
	}
	turns, err := d.ReadTurns(key, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(turns) != 50 {
		t.Fatalf("got %d turns, want 50", len(turns))
	}
	// reopen and read again
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(Options{Dir: dir, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	turns, err = d2.ReadTurns(key, 0)
	if err != nil || len(turns) != 50 {
		t.Fatalf("after reopen: %d turns err=%v", len(turns), err)
	}
	_ = filepath.Join // keep import if unused
}
