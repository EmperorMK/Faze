package sst

import (
	"bytes"
	"encoding/binary"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
)

// encEntryForTest encodes one entry in the data-block wire format
// (uvarint klen, key, kind, uvarint seq, [8 wtime], uvarint vlen, val),
// mirroring what Writer lays down, with or without the write time.
func encEntryForTest(dst []byte, k string, v []byte, kind byte, seq uint64, wt int64, hasTime bool) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(k)))
	dst = append(dst, k...)
	dst = append(dst, kind)
	dst = binary.AppendUvarint(dst, seq)
	if hasTime {
		var wtbuf [8]byte
		binary.LittleEndian.PutUint64(wtbuf[:], uint64(wt))
		dst = append(dst, wtbuf[:]...)
	}
	dst = binary.AppendUvarint(dst, uint64(len(v)))
	dst = append(dst, v...)
	return dst
}

func encBlockForTest(hasTime bool, es ...[2]string) []byte {
	var b []byte
	for i, e := range es {
		b = encEntryForTest(b, e[0], []byte("v"+e[0]), core.KindPut, uint64(10+i), int64(1000+i), hasTime)
	}
	return b
}

// TestDecodeGetSkipsInPlace covers the in-place key skip: entries below
// the target are walked over without a full decode, a matching key still
// wins with its newest version <= at, keys above stop the walk, and a
// truncated tail is rejected rather than read past the block.
func TestDecodeGetSkipsInPlace(t *testing.T) {
	es := [][2]string{{"k1", ""}, {"k3", ""}, {"k5", ""}, {"k7", ""}}
	for _, hasTime := range []bool{false, true} {
		b := encBlockForTest(hasTime, es...)
		// below everything: pure skip walk, no match
		if e, ok := decodeGet(b, []byte("k0"), 100, hasTime); ok {
			t.Fatalf("hasTime=%v: k0 matched %q", hasTime, e.Key)
		}
		// in the middle gap: k1 and k3 skipped, k5 stops the walk
		if e, ok := decodeGet(b, []byte("k4"), 100, hasTime); ok {
			t.Fatalf("hasTime=%v: k4 matched %q", hasTime, e.Key)
		}
		// above everything: immediate stop
		if e, ok := decodeGet(b, []byte("k9"), 100, hasTime); ok {
			t.Fatalf("hasTime=%v: k9 matched %q", hasTime, e.Key)
		}
		// exact hit returns the entry, value intact
		e, ok := decodeGet(b, []byte("k5"), 100, hasTime)
		if !ok || !bytes.Equal(e.Key, []byte("k5")) || string(e.Value) != "vk5" {
			t.Fatalf("hasTime=%v: k5 got %q/%q ok=%v", hasTime, e.Key, e.Value, ok)
		}
		// truncated tail: malformed last entry is rejected, earlier
		// matches still win
		trunc := b[:len(b)-3]
		if e, ok := decodeGet(trunc, []byte("k3"), 100, hasTime); !ok || string(e.Key) != "k3" {
			t.Fatalf("hasTime=%v: truncated block lost k3: %q ok=%v", hasTime, e.Key, ok)
		}
		// a later unrelated truncation must not lose an earlier match
		// (the walk stops on k7's key before decoding its truncated body)
		if e, ok := decodeGet(trunc, []byte("k5"), 100, hasTime); !ok || string(e.Key) != "k5" {
			t.Fatalf("hasTime=%v: truncated tail lost k5: %q ok=%v", hasTime, e.Key, ok)
		}
		// the truncated entry itself is rejected, not read past the block
		if _, ok := decodeGet(trunc, []byte("k7"), 100, hasTime); ok {
			t.Fatalf("hasTime=%v: truncated k7 decoded", hasTime)
		}
	}

	// multi-version winner: same key, seqs 30 and 20, at=25 takes seq 20
	var mv []byte
	mv = encEntryForTest(mv, "k", []byte("new"), core.KindPut, 30, 0, false)
	mv = encEntryForTest(mv, "k", []byte("old"), core.KindPut, 20, 0, false)
	e, ok := decodeGet(mv, []byte("k"), 25, false)
	if !ok || string(e.Value) != "old" {
		t.Fatalf("at=25: got %q ok=%v, want old", e.Value, ok)
	}
	e, ok = decodeGet(mv, []byte("k"), 30, false)
	if !ok || string(e.Value) != "new" {
		t.Fatalf("at=30: got %q ok=%v, want new", e.Value, ok)
	}

	// tombstone wins as a found-but-deleted marker
	var ts []byte
	ts = encEntryForTest(ts, "k", []byte("v"), core.KindTomb, 5, 0, false)
	if e, ok := decodeGet(ts, []byte("k"), 10, false); !ok || e.Kind != core.KindTomb {
		t.Fatalf("tomb: got %v/%v", e.Kind, ok)
	}
}
