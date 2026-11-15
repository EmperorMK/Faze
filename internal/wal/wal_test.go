package wal

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/encrypt"
)

func TestAppendReplayRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	wants := []Record{
		{Seq: 1, Entries: []core.Entry{{Key: []byte("a"), Value: []byte("1"), Seq: 1, Kind: core.KindPut}}},
		{Seq: 2, Entries: []core.Entry{
			{Key: []byte("b"), Value: []byte("2"), Seq: 2, Kind: core.KindPut},
			{Key: []byte("c"), Value: nil, Seq: 2, Kind: core.KindTomb},
		}},
	}
	for _, r := range wants {
		if err := w.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	w.Close()

	got, good, err := Replay(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(wants) {
		t.Fatalf("got %d records, want %d", len(got), len(wants))
	}
	for i := range wants {
		if got[i].Seq != wants[i].Seq || len(got[i].Entries) != len(wants[i].Entries) {
			t.Fatalf("record %d mismatch: %+v vs %+v", i, got[i], wants[i])
		}
		for j := range wants[i].Entries {
			e, w2 := got[i].Entries[j], wants[i].Entries[j]
			if string(e.Key) != string(w2.Key) || string(e.Value) != string(w2.Value) || e.Kind != w2.Kind {
				t.Fatalf("entry mismatch: %+v vs %+v", e, w2)
			}
		}
	}
	if int64(good) == 0 {
		t.Fatal("good size should cover all records")
	}
}

func TestTornTailIsDetectedAndTruncated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, _ := Open(path, false, nil)
	if err := w.Append(Record{Seq: 1, Entries: []core.Entry{{Key: []byte("a"), Value: []byte("1"), Seq: 1, Kind: core.KindPut}}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(Record{Seq: 2, Entries: []core.Entry{{Key: []byte("b"), Value: []byte("2"), Seq: 2, Kind: core.KindPut}}}); err != nil {
		t.Fatal(err)
	}
	w.Close()
	// Simulate a crash mid-write: chop the file in half.
	st, _ := fileStat(path)
	if err := TruncateTo(path, st/2); err != nil {
		t.Fatal(err)
	}
	recs, good, err := Replay(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 {
		t.Fatalf("expected 1 surviving record, got %d", len(recs))
	}
	if good != st/2 && good != 0 {
		t.Logf("good=%d st/2=%d", good, st/2)
	}
	// Truncating to goodSize and replaying again must be stable.
	if err := TruncateTo(path, good); err != nil {
		t.Fatal(err)
	}
	recs2, good2, err := Replay(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs2) != 1 || good2 != good {
		t.Fatalf("unstable after truncate: %d records, good %d", len(recs2), good2)
	}
}

func fileStat(path string) (int64, error) {
	st, err := osStat(path)
	return st, err
}

// flakyFile fails its next n writes with err after landing a partial
// write of half the payload (a torn tail); everything else passes
// through to the real file.
type flakyFile struct {
	*os.File
	n   int
	err error
}

func (f *flakyFile) Write(p []byte) (int, error) {
	if f.n > 0 {
		f.n--
		if len(p) > 1 {
			f.File.Write(p[:len(p)/2])
		}
		return len(p) / 2, f.err
	}
	return f.File.Write(p)
}

// A transient write error (ENOSPC) returns to the caller without
// wedging the log: the partial tail is truncated back and the next
// append re-attempts the write.
func TestTransientWriteErrorRecovers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec1 := Record{Seq: 1, Entries: []core.Entry{{Key: []byte("a"), Value: []byte("1"), Seq: 1, Kind: core.KindPut}}}
	if err := w.Append(rec1); err != nil {
		t.Fatal(err)
	}
	good := w.Size()

	w.f = &flakyFile{File: w.f.(*os.File), n: 1, err: syscall.ENOSPC}
	rec2 := Record{Seq: 2, Entries: []core.Entry{{Key: []byte("b"), Value: []byte("2"), Seq: 2, Kind: core.KindPut}}}
	err = w.Append(rec2)
	if err == nil || !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("want ENOSPC, got %v", err)
	}
	if w.werr != nil {
		t.Fatalf("transient error wedged the log: %v", w.werr)
	}
	if st, serr := os.Stat(path); serr != nil || st.Size() != good {
		t.Fatalf("disk tail not rolled back: size %v, want %d", st, good)
	}
	if w.Size() != good {
		t.Fatalf("logical size not rolled back: %d, want %d", w.Size(), good)
	}
	// The next append re-issues the write and the log replays clean.
	if err := w.Append(rec2); err != nil {
		t.Fatal(err)
	}
	w.Close()

	recs, _, err := Replay(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("got %d records after recovery, want 2", len(recs))
	}
	if recs[0].Seq != 1 || recs[1].Seq != 2 || len(recs[1].Entries) != 1 || string(recs[1].Entries[0].Key) != "b" {
		t.Fatalf("replay mismatch: %+v", recs)
	}
}

// A non-transient write error (EIO) stays sticky: appends fail-stop.
func TestNonTransientWriteErrorFailStops(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec1 := Record{Seq: 1, Entries: []core.Entry{{Key: []byte("a"), Value: []byte("1"), Seq: 1, Kind: core.KindPut}}}
	if err := w.Append(rec1); err != nil {
		t.Fatal(err)
	}

	w.f = &flakyFile{File: w.f.(*os.File), n: 1, err: syscall.EIO}
	rec2 := Record{Seq: 2, Entries: []core.Entry{{Key: []byte("b"), Value: []byte("2"), Seq: 2, Kind: core.KindPut}}}
	err = w.Append(rec2)
	if err == nil || !errors.Is(err, syscall.EIO) {
		t.Fatalf("want EIO, got %v", err)
	}
	if w.werr == nil || !errors.Is(w.werr, syscall.EIO) {
		t.Fatalf("EIO did not stick: %v", w.werr)
	}
	rec3 := Record{Seq: 3, Entries: []core.Entry{{Key: []byte("c"), Value: []byte("3"), Seq: 3, Kind: core.KindPut}}}
	if err := w.Append(rec3); !errors.Is(err, syscall.EIO) {
		t.Fatalf("append not refused after sticky error: %v", err)
	}
	w.Close()

	// The rollback still cleaned the tail: only record 1 survives.
	recs, _, err := Replay(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].Seq != 1 {
		t.Fatalf("expected only record 1 after fail-stop, got %+v", recs)
	}
}

func TestTransientClassification(t *testing.T) {
	for _, e := range []error{syscall.ENOSPC, syscall.EDQUOT, syscall.ENFILE, syscall.EMFILE} {
		if !transientErr(e) {
			t.Errorf("%v should be transient", e)
		}
	}
	for _, e := range []error{syscall.EIO, io.ErrUnexpectedEOF, errors.New("boom")} {
		if transientErr(e) {
			t.Errorf("%v should be sticky", e)
		}
	}
}

// TestStreamLargeRecord drives the streamed write path (records whose
// payload reaches walStreamThreshold bypass the pending buffer): the
// record must round-trip through Replay byte-identical, keep sequence
// order with buffered records around it, and leave the size
// accounting exact.
func TestStreamLargeRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	big := make([]byte, 6<<20)
	for i := range big {
		big[i] = byte(i * 7)
	}
	small := func(k, v string, seq uint64) Record {
		return Record{Seq: seq, Entries: []core.Entry{{Key: []byte(k), Value: []byte(v), Seq: seq, Kind: core.KindPut, WriteTime: 42}}}
	}
	wants := []Record{
		small("a", "before", 1),
		{Seq: 2, Entries: []core.Entry{{Key: []byte("big"), Value: big, Seq: 2, Kind: core.KindPut, WriteTime: 43}}},
		small("c", "after", 3),
	}
	before := w.Size()
	for _, r := range wants {
		if err := w.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := w.Size()-before, int64(3*8)+int64(walPayloadLen(wants[0])+walPayloadLen(wants[1])+walPayloadLen(wants[2])); got != want {
		t.Fatalf("size grew %d, want %d", got, want)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	got, good, err := Replay(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(wants) {
		t.Fatalf("got %d records, want %d", len(got), len(wants))
	}
	for i := range wants {
		if got[i].Seq != wants[i].Seq || len(got[i].Entries) != len(wants[i].Entries) {
			t.Fatalf("record %d mismatch", i)
		}
		for j := range wants[i].Entries {
			e, w2 := got[i].Entries[j], wants[i].Entries[j]
			if e.Kind != w2.Kind || string(e.Key) != string(w2.Key) || e.WriteTime != w2.WriteTime {
				t.Fatalf("entry %d/%d header mismatch", i, j)
			}
			if string(e.Value) != string(w2.Value) {
				t.Fatalf("entry %d/%d value mismatch: got %d bytes, want %d", i, j, len(e.Value), len(w2.Value))
			}
		}
	}
	if int64(good) != w.Size() {
		t.Fatalf("replay good=%d, size=%d", good, w.Size())
	}
}

// A record batch bigger than the pending-bytes cap grows buf past it;
// after the cycle, that capacity must be released, not parked in the
// swap buffer forever (a single huge write would otherwise hold two
// oversized buffers for the life of the log).
func TestSpareDropsOversizedBuffers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	w.SetFlushThreshold(2 << 20) // maxBuf becomes 4 MiB
	big := bytes.Repeat([]byte("x"), 6<<20)
	rec := Record{Seq: 1, Entries: []core.Entry{{Key: []byte("k"), Value: big, Seq: 1, Kind: core.KindPut}}}
	if err := w.Append(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	spare := cap(w.spare)
	w.mu.Unlock()
	if spare > w.maxBuf {
		t.Fatalf("spare holds %d bytes, want <= maxBuf %d", spare, w.maxBuf)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, good, err := Replay(path, nil)
	if err != nil || good == 0 || len(got) != 1 {
		t.Fatalf("replay: %v good=%d n=%d", err, good, len(got))
	}
	if !bytes.Equal(got[0].Entries[0].Value, big) {
		t.Fatal("big record came back wrong")
	}
}

// The encrypted writer used to omit the v4 flag and every entry's write
// time, so entries replayed from an encrypted WAL decoded with
// WriteTime 0 and retention read their age as epoch zero.
func TestEncryptedReplayKeepsWriteTime(t *testing.T) {
	cfg, err := encrypt.NewConfig([]byte("wal-wtime-secret"))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "wal.log")
	w, err := Open(path, false, cfg)
	if err != nil {
		t.Fatal(err)
	}
	wt := int64(1700000000123456789)
	rec := Record{Seq: 1, Entries: []core.Entry{
		{Key: []byte("k"), Value: []byte("v"), Seq: 1, WriteTime: wt},
	}}
	if err := w.Append(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	recs, _, err := Replay(path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || len(recs[0].Entries) != 1 {
		t.Fatalf("got %d records", len(recs))
	}
	if got := recs[0].Entries[0].WriteTime; got != wt {
		t.Fatalf("WriteTime lost across an encrypted WAL: got %d want %d", got, wt)
	}
}

// TestRetainedBuffersSnapBack checks that a write burst does not park
// oversized buffers in the swap forever: after the burst drains, the
// retained scratch stays within the retain cap instead of holding up
// to maxBuf until the log closes.
func TestRetainedBuffersSnapBack(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal")
	w, err := Open(path, false, nil) // async: buffers park between cycles
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	const recSize = 64 << 10
	for i := 0; i < 384; i++ { // ~24 MiB burst inside one worker tick, below the streamed-record path
		val := make([]byte, recSize-64)
		rec := Record{Seq: uint64(i + 1), Entries: []core.Entry{{
			Kind: core.KindPut, Key: []byte("k"), Value: val,
			Seq: uint64(i + 1), WriteTime: 1,
		}}}
		if err := w.Append(rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.cycle(); err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	spare := cap(w.spare)
	enc := cap(w.encbuf)
	w.mu.Unlock()
	t.Logf("parked after burst: spare=%d encbuf=%d", spare, enc)
	if spare > 4<<20 {
		t.Fatalf("spare parked %d bytes after the burst", spare)
	}
	if enc > 4<<20 {
		t.Fatalf("encbuf parked %d bytes after the burst", enc)
	}
}
