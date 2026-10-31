package wal

import (
	"path/filepath"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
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
