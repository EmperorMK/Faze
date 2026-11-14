package sst

import (
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
)

// A compaction that keeps an older version of a key (a snapshot pins it)
// adds same-key entries in seq-desc order. The order check used to
// compare against a zero-seq placeholder and reject the second version
// as out of order.
func TestWriterKeepsMultipleVersions(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/mv.sst"
	w, err := NewWriter(path, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	w.Add(core.Entry{Key: []byte("k"), Value: []byte("new"), Seq: 10})
	w.Add(core.Entry{Key: []byte("k"), Value: []byte("old"), Seq: 9})
	w.Add(core.Entry{Key: []byte("z"), Value: []byte("z"), Seq: 5})
	if err := w.Finish(); err != nil {
		t.Fatalf("multi-version adds rejected: %v", err)
	}
	r, err := Open(path, nil, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	it := r.Iter()
	defer it.Close()
	var got []core.Entry
	for it.Next() {
		got = append(got, it.Entry())
	}
	if it.Err() != nil {
		t.Fatal(it.Err())
	}
	if len(got) != 3 {
		t.Fatalf("got %d entries, want 3", len(got))
	}
	if string(got[0].Value) != "new" || string(got[1].Value) != "old" || string(got[2].Value) != "z" {
		t.Fatalf("wrong order: %v, %v, %v", got[0], got[1], got[2])
	}

	// Genuine disorder is still caught.
	w2, err := NewWriter(dir+"/bad.sst", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	w2.Add(core.Entry{Key: []byte("b"), Value: []byte("v"), Seq: 1})
	w2.Add(core.Entry{Key: []byte("a"), Value: []byte("v"), Seq: 2})
	if err := w2.Finish(); err == nil {
		t.Fatal("disordered adds were accepted")
	}
}
