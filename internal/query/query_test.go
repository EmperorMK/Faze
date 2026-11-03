package query

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	faze "gitlab.com/emperormk01/faze"
)

func testSchema() Schema {
	return Schema{
		Table: "users",
		Fields: []Field{
			{Name: "tenant", Type: Uint64, InKey: true},
			{Name: "id", Type: Uint64, InKey: true},
			{Name: "name", Type: String},
			{Name: "score", Type: Int64},
			{Name: "blob", Type: Bytes},
		},
	}
}

func randTuple(r *rand.Rand, used map[[2]uint64]bool) Tuple {
	for {
		tu := randTupleRaw(r)
		pair := [2]uint64{tu["tenant"].(uint64), tu["id"].(uint64)}
		if !used[pair] {
			used[pair] = true
			return tu
		}
	}
}

func randTupleRaw(r *rand.Rand) Tuple {
	nameLen := 1 + r.Intn(6)
	b := make([]byte, nameLen)
	for i := range b {
		b[i] = byte('a' + r.Intn(26))
	}
	blob := make([]byte, 1+r.Intn(4))
	for i := range blob {
		blob[i] = byte(r.Intn(256))
	}
	return Tuple{
		"tenant": uint64(r.Intn(3)),
		"id":     uint64(r.Intn(1000)),
		"name":   string(b),
		"score":  int64(r.Intn(200) - 100),
		"blob":   blob,
	}
}

// tupleLess compares two tuples field by field in key-field order.
func tupleLess(s Schema, a, b Tuple) bool {
	for _, f := range s.keyFields() {
		switch f.Type {
		case Uint64:
			x, y := a[f.Name].(uint64), b[f.Name].(uint64)
			if x != y {
				return x < y
			}
		case Int64:
			x, y := a[f.Name].(int64), b[f.Name].(int64)
			if x != y {
				return x < y
			}
		case String:
			x, y := a[f.Name].(string), b[f.Name].(string)
			if x != y {
				return x < y
			}
		case Bytes:
			x, y := a[f.Name].([]byte), b[f.Name].([]byte)
			if c := bytes.Compare(x, y); c != 0 {
				return c < 0
			}
		}
	}
	return false
}

func tupleEq(a, b Tuple) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		switch x := v.(type) {
		case []byte:
			y, ok := b[k].([]byte)
			if !ok || !bytes.Equal(x, y) {
				return false
			}
		default:
			if b[k] != v {
				return false
			}
		}
	}
	return true
}

func openDB(t *testing.T) *faze.DB {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	d, err := faze.Open(faze.Options{Dir: dir, MemTableSize: 2048})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func TestKeyOrderingMatchesTupleOrder(t *testing.T) {
	s := testSchema()
	r := rand.New(rand.NewSource(7))
	tups := make([]Tuple, 400)
	for i := range tups {
		tups[i] = randTuple(r, map[[2]uint64]bool{})
	}
	keys := make(map[string]Tuple, len(tups))
	type pair struct {
		k []byte
		t Tuple
	}
	pairs := make([]pair, 0, len(tups))
	for _, tu := range tups {
		k, err := s.Key(tu)
		if err != nil {
			t.Fatalf("Key: %v", err)
		}
		if _, dup := keys[string(k)]; !dup {
			keys[string(k)] = tu
			pairs = append(pairs, pair{k, tu})
		}
	}
	sort.Slice(pairs, func(i, j int) bool { return bytes.Compare(pairs[i].k, pairs[j].k) < 0 })
	for i := 1; i < len(pairs); i++ {
		if tupleLess(s, pairs[i].t, pairs[i-1].t) {
			t.Fatalf("key order broke tuple order at %d: %v vs %v", i, pairs[i].t, pairs[i-1].t)
		}
	}
}

func TestRoundTrip(t *testing.T) {
	s := testSchema()
	r := rand.New(rand.NewSource(11))
	for i := 0; i < 200; i++ {
		tu := randTupleRaw(r)
		k, err := s.Key(tu)
		if err != nil {
			t.Fatalf("Key: %v", err)
		}
		v, err := s.Value(tu)
		if err != nil {
			t.Fatalf("Value: %v", err)
		}
		got, err := s.Decode(k, v)
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		if !tupleEq(got, tu) {
			t.Fatalf("round trip mismatch: %v vs %v", got, tu)
		}
	}
}

func bruteForce(s Schema, rows []Tuple, preds []Predicate) []Tuple {
	var out []Tuple
	for _, t := range rows {
		keep := true
		for _, p := range preds {
			if !evalPred(t, p) {
				keep = false
				break
			}
		}
		if keep {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return tupleLess(s, out[i], out[j]) })
	return out
}

func loadRows(t *testing.T, d *faze.DB, s Schema, rows []Tuple) {
	t.Helper()
	for _, tu := range rows {
		k, err := s.Key(tu)
		if err != nil {
			t.Fatalf("Key: %v", err)
		}
		v, err := s.Value(tu)
		if err != nil {
			t.Fatalf("Value: %v", err)
		}
		if err := d.Put(k, v); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
}

func TestPlanEquivalence(t *testing.T) {
	s := testSchema()
	r := rand.New(rand.NewSource(23))
	used := map[[2]uint64]bool{}
	rows := make([]Tuple, 600)
	for i := range rows {
		rows[i] = randTuple(r, used)
	}
	d := openDB(t)
	loadRows(t, d, s, rows)

	randPred := func() Predicate {
		f := s.Fields[r.Intn(len(s.Fields))]
		switch f.Type {
		case Uint64:
			ops := []Op{Eq, Lt, Le, Gt, Ge, Ne}
			return Predicate{f.Name, ops[r.Intn(len(ops))], uint64(r.Intn(1000))}
		case Int64:
			ops := []Op{Eq, Lt, Le, Gt, Ge, Ne}
			return Predicate{f.Name, ops[r.Intn(len(ops))], int64(r.Intn(200) - 100)}
		case String:
			ops := []Op{Eq, Lt, Le, Gt, Ge, Ne}
			n := r.Intn(4)
			b := make([]byte, n)
			for i := range b {
				b[i] = byte('a' + r.Intn(26))
			}
			return Predicate{f.Name, ops[r.Intn(len(ops))], string(b)}
		case Bytes:
			ops := []Op{Eq, Ne}
			b := make([]byte, r.Intn(4))
			for i := range b {
				b[i] = byte(r.Intn(256))
			}
			return Predicate{f.Name, ops[r.Intn(len(ops))], b}
		}
		panic("unreachable")
	}

	for trial := 0; trial < 300; trial++ {
		np := 1 + r.Intn(3)
		preds := make([]Predicate, np)
		for i := range preds {
			preds[i] = randPred()
		}
		plan, err := Compile(s, preds)
		if err != nil {
			if strings.Contains(err.Error(), "contradictory") {
				continue // random draw produced mutually exclusive Eqs
			}
			t.Fatalf("compile %v: %v", preds, err)
		}
		got, err := plan.Run(context.Background(), d)
		if err != nil {
			t.Fatalf("run %v: %v", preds, err)
		}
		want := bruteForce(s, rows, preds)
		if len(got) != len(want) {
			t.Fatalf("trial %d preds %v: got %d rows, want %d (plan %s)", trial, preds, len(got), len(want), plan.Describe())
		}
		for i := range got {
			if !tupleEq(got[i], want[i]) {
				t.Fatalf("trial %d preds %v: row %d mismatch: %v vs %v", trial, preds, i, got[i], want[i])
			}
		}
	}
}

func TestPointPlanSingleRow(t *testing.T) {
	s := testSchema()
	r := rand.New(rand.NewSource(31))
	used := map[[2]uint64]bool{}
	rows := make([]Tuple, 200)
	for i := range rows {
		rows[i] = randTuple(r, used)
	}
	d := openDB(t)
	loadRows(t, d, s, rows)

	target := rows[100]
	plan, err := Compile(s, []Predicate{
		{Field: "tenant", Op: Eq, Value: target["tenant"]},
		{Field: "id", Op: Eq, Value: target["id"]},
	})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if plan.Describe() != "scan users tenant=%v id=%v point" {
		t.Logf("plan: %s", plan.Describe())
	}
	got, err := plan.Run(context.Background(), d)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("want 1 row, got %d", len(got))
	}
	if !tupleEq(got[0], target) {
		t.Fatalf("wrong row: %v", got[0])
	}
	// missing row returns empty, not error
	plan2, _ := Compile(s, []Predicate{
		{Field: "tenant", Op: Eq, Value: uint64(9)},
		{Field: "id", Op: Eq, Value: uint64(9)},
	})
	got2, err := plan2.Run(context.Background(), d)
	if err != nil {
		t.Fatalf("run2: %v", err)
	}
	if len(got2) != 0 {
		t.Fatalf("want empty, got %d", len(got2))
	}
}

func TestNegativeIntOrdering(t *testing.T) {
	s := Schema{Table: "t", Fields: []Field{
		{Name: "v", Type: Int64, InKey: true},
	}}
	vals := []int64{-5, -1, 0, 1, 5, -1 << 62, 1 << 62}
	sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
	var prev []byte
	for _, v := range vals {
		k, err := s.Key(Tuple{"v": v})
		if err != nil {
			t.Fatalf("Key: %v", err)
		}
		if prev != nil && bytes.Compare(k, prev) <= 0 {
			t.Fatalf("key not increasing at %d", v)
		}
		prev = k
	}
}

func TestMain(m *testing.M) {
	os.Exit(m.Run())
}

var _ = fmt.Sprintf

// Regression: a memtable holding many versions of one key used to
// break its flush (the sst writer rejects out-of-order keys). The
// flush must keep only the newest version per key.
func TestFlushOverwrites(t *testing.T) {
	s := testSchema()
	dir := filepath.Join(t.TempDir(), "data")
	d, err := faze.Open(faze.Options{Dir: dir, MemTableSize: 2048})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for i := 0; i < 500; i++ {
		tu := Tuple{"tenant": uint64(1), "id": uint64(7), "name": fmt.Sprintf("v%d", i), "score": int64(i), "blob": []byte{byte(i)}}
		k, _ := s.Key(tu)
		v, _ := s.Value(tu)
		if err := d.Put(k, v); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	d2, err := faze.Open(faze.Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer d2.Close()
	k, _ := s.Key(Tuple{"tenant": uint64(1), "id": uint64(7)})
	got, err := d2.Get(k)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	tu, err := s.Decode(k, got)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if tu["name"] != "v499" {
		t.Fatalf("want newest version v499, got %v", tu["name"])
	}
	ents, err := d2.Scan(nil, nil)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(ents) != 1 {
		t.Fatalf("want exactly 1 row after overwrites, got %d", len(ents))
	}
}
