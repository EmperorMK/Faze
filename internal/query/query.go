// Package query is a thin compiled-query layer over flint's kv
// primitives. It does not touch the engine's hot path: a schema maps
// rows onto key prefixes (the sorted key order is the index), a
// compiled plan turns predicates into one seek range plus a residual
// filter, and Run is a single ScanContext over that range.
//
// The design rule is the composite-index rule: predicates on leading
// key fields become the scan bounds; the first key field with a range
// predicate bounds the scan; everything after that point is checked in
// memory. A lookup by full key compiles to a one-key range, which is
// why it costs what a point Get costs.
package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sort"

	"gitlab.com/emperormk01/flint/internal/core"
	"gitlab.com/emperormk01/flint/internal/db"
)

// FieldType enumerates the field encodings the layer supports.
type FieldType int

const (
	Uint64 FieldType = iota
	Int64
	String
	Bytes
)

// Field is one column. Key fields are encoded into the row key in
// declaration order; the rest live in the value blob.
type Field struct {
	Name  string
	Type  FieldType
	InKey bool
}

// Schema describes one table.
type Schema struct {
	Table  string
	Fields []Field
}

// Tuple is one row: field name to value. Uint64/Int64 fields carry
// uint64/int64, String carries string, Bytes carries []byte.
type Tuple map[string]any

// Op is a comparison operator. Ne is residual-only.
type Op int

const (
	Eq Op = iota
	Lt
	Le
	Gt
	Ge
	Ne
)

// Predicate is one filter term.
type Predicate struct {
	Field string
	Op    Op
	Value any
}

var terminator = byte(0x00)

func (s Schema) field(name string) (Field, bool) {
	for _, f := range s.Fields {
		if f.Name == name {
			return f, true
		}
	}
	return Field{}, false
}

func (s Schema) keyFields() []Field {
	var out []Field
	for _, f := range s.Fields {
		if f.InKey {
			out = append(out, f)
		}
	}
	return out
}

func (s Schema) tablePrefix() []byte {
	return append([]byte(s.Table), terminator)
}

// appendField encodes one field value in order-preserving form.
func appendField(dst []byte, f Field, v any) ([]byte, error) {
	switch f.Type {
	case Uint64:
		x, ok := v.(uint64)
		if !ok {
			return nil, fmt.Errorf("query: field %s wants uint64", f.Name)
		}
		return binary.BigEndian.AppendUint64(dst, x), nil
	case Int64:
		x, ok := v.(int64)
		if !ok {
			return nil, fmt.Errorf("query: field %s wants int64", f.Name)
		}
		return binary.BigEndian.AppendUint64(dst, uint64(x)^(1<<63)), nil
	case String:
		x, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("query: field %s wants string", f.Name)
		}
		if bytes.IndexByte([]byte(x), terminator) >= 0 {
			return nil, fmt.Errorf("query: field %s: NUL not allowed in key strings", f.Name)
		}
		return append(append(dst, x...), terminator), nil
	case Bytes:
		x, ok := v.([]byte)
		if !ok {
			return nil, fmt.Errorf("query: field %s wants []byte", f.Name)
		}
		if bytes.IndexByte(x, terminator) >= 0 {
			return nil, fmt.Errorf("query: field %s: NUL not allowed in key bytes", f.Name)
		}
		return append(append(dst, x...), terminator), nil
	}
	return nil, fmt.Errorf("query: unknown field type %d", f.Type)
}

// appendValueField encodes a non-key field into the value blob.
func appendValueField(dst []byte, f Field, v any) ([]byte, error) {
	switch f.Type {
	case Uint64, Int64:
		return appendField(dst, f, v)
	case String:
		x, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("query: field %s wants string", f.Name)
		}
		dst = binary.AppendUvarint(dst, uint64(len(x)))
		return append(dst, x...), nil
	case Bytes:
		x, ok := v.([]byte)
		if !ok {
			return nil, fmt.Errorf("query: field %s wants []byte", f.Name)
		}
		dst = binary.AppendUvarint(dst, uint64(len(x)))
		return append(dst, x...), nil
	}
	return nil, fmt.Errorf("query: unknown field type %d", f.Type)
}

// Key encodes the full row key for a tuple.
func (s Schema) Key(t Tuple) ([]byte, error) {
	dst := s.tablePrefix()
	for _, f := range s.keyFields() {
		v, ok := t[f.Name]
		if !ok {
			return nil, fmt.Errorf("query: missing key field %s", f.Name)
		}
		var err error
		if dst, err = appendField(dst, f, v); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

// Value encodes the value blob for a tuple (non-key fields only).
func (s Schema) Value(t Tuple) ([]byte, error) {
	var dst []byte
	for _, f := range s.Fields {
		if f.InKey {
			continue
		}
		v, ok := t[f.Name]
		if !ok {
			return nil, fmt.Errorf("query: missing field %s", f.Name)
		}
		var err error
		if dst, err = appendValueField(dst, f, v); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

// DecodeKey decodes a row key back into its key fields.
func (s Schema) DecodeKey(key []byte) (Tuple, error) {
	pref := s.tablePrefix()
	if !bytes.HasPrefix(key, pref) {
		return nil, core.ErrCorrupt
	}
	body := key[len(pref):]
	t := Tuple{}
	for _, f := range s.keyFields() {
		switch f.Type {
		case Uint64:
			if len(body) < 8 {
				return nil, core.ErrCorrupt
			}
			t[f.Name] = binary.BigEndian.Uint64(body)
			body = body[8:]
		case Int64:
			if len(body) < 8 {
				return nil, core.ErrCorrupt
			}
			t[f.Name] = int64(binary.BigEndian.Uint64(body) ^ (1 << 63))
			body = body[8:]
		case String, Bytes:
			i := bytes.IndexByte(body, terminator)
			if i < 0 {
				return nil, core.ErrCorrupt
			}
			if f.Type == String {
				t[f.Name] = string(body[:i])
			} else {
				t[f.Name] = append([]byte(nil), body[:i]...)
			}
			body = body[i+1:]
		}
	}
	return t, nil
}

// Decode decodes a full row (key and value) into a Tuple.
func (s Schema) Decode(key, value []byte) (Tuple, error) {
	t, err := s.DecodeKey(key)
	if err != nil {
		return nil, err
	}
	for _, f := range s.Fields {
		if f.InKey {
			continue
		}
		switch f.Type {
		case Uint64:
			if len(value) < 8 {
				return nil, core.ErrCorrupt
			}
			t[f.Name] = binary.BigEndian.Uint64(value)
			value = value[8:]
		case Int64:
			if len(value) < 8 {
				return nil, core.ErrCorrupt
			}
			t[f.Name] = int64(binary.BigEndian.Uint64(value) ^ (1 << 63))
			value = value[8:]
		case String, Bytes:
			n, m := binary.Uvarint(value)
			if m <= 0 || uint64(len(value)-m) < n {
				return nil, core.ErrCorrupt
			}
			raw := value[m : m+int(n)]
			if f.Type == String {
				t[f.Name] = string(raw)
			} else {
				t[f.Name] = append([]byte(nil), raw...)
			}
			value = value[m+int(n):]
		}
	}
	return t, nil
}

// Plan is a compiled query: one seek range plus a residual filter.
type Plan struct {
	schema  Schema
	start   []byte
	endExcl []byte // exclusive upper bound; nil = unbounded
	resid   []Predicate
	descr   string
	point   bool // every key field pinned: an exact-key lookup
}

// Describe renders the plan's shape (bounds and residual terms).
func (p *Plan) Describe() string { return p.descr }

// successor returns the smallest byte string strictly greater than
// every extension of p, or nil when p is all 0xFF.
func successor(p []byte) []byte {
	out := append([]byte(nil), p...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xFF {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

func checkType(f Field, v any) error {
	switch f.Type {
	case Uint64:
		if _, ok := v.(uint64); !ok {
			return fmt.Errorf("query: field %s wants uint64", f.Name)
		}
	case Int64:
		if _, ok := v.(int64); !ok {
			return fmt.Errorf("query: field %s wants int64", f.Name)
		}
	case String:
		if _, ok := v.(string); !ok {
			return fmt.Errorf("query: field %s wants string", f.Name)
		}
	case Bytes:
		if _, ok := v.([]byte); !ok {
			return fmt.Errorf("query: field %s wants []byte", f.Name)
		}
	}
	return nil
}

func evalPred(t Tuple, p Predicate) bool {
	v, ok := t[p.Field]
	if !ok {
		return false
	}
	switch pv := p.Value.(type) {
	case uint64:
		x, ok := v.(uint64)
		return ok && cmpOp(p.Op, x, pv)
	case int64:
		x, ok := v.(int64)
		return ok && cmpOp(p.Op, x, pv)
	case string:
		x, ok := v.(string)
		return ok && cmpString(p.Op, x, pv)
	case []byte:
		x, ok := v.([]byte)
		if !ok {
			return false
		}
		switch p.Op {
		case Eq:
			return bytes.Equal(x, pv)
		case Ne:
			return !bytes.Equal(x, pv)
		}
		return cmpBytes(p.Op, x, pv)
	}
	return false
}

func cmpBytes(op Op, a, b []byte) bool {
	c := bytes.Compare(a, b)
	switch op {
	case Lt:
		return c < 0
	case Le:
		return c <= 0
	case Gt:
		return c > 0
	case Ge:
		return c >= 0
	}
	return false
}

func cmpOp[T uint64 | int64](op Op, a, b T) bool {
	switch op {
	case Eq:
		return a == b
	case Lt:
		return a < b
	case Le:
		return a <= b
	case Gt:
		return a > b
	case Ge:
		return a >= b
	case Ne:
		return a != b
	}
	return false
}

func cmpString(op Op, a, b string) bool {
	switch op {
	case Eq:
		return a == b
	case Lt:
		return a < b
	case Le:
		return a <= b
	case Gt:
		return a > b
	case Ge:
		return a >= b
	case Ne:
		return a != b
	}
	return false
}

// sameValue compares two predicate values, treating []byte specially
// (== on slices compares headers, not contents).
func sameValue(a, b any) bool {
	ab, aok := a.([]byte)
	bb, bok := b.([]byte)
	if aok || bok {
		return aok && bok && bytes.Equal(ab, bb)
	}
	return a == b
}

// Compile turns predicates into a plan. The composite-index rule
// applies: leading key-field equalities extend the seek prefix, the
// first non-equality key field may bound the scan by range, and every
// predicate after that point runs in memory.
func Compile(s Schema, preds []Predicate) (*Plan, error) {
	if bytes.IndexByte([]byte(s.Table), terminator) >= 0 {
		return nil, fmt.Errorf("query: table name may not contain NUL")
	}
	byName := map[string][]Predicate{}
	for _, p := range preds {
		f, ok := s.field(p.Field)
		if !ok {
			return nil, fmt.Errorf("query: unknown field %s", p.Field)
		}
		if err := checkType(f, p.Value); err != nil {
			return nil, err
		}
		for _, q := range byName[p.Field] {
			if q.Op == Eq && p.Op == Eq && !sameValue(q.Value, p.Value) {
				return nil, fmt.Errorf("query: contradictory equalities on %s", p.Field)
			}
		}
		byName[p.Field] = append(byName[p.Field], p)
	}

	prefix := s.tablePrefix()
	var start, endExcl []byte
	var resid []Predicate
	descr := "scan " + s.Table

	kf := s.keyFields()
	bounded := false
	point := false
	for _, f := range kf {
		ps := byName[f.Name]
		eqIdx := -1
		for j, p := range ps {
			if p.Op == Eq {
				eqIdx = j
				break
			}
		}
		if eqIdx >= 0 && !bounded {
			var err error
			prefix, err = appendField(prefix, f, ps[eqIdx].Value)
			if err != nil {
				return nil, err
			}
			descr += fmt.Sprintf(" %s=%v", f.Name, ps[eqIdx].Value)
			continue
		}
		if !bounded {
			bounded = true
			var lo, hi []byte // lo inclusive bytes; hi a raw bound
			hasLo, hasHi := false, false
			var loV, hiV uint64
			for _, p := range ps {
				switch p.Op {
				case Ge, Gt, Le, Lt:
					switch f.Type {
					case Uint64:
						v := p.Value.(uint64)
						switch p.Op {
						case Ge:
							loV, hasLo = v, true
						case Gt:
							if v == ^uint64(0) {
								continue
							}
							loV, hasLo = v+1, true
						case Le:
							hiV, hasHi = v, true
						case Lt:
							if v == 0 {
								continue
							}
							hiV, hasHi = v-1, true
						}
					case Int64:
						v := uint64(p.Value.(int64))
						switch p.Op {
						case Ge:
							loV, hasLo = v, true
						case Gt:
							if v == ^uint64(0) {
								continue
							}
							loV, hasLo = v+1, true
						case Le:
							hiV, hasHi = v, true
						case Lt:
							if p.Value.(int64) == -1<<63 {
								continue
							}
							hiV, hasHi = v-1, true
						}
					case String, Bytes:
						var b []byte
						if f.Type == String {
							b = []byte(p.Value.(string))
						} else {
							b = p.Value.([]byte)
						}
						switch p.Op {
						case Ge, Gt:
							lo = append(append([]byte{}, b...), terminator)
							hasLo = true
						case Le, Lt:
							hi = append(append([]byte{}, b...), terminator)
							hasHi = true
						}
					}
				}
			}
			switch f.Type {
			case Uint64, Int64:
				if hasLo {
					start = binary.BigEndian.AppendUint64(append([]byte{}, prefix...), loV)
				}
				if hasHi {
					var ek []byte
					if f.Type == Int64 {
						ek = binary.BigEndian.AppendUint64(append([]byte{}, prefix...), uint64(int64(hiV))^(1<<63))
					} else {
						ek = binary.BigEndian.AppendUint64(append([]byte{}, prefix...), hiV)
					}
					endExcl = successor(ek)
				}
			case String, Bytes:
				if hasLo {
					start = append(append([]byte{}, prefix...), lo...)
				}
				if hasHi {
					endExcl = successor(append(append([]byte{}, prefix...), hi...))
				}
			}
			if hasLo {
				descr += fmt.Sprintf(" lo[%s]", f.Name)
			}
			if hasHi {
				descr += fmt.Sprintf(" hi[%s]", f.Name)
			}
			if !hasLo && !hasHi {
				endExcl = successor(prefix)
				descr += " prefix-scan"
			}
			// a string hi bound over-includes nothing: enc(v)=v+\x00 is
			// the max key with field <= v for Le, and Lt's residual
			// check drops field==v. Integer bounds are exact but the
			// residual re-check is cheap and keeps Compile simple.
		}
		resid = append(resid, ps...)
	}
	if !bounded {
		// every key field pinned by equality: exact-key lookup
		endExcl = successor(prefix)
		descr += " point"
		point = true
	}
	if start == nil {
		start = prefix
	}
	if endExcl == nil {
		descr += " ..unbounded"
	}
	for _, f := range s.Fields {
		if f.InKey {
			continue
		}
		resid = append(resid, byName[f.Name]...)
	}
	sort.SliceStable(resid, func(i, j int) bool { return resid[i].Field < resid[j].Field })
	if len(resid) > 0 {
		descr += fmt.Sprintf(" filter[%d]", len(resid))
	}
	return &Plan{schema: s, start: start, endExcl: endExcl, resid: resid, descr: descr, point: point}, nil
}

// Run executes the plan as one ScanContext over its seek range and
// filters the residue in memory. Rows come back in key order.
func (p *Plan) Run(ctx context.Context, d *db.DB) ([]Tuple, error) {
	// A plan with every key field pinned is one exact key: serve it
	// with a point Get instead of spinning up a scan. Same answer,
	// same cost as the engine's own Get.
	if p.point && len(p.resid) == 0 {
		v, err := d.Get(p.start)
		if err == db.ErrNotFound {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		t, err := p.schema.Decode(p.start, v)
		if err != nil {
			return nil, err
		}
		return []Tuple{t}, nil
	}
	ents, err := d.ScanContext(ctx, p.start, p.endExcl)
	if err != nil {
		return nil, err
	}
	out := make([]Tuple, 0, len(ents))
	for _, e := range ents {
		if p.endExcl != nil && bytes.Compare(e.Key, p.endExcl) >= 0 {
			break
		}
		t, err := p.schema.Decode(e.Key, e.Value)
		if err != nil {
			return nil, err
		}
		keep := true
		for _, pr := range p.resid {
			if !evalPred(t, pr) {
				keep = false
				break
			}
		}
		if keep {
			out = append(out, t)
		}
	}
	return out, nil
}
