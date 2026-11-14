package faze

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"time"

	"gitlab.com/emperormk01/faze/internal/core"
)

// Streams are faze's native answer to the append-heavy pattern that
// rewrites one growing record per session (the whole-blob trap): every
// turn is its own small record under the stream, the head is a single
// small record the caller rewrites at will, and the engine itself caps
// turns by count and age. The engine derives the record keys, so a
// caller cannot accidentally rewrite a session's history, and
// retention needs no configuration to be right.

// streamMarkerFile tells a later Open that this store holds stream
// records, so the sweeper walks for them even before this process
// writes its first stream record.
const streamMarkerFile = "faze.streams"

// noteStreamWrite marks the store as holding stream records: the
// sweeper turns on and a marker file tells later opens. Best-effort;
// the in-memory flag is what this process actually obeys.
func (d *DB) noteStreamWrite() {
	if d.streamSeen.Swap(true) {
		return
	}
	_ = os.WriteFile(filepath.Join(d.opts.Dir, streamMarkerFile), nil, 0o644)
}

// streamTag separates a stream's name from its records' keys in the
// keyspace. It is reserved: a key containing it lives in stream space
// and the stream sweeper may tombstone it. Append refuses a stream
// name containing it, so records written through this API are always
// safe from the sweeper.
const streamTag = "\xff\xffT"

// streamHeadSeq is the head record's suffix: stream name + tag + this
// 8-byte zero. Turn suffixes are real commit sequences, which start at
// 1, so 0 can only be a head.
const streamHeadSeq = uint64(0)

func streamHeadKey(key []byte) []byte {
	out := make([]byte, 0, len(key)+len(streamTag)+8)
	out = append(out, key...)
	out = append(out, streamTag...)
	return binary.BigEndian.AppendUint64(out, streamHeadSeq)
}

func streamTurnKey(key []byte, seq uint64) []byte {
	out := make([]byte, 0, len(key)+len(streamTag)+8)
	out = append(out, key...)
	out = append(out, streamTag...)
	return binary.BigEndian.AppendUint64(out, seq)
}

// streamSpace bounds a stream's records: [start, end) covers the head
// and every turn.
func streamSpace(key []byte) (start, end []byte) {
	start = make([]byte, 0, len(key)+len(streamTag))
	start = append(start, key...)
	start = append(start, streamTag...)
	return start, prefixEnd(start)
}

// streamRecordParts splits a keyspace key into its stream record. ok
// is false for anything that is not stream-shaped.
func streamRecordParts(key []byte) (name []byte, isHead bool, ok bool) {
	i := bytes.Index(key, []byte(streamTag))
	if i < 0 {
		return nil, false, false
	}
	rest := key[i+len(streamTag):]
	if len(rest) < 8 {
		return nil, false, false
	}
	if binary.BigEndian.Uint64(rest[:8]) == streamHeadSeq {
		return key[:i], true, true
	}
	return key[:i], false, true
}

func checkStreamName(key []byte) error {
	if len(key) == 0 {
		return errors.New("faze: stream name is empty")
	}
	if bytes.Contains(key, []byte(streamTag)) {
		return errors.New("faze: stream name contains the reserved stream tag (0xff 0xff 'T')")
	}
	return nil
}

// Append writes one turn record onto the stream named key. The engine
// derives the record's key (stream name, tag, commit sequence), so the
// caller never holds a record that grows with the stream: each turn is
// its own small record, ordered by the sequence it committed at.
// Retention is engine-side: Options.StreamTurns caps how many turns a
// stream keeps, Options.StreamMaxAge expires old ones, and the
// background sweeper tombstones whatever falls out.
func (d *DB) Append(key, value []byte) error {
	if d.closed.Load() {
		return ErrClosed
	}
	if err := checkStreamName(key); err != nil {
		return err
	}
	if len(value) == 0 {
		return errors.New("faze: empty turn record")
	}
	d.commitMu.Lock()
	seq := d.seq.Add(1)
	d.applying.Add(1) // the apply (d.commit below) runs outside the lock; Recover waits for it
	d.commitMu.Unlock()
	turnKey := streamTurnKey(key, seq)
	e := core.Entry{Key: turnKey, Seq: seq, Kind: core.KindPut}
	// Same ownership rule as Put: values the commit separates into the
	// value log pass through uncopied; inline values are owned here.
	if d.vlog != nil && int64(len(value)) >= d.opts.ValueLogThreshold {
		e.Value = value
	} else {
		e.Value = append([]byte(nil), value...)
	}
	if err := d.commit([]core.Entry{e}, seq); err != nil {
		d.applying.Add(-1)
		return err
	}
	d.applying.Add(-1)
	d.noteStreamWrite()
	return nil
}

// SetHead writes the stream's head record: the small current-state
// value a caller keeps beside a stream's turns. The head is one record
// under a derived key, so rewriting it never rewrites the turns, and
// it never expires: retention applies to turns only. An empty value
// deletes the head.
func (d *DB) SetHead(key, value []byte) error {
	if d.closed.Load() {
		return ErrClosed
	}
	if err := checkStreamName(key); err != nil {
		return err
	}
	if err := d.Put(streamHeadKey(key), value); err != nil {
		return err
	}
	d.noteStreamWrite()
	return nil
}

// Head returns the stream's head record, or ErrNotFound when the
// stream has no head yet.
func (d *DB) Head(key []byte) ([]byte, error) {
	if d.closed.Load() {
		return nil, ErrClosed
	}
	return d.Get(streamHeadKey(key))
}

// ReadTurns returns the stream's newest n turns in chronological order
// (oldest first); n <= 0 returns every turn retention still keeps.
// The returned values are copies.
func (d *DB) ReadTurns(key []byte, n int) ([][]byte, error) {
	if d.closed.Load() {
		return nil, ErrClosed
	}
	if err := checkStreamName(key); err != nil {
		return nil, err
	}
	start, end := streamSpace(key)
	it := d.NewIterator(start, end)
	defer it.Close()
	var turns [][]byte
	for it.Next() {
		e := it.Entry()
		if _, isHead, _ := streamRecordParts(e.Key); isHead {
			continue
		}
		turns = append(turns, append([]byte(nil), e.Value...))
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	if n > 0 && len(turns) > n {
		turns = turns[len(turns)-n:]
	}
	return turns, nil
}

// DeleteStream tombstones the stream's head and every turn and returns
// how many records it deleted.
func (d *DB) DeleteStream(key []byte) (int, error) {
	if d.closed.Load() {
		return 0, ErrClosed
	}
	if err := checkStreamName(key); err != nil {
		return 0, err
	}
	start, end := streamSpace(key)
	return d.DeleteRange(start, end)
}

// streamSweep enforces stream retention: one walk of the keyspace,
// records grouped by their stream, and every turn that is older than
// StreamMaxAge or beyond the StreamTurns cap tombstoned (the newest
// survive). Heads never expire.
func (d *DB) streamSweep() error {
	ageOn := d.opts.StreamMaxAge > 0
	capOn := d.opts.StreamTurns > 0
	if !ageOn && !capOn {
		return nil
	}
	type group struct {
		turns [][]byte
		times []int64
	}
	groups := map[string]*group{}
	now := time.Now().UnixNano()
	it := d.NewKeyIterator(nil, nil)
	defer it.Close()
	for it.Next() {
		e := it.Entry()
		name, isHead, ok := streamRecordParts(e.Key)
		if !ok || isHead {
			continue
		}
		g := groups[string(name)]
		if g == nil {
			g = &group{}
			groups[string(name)] = g
		}
		g.turns = append(g.turns, append([]byte(nil), e.Key...))
		g.times = append(g.times, e.WriteTime)
	}
	if err := it.Err(); err != nil {
		return err
	}
	if len(groups) == 0 {
		return nil
	}
	var expired [][]byte
	for _, g := range groups {
		var alive [][]byte
		for i, k := range g.turns {
			if ageOn && g.times[i] > 0 && now-g.times[i] > int64(d.opts.StreamMaxAge) {
				expired = append(expired, k)
				continue
			}
			alive = append(alive, k)
		}
		if capOn && len(alive) > d.opts.StreamTurns {
			// alive is ascending, so the head of the slice is the
			// oldest: those are the ones the cap drops.
			expired = append(expired, alive[:len(alive)-d.opts.StreamTurns]...)
		}
	}
	if len(expired) == 0 {
		return nil
	}
	n, err := d.deleteKeys(expired)
	d.logf("streams: expired %d turn(s), deleted %d", len(expired), n)
	return err
}
