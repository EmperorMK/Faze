// Package core defines the shared types used across the storage engine.
package core

import (
	"encoding/binary"
	"fmt"
)

// Kind of an entry: a normal put or a deletion marker (tombstone).
const (
	KindPut   byte = 1
	KindTomb  byte = 2
	// KindVPut is a put whose value lives in the value log: Value
	// carries the 16-byte pointer (core.VLogPtr), never user data. The
	// engine writes KindVPut only when Options.ValueLogThreshold
	// separates a value; entries decoded from pre-vlog files are never
	// KindVPut.
	KindVPut byte = 3
)

// Entry is one versioned key/value record.
// Seq is the monotonically increasing sequence number assigned at commit
// time; a key at seq S is visible to reads at snapshot >= S.
type Entry struct {
	Key   []byte
	Value []byte
	Seq   uint64
	Kind  byte
	// WriteTime is the entry's write time as unix nanoseconds.
	// Zero means unknown: entries read from pre-v4 SST or WAL files
	// have no recorded time and are never age-expired.
	WriteTime int64
}

// VLogPtr locates a value in the value log: file id, payload offset in
// that file, and the plaintext value length.
type VLogPtr struct {
	FID uint32
	Off uint64
	Len uint32
}

// EncodeVPtr packs a pointer into the 16-byte envelope a KindVPut entry
// carries in Value.
func EncodeVPtr(p VLogPtr) []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint32(b[0:4], p.FID)
	binary.LittleEndian.PutUint64(b[4:12], p.Off)
	binary.LittleEndian.PutUint32(b[12:16], p.Len)
	return b
}

// ParseVPtr unpacks the envelope. The caller checks len(v) == 16.
func ParseVPtr(v []byte) VLogPtr {
	return VLogPtr{
		FID: binary.LittleEndian.Uint32(v[0:4]),
		Off: binary.LittleEndian.Uint64(v[4:12]),
		Len: binary.LittleEndian.Uint32(v[12:16]),
	}
}

// Kind returns the entry kind as a string for debugging.
func (e Entry) String() string {
	return fmt.Sprintf("{key=%s seq=%d kind=%d len=%d}", e.Key, e.Seq, e.Kind, len(e.Value))
}

// IsTomb reports whether the entry deletes its key.
func (e Entry) IsTomb() bool { return e.Kind == KindTomb }

// Compare orders entries by (key asc, seq desc): for one key the newest
// version sorts first. This is the LSM ordering everywhere.
func Compare(a, b Entry) int {
	if c := a.CompareKey(b.Key); c != 0 {
		return c
	}
	if a.Seq > b.Seq {
		return -1
	}
	if a.Seq < b.Seq {
		return 1
	}
	return 0
}

// CompareKey compares only the user key (bytes.Compare).
func (e Entry) CompareKey(other []byte) int {
	n := min(len(e.Key), len(other))
	for i := 0; i < n; i++ {
		if e.Key[i] != other[i] {
			if e.Key[i] < other[i] {
				return -1
			}
			return 1
		}
	}
	return len(e.Key) - len(other)
}

// Iterator walks entries in Compare order (key asc, seq desc).
type Iterator interface {
	// Next advances the iterator; returns false when exhausted or on error.
	Next() bool
	// Valid reports whether the iterator points at an entry.
	Valid() bool
	// Entry returns the current entry. Only valid when Valid() is true.
	Entry() Entry
	// Err returns any error encountered during iteration.
	Err() error
	Close()
}

// SeekGE positions the iterator at the first entry with key >= target and
// seq <= at, if the underlying storage supports it. Optional capability.
type Seeker interface {
	SeekGE(key []byte, at uint64) bool
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
