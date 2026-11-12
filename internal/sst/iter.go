package sst

import (
	"errors"

	"gitlab.com/emperormk01/faze/internal/core"
)

// BlockIter walks one SST file block by block. It is a core.Iterator
// over every version in the file, in file order.
type BlockIter struct {
	r        *Reader
	blockIdx int
	buf      []byte
	pos      int
	cur      core.Entry
	keyBuf   []byte // reused decode buffers; cur aliases them
	valBuf   []byte
	valid    bool
	err      error
}

// Next advances to the next entry, crossing block boundaries.
func (it *BlockIter) Next() bool {
	if it.err != nil || it.blockIdx >= len(it.r.index) {
		it.valid = false
		return false
	}
	if it.buf == nil {
		b, err := it.r.Block(it.blockIdx)
		if err != nil {
			it.err, it.valid = err, false
			return false
		}
		it.buf, it.pos = b, 0
	}
	for {
		if it.pos >= len(it.buf) {
			it.blockIdx++
			if it.blockIdx >= len(it.r.index) {
				it.valid = false
				return false
			}
			b, err := it.r.Block(it.blockIdx)
			if err != nil {
				it.err, it.valid = err, false
				return false
			}
			it.buf, it.pos = b, 0
			continue
		}
		e, n := decodeEntry(it.buf[it.pos:], it.r.ver >= 4)
		if n <= 0 {
			it.err, it.valid = errors.New("sst: bad block decode"), false
			return false
		}
		it.pos += n
		it.cur, it.valid = e, true
		return true
	}
}

// Valid reports whether a current entry exists.
func (it *BlockIter) Valid() bool { return it.valid }

// Entry returns the current entry.
func (it *BlockIter) Entry() core.Entry { return it.cur }

// Err returns any iteration error.
func (it *BlockIter) Err() error { return it.err }

// Close closes nothing (the reader is shared).
func (it *BlockIter) Close() {}

// LastKey returns the file's final key (used for range overlap checks).
func (r *Reader) LastKey() []byte {
	if len(r.index) == 0 {
		return nil
	}
	return r.index[len(r.index)-1].lastKey
}

// NumBlocks returns the number of data blocks (0 for an empty file).
func (r *Reader) NumBlocks() int { return len(r.index) }
