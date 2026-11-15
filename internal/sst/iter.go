package sst

import (
	"errors"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/encrypt"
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
	uncached bool   // stream without caching: misses read into the buffers below
	bufA     []byte // uncached double buffer; flips on every uncached miss
	bufB     []byte
	flip     bool
	err      error
}

// loadBlock fetches block i. The cached path goes through Reader.Block
// as before. The uncached path uses an already-cached copy when one
// exists and reads into the double buffer on a miss, never inserting:
// on every miss it alternates buffers so a merge step's copy of the
// previous block's bytes survives one more Next().
func (it *BlockIter) loadBlock(i int) error {
	if !it.uncached {
		b, err := it.r.Block(i)
		if err != nil {
			return err
		}
		it.buf, it.pos = b, 0
		return nil
	}
	if b, ok := it.r.cachedBlock(i); ok {
		it.buf, it.pos = b, 0
		return nil
	}
	it.flip = !it.flip
	dst := it.bufA
	if it.flip {
		dst = it.bufB
	}
	ie := it.r.index[i]
	b, err := readChecksummedInto(it.r.f, ie.offset, it.r.fc, encrypt.BlockData, dst)
	if err != nil {
		return err
	}
	if it.flip {
		it.bufB = b
	} else {
		it.bufA = b
	}
	it.buf, it.pos = b, 0
	return nil
}

// Next advances to the next entry, crossing block boundaries.
func (it *BlockIter) Next() bool {
	if it.err != nil || it.blockIdx >= len(it.r.index) {
		it.valid = false
		return false
	}
	if it.buf == nil {
		if err := it.loadBlock(it.blockIdx); err != nil {
			it.err, it.valid = err, false
			return false
		}
	}
	for {
		if it.pos >= len(it.buf) {
			it.blockIdx++
			if it.blockIdx >= len(it.r.index) {
				it.valid = false
				return false
			}
			if err := it.loadBlock(it.blockIdx); err != nil {
				it.err, it.valid = err, false
				return false
			}
			continue
		}
		e, n := decodeEntryBorrowed(it.buf[it.pos:], it.r.ver >= 4)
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
