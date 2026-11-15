package sst

import (
	"fmt"

	"gitlab.com/emperormk01/faze/internal/encrypt"
)

// VerifyFile checks one table end to end: footer, index, every data
// block's CRC, and the bloom filter when present. It returns the first
// integrity failure (with the block number) or nil when the file is
// sound. Read-only; run it on a quiescent database.
func VerifyFile(path string, cfg *encrypt.Config) error {
	r, err := Open(path, cfg, 0)
	if err != nil {
		return err
	}
	defer r.Close()
	n := len(r.index)
	for i := 0; i < n; i++ {
		// Read through, never cache: verifying a whole file must not
		// evict a live reader's working set.
		ie := r.index[i]
		if _, err := readChecksummed(r.f, ie.offset, r.fc, encrypt.BlockData); err != nil {
			return fmt.Errorf("sst: %s block %d/%d: %w", path, i, n, err)
		}
	}
	if r.bloomLen > 0 {
		if _, err := readChecksummed(r.f, r.bloomOff, r.fc, encrypt.BlockBloom); err != nil {
			return fmt.Errorf("sst: %s bloom: %w", path, err)
		}
	}
	return nil
}
