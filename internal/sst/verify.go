package sst

import "fmt"

// VerifyFile checks one table end to end: footer, index, every data
// block's CRC, and the bloom filter when present. It returns the first
// integrity failure (with the block number) or nil when the file is
// sound. Read-only; run it on a quiescent database.
func VerifyFile(path string) error {
	r, err := Open(path)
	if err != nil {
		return err
	}
	defer r.Close()
	n := len(r.index)
	for i := 0; i < n; i++ {
		if _, err := r.Block(i); err != nil {
			return fmt.Errorf("sst: %s block %d/%d: %w", path, i, n, err)
		}
	}
	if r.bloomLen > 0 {
		if _, err := checksummedFrom(r.mm, r.bloomOff); err != nil {
			return fmt.Errorf("sst: %s bloom: %w", path, err)
		}
	}
	return nil
}
