//go:build !linux && !darwin

package wal

import "os"

// fdatasync falls back to the portable fsync.
func fdatasync(f *os.File) error {
	return f.Sync()
}
