//go:build !linux && !darwin

package wal

// fdatasync falls back to the portable fsync.
func fdatasync(f fileHandle) error {
	return f.Sync()
}
