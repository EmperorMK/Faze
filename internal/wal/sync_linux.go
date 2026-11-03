//go:build linux

package wal

import "syscall"

// fdatasync flushes file data without the inode metadata, the cheaper
// durability barrier Linux provides.
func fdatasync(f fileHandle) error {
	return syscall.Fdatasync(int(f.Fd()))
}
