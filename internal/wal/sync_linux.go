//go:build linux

package wal

import (
	"os"
	"syscall"
)

// fdatasync flushes file data without the inode metadata, the cheaper
// durability barrier Linux provides.
func fdatasync(f *os.File) error {
	return syscall.Fdatasync(int(f.Fd()))
}
