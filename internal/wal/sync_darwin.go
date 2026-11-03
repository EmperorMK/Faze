//go:build darwin

package wal

import (
	"os"
	"syscall"
)

// fdatasync maps to macOS's F_FULLFSYNC fcntl, the only call macOS
// documents as flushing to stable storage; a plain fsync is not
// guaranteed to reach the platter on APFS/HFS+.
func fdatasync(f *os.File) error {
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_FULLFSYNC, 0)
	if errno != 0 {
		return errno
	}
	return nil
}
