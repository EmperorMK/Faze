package core

import "errors"

// ErrCorrupt marks data that failed its integrity checks. Every layer
// wraps it, so callers can branch with errors.Is regardless of where a
// read failed.
var ErrCorrupt = errors.New("corrupt data")

// ErrFormat marks data written by a flint format version this build
// does not support (forward incompatibility).
var ErrFormat = errors.New("data format not supported by this build")
