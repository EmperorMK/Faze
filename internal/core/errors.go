package core

import "errors"

// ErrCorrupt marks data that failed its integrity checks. Every layer
// wraps it, so callers can branch with errors.Is regardless of where a
// read failed.
var ErrCorrupt = errors.New("corrupt data")
