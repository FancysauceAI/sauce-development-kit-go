//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package fancysauce

import "os"

// Keep normal outbox delivery on platforms without directory locks.
func lockOwner(string) (*os.File, error) { return nil, os.ErrInvalid }

func unlockOwner(f *os.File) { f.Close() }
