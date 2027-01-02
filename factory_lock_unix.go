//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package fancysauce

import (
	"errors"
	"os"
	"syscall"
)

// Each os.Open owns an independent, close-on-exec file description. Lock
// the directory itself so there is no lock file to unlink or recreate.
func lockOwner(dir string) (*os.File, error) {
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		// Another owner may have removed an empty folder after ReadDir.
		info, statErr := f.Stat()
		current, pathErr := os.Lstat(dir)
		if statErr == nil && pathErr == nil && info.IsDir() && os.SameFile(info, current) {
			return f, nil
		}
		unlockOwner(f)
		return nil, os.ErrNotExist
	}
	f.Close()
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return nil, nil
	}
	return nil, err
}

// A forked child can still own a duplicate between fork and exec. Closing
// just our copy would keep the lock held until that child reaches exec.
func unlockOwner(f *os.File) {
	for syscall.Flock(int(f.Fd()), syscall.LOCK_UN) == syscall.EINTR {
	}
	f.Close()
}
