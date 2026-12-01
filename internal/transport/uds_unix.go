//go:build unix

package transport

import (
	"errors"
	"os"
	"syscall"
)

type fileIdentity struct {
	dev uint64
	ino uint64
}

func readFileIdentity(path string) (fileIdentity, bool) {
	info, err := os.Lstat(path)
	if err != nil {
		return fileIdentity{}, false
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fileIdentity{}, false
	}
	return fileIdentity{
		dev: uint64(st.Dev),
		ino: uint64(st.Ino),
	}, true
}

// isDeadSocketDialError returns true only when dial failure proves no live
// daemon is accepting connections on the socket path (ECONNREFUSED or ENOENT).
// EPERM / ETIMEDOUT / unknown errors are treated conservatively as live/unknown.
func isDeadSocketDialError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ENOENT) ||
		errors.Is(err, os.ErrNotExist)
}
