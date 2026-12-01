//go:build windows

package transport

import (
	"errors"
	"os"
)

type fileIdentity struct {
	path string
	size int64
}

func readFileIdentity(path string) (fileIdentity, bool) {
	info, err := os.Lstat(path)
	if err != nil {
		return fileIdentity{}, false
	}
	return fileIdentity{path: path, size: info.Size()}, true
}

func isDeadSocketDialError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, os.ErrNotExist)
}
