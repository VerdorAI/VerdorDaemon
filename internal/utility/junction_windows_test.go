//go:build windows

package utility

import (
	"fmt"
	"os"
	"testing"

	"golang.org/x/sys/windows"
)

func TestWindowsNotExist(t *testing.T) {
	for _, err := range []error{os.ErrNotExist, windows.ERROR_FILE_NOT_FOUND, windows.ERROR_PATH_NOT_FOUND} {
		if !IsWindowsNotExist(fmt.Errorf("stat: %w", err)) {
			t.Errorf("missed %v", err)
		}
	}
	for _, err := range []error{nil, windows.ERROR_ACCESS_DENIED, windows.ERROR_ALREADY_EXISTS} {
		if IsWindowsNotExist(err) {
			t.Errorf("misclassified %v", err)
		}
	}
}

func TestWindowsLinkFailures(t *testing.T) {
	dir := t.TempDir()
	ptr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := SetReparsePointOnPath(ptr, nil); err == nil {
		t.Fatal("accepted empty reparse buffer")
	}
	if err := CreateWindowsSymlink(dir, dir); err == nil {
		t.Fatal("overwrote existing directory")
	}
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		t.Fatalf("directory not preserved: %v, %v", info, err)
	}
}
