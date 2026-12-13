package utility

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestIsPathWithinBase(t *testing.T) {
	base := t.TempDir()
	for _, tc := range []struct {
		path string
		want bool
	}{
		{base, true},
		{filepath.Join(base, "..name", "文件"), true},
		{filepath.Dir(base), false},
		{base + "-other", false},
		{"relative", false},
		{filepath.Join(base, `..\outside`), runtime.GOOS != "windows"},
	} {
		if got := IsPathWithinBase(tc.path, base); got != tc.want {
			t.Errorf("candidate %q: got %v, want %v", tc.path, got, tc.want)
		}
	}
}

func TestIsRegularFileNoSymlink(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if ok, err := IsRegularFileNoSymlink(file); !ok || err != nil {
		t.Fatalf("file: %v, %v", ok, err)
	}
	if ok, err := IsRegularFileNoSymlink(dir); ok || err != nil {
		t.Fatalf("directory: %v, %v", ok, err)
	}
	if ok, err := IsRegularFileNoSymlink(file + ".missing"); ok || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing: %v, %v", ok, err)
	}
	link := file + ".link"
	if err := os.Symlink(file, link); err != nil {
		if runtime.GOOS == "windows" {
			t.Skip(err)
		}
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if ok, err := IsRegularFileNoSymlink(link); ok || err != nil {
			t.Fatalf("link (dangling=%v): %v, %v", i == 1, ok, err)
		}
		if i == 0 {
			if err := os.Remove(file); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestReplaceWithPrivateTemp(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "target")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ReplaceWithPrivateTemp(dir, ".test-*", path, []byte("new")); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o", info.Mode().Perm())
	}
	if err := ReplaceWithPrivateTemp(dir, ".test-*", dir, nil); err == nil {
		t.Fatal("rename over directory succeeded")
	}
	if err := ReplaceWithPrivateTemp(filepath.Join(dir, "absent"), ".test-*", path, nil); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("create error = %v", err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
		t.Fatalf("unexpected entries: %v, %v", entries, err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "new" {
		t.Fatalf("target = %q, %v", data, err)
	}
}

type failingDestination struct {
	writeErr error
	closes   int
}

func (d *failingDestination) Write(p []byte) (int, error) {
	if d.writeErr != nil {
		return 0, d.writeErr
	}
	return len(p), nil
}

func (d *failingDestination) Close() error {
	d.closes++
	return io.ErrClosedPipe
}

func TestCopyAndCloseErrors(t *testing.T) {
	for _, writeErr := range []error{nil, io.ErrShortWrite} {
		dst := &failingDestination{writeErr: writeErr}
		copyErr, closeErr := CopyAndClose(dst, strings.NewReader("data"))
		if copyErr != writeErr || closeErr != io.ErrClosedPipe || dst.closes != 1 {
			t.Fatalf("writeErr=%v: got %v, %v, closes=%d", writeErr, copyErr, closeErr, dst.closes)
		}
	}
}
