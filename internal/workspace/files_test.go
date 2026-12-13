package workspace

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestCheckpointPrivateFileBoundaries(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "child", "private")
	if err := ensurePrivateDir0700(dir); err != nil {
		t.Fatal(err)
	}
	checkMode := func(path string, want os.FileMode) {
		t.Helper()
		info, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != want {
			t.Fatalf("%q: got %o, want %o", path, info.Mode().Perm(), want)
		}
	}
	checkMode(dir, 0o700)
	src, dst := filepath.Join(root, "index"), filepath.Join(dir, "index")
	if err := copyFileIfPresent0600(src, dst); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected destination: %v", err)
	}
	if err := os.WriteFile(src, []byte("index"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := copyFileIfPresent0600(src, dst); err != nil {
		t.Fatal(err)
	}
	checkMode(dst, 0o600)
	if err := copyFileIfPresent0600(src, filepath.Join(root, "absent", "index")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing parent: %v", err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(src, link); err != nil {
		if runtime.GOOS == "windows" {
			t.Skip(err)
		}
		t.Fatal(err)
	}
	if err := copyFileIfPresent0600(link, dst); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("symlink source: %v", err)
	}
	if err := ensurePrivateDir0700(link); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("symlink directory: %v", err)
	}
	if data, err := os.ReadFile(dst); err != nil || string(data) != "index" {
		t.Fatalf("destination: %q, %v", data, err)
	}
}
