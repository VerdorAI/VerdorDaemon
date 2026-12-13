package importer

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestImportPathBoundaries(t *testing.T) {
	root := t.TempDir()
	for _, rel := range []string{".", " ", "sub/.."} {
		if got, err := resolveSafeSubdir(root, rel); err != nil || got != root {
			t.Errorf("directory %q: %q, %v", rel, got, err)
		}
	}
	for _, rel := range []string{"..", "../file", "..name", root} {
		if _, err := resolveSafeSubdir(root, rel); err == nil || !strings.HasPrefix(err.Error(), "relative path ") {
			t.Errorf("directory %q: %v", rel, err)
		}
		if _, err := resolveSafeSubfile(root, rel); err == nil || !strings.HasPrefix(err.Error(), "relative file ") {
			t.Errorf("file %q: %v", rel, err)
		}
	}
	if _, err := resolveSafeSubfile(root, "."); err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("directory as file: %v", err)
	}
}

func TestCopySingleFileMissingSource(t *testing.T) {
	root := t.TempDir()
	dst := filepath.Join(root, "child", "file")
	if err := copySingleFile(filepath.Join(root, "missing"), dst, 0o600); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing source: %v", err)
	}
	if entries, err := os.ReadDir(filepath.Dir(dst)); err != nil || len(entries) != 0 {
		t.Fatalf("expected empty destination directory: %v, %v", entries, err)
	}
}
