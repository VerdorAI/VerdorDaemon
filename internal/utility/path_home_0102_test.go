package utility

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolveCanonicalHomeDir(t *testing.T) {
	realDir := t.TempDir()
	canonicalReal, err := filepath.EvalSymlinks(realDir)
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	canonicalReal = filepath.Clean(canonicalReal)

	linkParent := t.TempDir()
	linkDir := filepath.Join(linkParent, "home-link")
	if err := os.Symlink(canonicalReal, linkDir); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	if got := ResolveCanonicalHomeDir(linkDir); got != canonicalReal {
		t.Fatalf("symlink override: got %q, want %q", got, canonicalReal)
	}
	if got := ResolveCanonicalHomeDir("  " + canonicalReal + "  "); got != canonicalReal {
		t.Fatalf("trimmed override: got %q, want %q", got, canonicalReal)
	}
	if got := ResolveCanonicalHomeDir("relative/home"); got != "" {
		t.Fatalf("relative path should return empty, got %q", got)
	}
	if got := ResolveCanonicalHomeDir(filepath.Join(realDir, "does-not-exist")); got != "" {
		t.Fatalf("missing dir should return empty, got %q", got)
	}

	regularFile := filepath.Join(realDir, "not-a-dir.txt")
	if err := os.WriteFile(regularFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if got := ResolveCanonicalHomeDir(regularFile); got != "" {
		t.Fatalf("regular file should return empty, got %q", got)
	}

	t.Setenv("HOME", linkDir)
	if got := ResolveCanonicalHomeDir(""); got != canonicalReal {
		t.Fatalf("empty override fallback to HOME: got %q, want %q", got, canonicalReal)
	}
}
