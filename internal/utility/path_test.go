package utility

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPathSegments(t *testing.T) {
	for _, tc := range []struct {
		path   string
		parent bool
	}{
		{"", false}, {"..", true}, {`C:\abc\..\x`, true}, {"a//../b", true}, {"a..b/...", false}, {"foo/.. ", false},
	} {
		if HasParentSegment(tc.path) != tc.parent {
			t.Errorf("path %q", tc.path)
		}
	}
	for _, tc := range []struct {
		a, b string
		same bool
	}{
		{" ", "", true}, {"", ".", false}, {" x/../b ", "b", true}, {"no-such-a", "no-such-b", false},
	} {
		if SameWorkspacePath(tc.a, tc.b) != tc.same {
			t.Errorf("compare %q %q", tc.a, tc.b)
		}
	}
}

func TestWorkspaceSymlink(t *testing.T) {
	root := t.TempDir()
	link := filepath.Join(root, "link")
	if err := os.Symlink(root, link); err != nil {
		t.Skip(err)
	}
	if !SameWorkspacePath(root, link) {
		t.Fatal("directory alias did not resolve")
	}
	if SameWorkspacePath(filepath.Join(root, "missing"), filepath.Join(link, "missing")) {
		t.Fatal("must not guess unresolved targets")
	}
}
