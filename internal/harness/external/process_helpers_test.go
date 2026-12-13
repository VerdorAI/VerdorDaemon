package external

import (
	"context"
	"slices"
	"testing"
	"time"
)

func TestProcessHelpers(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{{"  ", ""}, {"\nCLI 1.2.3-alpha+1\n", "1.2.3-alpha"}, {"  unknown  \nnoise", "unknown"}, {"foo\n2.3.4", "2.3.4"}} {
		if got := parseCLIVersion(tc.raw); got != tc.want {
			t.Errorf("version %q: %q", tc.raw, got)
		}
	}
	env := []string{"B=x", "A=1", "AA=2", "A=3"}
	orig := slices.Clone(env)
	if got := setProcessEnvKey(env, "A", "a=b"); !slices.Equal(got, []string{"B=x", "A=a=b", "AA=2"}) || !slices.Equal(orig, env) {
		t.Errorf("env: %v, original %v", got, env)
	}
	parent, stop := context.WithTimeout(context.Background(), time.Hour)
	defer stop()
	got, cancel := withDefaultTimeout(parent, time.Millisecond)
	cancel()
	if got != parent || parent.Err() != nil {
		t.Fatal("existing deadline must be left alone")
	}
	got, cancel = withDefaultTimeout(nil, time.Hour)
	defer cancel()
	if _, ok := got.Deadline(); !ok {
		t.Fatal("missing default deadline")
	}
}

func TestDriverTailBuffer(t *testing.T) {
	b := newTailBuffer(5)
	for _, tc := range []struct{ chunk, want string }{{"", ""}, {"abc", "abc"}, {"de", "abcde"}, {"fg", "cdefg"}, {"hkij", "ghkij"}, {"123456", "23456"}, {"x", "3456x"}} {
		n, err := b.Write([]byte(tc.chunk))
		if n != len(tc.chunk) || err != nil || b.String() != tc.want {
			t.Fatalf("write %q: %d %v %q", tc.chunk, n, err, b.String())
		}
	}
}

func TestListOptionPreservesEmptyArray(t *testing.T) {
	if parseListOption(" ") != nil || parseListOption(`[]`) == nil || parseListOption(", ") == nil {
		t.Fatal("missing option must differ from explicit empty list")
	}
	if got := parseListOption(`[" a ","", "a"]`); !slices.Equal(got, []string{"a", "a"}) {
		t.Fatal(got)
	}
}
