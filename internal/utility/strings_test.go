package utility

import (
	"slices"
	"testing"
)

func TestTrimmedStrings(t *testing.T) {
	for _, tc := range []struct {
		input       []string
		first       string
		unique, all []string
	}{
		{nil, "", nil, nil}, {[]string{}, "", nil, nil}, {[]string{" ", "\t"}, "", []string{}, nil},
		{[]string{"\u3000", " 一 ", "一", "A", "a", " A "}, "一", []string{"一", "A", "a"}, []string{"一", "一", "A", "a", "A"}},
	} {
		original := slices.Clone(tc.input)
		if got := FirstNonBlank(tc.input...); got != tc.first {
			t.Errorf("FirstNonBlank(%q) = %q", tc.input, got)
		}
		if got := UniqueTrimmed(tc.input...); !slices.Equal(got, tc.unique) || (got == nil) != (tc.unique == nil) {
			t.Errorf("UniqueTrimmed(%q) = %#v", tc.input, got)
		}
		if got := TrimNonBlank(tc.input); !slices.Equal(got, tc.all) || (got == nil) != (tc.all == nil) {
			t.Errorf("TrimNonBlank(%q) = %#v", tc.input, got)
		}
		if !slices.Equal(original, tc.input) {
			t.Fatal("modified input")
		}
	}
	if !ContainsTrimmedFold([]string{" Σ "}, "σ") || ContainsTrimmedFold([]string{"a"}, " A ") || ContainsTrimmedFold(nil, "") {
		t.Fatal("only list entries should be trimmed")
	}
}

func TestRuneBoundaries(t *testing.T) {
	for _, tc := range []struct {
		s    string
		n    int
		want string
	}{
		{"", 3, ""}, {"中", -1, ""}, {"文", 0, ""}, {"é中🎮x", 3, "é中🎮"}, {"e\u0301", 1, "e"}, {"中", 1, "中"}, {"\xffx", 1, "\xff"},
	} {
		if got := RunePrefix(tc.s, tc.n); got != tc.want {
			t.Errorf("RunePrefix(%q,%d)=%q", tc.s, tc.n, got)
		}
	}
	for _, s := range []string{"字", "é", "🎮"} {
		for i := 0; i < len(s); i++ {
			if got := CompleteUTF8Prefix([]byte("x" + s[:i])); got != 1 {
				t.Errorf("partial %x: %d", s[:i], got)
			}
		}
	}
	for _, s := range []string{"", "a🎮", "\xff", "\x80\x80", "\xf0x"} {
		if n := CompleteUTF8Prefix([]byte(s)); n != len(s) {
			t.Errorf("%x: %d", s, n)
		}
	}
}
