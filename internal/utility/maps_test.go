package utility

import (
	"maps"
	"testing"
)

func TestMergeStringMaps(t *testing.T) {
	base := map[string]string{"key": "base", "a": "1"}
	override := map[string]string{"key": "", "b": "2"}
	for _, tc := range []struct{ left, right, want map[string]string }{
		{nil, nil, nil},
		{map[string]string{}, map[string]string{}, nil},
		{base, nil, base},
		{nil, override, override},
		{base, override, map[string]string{"key": "", "a": "1", "b": "2"}},
	} {
		left, right := maps.Clone(tc.left), maps.Clone(tc.right)
		got := MergeStringMaps(tc.left, tc.right)
		if !maps.Equal(got, tc.want) || (got == nil) != (tc.want == nil) {
			t.Fatalf("merge(%v, %v) = %#v, want %#v", left, right, got, tc.want)
		}
		if got != nil {
			got["key"] = "changed"
		}
		if !maps.Equal(tc.left, left) || !maps.Equal(tc.right, right) {
			t.Fatal("merge mutated or aliased input")
		}
	}
}
