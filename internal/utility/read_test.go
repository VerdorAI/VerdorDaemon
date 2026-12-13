package utility

import (
	"errors"
	"math"
	"strings"
	"testing"
	"testing/iotest"
)

func TestReadLimited(t *testing.T) {
	for _, tc := range []struct {
		n    int64
		want string
		over bool
	}{{0, "", true}, {2, "ab", true}, {3, "abc", false}, {4, "abc", false}, {math.MaxInt64, "abc", false}} {
		r := strings.NewReader("abc")
		got, over, err := ReadLimited(r, tc.n)
		if err != nil || string(got) != tc.want || over != tc.over || (tc.n < 3 && r.Len() != 2-int(tc.n)) {
			t.Errorf("limit %d: %q %v %v (%d left)", tc.n, got, over, err, r.Len())
		}
	}
	if _, _, err := ReadLimited(strings.NewReader(""), -1); err == nil {
		t.Error("expected negative limit error")
	}
	boom := errors.New("boom")
	if _, _, err := ReadLimited(iotest.ErrReader(boom), 1); !errors.Is(err, boom) {
		t.Errorf("read error: %v", err)
	}
}

func TestSHA256Hex(t *testing.T) {
	if got := SHA256Hex(nil); got != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		t.Error(got)
	}
}
