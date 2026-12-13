package utility

import (
	"encoding/hex"
	"strings"
	"testing"
)

func TestTempHexSuffix(t *testing.T) {
	for _, n := range []int{0, 1, 6} {
		for _, s := range []string{TempHexSuffix(n), TempHexSuffixOrTime(n)} {
			if _, err := hex.DecodeString(s); err != nil || len(s) != 2*n || s != strings.ToLower(s) {
				t.Errorf("invalid temporary suffix for %d bytes: %q", n, s)
			}
		}
	}
}
