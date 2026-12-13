package bamboo

import (
	"math"
	"testing"

	"github.com/bamboo-services/bamboo-messages/bamboo"
)

func TestUsageTotalsTokenBounds(t *testing.T) {
	for _, tc := range []struct {
		value int64
		want  uint64
	}{{math.MinInt64, 0}, {-1, 0}, {0, 0}, {1, 1}, {math.MaxInt64, math.MaxInt64}} {
		got := buildUsageTotals(&bamboo.Usage{
			InputTokens: tc.value, OutputTokens: tc.value,
			CacheReadInputTokens: tc.value, CacheCreationInputTokens: tc.value,
		}, nil)
		if got.InputTokens != tc.want || got.OutputTokens != tc.want || got.CacheReadTokens != tc.want || got.CacheWriteTokens != tc.want {
			t.Errorf("usage(%d) = %+v, want %d per counter", tc.value, got, tc.want)
		}
	}
}
