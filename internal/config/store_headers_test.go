package config

import (
	"slices"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestProviderSummaryHeaderOrder(t *testing.T) {
	for _, headers := range []map[string]string{nil, {}, {"z": "1", "A": "2", "中": "3"}} {
		got := buildProviderSummary("id", contracts.ModelProviderConfig{Headers: headers}, &contracts.AuthConfig{}).CustomHeaderKeys
		if len(headers) == 0 {
			if got != nil {
				t.Errorf("empty headers: want nil, got %#v", got)
			}
		} else if !slices.Equal(got, []string{"A", "z", "中"}) {
			t.Errorf("header order = %q", got)
		}
	}
}
