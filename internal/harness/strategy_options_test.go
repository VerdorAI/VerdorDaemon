package harness

import (
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestProtocolSelectorWhitespaceFallback(t *testing.T) {
	cfg := &contracts.HarnessConfigEntry{Options: map[string]string{"protocol": "\u3000ACP "}}
	if got := DefaultProtocolSelector(nil, nil, " Pi "); got != "pi" {
		t.Fatalf("default = %q", got)
	}
	options := map[string]string{"protocol": "\u3000", "transport": "\tRpC "}
	if got := DefaultProtocolSelector(options, cfg, "pi"); got != "rpc" {
		t.Fatalf("transport = %q", got)
	}
	if got := DefaultProtocolSelector(nil, cfg, "pi"); got != "acp" {
		t.Fatalf("config = %q", got)
	}
}
