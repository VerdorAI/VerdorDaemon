package mcpbridge

import (
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestMcpConfigMapIsolation(t *testing.T) {
	for _, src := range []map[string]string{nil, {}, {"key": "original"}} {
		cfg := cloneMcpServerConfig(contracts.McpServerConfig{Headers: src, Env: src, ToolApprovalOverrides: src})
		for _, cloned := range []map[string]string{cfg.Headers, cfg.Env, cfg.ToolApprovalOverrides} {
			if (cloned == nil) != (src == nil) || cloned["key"] != src["key"] {
				t.Fatalf("copy of %#v = %#v", src, cloned)
			}
			if cloned != nil {
				cloned["key"] = "changed"
				if src["key"] == "changed" {
					t.Fatal("copy aliases source")
				}
			}
		}
	}
}
