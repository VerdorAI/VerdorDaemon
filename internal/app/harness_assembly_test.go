package app

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestNewDefaultHarnessProvider_RegistersNativeClaudeAndCodexWithoutACPLeak(t *testing.T) {
	tmpDir := t.TempDir()
	cfgMgr := newStubConfigManager(t, tmpDir)
	cfgMgr.settings.Harnesses = map[string]contracts.HarnessConfigEntry{
		"claude-code": {Enabled: false},
	}

	prov, err := NewDefaultHarnessProvider(cfgMgr, nil, nil)
	if err != nil {
		t.Fatalf("NewDefaultHarnessProvider failed: %v", err)
	}

	list, err := prov.ListHarnesses(context.Background(), false)
	if err != nil {
		t.Fatalf("ListHarnesses failed: %v", err)
	}

	var foundClaude, foundCodex *corev1.HarnessInfo
	for _, item := range list {
		if item.GetId() == "claude_code" {
			t.Fatalf("ListHarnesses leaked legacy snake_case id %q", item.GetId())
		}
		switch item.GetId() {
		case "claude-code":
			foundClaude = item
		case "codex":
			foundCodex = item
		}
	}

	if foundClaude == nil {
		t.Fatal("expected claude-code registered in default harness provider")
	}
	if foundClaude.GetKind() != corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE ||
		foundClaude.GetProtocol() != "stream-json" ||
		foundClaude.GetGroup() != corev1.HarnessGroup_HARNESS_GROUP_NATIVE ||
		foundClaude.GetTier() != corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED ||
		foundClaude.GetDisplayName() != "Claude Code" {
		t.Fatalf("unexpected disabled claude-code metadata: %+v", foundClaude)
	}

	if foundCodex == nil {
		t.Fatal("expected codex registered in default harness provider")
	}
	if foundCodex.GetKind() != corev1.HarnessKind_HARNESS_KIND_CODEX ||
		foundCodex.GetProtocol() != "app-server" ||
		foundCodex.GetGroup() != corev1.HarnessGroup_HARNESS_GROUP_NATIVE ||
		foundCodex.GetTier() != corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED ||
		foundCodex.GetDisplayName() != "Codex" {
		t.Fatalf("unexpected codex metadata: %+v", foundCodex)
	}
}
