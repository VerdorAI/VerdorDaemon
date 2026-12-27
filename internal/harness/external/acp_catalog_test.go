package external

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestCuratedACPProfiles_StrictCountAndExclusions(t *testing.T) {
	profiles := CuratedACPProfiles()
	if len(profiles) != 25 {
		t.Fatalf("CuratedACPProfiles len = %d, want 25", len(profiles))
	}

	groupCounts := map[corev1.HarnessGroup]int{}
	seenPID := map[string]bool{}
	seenRID := map[string]bool{}
	forbidden := map[string]bool{
		"claude-acp":      true,
		"claude-code":     true,
		"codex-acp":       true,
		"codex":           true,
		"pi-acp":          true,
		"pi":              true,
		"bob":             true,
		"cortex-code":     true,
		"poolside":        true,
		"muse-code":       true,
		"agoragentic-acp": true,
		"kimi":            true,
		"opencode-v2":     true,
	}

	for _, p := range profiles {
		if p.ProviderID == "" || p.DisplayName == "" {
			t.Fatalf("profile missing required fields: %+v", p)
		}
		if p.RegistryID == "" && !p.UsesDirectNPMManagedInstall() {
			t.Fatalf("profile %q missing RegistryID without direct npm-prefix whitelist: %+v", p.ProviderID, p)
		}
		if forbidden[p.ProviderID] || (p.RegistryID != "" && forbidden[p.RegistryID]) {
			t.Fatalf("forbidden provider/registry found in curated catalog: pid=%q rid=%q", p.ProviderID, p.RegistryID)
		}
		if seenPID[p.ProviderID] {
			t.Fatalf("duplicate provider_id %q", p.ProviderID)
		}
		if p.RegistryID != "" && seenRID[p.RegistryID] {
			t.Fatalf("duplicate registry_id %q", p.RegistryID)
		}
		seenPID[p.ProviderID] = true
		if p.RegistryID != "" {
			seenRID[p.RegistryID] = true
		}
		groupCounts[p.Group]++
	}

	if groupCounts[corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL] != 12 {
		t.Fatalf("international count = %d, want 12", groupCounts[corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL])
	}
	if groupCounts[corev1.HarnessGroup_HARNESS_GROUP_DOMESTIC] != 7 {
		t.Fatalf("domestic count = %d, want 7", groupCounts[corev1.HarnessGroup_HARNESS_GROUP_DOMESTIC])
	}
	if groupCounts[corev1.HarnessGroup_HARNESS_GROUP_OPEN_SOURCE] != 6 {
		t.Fatalf("open_source count = %d, want 6", groupCounts[corev1.HarnessGroup_HARNESS_GROUP_OPEN_SOURCE])
	}

	// 空 registry_id 严禁误命中无 RegistryID 的白名单直连 npm 条目（plan/0092 P1-5）。
	if matched, ok := LookupCuratedACPProfileByRegistryID(""); ok {
		t.Fatalf("LookupCuratedACPProfileByRegistryID(\"\") unexpectedly matched %q", matched.ProviderID)
	}

	// 验证线上实测关键条目细节。
	fastAgent, ok := LookupCuratedACPProfile("fast-agent")
	if !ok || fastAgent.UVXPackage != "fast-agent-acp" || fastAgent.DefaultEnv["FAST_AGENT_MODEL"] != "codexplan" {
		t.Fatalf("fast-agent profile mismatch: %+v", fastAgent)
	}
	kiro, ok := LookupCuratedACPProfile("kiro")
	if !ok || kiro.SupportsManagedInstallForOS("windows") || !kiro.SupportsManagedInstallForOS("darwin") {
		t.Fatalf("kiro OS support mismatch: %+v", kiro)
	}
	copilot, ok := LookupCuratedACPProfile("copilot")
	if !ok || len(copilot.ACPArgs) != 1 || copilot.ACPArgs[0] != "--acp" {
		t.Fatalf("copilot args mismatch: %+v", copilot.ACPArgs)
	}
	dsh, ok := LookupCuratedACPProfile("deepseek-harness")
	if !ok || !dsh.UsesDirectNPMManagedInstall() || !dsh.SupportsManagedInstallForOS("darwin") || !dsh.SupportsManagedInstallForOS("windows") {
		t.Fatalf("deepseek-harness profile mismatch: %+v", dsh)
	}
	if dsh.NPXPackage != "@deepseek-ai/dsh" || dsh.NPXBinName != "dsh" || !dsh.NonStreamingOutput || len(dsh.ACPArgs) != 2 || dsh.ACPArgs[0] != "--profile" || dsh.ACPArgs[1] != "acp" {
		t.Fatalf("deepseek-harness launch metadata mismatch: %+v", dsh)
	}
	for _, kw := range dsh.FingerprintKeywords {
		if kw == "dsh" || kw == "profile" {
			t.Fatalf("deepseek-harness FingerprintKeywords must not include generic OR-matching token %q", kw)
		}
	}
}
