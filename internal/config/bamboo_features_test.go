package config

import (
	"context"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBambooFeaturesMergeAndRevision(t *testing.T) {
	m := newTestManager(t)
	ctx := context.Background()
	update := func(features map[string]bool) {
		t.Helper()
		if _, err := m.UpdateSettings(ctx, contracts.SettingsPatch{BambooCapabilities: &contracts.BambooCapabilitiesConfig{Enabled: true, Features: features}}); err != nil {
			t.Fatal(err)
		}
	}
	update(map[string]bool{"auto_title": true, "project_description": true, "future": true})
	revision := m.AssistanceRevision()
	update(map[string]bool{"project_description": false, "session_recap": true})
	if m.AssistanceRevision() == revision {
		t.Fatal("revocation did not invalidate pending jobs")
	}
	update(nil)
	cfg, err := m.Settings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	features := cfg.BambooCapabilities.Features
	if value, ok := features["project_description"]; !ok || value || !features["auto_title"] || !features["session_recap"] || !features["future"] || len(features) != 4 {
		t.Fatalf("unexpected merged features: %v", features)
	}
	revision = m.AssistanceRevision()
	level := "low"
	if _, err := m.UpdateSettings(ctx, contracts.SettingsPatch{DefaultThinkingLevel: &level}); err != nil {
		t.Fatal(err)
	}
	if revision != m.AssistanceRevision() {
		t.Fatal("chat defaults invalidated assistance")
	}
}
