package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func sampleGrokRawConfigOptions(modelVal, effortVal string) []acp.SessionConfigOption {
	modelCat := acp.SessionConfigOptionCategoryModel
	effortCat := acp.SessionConfigOptionCategoryThoughtLevel
	modelChoices := acp.SessionConfigSelectOptionsUngrouped{
		{Value: "grok-4", Name: "Grok 4"},
		{Value: "grok-4-fast", Name: "Grok 4 Fast"},
	}
	effortChoices := acp.SessionConfigSelectOptionsUngrouped{
		{Value: "high", Name: "High"},
		{Value: "xhigh", Name: "X-High"},
	}
	return []acp.SessionConfigOption{
		{
			Select: &acp.SessionConfigOptionSelect{
				Id:           "model",
				Name:         "Model",
				Category:     &modelCat,
				CurrentValue: acp.SessionConfigValueId(modelVal),
				Options:      acp.SessionConfigSelectOptions{Ungrouped: &modelChoices},
			},
		},
		{
			Select: &acp.SessionConfigOptionSelect{
				Id:           "reasoning_effort",
				Name:         "Reasoning Effort",
				Category:     &effortCat,
				CurrentValue: acp.SessionConfigValueId(effortVal),
				Options:      acp.SessionConfigSelectOptions{Ungrouped: &effortChoices},
			},
		},
	}
}

func TestBUG0205_ConvertACPConfigOptionsPreservesYOLOForModeLessAgent(t *testing.T) {
	raw := sampleGrokRawConfigOptions("grok-4", "high")

	// 非 YOLO 启动且无原生 mode 项时保持原长度，避免破坏非 YOLO 代理契约。
	nonYOLO := convertACPConfigOptions(raw, false)
	if len(nonYOLO) != 2 {
		t.Fatalf("expected 2 config options when autoApprove=false and agent omits mode, got %d", len(nonYOLO))
	}
	if mode := contracts.ExtractPermissionModeFromConfigOptions(nonYOLO); mode != "" {
		t.Fatalf("expected empty permission mode when autoApprove=false, got %q", mode)
	}

	// YOLO 启动且无原生 mode 项时必须合成并保留 mode=yolo（修复 BUG 0205 静默丢失）。
	yoloOpts := convertACPConfigOptions(raw, true)
	if mode := contracts.ExtractPermissionModeFromConfigOptions(yoloOpts); !contracts.IsYOLOPermissionMode(mode) {
		t.Fatalf("expected synthetic YOLO mode preserved when autoApprove=true, got %q (%+v)", mode, yoloOpts)
	}

	// acpSession.setConfigOptions 收到无 mode 项的 config_option_update 后依然保留 mode=yolo。
	sess := &acpSession{autoApprovePermissions: true}
	updated := sess.setConfigOptions(sampleGrokRawConfigOptions("grok-4-fast", "xhigh"))
	if mode := contracts.ExtractPermissionModeFromConfigOptions(updated); !contracts.IsYOLOPermissionMode(mode) {
		t.Fatalf("expected setConfigOptions to keep mode=yolo, got %q", mode)
	}
	if cur := contracts.ExtractPermissionModeFromConfigOptions(sess.ConfigOptions()); !contracts.IsYOLOPermissionMode(cur) {
		t.Fatalf("expected cached ConfigOptions to keep mode=yolo, got %q", cur)
	}
}

func TestBUG0205_NormalizeGrokLaunchArgsAndManagedManifest(t *testing.T) {
	cases := []struct {
		name        string
		providerID  string
		baseArgs    []string
		autoApprove bool
		want        []string
	}{
		{
			name:        "grok default injects --no-leader before stdio",
			providerID:  "grok",
			baseArgs:    []string{"agent", "stdio"},
			autoApprove: false,
			want:        []string{"agent", "--no-leader", "stdio"},
		},
		{
			name:        "grok yolo injects --no-leader and --always-approve before stdio",
			providerID:  "grok",
			baseArgs:    []string{"agent", "stdio"},
			autoApprove: true,
			want:        []string{"agent", "--no-leader", "--always-approve", "stdio"},
		},
		{
			name:        "grok keeps extra_args after stdio intact",
			providerID:  "grok",
			baseArgs:    []string{"agent", "stdio", "--debug"},
			autoApprove: true,
			want:        []string{"agent", "--no-leader", "--always-approve", "stdio", "--debug"},
		},
		{
			name:        "grok respects explicit --leader and avoids duplicate --always-approve",
			providerID:  "grok",
			baseArgs:    []string{"agent", "--leader", "--always-approve", "stdio"},
			autoApprove: true,
			want:        []string{"agent", "--leader", "--always-approve", "stdio"},
		},
		{
			name:        "other ACP provider args untouched",
			providerID:  "opencode",
			baseArgs:    []string{"acp"},
			autoApprove: true,
			want:        []string{"acp"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := normalizeACPProviderLaunchArgs(tc.providerID, tc.baseArgs, tc.autoApprove)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("normalizeACPProviderLaunchArgs(%q, %v, %v) = %v, want %v",
					tc.providerID, tc.baseArgs, tc.autoApprove, got, tc.want)
			}
		})
	}

	// 验证存量托管安装固化 manifest.json（仅写 ["agent", "stdio"]）在 resolveTarget(autoApprove=true) 下也能正确注入。
	daemonDir := t.TempDir()
	agentDir := filepath.Join(ManagedAgentsRootDir(daemonDir), "grok")
	if err := os.MkdirAll(agentDir, 0o700); err != nil {
		t.Fatalf("mkdir agentDir: %v", err)
	}
	fakeEntry := filepath.Join(agentDir, "grok")
	if err := os.WriteFile(fakeEntry, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatalf("write fakeEntry: %v", err)
	}
	manifest := ManagedAgentManifest{
		ProviderID:       "grok",
		Version:          "1.0.113",
		DistributionKind: ACPInstallCarrierNPMPrefix,
		EntryCmd:         fakeEntry,
		Args:             []string{"agent", "stdio"},
	}
	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(agentDir, managedManifestFileName), rawManifest, 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	profile, ok := LookupCuratedACPProfile("grok")
	if !ok {
		t.Fatal("grok profile not found")
	}
	drv := NewACPProfileDriver(profile, daemonDir)
	opts := map[string]string{"prefer_source": "managed"}

	defaultTarget := drv.resolveTarget(context.Background(), nil, opts, false)
	if defaultTarget.Err != nil || defaultTarget.Source != "managed" {
		t.Fatalf("unexpected default managed target: %+v", defaultTarget)
	}
	if !slices.Equal(defaultTarget.Args, []string{"agent", "--no-leader", "stdio"}) {
		t.Fatalf("default managed grok args = %v, want [agent --no-leader stdio]", defaultTarget.Args)
	}

	yoloTarget := drv.resolveTarget(context.Background(), nil, opts, true)
	if yoloTarget.Err != nil || yoloTarget.Source != "managed" {
		t.Fatalf("unexpected yolo managed target: %+v", yoloTarget)
	}
	if !slices.Equal(yoloTarget.Args, []string{"agent", "--no-leader", "--always-approve", "stdio"}) {
		t.Fatalf("yolo managed grok args = %v, want [agent --no-leader --always-approve stdio]", yoloTarget.Args)
	}
}

func TestBUG0205_BuildACPSessionMetaGrokYOLO(t *testing.T) {
	base := acp.Meta{"antigravity": json.RawMessage(`{"systemPrompt":{"append":"hi"}}`)}

	// Grok + YOLO 叠加 yoloMode: true 且不原地修改 base。
	grokYOLO := buildACPSessionMeta(base, "grok", true)
	if string(grokYOLO["yoloMode"]) != "true" {
		t.Fatalf("expected yoloMode=true in grok YOLO meta, got %+v", grokYOLO)
	}
	if _, mutated := base["yoloMode"]; mutated {
		t.Fatalf("base meta must not be mutated: %+v", base)
	}

	// Grok 非 YOLO 或其他引擎不得附加 yoloMode。
	if got := buildACPSessionMeta(nil, "grok", false); got != nil {
		t.Fatalf("expected nil meta for non-YOLO grok, got %+v", got)
	}
	if got := buildACPSessionMeta(base, "antigravity", true); got["yoloMode"] != nil {
		t.Fatalf("expected no yoloMode for antigravity, got %+v", got)
	}
}

func TestBUG0205_InitialOptionSkipGuards(t *testing.T) {
	raw := sampleGrokRawConfigOptions("grok-4", "high")
	if cur := findSelectConfigCurrentValue(raw, "model"); cur != "grok-4" {
		t.Fatalf("expected current model grok-4, got %q", cur)
	}
	if cur := findSelectConfigCurrentValue(raw, "reasoning_effort"); cur != "high" {
		t.Fatalf("expected current effort high, got %q", cur)
	}

	// modes: null 的无原生 mode 代理，且 model/effort 已与当前值一致时，
	// applyInitialSessionOptions 不应触碰 s.conn（conn == nil 零 panic 即证明零冗余 RPC）。
	sess := &acpSession{
		availableModes: nil,
		events:         make(chan contracts.CanonicalEvent, 8),
	}
	if sess.hasAnyAvailableModes() {
		t.Fatal("expected hasAnyAvailableModes() == false when availableModes is nil")
	}
	sess.applyInitialSessionOptions(context.Background(), "ext-1", ACPLaunchConfig{
		Mode:   "default",
		Model:  "grok-4",
		Effort: "high",
	}, raw)
	select {
	case ev := <-sess.events:
		t.Fatalf("expected zero notices/events when skipping redundant initial options, got %+v", ev)
	default:
	}
}
