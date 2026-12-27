package external

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestWarmupOptionIsolation(t *testing.T) {
	for _, opts := range []map[string]string{nil, {}, {"session_dir": "\u3000原目录 "}} {
		before := opts["session_dir"]
		got := writableWarmupOptions(opts)
		if got["session_dir"] != before {
			t.Fatalf("copy changed value: %q", got)
		}
		got["session_dir"] = "temporary"
		if opts["session_dir"] != before {
			t.Fatal("warmup mutated launch options")
		}
	}
}

func TestOptionValueWhitespace(t *testing.T) {
	if optionValue(nil, "k") != "" || optionValue(map[string]string{"k": "\u3000值\t"}, "k") != "值" {
		t.Fatal("unexpected trimmed option")
	}
}

func TestProbeACPPerModelEffortsViaSetter(t *testing.T) {
	neonEfforts := []*corev1.SessionConfigChoice{
		{Value: "low", Label: "Low"},
		{Value: "medium", Label: "Medium"},
		{Value: "high", Label: "High"},
		{Value: "xhigh", Label: "Extra"},
	}
	carbonEfforts := []*corev1.SessionConfigChoice{
		{Value: "low", Label: "Low"},
		{Value: "medium", Label: "Medium"},
		{Value: "high", Label: "High"},
	}

	initialOpts := []*corev1.SessionConfigOption{
		{
			Id:           "model",
			Category:     "model",
			Kind:         "select",
			CurrentValue: "gemini-4-neon",
			Choices: []*corev1.SessionConfigChoice{
				{Value: "gemini-4-neon", Label: "Gemini Neon"},
				{Value: "gemini-4-carbon", Label: "Gemini Carbon"},
				{Value: "gemini-helium", Label: "Gemini Helium"},
				{Value: "gemini-pro-orchestrator-neon", Label: "Orchestrator (Neon)"},
			},
		},
		{
			Id:           "thought_level",
			Category:     "thought_level",
			Kind:         "select",
			CurrentValue: "high",
			Choices:      neonEfforts,
		},
	}

	var probedModels []string
	out := probeACPPerModelEffortsViaSetter(context.Background(), initialOpts, func(_ context.Context, modelOptID, modelValue string) ([]*corev1.SessionConfigOption, error) {
		if modelOptID != "model" {
			t.Fatalf("unexpected modelOptID %q", modelOptID)
		}
		probedModels = append(probedModels, modelValue)
		switch modelValue {
		case "gemini-4-carbon":
			return []*corev1.SessionConfigOption{
				{Id: "model", Category: "model", Kind: "select", CurrentValue: modelValue},
				{Id: "thought_level", Category: "thought_level", Kind: "select", CurrentValue: "high", Choices: carbonEfforts},
			}, nil
		case "gemini-helium":
			return []*corev1.SessionConfigOption{
				{Id: "model", Category: "model", Kind: "select", CurrentValue: modelValue},
				{Id: "thought_level", Category: "thought_level", Kind: "select", CurrentValue: "high", Choices: neonEfforts},
			}, nil
		case "gemini-pro-orchestrator-neon":
			return []*corev1.SessionConfigOption{
				{Id: "model", Category: "model", Kind: "select", CurrentValue: modelValue},
			}, nil
		default:
			return nil, nil
		}
	})

	// 探测阶段跳过初始激活模型（gemini-4-neon），仅探测其余 3 个候选模型；
	// 探测结束后补发 1 次切回初始模型，避免持久会话停留在最后探测的模型上（plan/0092 P1-4）。
	wantCalls := []string{"gemini-4-carbon", "gemini-helium", "gemini-pro-orchestrator-neon", "gemini-4-neon"}
	if len(probedModels) != len(wantCalls) {
		t.Fatalf("expected %d setModel calls (3 probes + 1 restore), got %d (%v)", len(wantCalls), len(probedModels), probedModels)
	}
	for i, want := range wantCalls {
		if probedModels[i] != want {
			t.Fatalf("setModel call[%d] = %q, want %q (all=%v)", i, probedModels[i], want, probedModels)
		}
	}
	modelOpt, effOpt := findModelAndEffortOptions(out)
	if modelOpt.GetCurrentValue() != "gemini-4-neon" || effOpt.GetCurrentValue() != "high" {
		t.Fatalf("expected initial active model/effort preserved, got model=%q effort=%q", modelOpt.GetCurrentValue(), effOpt.GetCurrentValue())
	}

	byVal := make(map[string]*corev1.SessionConfigChoice, len(modelOpt.GetChoices()))
	for _, ch := range modelOpt.GetChoices() {
		byVal[ch.GetValue()] = ch
	}

	neon := byVal["gemini-4-neon"]
	if !neon.GetEffortProbed() || len(neon.GetEffortChoices()) != 4 || neon.GetEffortChoices()[3].GetLabel() != "Extra" {
		t.Fatalf("unexpected neon effort metadata: probed=%v choices=%v", neon.GetEffortProbed(), neon.GetEffortChoices())
	}
	carbon := byVal["gemini-4-carbon"]
	if !carbon.GetEffortProbed() || len(carbon.GetEffortChoices()) != 3 || carbon.GetDefaultEffort() != "high" {
		t.Fatalf("unexpected carbon effort metadata: probed=%v default=%q choices=%v", carbon.GetEffortProbed(), carbon.GetDefaultEffort(), carbon.GetEffortChoices())
	}
	helium := byVal["gemini-helium"]
	if !helium.GetEffortProbed() || len(helium.GetEffortChoices()) != 4 || helium.GetEffortChoices()[3].GetValue() != "xhigh" {
		t.Fatalf("unexpected helium effort metadata: probed=%v choices=%v", helium.GetEffortProbed(), helium.GetEffortChoices())
	}
	orch := byVal["gemini-pro-orchestrator-neon"]
	if !orch.GetEffortProbed() || len(orch.GetEffortChoices()) != 0 {
		t.Fatalf("expected orchestrator explicitly probed with 0 effort choices, got probed=%v len=%d", orch.GetEffortProbed(), len(orch.GetEffortChoices()))
	}
}

func TestDerivePiModelThinkingLevels(t *testing.T) {
	strPtr := func(s string) *string { return &s }

	carbonLvls, ok := derivePiModelThinkingLevels(piModelEntry{
		ID: "gemini-4-carbon",
		ThinkingLevelMap: map[string]*string{
			"off":     nil,
			"minimal": nil,
			"xhigh":   nil,
			"max":     nil,
		},
	})
	if !ok || len(carbonLvls) != 3 || carbonLvls[0] != "low" || carbonLvls[1] != "medium" || carbonLvls[2] != "high" {
		t.Fatalf("unexpected carbon derived levels: ok=%v lvls=%v", ok, carbonLvls)
	}

	neonLvls, ok := derivePiModelThinkingLevels(piModelEntry{
		ID: "gemini-4-neon",
		ThinkingLevelMap: map[string]*string{
			"off":     nil,
			"minimal": nil,
			"max":     nil,
		},
	})
	if !ok || len(neonLvls) != 4 || neonLvls[3] != "xhigh" {
		t.Fatalf("unexpected neon derived levels: ok=%v lvls=%v", ok, neonLvls)
	}

	customLvls, ok := derivePiModelThinkingLevels(piModelEntry{
		ID: "gpt-6.3-astra",
		ThinkingLevelMap: map[string]*string{
			"off":   strPtr("none"),
			"xhigh": strPtr("xhigh"),
			"max":   strPtr("max"),
		},
	})
	if !ok || len(customLvls) != 7 {
		t.Fatalf("expected all 7 levels for custom pi model without null entries, got ok=%v lvls=%v", ok, customLvls)
	}

	if _, ok := derivePiModelThinkingLevels(piModelEntry{ID: "plain-model"}); ok {
		t.Fatalf("expected ok=false when thinkingLevelMap is absent")
	}
}

func TestBuildCodexAndClaudePerModelEffortChoices(t *testing.T) {
	codexOpts := buildCodexConfigOptionsWithNativeLocalized(
		[]codexModelItem{
			{
				ID:                     "gpt-5.4",
				Model:                  "gpt-5.4",
				DisplayName:            "GPT-5.4",
				DefaultReasoningEffort: "medium",
				IsDefault:              true,
				SupportedReasoningEffort: []codexReasoningEffortOption{
					{ReasoningEffort: "low"},
					{ReasoningEffort: "medium"},
					{ReasoningEffort: "high"},
					{ReasoningEffort: "xhigh"},
				},
			},
			{
				ID:                     "gpt-5.4-mini",
				Model:                  "gpt-5.4-mini",
				DisplayName:            "GPT-5.4 Mini",
				DefaultReasoningEffort: "low",
				SupportedReasoningEffort: []codexReasoningEffortOption{
					{ReasoningEffort: "low"},
					{ReasoningEffort: "medium"},
				},
			},
		},
		nil, "", "", "", "zh-CN",
	)
	codexModelOpt, _ := findModelAndEffortOptions(codexOpts)
	if len(codexModelOpt.GetChoices()) != 2 {
		t.Fatalf("expected 2 codex model choices, got %d", len(codexModelOpt.GetChoices()))
	}
	if !codexModelOpt.GetChoices()[0].GetEffortProbed() || len(codexModelOpt.GetChoices()[0].GetEffortChoices()) != 4 {
		t.Fatalf("expected gpt-5.4 probed with 4 efforts, got %+v", codexModelOpt.GetChoices()[0])
	}
	if !codexModelOpt.GetChoices()[1].GetEffortProbed() || len(codexModelOpt.GetChoices()[1].GetEffortChoices()) != 2 || codexModelOpt.GetChoices()[1].GetDefaultEffort() != "low" {
		t.Fatalf("expected gpt-5.4-mini probed with 2 efforts and default low, got %+v", codexModelOpt.GetChoices()[1])
	}

	boolTrue := true
	boolFalse := false
	claudeOpts := buildClaudeConfigOptionsWithConfiguredLocalized(
		&claudeInitializeResult{
			Models: []claudeModelCatalogEntry{
				{
					Value:                 "claude-haiku-4-5",
					DisplayName:           "Claude Haiku 4.5",
					SupportsEffort:        &boolFalse,
					SupportedEffortLevels: nil,
				},
				{
					Value:                 "claude-opus-4-6",
					DisplayName:           "Claude Opus 4.6",
					SupportsEffort:        &boolTrue,
					SupportedEffortLevels: []string{"low", "medium", "high", "max"},
				},
			},
		},
		nil, "", "claude-haiku-4-5", "", "", "zh-CN",
	)
	claudeModelOpt, claudeEffOpt := findModelAndEffortOptions(claudeOpts)
	if claudeEffOpt != nil {
		t.Fatalf("expected thought_level omitted for active Claude model with supportsEffort=false, got %+v", claudeEffOpt)
	}
	if !claudeModelOpt.GetChoices()[0].GetEffortProbed() || len(claudeModelOpt.GetChoices()[0].GetEffortChoices()) != 0 {
		t.Fatalf("expected haiku effortProbed=true with 0 choices, got %+v", claudeModelOpt.GetChoices()[0])
	}
	if !claudeModelOpt.GetChoices()[1].GetEffortProbed() || len(claudeModelOpt.GetChoices()[1].GetEffortChoices()) != 5 {
		t.Fatalf("expected opus effortProbed=true with 5 choices (off+4), got %+v", claudeModelOpt.GetChoices()[1])
	}
}
