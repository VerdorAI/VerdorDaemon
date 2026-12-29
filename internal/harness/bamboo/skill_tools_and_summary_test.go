package bamboo

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/skills"
)

type captureNativeObserver struct {
	mu     sync.Mutex
	events []contracts.NativeToolEvent
}

func (o *captureNativeObserver) OnNativeToolEvent(ev contracts.NativeToolEvent) {
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.mu.Unlock()
}

func TestBambooBuildSystemPromptGatesSkillsSummary(t *testing.T) {
	t.Parallel()
	summary := "# Verdor Skills\n- verdor-github-help — GitHub guidance"

	// 未挂载 SkillTools 时严禁拼入 SkillsSummary。
	withoutTools := buildSystemPrompt(contracts.OpenSessionOptions{
		Instruction:   contracts.InstructionSnapshot{Content: "Base instruction"},
		SkillsSummary: summary,
	})
	if strings.Contains(withoutTools, "verdor-github-help") {
		t.Fatalf("must not include SkillsSummary when SkillTools is nil: %s", withoutTools)
	}

	router := mcpbridge.NewRouter()
	withTools := buildSystemPrompt(contracts.OpenSessionOptions{
		Instruction:   contracts.InstructionSnapshot{Content: "Base instruction"},
		SkillsSummary: summary,
		SkillTools:    router,
	})
	if !strings.Contains(withTools, "verdor-github-help") || !strings.Contains(withTools, "Base instruction") {
		t.Fatalf("expected SkillsSummary appended when SkillTools is present: %s", withTools)
	}
}

func TestBambooSkillToolsScopedRouterTrueL0And256KiBNoTruncate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	skillDir := filepath.Join(tmp, "skills", "large-guide")
	if err := os.MkdirAll(skillDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	largeBody := strings.Repeat("A", 250*1024) // ~250 KiB (> 120,000 chars 默认上限，<= 256 KiB MaxSkillReadBytes)
	rawSkill := "---\nname: large-guide\ndescription: Large 250KiB skill\n---\n\n" + largeBody
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(rawSkill), 0o644); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}

	reg := skills.NewRegistry(skills.Options{DaemonDir: tmp})
	if _, err := reg.ResolveSessionSkills(ctx, "sess_bamboo", "", ""); err != nil {
		t.Fatalf("ResolveSessionSkills: %v", err)
	}

	obs := &captureNativeObserver{}
	router := mcpbridge.NewRouter()
	router.SetNativeToolObserver(obs)
	skillProv, err := mcpbridge.NewSkillToolProvider(reg, nil)
	if err != nil {
		t.Fatalf("NewSkillToolProvider: %v", err)
	}
	if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
		Name:     "skills",
		Provider: skillProv,
		Executor: skillProv,
	}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}

	scoped, err := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
		Router:       router,
		ProviderName: "skills",
		AllowedNames: []string{mcpbridge.ToolNameListSkills, mcpbridge.ToolNameReadSkill},
	})
	if err != nil {
		t.Fatalf("NewScopedNativeRouter: %v", err)
	}

	tools := buildSessionToolsWithTracker(contracts.OpenSessionOptions{
		SessionID:  "sess_bamboo",
		SkillTools: scoped,
		PluginTools: []contracts.PluginToolSpec{{
			PluginID:          "verdor-github",
			PluginDisplayName: "GitHub",
			ToolName:          "gh",
			QualifiedName:     "plugin__verdor-github__gh",
			Description:       "gh proxy",
			InputSchemaJSON:   `{"type":"object"}`,
		}},
		PluginRuntime: dummyPluginRuntime{},
	}, nil, nil)

	var readToolInfoMax int
	var readResText string
	foundList := false
	for _, tool := range tools {
		info := tool.Info()
		switch info.Name {
		case mcpbridge.ToolNameListSkills:
			foundList = true
		case mcpbridge.ToolNameReadSkill:
			readToolInfoMax = info.MaxResultSizeChars
			res, execErr := tool.Execute(ctx, json.RawMessage(`{"name":"large-guide"}`))
			if execErr != nil || res == nil || res.IsError {
				t.Fatalf("verdor_read_skill failed: res=%+v err=%v", res, execErr)
			}
			readResText = res.Content
		}
	}
	if !foundList {
		t.Fatalf("expected verdor_list_skills bridged into Bamboo tools")
	}
	if readToolInfoMax < 270000 {
		t.Fatalf("verdor_read_skill MaxResultSizeChars must be >= 270000, got %d", readToolInfoMax)
	}
	if len(readResText) < 250*1024 {
		t.Fatalf("verdor_read_skill content unexpectedly truncated: len=%d", len(readResText))
	}

	// 验证经 ScopedNativeRouter 走真 L0 NativeToolObserver 并携带 ContentBytes。
	obs.mu.Lock()
	defer obs.mu.Unlock()
	var sawCompleted bool
	for _, ev := range obs.events {
		if ev.Kind == contracts.NativeToolEventCompleted && ev.CanonicalName == mcpbridge.ToolNameReadSkill {
			sawCompleted = true
			if ev.Meta.GetSkill().GetContentBytes() < 250*1024 {
				t.Fatalf("expected NativeToolEvent Skill.ContentBytes >= 250KiB, got %d", ev.Meta.GetSkill().GetContentBytes())
			}
		}
	}
	if !sawCompleted {
		t.Fatalf("expected true L0 NativeToolObserver completed event for verdor_read_skill")
	}

	// 验证 BambooSession.InspectToolInventory 返回真实工具清单与语言无关专有名词 DisplayName。
	sess := newBambooSession(nil, nil, contracts.OpenSessionOptions{
		SessionID:  "sess_bamboo",
		SkillTools: scoped,
		PluginTools: []contracts.PluginToolSpec{{
			PluginID:          "verdor-github",
			PluginDisplayName: "GitHub",
			ToolName:          "gh",
			QualifiedName:     "plugin__verdor-github__gh",
			Description:       "gh proxy",
			InputSchemaJSON:   `{"type":"object"}`,
		}},
		PluginRuntime: dummyPluginRuntime{},
	}, "openai", "gpt-5", "medium", "default")
	if sess.ToolSchemaLoadMode() != corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER || !sess.ExposesMCPTools() {
		t.Fatalf("unexpected Bamboo inventory capability")
	}
	inv := sess.InspectToolInventory(ctx)
	byName := make(map[string]contracts.SessionToolInventoryItem, len(inv))
	for _, it := range inv {
		byName[it.Name] = it
	}
	if _, ok := byName[mcpbridge.ToolNameReadSkill]; !ok {
		t.Fatalf("Bamboo InspectToolInventory missing verdor_read_skill")
	}
	if gh, ok := byName["plugin__verdor-github__gh"]; !ok || gh.SourceKind != "plugin" || gh.DisplayName != "GitHub" {
		t.Fatalf("unexpected Bamboo plugin tool inventory: %+v", gh)
	}
}

type dummyPluginRuntime struct{}

func (dummyPluginRuntime) ListAITools(context.Context, string) ([]contracts.PluginToolSpec, error) {
	return nil, nil
}
func (dummyPluginRuntime) ExecuteAITool(context.Context, string, string, string, string) (string, error) {
	return "{}", nil
}

func TestBambooExposesSkillToolsDecoupledFromMCPToolsAndBuiltinPersona(t *testing.T) {
	t.Parallel()
	router := mcpbridge.NewRouter()

	// 仅挂载 ArtifactTools 而不挂载 SkillTools：TOOLS_AND_MCP 仍暴露（ExposesMCPTools=true），
	// 但通道 B 技能读取门控必须严格关闭（ExposesSkillTools=false）。
	noSkillSess := newBambooSession(nil, nil, contracts.OpenSessionOptions{
		SessionID:     "sess_no_skills",
		ArtifactTools: router,
	}, "openai", "gpt-5", "medium", "default")
	if !noSkillSess.ExposesMCPTools() {
		t.Fatal("expected ExposesMCPTools=true when ArtifactTools is wired")
	}
	if noSkillSess.ExposesSkillTools() {
		t.Fatal("expected ExposesSkillTools=false when SkillTools is nil")
	}
	if !noSkillSess.EmitsCompactionEvent() {
		t.Fatal("expected BambooSession.EmitsCompactionEvent() == true")
	}

	withSkillSess := newBambooSession(nil, nil, contracts.OpenSessionOptions{
		SessionID:  "sess_with_skills",
		SkillTools: router,
	}, "openai", "gpt-5", "medium", "default")
	if !withSkillSess.ExposesSkillTools() {
		t.Fatal("expected ExposesSkillTools=true when SkillTools is wired")
	}

	if BuiltinPersonaPrompt == "" || BuiltinPersonaPrompt != contracts.BambooBuiltinPersonaPrompt {
		t.Fatalf("BuiltinPersonaPrompt mismatch: %q", BuiltinPersonaPrompt)
	}
	prompt := buildSystemPrompt(contracts.OpenSessionOptions{
		Instruction: contracts.InstructionSnapshot{Content: "Follow repo rules"},
	})
	if !strings.Contains(prompt, BuiltinPersonaPrompt) || !strings.Contains(prompt, "Follow repo rules") {
		t.Fatalf("buildSystemPrompt must include both BuiltinPersonaPrompt and Instruction, got: %s", prompt)
	}
}
