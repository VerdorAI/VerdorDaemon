package bamboo

import (
	"context"
	"encoding/json"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
)

type stubPluginMCPProvider struct {
	defs []contracts.MCPToolDefinition
	last contracts.MCPToolCallRequest
}

func (s *stubPluginMCPProvider) ListTools(context.Context, string) ([]contracts.MCPToolDefinition, error) {
	return s.defs, nil
}

func (s *stubPluginMCPProvider) CallTool(_ context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	s.last = req
	return contracts.MCPToolCallResult{
		Content: `{"ok":true}`,
		NativeProjection: &corev1.ToolInvocationMeta{
			Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_PLUGIN,
			CanonicalName: req.ToolName,
			Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
			Detail: &corev1.ToolInvocationMeta_Plugin{
				Plugin: &corev1.PluginToolDetail{
					PluginId: "verdor-github", PluginDisplayName: "GitHub", ToolName: "get_pr_checks",
					Title: "已检查 PR #251 流水线", CardSchemaVersion: 1,
				},
			},
		},
	}, nil
}

func TestBambooPluginToolRouterUsesNativeBridgeWithTrueL0(t *testing.T) {
	prov := &stubPluginMCPProvider{
		defs: []contracts.MCPToolDefinition{
			{
				Name:                 "plugin__verdor-github__get_pr_checks",
				Description:          "check PR",
				Source:               "plugin",
				SourceID:             "verdor-github",
				DisplayName:          "GitHub",
				TimelineDefaultTitle: "查询 PR 检查流水线",
				TimelineIcon:         "activity",
			},
			{
				Name:        "request_project_mount",
				Description: "mount repo",
				Source:      "builtin",
			},
		},
	}
	router := mcpbridge.NewRouter()
	var observed []contracts.NativeToolEvent
	router.SetNativeToolObserver(observerFunc(func(ev contracts.NativeToolEvent) {
		observed = append(observed, ev)
	}))
	if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
		Name: "daemon", Provider: prov, Executor: prov,
	}); err != nil {
		t.Fatal(err)
	}
	scoped, err := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
		Router: router, ProviderName: "daemon", AllowedPrefixes: []string{"plugin__"},
	})
	if err != nil {
		t.Fatal(err)
	}

	opts := contracts.OpenSessionOptions{
		SessionID:        "sess-bamboo-plug",
		PluginToolRouter: scoped,
		PluginRuntime:    dummyPluginRuntime{},
		PluginTools: []contracts.PluginToolSpec{
			{PluginID: "verdor-github", PluginDisplayName: "GitHub", ToolName: "get_pr_checks", QualifiedName: "plugin__verdor-github__get_pr_checks"},
			{PluginID: "verdor_builtin", ToolName: "request_project_mount", QualifiedName: "request_project_mount"},
		},
	}
	tools := buildSessionToolsWithTracker(opts, nil, nil)

	var foundNativePlugin, foundBuiltinMount bool
	for _, tl := range tools {
		switch tl.Info().Name {
		case "plugin__verdor-github__get_pr_checks":
			nb, ok := tl.(*nativeBridgeTool)
			if !ok {
				t.Fatalf("expected plugin__* tool to use *nativeBridgeTool, got %T", tl)
			}
			foundNativePlugin = true
			if _, err := nb.Execute(context.Background(), json.RawMessage(`{"number":251}`)); err != nil {
				t.Fatalf("execute nativeBridgeTool: %v", err)
			}
		case "request_project_mount":
			if _, ok := tl.(*pluginBridgeTool); !ok {
				t.Fatalf("expected non-plugin__ builtin spec to stay on *pluginBridgeTool, got %T", tl)
			}
			foundBuiltinMount = true
		}
	}
	if !foundNativePlugin || !foundBuiltinMount {
		t.Fatalf("expected both routed plugin tool and preserved builtin mount tool: plugin=%v mount=%v", foundNativePlugin, foundBuiltinMount)
	}
	if len(observed) < 2 || observed[len(observed)-1].Meta.GetPlugin().GetTitle() != "已检查 PR #251 流水线" {
		t.Fatalf("expected rich plugin projection via NativeToolObserver, got %+v", observed)
	}
	inv := bambooToolsToInventory(tools)
	var sawInv bool
	for _, item := range inv {
		if item.Name == "plugin__verdor-github__get_pr_checks" && item.SourceKind == "plugin" && item.DisplayName == "GitHub" {
			sawInv = true
		}
	}
	if !sawInv {
		t.Fatal("expected bambooToolsToInventory to classify routed plugin tool as SourceKind=plugin")
	}
}

type observerFunc func(contracts.NativeToolEvent)

func (f observerFunc) OnNativeToolEvent(ev contracts.NativeToolEvent) { f(ev) }
