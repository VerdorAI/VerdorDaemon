package nativetool

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestUnwrapSixHarnesses(t *testing.T) {
	cases := []struct {
		name            string
		rawTool         string
		rawArgs         string
		wantOrigin      corev1.ToolOrigin
		wantCanonical   string
		wantServer      string
		wantDomain      corev1.NativeToolDomain
		wantAction      string
		wantProxy       bool
		wantIncomplete  bool
		wantPluginID    string
		wantPluginTool  string
		wantViaVerdor   bool
		wantArgsContain string
	}{
		{
			name:          "bamboo bare builtin",
			rawTool:       "verdor_browser_open",
			rawArgs:       `{"url":"https://verdor.dev"}`,
			wantOrigin:    corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			wantCanonical: "verdor_browser_open",
			wantServer:    "verdor",
			wantDomain:    corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER,
			wantAction:    "open",
			wantViaVerdor: true,
		},
		{
			name:          "bamboo legacy rename alias",
			rawTool:       "propose_project_rename",
			rawArgs:       `{"display_name":"幽篁"}`,
			wantOrigin:    corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			wantCanonical: "verdor_propose_project_rename",
			wantServer:    "verdor",
			wantDomain:    corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META,
			wantAction:    "propose_rename",
			wantViaVerdor: true,
		},
		{
			name:          "claude mcp verdor-core prefix",
			rawTool:       "mcp__verdor-core__verdor_artifact_create",
			rawArgs:       `{"title":"方案"}`,
			wantOrigin:    corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			wantCanonical: "verdor_artifact_create",
			wantServer:    "verdor",
			wantDomain:    corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT,
			wantAction:    "create",
			wantViaVerdor: true,
		},
		{
			name:           "claude double prefix verdor plugin",
			rawTool:        "mcp__verdor-core_6b1df96e__plugin__verdor-github__get_issue",
			rawArgs:        `{"number":42}`,
			wantOrigin:     corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_PLUGIN,
			wantCanonical:  "plugin__verdor-github__get_issue",
			wantServer:     "verdor-github",
			wantAction:     "get_issue",
			wantPluginID:   "verdor-github",
			wantPluginTool: "get_issue",
			wantViaVerdor:  true,
		},
		{
			name:          "codex slash verdor-core",
			rawTool:       "verdor-core/request_project_mount",
			rawArgs:       `{"action":"attach"}`,
			wantOrigin:    corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			wantCanonical: "request_project_mount",
			wantServer:    "verdor",
			wantDomain:    corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_WORKSPACE_MOUNT,
			wantAction:    "request_mount",
			wantViaVerdor: true,
		},
		{
			name:          "codex external mcp server",
			rawTool:       "linear/create_issue",
			rawArgs:       `{"title":"bug"}`,
			wantOrigin:    corev1.ToolOrigin_TOOL_ORIGIN_EXTERNAL_MCP,
			wantCanonical: "create_issue",
			wantServer:    "linear",
			wantAction:    "create_issue",
		},
		{
			name:            "antigravity call_mcp_tool object arguments",
			rawTool:         "default_api:call_mcp_tool",
			rawArgs:         `{"ServerName":"verdor-core_abc123","ToolName":"verdor_computer_act","Arguments":{"action":"click"}}`,
			wantOrigin:      corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			wantCanonical:   "verdor_computer_act",
			wantServer:      "verdor",
			wantDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER,
			wantAction:      "act",
			wantProxy:       true,
			wantViaVerdor:   true,
			wantArgsContain: `"click"`,
		},
		{
			name:            "antigravity call_mcp_tool stringified arguments",
			rawTool:         "call_mcp_tool",
			rawArgs:         `{"server_name":"verdor-core","tool_name":"verdor_artifact_update","arguments":"{\"artifact_id\":\"art-1\"}"}`,
			wantOrigin:      corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			wantCanonical:   "verdor_artifact_update",
			wantServer:      "verdor",
			wantDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT,
			wantAction:      "update",
			wantProxy:       true,
			wantViaVerdor:   true,
			wantArgsContain: `"art-1"`,
		},
		{
			name:           "antigravity incomplete streaming proxy",
			rawTool:        "call_mcp_tool",
			rawArgs:        `{}`,
			wantOrigin:     corev1.ToolOrigin_TOOL_ORIGIN_HARNESS_BUILTIN,
			wantCanonical:  "call_mcp_tool",
			wantProxy:      true,
			wantIncomplete: true,
		},
		{
			name:            "grok use_tool verdor-core browser tool_input",
			rawTool:         "use_tool",
			rawArgs:         `{"tool_name":"verdor-core__verdor_browser_open","tool_input":{"url":"https://verdor.dev"}}`,
			wantOrigin:      corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			wantCanonical:   "verdor_browser_open",
			wantServer:      "verdor",
			wantDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER,
			wantAction:      "open",
			wantProxy:       true,
			wantViaVerdor:   true,
			wantArgsContain: `"https://verdor.dev"`,
		},
		{
			name:            "grok use_tool non-verdor builtin stays harness builtin",
			rawTool:         "use_tool",
			rawArgs:         `{"tool_name":"bash","tool_input":{"command":"ls -la"}}`,
			wantOrigin:      corev1.ToolOrigin_TOOL_ORIGIN_HARNESS_BUILTIN,
			wantCanonical:   "bash",
			wantProxy:       true,
			wantViaVerdor:   false,
			wantArgsContain: `"ls -la"`,
		},
		{
			name:           "grok use_tool incomplete streaming proxy",
			rawTool:        "use_tool",
			rawArgs:        `{}`,
			wantOrigin:     corev1.ToolOrigin_TOOL_ORIGIN_HARNESS_BUILTIN,
			wantCanonical:  "use_tool",
			wantProxy:      true,
			wantIncomplete: true,
		},
		{
			name:          "acp lead verb title",
			rawTool:       "Call verdor_browser_click",
			rawArgs:       `{"ref":"e1"}`,
			wantOrigin:    corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			wantCanonical: "verdor_browser_click",
			wantServer:    "verdor",
			wantDomain:    corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER,
			wantAction:    "click",
			wantViaVerdor: true,
		},
		{
			name:          "antigravity eager single-underscore verdor_read_skill",
			rawTool:       "mcp_verdor-core_verdor_read_skill",
			rawArgs:       `{"name":"git-commit","toolSummary":"Read git-commit skill"}`,
			wantOrigin:    corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			wantCanonical: "verdor_read_skill",
			wantServer:    "verdor",
			wantDomain:    corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SKILL,
			wantAction:    "read",
			wantViaVerdor: true,
		},
		{
			name:          "antigravity eager single-underscore default_api prefixed with hex hash",
			rawTool:       "default_api:mcp_verdor-core_6b1df96e_verdor_list_skills",
			rawArgs:       `{"toolSummary":"List enabled skills"}`,
			wantOrigin:    corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			wantCanonical: "verdor_list_skills",
			wantServer:    "verdor",
			wantDomain:    corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SKILL,
			wantAction:    "list",
			wantViaVerdor: true,
		},
		{
			name:           "antigravity eager single-underscore verdor plugin",
			rawTool:        "mcp_verdor-core_plugin__verdor-github__get_issue",
			rawArgs:        `{"number":42,"toolSummary":"Get GitHub issue"}`,
			wantOrigin:     corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_PLUGIN,
			wantCanonical:  "plugin__verdor-github__get_issue",
			wantServer:     "verdor-github",
			wantAction:     "get_issue",
			wantPluginID:   "verdor-github",
			wantPluginTool: "get_issue",
			wantViaVerdor:  true,
		},
		{
			name:          "antigravity eager single-underscore managed external mcp",
			rawTool:       "mcp_verdor-core_mcp__stitch__list_projects",
			rawArgs:       `{"toolSummary":"List Stitch projects"}`,
			wantOrigin:    corev1.ToolOrigin_TOOL_ORIGIN_EXTERNAL_MCP,
			wantCanonical: "mcp__stitch__list_projects",
			wantServer:    "stitch",
			wantAction:    "list_projects",
			wantViaVerdor: true,
		},
		{
			name:          "harness builtin read_file",
			rawTool:       "read_file",
			rawArgs:       `{"path":"README.md"}`,
			wantOrigin:    corev1.ToolOrigin_TOOL_ORIGIN_HARNESS_BUILTIN,
			wantCanonical: "read_file",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Unwrap(tc.rawTool, tc.rawArgs)
			if got.Origin != tc.wantOrigin {
				t.Errorf("Origin = %v, want %v", got.Origin, tc.wantOrigin)
			}
			if got.CanonicalName != tc.wantCanonical {
				t.Errorf("CanonicalName = %q, want %q", got.CanonicalName, tc.wantCanonical)
			}
			if got.ServerID != tc.wantServer {
				t.Errorf("ServerID = %q, want %q", got.ServerID, tc.wantServer)
			}
			if got.Domain != tc.wantDomain {
				t.Errorf("Domain = %v, want %v", got.Domain, tc.wantDomain)
			}
			if got.Action != tc.wantAction {
				t.Errorf("Action = %q, want %q", got.Action, tc.wantAction)
			}
			if got.WasProxyWrapped != tc.wantProxy {
				t.Errorf("WasProxyWrapped = %v, want %v", got.WasProxyWrapped, tc.wantProxy)
			}
			if got.ProxyIncomplete != tc.wantIncomplete {
				t.Errorf("ProxyIncomplete = %v, want %v", got.ProxyIncomplete, tc.wantIncomplete)
			}
			if got.PluginID != tc.wantPluginID || got.PluginToolName != tc.wantPluginTool {
				t.Errorf("Plugin = (%q,%q), want (%q,%q)", got.PluginID, got.PluginToolName, tc.wantPluginID, tc.wantPluginTool)
			}
			if got.ViaVerdorCoreMCP != tc.wantViaVerdor {
				t.Errorf("ViaVerdorCoreMCP = %v, want %v", got.ViaVerdorCoreMCP, tc.wantViaVerdor)
			}
			if tc.wantArgsContain != "" && got.UnwrappedArgs == "" {
				t.Errorf("expected unwrapped args to contain %s, got empty", tc.wantArgsContain)
			}
		})
	}
}

func TestCanonicalArgsHash(t *testing.T) {
	// 空串 / null / {} / 仅 null 键 归约为同一摘要
	hEmpty := CanonicalArgsHash("")
	if CanonicalArgsHash("{}") != hEmpty || CanonicalArgsHash("null") != hEmpty || CanonicalArgsHash(`{"a":null}`) != hEmpty {
		t.Fatal("empty/null/{}/{a:null} must share identical canonical hash")
	}
	if !IsEmptyArgsJSON("") || !IsEmptyArgsJSON(`{"optional":null}`) {
		t.Fatal("IsEmptyArgsJSON should be true for empty and null-only objects")
	}

	// 键序无关 + 数值 1.0 == 1 + null 键裁剪
	h1 := CanonicalArgsHash(`{"b":1.0,"a":"hi","c":null}`)
	h2 := CanonicalArgsHash(`{"a":"hi","b":1}`)
	if h1 != h2 {
		t.Fatalf("expected canonical hash match, got %s vs %s", h1, h2)
	}

	// 忽略引擎注入根对象的 UI 摘要元字段 toolSummary（保证并发 Eager MCP 调用 L1 哈希精确一致）
	if CanonicalArgsHash(`{"name":"go-doc","toolSummary":"Read go-doc skill"}`) != CanonicalArgsHash(`{"name":"go-doc"}`) {
		t.Fatal("CanonicalArgsHash must ignore top-level toolSummary injected by external harnesses")
	}
	if !IsEmptyArgsJSON(`{"toolSummary":"List skills"}`) {
		t.Fatal("object containing only top-level toolSummary must normalize to empty args")
	}

	// 大整数不因 float64 丢精度而碰撞
	big1 := CanonicalArgsHash(`{"id":9007199254740993}`)
	big2 := CanonicalArgsHash(`{"id":9007199254740992}`)
	if big1 == big2 {
		t.Fatal("large 64-bit integers must not collide in CanonicalArgsHash")
	}
}
