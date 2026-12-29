package nativetool

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"google.golang.org/protobuf/proto"
)

func TestSanitizeCompactTimelineSduiAllowlistAliasesAndStripping(t *testing.T) {
	nodes := []*pluginv1.ViewNode{
		{
			Id:                "root-stack",
			Kind:              "stack",
			PropsJson:         `{"direction":"horizontal","dataKey":"leak_key","actionId":"bad_act"}`,
			DataKey:           "secret_slice",
			ActionId:          "evil_action",
			ActionKind:        "invoke",
			ActionPayloadJson: `{"danger":true}`,
			StateKey:          "tab",
			VisibleWhen:       "always",
			Children: []*pluginv1.ViewNode{
				{
					Id:        "kv-1",
					Kind:      "kv_list", // 应规范映射为 "kv"
					Label:     "路径 /Users/me/.verdor/daemon/p/abcdef12/a.go",
					PropsJson: `{"items":[{"k":"a","v":"https://u:p@example.com/path#frag"}]}`,
				},
				{
					Id:        "md-1",
					Kind:      "markdown",
					Text:      "摘要文本",
					PropsJson: `{"mermaidField":"graph TD; A-->B","url":"javascript:alert(1)"}`,
				},
				{
					Id:   "banned-button",
					Kind: "button",
					Text: "禁止按钮",
				},
				{
					Id:   "banned-diff",
					Kind: "diff_viewer",
				},
				{
					Id:        "grid-stack",
					Kind:      "stack",
					PropsJson: `{"direction":"grid"}`, // grid 严禁放行，归一化为 col
					Children: []*pluginv1.ViewNode{
						{
							Id:   "depth3-text",
							Kind: "text",
							Text: "第 3 层允许",
							Children: []*pluginv1.ViewNode{
								{Id: "depth4-drop", Kind: "text", Text: "第 4 层必须裁剪"},
							},
						},
					},
				},
			},
		},
		{
			Id:        "tbl-1",
			Kind:      "table",
			PropsJson: `{"searchable":true,"sortable":true,"columns":["c1","c2","c3","c4","c5"],"rows":[["1","2","3","4","5"],["a","b","c","d","e"]]}`,
		},
	}

	encoded := SanitizeCompactTimelineSdui(nodes)
	if encoded == "" {
		t.Fatal("expected non-empty sanitized compact SDUI JSON")
	}
	if len(encoded) > MaxCompactSduiJSONBytes {
		t.Fatalf("encoded compact SDUI exceeds 6 KiB: %d", len(encoded))
	}
	// 严禁出现交互/取数/危险字段或被禁原语。
	for _, forbidden := range []string{
		"secret_slice", "evil_action", "mermaidField", "searchable", "sortable",
		"javascript:", "banned-button", "diff_viewer", "depth4-drop", ".verdor", "u:p@",
	} {
		if strings.Contains(encoded, forbidden) {
			t.Fatalf("forbidden content %q leaked in compact SDUI: %s", forbidden, encoded)
		}
	}

	var decoded []compactTimelineSduiNode
	if err := json.Unmarshal([]byte(encoded), &decoded); err != nil {
		t.Fatalf("unmarshal sanitized SDUI: %v", err)
	}
	if len(decoded) != 2 {
		t.Fatalf("expected 2 root nodes, got %d", len(decoded))
	}
	if !strings.Contains(decoded[0].PropsJSON, `"direction":"row"`) {
		t.Fatalf("expected horizontal normalized to row, got %s", decoded[0].PropsJSON)
	}
	if len(decoded[0].Children) != 3 {
		t.Fatalf("expected 3 allowed children (kv, markdown, stack), got %d", len(decoded[0].Children))
	}
	if decoded[0].Children[0].Kind != "kv" {
		t.Fatalf("expected kv_list normalized to kv, got %q", decoded[0].Children[0].Kind)
	}
	if !strings.Contains(decoded[0].Children[2].PropsJSON, `"direction":"col"`) {
		t.Fatalf("expected grid normalized to col, got %s", decoded[0].Children[2].PropsJSON)
	}
	if len(decoded[0].Children[2].Children) != 1 || len(decoded[0].Children[2].Children[0].Children) != 0 {
		t.Fatalf("expected depth <= 3 truncation, got %+v", decoded[0].Children[2].Children)
	}
	var tblProps map[string]any
	if err := json.Unmarshal([]byte(decoded[1].PropsJSON), &tblProps); err != nil {
		t.Fatalf("unmarshal table props: %v", err)
	}
	if cols, _ := tblProps["columns"].([]any); len(cols) != 4 {
		t.Fatalf("expected table columns capped at 4, got %d", len(cols))
	}
	if rows, _ := tblProps["rows"].([]any); len(rows) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(rows))
	} else if r0, _ := rows[0].([]any); len(r0) != 4 {
		t.Fatalf("expected each row capped at 4 cols, got %d", len(r0))
	}
}

func TestSanitizeCompactTimelineSduiNodeCountAndSizeBudget(t *testing.T) {
	many := make([]*pluginv1.ViewNode, 0, 40)
	for i := 0; i < 40; i++ {
		many = append(many, &pluginv1.ViewNode{
			Id:   fmt.Sprintf("n-%d", i),
			Kind: "text",
			Text: fmt.Sprintf("条目 %d %s", i, strings.Repeat("甲", 120)),
		})
	}
	encoded := SanitizeCompactTimelineSdui(many)
	if len(encoded) == 0 || len(encoded) > MaxCompactSduiJSONBytes {
		t.Fatalf("expected bounded compact SDUI in (0, %d], got %d", MaxCompactSduiJSONBytes, len(encoded))
	}
	var decoded []compactTimelineSduiNode
	if err := json.Unmarshal([]byte(encoded), &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded) > MaxCompactSduiNodes {
		t.Fatalf("expected <= %d nodes, got %d", MaxCompactSduiNodes, len(decoded))
	}
}

func TestSanitizePluginToolDetailAndFourLevelBudgetDegradation(t *testing.T) {
	// 1. 23 项图标白名单校验与清洗幂等性。
	if !IsAllowedPluginTimelineIcon("git-commit-horizontal") || !IsAllowedPluginTimelineIcon("shield-check") || IsAllowedPluginTimelineIcon("evil-svg") {
		t.Fatal("unexpected IsAllowedPluginTimelineIcon result")
	}
	if NormalizePluginTimelineIcon("evil-svg") != "puzzle" || NormalizePluginTone("done") != "done" || NormalizePluginTone("neon") != "default" {
		t.Fatal("unexpected icon/tone normalization")
	}

	makeRichMeta := func() *corev1.ToolInvocationMeta {
		sdui := SanitizeCompactTimelineSdui([]*pluginv1.ViewNode{
			{Id: "t1", Kind: "text", Text: strings.Repeat("详", 400)},
		})
		return &corev1.ToolInvocationMeta{
			Origin:            corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_PLUGIN,
			CanonicalName:     "plugin__verdor-github__get_pr_checks",
			ServerId:          "verdor-github",
			NativeAction:      "get_pr_checks",
			NativeExecutionId: "nt_123",
			Phase:             corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
			Detail: &corev1.ToolInvocationMeta_Plugin{
				Plugin: &corev1.PluginToolDetail{
					PluginId:          "verdor-github",
					PluginDisplayName: "GitHub",
					ToolName:          "get_pr_checks",
					Title:             "已检查 PR #251 /Users/u/.verdor/daemon/p/cafe01/x.go",
					Subtitle:          "https://tok:sec@github.com/org/repo/pull/251#top",
					Icon:              "unknown-icon",
					Tone:              "done",
					Badges: []*corev1.PluginToolBadge{
						{Label: "10 通过", Tone: "done"},
						{Label: "2 失败", Tone: "destructive"},
					},
					Fields: []*corev1.PluginToolField{
						{Label: "仓库", Value: strings.Repeat("a", 150), Monospace: true},
						{Label: "分支", Value: strings.Repeat("b", 150), Monospace: true},
					},
					Actions: []*corev1.PluginToolAction{
						{
							Id:          "a1",
							Label:       "查看检查",
							Icon:        "git-pull-request",
							Tone:        "primary",
							Kind:        corev1.PluginToolActionKind_PLUGIN_TOOL_ACTION_KIND_OPEN_VIEW,
							TargetId:    "pr-org/repo#251",
							PayloadJson: fmt.Sprintf(`{"openSheet":true,"pad":"%s"}`, strings.Repeat("p", 300)),
						},
						{
							Id:          "a2",
							Label:       "跳文件",
							Kind:        corev1.PluginToolActionKind_PLUGIN_TOOL_ACTION_KIND_NAVIGATE_TARGET,
							PayloadJson: `{"module":"files","mountId":"m1","relativePath":"a.go"}`,
						},
					},
					CompactSduiTitle:  "失败检查项",
					CompactSduiJson:   sdui,
					HasLiveProgress:   true,
					CardSchemaVersion: 1,
				},
			},
		}
	}

	sanitized := SanitizeAndBoundMeta(makeRichMeta())
	p := sanitized.GetPlugin()
	if p == nil || p.GetIcon() != "puzzle" || strings.Contains(p.GetTitle(), ".verdor") || strings.Contains(p.GetSubtitle(), "tok:sec") {
		t.Fatalf("unexpected sanitized PluginToolDetail: %+v", p)
	}
	if proto.Size(sanitized) > MaxMetaProtoBytes {
		t.Fatalf("sanitized meta exceeded 16 KiB: %d", proto.Size(sanitized))
	}

	// 2. 验证四级确定性降级：
	// Level ①：剥离 compact_sdui_json 后立即满足预算，保留 fields/badges/actions。
	m1 := SanitizeAndBoundMeta(makeRichMeta())
	noSdui := proto.Clone(m1).(*corev1.ToolInvocationMeta)
	noSdui.GetPlugin().CompactSduiJson = ""
	noSdui.GetPlugin().CompactSduiTitle = ""
	enforceByteBudgetWithLimit(m1, proto.Size(noSdui)+8)
	if m1.GetPlugin().GetCompactSduiJson() != "" || len(m1.GetPlugin().GetFields()) == 0 || len(m1.GetPlugin().GetActions()) != 2 {
		t.Fatalf("Level 1 degradation expected only SDUI stripped: %+v", m1.GetPlugin())
	}

	// Level ②：进一步清空 fields/badges，保留 actions。
	m2 := SanitizeAndBoundMeta(makeRichMeta())
	noFields := proto.Clone(noSdui).(*corev1.ToolInvocationMeta)
	noFields.GetPlugin().Fields = nil
	noFields.GetPlugin().Badges = nil
	enforceByteBudgetWithLimit(m2, proto.Size(noFields)+8)
	if len(m2.GetPlugin().GetFields()) != 0 || len(m2.GetPlugin().GetBadges()) != 0 || len(m2.GetPlugin().GetActions()) != 2 {
		t.Fatalf("Level 2 degradation expected fields/badges cleared and actions kept: %+v", m2.GetPlugin())
	}

	// Level ③：裁剪 actions[].payload_json 并移除失载荷的 NAVIGATE_TARGET，保留 OPEN_VIEW。
	m3 := SanitizeAndBoundMeta(makeRichMeta())
	noPayload := proto.Clone(noFields).(*corev1.ToolInvocationMeta)
	noPayload.GetPlugin().Actions = []*corev1.PluginToolAction{noPayload.GetPlugin().Actions[0]}
	noPayload.GetPlugin().Actions[0].PayloadJson = ""
	enforceByteBudgetWithLimit(m3, proto.Size(noPayload)+8)
	if len(m3.GetPlugin().GetActions()) != 1 || m3.GetPlugin().GetActions()[0].GetPayloadJson() != "" {
		t.Fatalf("Level 3 degradation expected payload cleared and navigate action dropped: %+v", m3.GetPlugin().GetActions())
	}

	// Level ④：仅保留核心 plugin_id / plugin_display_name / tool_name / title / subtitle。
	m4 := SanitizeAndBoundMeta(makeRichMeta())
	coreOnly := proto.Clone(noPayload).(*corev1.ToolInvocationMeta)
	coreOnly.GetPlugin().Actions = nil
	coreOnly.GetPlugin().Icon = ""
	coreOnly.GetPlugin().Tone = ""
	enforceByteBudgetWithLimit(m4, proto.Size(coreOnly)+4)
	if m4.GetPlugin() == nil || len(m4.GetPlugin().GetActions()) != 0 || m4.GetPlugin().GetPluginId() != "verdor-github" || m4.GetPlugin().GetTitle() == "" {
		t.Fatalf("Level 4 degradation expected core fields preserved: %+v", m4.GetPlugin())
	}
}

func TestSanitizeCompactTimelineSduiDropsNonStringURLsAndPreservesNullTableCells(t *testing.T) {
	encoded := SanitizeCompactTimelineSdui([]*pluginv1.ViewNode{
		{
			Id:        "link-bad-types",
			Kind:      "text",
			Text:      "安全检查",
			PropsJson: `{"url":["https://evil.test"],"href":{"to":"javascript:1"},"src":123,"safe":"ok"}`,
		},
		{
			Id:        "tbl-null-cell",
			Kind:      "table",
			PropsJson: `{"columns":["ID","Author","Status","Dur"],"rows":[["#1",null,"PASS","3s"]]}`,
		},
	})
	var decoded []compactTimelineSduiNode
	if err := json.Unmarshal([]byte(encoded), &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(decoded))
	}
	var linkProps map[string]any
	if err := json.Unmarshal([]byte(decoded[0].PropsJSON), &linkProps); err != nil {
		t.Fatalf("unmarshal link props: %v", err)
	}
	for _, k := range []string{"url", "href", "src"} {
		if _, exists := linkProps[k]; exists {
			t.Fatalf("expected non-string %q dropped, got %v", k, linkProps)
		}
	}
	if linkProps["safe"] != "ok" {
		t.Fatalf("expected safe prop preserved, got %v", linkProps)
	}
	var tblProps map[string]any
	if err := json.Unmarshal([]byte(decoded[1].PropsJSON), &tblProps); err != nil {
		t.Fatalf("unmarshal table props: %v", err)
	}
	rows, _ := tblProps["rows"].([]any)
	row0, _ := rows[0].([]any)
	if len(row0) != 4 || row0[0] != "#1" || row0[1] != "" || row0[2] != "PASS" || row0[3] != "3s" {
		t.Fatalf("expected null table cell preserved as empty string without column shift, got %#v", row0)
	}
}
