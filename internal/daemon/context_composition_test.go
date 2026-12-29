package daemon

import (
	"fmt"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func sumCategories(comp *contracts.ContextCompositionBreakdown) uint64 {
	var total uint64
	for _, c := range comp.Categories {
		total += c.Tokens
	}
	return total
}

func findCategory(t *testing.T, comp *contracts.ContextCompositionBreakdown, cat corev1.ContextCategory) contracts.ContextCategoryBreakdown {
	t.Helper()
	for _, c := range comp.Categories {
		if c.Category == cat {
			return c
		}
	}
	t.Fatalf("category %v not found in %+v", cat, comp)
	return contracts.ContextCategoryBreakdown{}
}

func TestContextCompositionConservationAllModes(t *testing.T) {
	t.Parallel()

	base := ContextStaticBaseline{
		HarnessKind:            corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		InstructionContent:     "Always respond concisely in Chinese and follow project coding rules.",
		RegisteredReposSummary: "Repos: VerdorDaemon, VerdorDesktop",
		SkillsSummary:          "# Verdor Skills\n- verdor-github-help — GitHub PR & CI workflow",
		TotalEnabledSkills:     59,
		ToolSchemaLoadMode:     corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER,
		ExposesMCPTools:        true,
		ToolInventory: []contracts.SessionToolInventoryItem{
			{
				Name:            "verdor_read_skill",
				SourceKind:      "builtin",
				Description:     "Read enabled skill markdown content",
				InputSchemaJSON: `{"type":"object","properties":{"name":{"type":"string"}}}`,
				AlwaysLoaded:    true,
			},
			{
				Name:            "plugin__verdor-github__get_pull_request",
				SourceKind:      "plugin",
				SourceID:        "verdor-github",
				DisplayName:     "GitHub",
				Description:     "Fetch pull request metadata",
				InputSchemaJSON: `{"type":"object","properties":{"repo":{"type":"string"},"number":{"type":"integer"}}}`,
			},
		},
	}

	tracker := NewContextCompositionTracker(base)
	tracker.RecordMessageCommitted(&contracts.StoredMessage{
		Role: corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks: []*corev1.ContentBlock{{
			Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "请查看最新开放的 PR 列表并汇总 CI 状态。"}},
		}},
	}, nil)

	// 1. U == 0 -> ESTIMATED_ONLY，∑ t_i == AnchoredTotalTokens == RawEstimatedTokens，HOST_AND_OTHER == 0。
	est := tracker.BuildSnapshot(0, 0, nil, nil)
	if est.Mode != corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_ESTIMATED_ONLY {
		t.Fatalf("mode = %v, want ESTIMATED_ONLY", est.Mode)
	}
	if len(est.Categories) != 6 || sumCategories(est) != est.AnchoredTotalTokens || est.AnchoredTotalTokens != est.RawEstimatedTokens {
		t.Fatalf("ESTIMATED_ONLY conservation failed: sum=%d anchored=%d raw=%d", sumCategories(est), est.AnchoredTotalTokens, est.RawEstimatedTokens)
	}
	if host := findCategory(t, est, corev1.ContextCategory_CONTEXT_CATEGORY_HOST_AND_OTHER); host.Tokens != 0 {
		t.Fatalf("ESTIMATED_ONLY HOST_AND_OTHER = %d, want 0", host.Tokens)
	}

	// 2. S <= U (外部引擎) -> HYBRID_ANCHORED，残差入 HOST_AND_OTHER，∑ t_i == U。
	const uHybrid = uint64(50000)
	hyb := tracker.BuildSnapshot(uHybrid, 0, nil, nil)
	if hyb.Mode != corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_HYBRID_ANCHORED {
		t.Fatalf("mode = %v, want HYBRID_ANCHORED", hyb.Mode)
	}
	if sumCategories(hyb) != uHybrid || hyb.AnchoredTotalTokens != uHybrid {
		t.Fatalf("HYBRID_ANCHORED conservation failed: sum=%d want=%d", sumCategories(hyb), uHybrid)
	}
	if host := findCategory(t, hyb, corev1.ContextCategory_CONTEXT_CATEGORY_HOST_AND_OTHER); host.Tokens != uHybrid-hyb.RawEstimatedTokens {
		t.Fatalf("HOST_AND_OTHER = %d, want %d", host.Tokens, uHybrid-hyb.RawEstimatedTokens)
	}

	// 3. S <= U (Bamboo 透明模式) -> TRANSPARENT_CALIBRATED。
	bambooBase := base
	bambooBase.HarnessKind = corev1.HarnessKind_HARNESS_KIND_BAMBOO
	bambooBase.IsTransparent = true
	bambooTracker := NewContextCompositionTracker(bambooBase)
	trSnap := bambooTracker.BuildSnapshot(10000, 0, nil, nil)
	if trSnap.Mode != corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_TRANSPARENT_CALIBRATED || sumCategories(trSnap) != 10000 {
		t.Fatalf("expected TRANSPARENT_CALIBRATED with sum=10000, got mode=%v sum=%d", trSnap.Mode, sumCategories(trSnap))
	}

	// 4. S > U -> SCALED_TO_TOTAL，最大余数法守恒缩放，∑ t_i == U 且 HOST_AND_OTHER == 0。
	const uSmall = uint64(37)
	scaled := tracker.BuildSnapshot(uSmall, 0, nil, nil)
	if scaled.Mode != corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_SCALED_TO_TOTAL {
		t.Fatalf("mode = %v, want SCALED_TO_TOTAL", scaled.Mode)
	}
	if sumCategories(scaled) != uSmall || scaled.AnchoredTotalTokens != uSmall {
		t.Fatalf("SCALED_TO_TOTAL conservation failed: sum=%d want=%d", sumCategories(scaled), uSmall)
	}
	if host := findCategory(t, scaled, corev1.ContextCategory_CONTEXT_CATEGORY_HOST_AND_OTHER); host.Tokens != 0 {
		t.Fatalf("SCALED_TO_TOTAL HOST_AND_OTHER = %d, want 0", host.Tokens)
	}
	for _, c := range scaled.Categories {
		if len(c.SubItems) == 0 {
			continue
		}
		var subSum uint64
		for _, s := range c.SubItems {
			subSum += s.Tokens
		}
		if subSum != c.Tokens {
			t.Fatalf("scaled category %v sub-item sum %d != category tokens %d", c.Category, subSum, c.Tokens)
		}
	}
}

func TestContextCompositionLazyVsEagerAndCompactionReset(t *testing.T) {
	t.Parallel()

	largeSchema := `{"type":"object","properties":{"payload":{"type":"string","description":"` + strings.Repeat("schema_field ", 40) + `"}}}`
	inv := []contracts.SessionToolInventoryItem{
		{Name: "verdor_read_skill", SourceKind: "builtin", Description: "Read skill", InputSchemaJSON: largeSchema, AlwaysLoaded: true},
		{Name: "mcp__stitch__generate", SourceKind: "external_mcp", SourceID: "stitch", DisplayName: "stitch", Description: "Generate UI", InputSchemaJSON: largeSchema},
		{Name: "plugin__verdor-github__gh", SourceKind: "plugin", SourceID: "verdor-github", DisplayName: "GitHub", Description: "GitHub CLI", InputSchemaJSON: largeSchema},
	}

	eager := NewContextCompositionTracker(ContextStaticBaseline{
		ToolSchemaLoadMode: corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER,
		ExposesMCPTools:    true,
		ToolInventory:      inv,
	})
	lazy := NewContextCompositionTracker(ContextStaticBaseline{
		ToolSchemaLoadMode: corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_LAZY,
		ExposesMCPTools:    true,
		ToolInventory:      inv,
	})

	eagerTools := findCategory(t, eager.BuildSnapshot(0, 0, nil, nil), corev1.ContextCategory_CONTEXT_CATEGORY_TOOLS_AND_MCP)
	lazyBefore := findCategory(t, lazy.BuildSnapshot(0, 0, nil, nil), corev1.ContextCategory_CONTEXT_CATEGORY_TOOLS_AND_MCP)
	if eagerTools.ActiveCount != 3 || lazyBefore.ActiveCount != 1 {
		t.Fatalf("want eager active=3 lazy active=1 (AlwaysLoaded only), got eager=%d lazy=%d", eagerTools.ActiveCount, lazyBefore.ActiveCount)
	}
	if lazyBefore.Tokens >= eagerTools.Tokens {
		t.Fatalf("lazy tokens (%d) should be smaller than eager tokens (%d)", lazyBefore.Tokens, eagerTools.Tokens)
	}

	// 调用 stitch 工具后，本压缩周期内激活其完整 Schema。
	lazy.RecordMessageCommitted(&contracts.StoredMessage{
		Role: corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
		Blocks: []*corev1.ContentBlock{{
			Block: &corev1.ContentBlock_ToolUse{
				ToolUse: &corev1.ToolUseContentBlock{
					ToolCallId: "tc-1",
					ToolName:   "mcp__verdor-core__mcp__stitch__generate",
					InputJson:  `{"payload":"hello"}`,
				},
			},
		}},
	}, nil)
	lazyAfterCall := findCategory(t, lazy.BuildSnapshot(0, 0, nil, nil), corev1.ContextCategory_CONTEXT_CATEGORY_TOOLS_AND_MCP)
	if lazyAfterCall.ActiveCount != 2 || lazyAfterCall.Tokens <= lazyBefore.Tokens {
		t.Fatalf("expected stitch activation to raise active=2 and tokens>%d, got active=%d tokens=%d", lazyBefore.Tokens, lazyAfterCall.ActiveCount, lazyAfterCall.Tokens)
	}

	// 压缩后清空本周期激活集并记录摘要，恢复仅 AlwaysLoaded 激活。
	lazy.OnCompacted("Compacted conversation summary for next cycle.")
	postCompact := lazy.BuildSnapshot(0, 0, nil, nil)
	lazyAfterCompact := findCategory(t, postCompact, corev1.ContextCategory_CONTEXT_CATEGORY_TOOLS_AND_MCP)
	if lazyAfterCompact.ActiveCount != 1 {
		t.Fatalf("after compaction lazy active must reset to 1, got %d", lazyAfterCompact.ActiveCount)
	}
	convAfterCompact := findCategory(t, postCompact, corev1.ContextCategory_CONTEXT_CATEGORY_CONVERSATION)
	if convAfterCompact.Tokens == 0 || len(convAfterCompact.SubItems) != 1 || convAfterCompact.SubItems[0].Kind != "summary" {
		t.Fatalf("expected compaction summary sub-item, got %+v", convAfterCompact)
	}
}

func TestContextCompositionSkillAttributionAndIdempotentInFlightOverlay(t *testing.T) {
	t.Parallel()

	tracker := NewContextCompositionTracker(ContextStaticBaseline{
		SkillsSummary:      "# Verdor Skills\n- verdor-github-help — GitHub guide",
		TotalEnabledSkills: 10,
	})

	// 模拟步中 turnAccumulator：含一次 Antigravity 省略 Output 但带有 ContentBytes 的 verdor_read_skill，
	// 以及一次代理壳 call_mcp_tool(verdor_read_skill) 无 ContentBytes 走 cold lookup 兜底。
	var acc turnAccumulator
	acc.reset("turn-1")
	acc.blocks = []*corev1.ContentBlock{
		{
			Block: &corev1.ContentBlock_ToolUse{
				ToolUse: &corev1.ToolUseContentBlock{
					ToolCallId: "tc-skill-1",
					ToolName:   "mcp__verdor-core__verdor_read_skill",
					InputJson:  `{"name":"verdor-github-help"}`,
				},
			},
		},
		{
			Block: &corev1.ContentBlock_ToolResult{
				ToolResult: &corev1.ToolResultContentBlock{
					ToolCallId: "tc-skill-1",
					ToolName:   "mcp__verdor-core__verdor_read_skill",
					Output:     "", // 模拟 ACP 省略工具输出正文
					ToolMeta: &corev1.ToolInvocationMeta{
						CanonicalName: "verdor_read_skill",
						Detail: &corev1.ToolInvocationMeta_Skill{
							Skill: &corev1.SkillToolDetail{
								Action:       "read",
								SkillName:    "verdor-github-help",
								ContentBytes: 12000,
							},
						},
					},
				},
			},
		},
		{
			Block: &corev1.ContentBlock_ToolUse{
				ToolUse: &corev1.ToolUseContentBlock{
					ToolCallId: "tc-skill-2",
					ToolName:   "call_mcp_tool",
					InputJson:  `{"ServerName":"verdor-core","ToolName":"verdor_read_skill","Arguments":{"name":"go-doc"}}`,
				},
			},
		},
		{
			Block: &corev1.ContentBlock_ToolResult{
				ToolResult: &corev1.ToolResultContentBlock{
					ToolCallId: "tc-skill-2",
					ToolName:   "call_mcp_tool",
					Output:     "",
				},
			},
		},
	}
	acc.text.WriteString("Draft response in flight")

	lookup := func(name string) uint64 {
		if name == "go-doc" {
			return 6000
		}
		return 0
	}

	// 步中连续 3 次 BuildSnapshot 必须完全幂等（不重复叠加）。
	s1 := tracker.BuildSnapshot(50000, 0, &acc, lookup)
	s2 := tracker.BuildSnapshot(50000, 0, &acc, lookup)
	s3 := tracker.BuildSnapshot(50000, 0, &acc, lookup)
	if s1.RawEstimatedTokens != s2.RawEstimatedTokens || s2.RawEstimatedTokens != s3.RawEstimatedTokens {
		t.Fatalf("inFlightOverlay must be idempotent across steps: %d, %d, %d", s1.RawEstimatedTokens, s2.RawEstimatedTokens, s3.RawEstimatedTokens)
	}

	skillsCat := findCategory(t, s1, corev1.ContextCategory_CONTEXT_CATEGORY_SKILLS)
	if skillsCat.ActiveCount != 2 {
		t.Fatalf("expected 2 read skills attributed to SKILLS, got active=%d subs=%+v", skillsCat.ActiveCount, skillsCat.SubItems)
	}
	var foundGH, foundGoDoc, foundIndex bool
	for _, sub := range skillsCat.SubItems {
		if sub.Kind == "skill_index" {
			foundIndex = true
			if sub.ActiveCount != 2 || sub.ItemCount != 10 {
				t.Fatalf("skill_index must report ActiveCount=2 ItemCount=10, got %+v", sub)
			}
		}
		if sub.Kind == "skill_body" && sub.Label == "verdor-github-help" && sub.Tokens == 4000 {
			foundGH = true
		}
		if sub.Kind == "skill_body" && sub.Label == "go-doc" && sub.Tokens == 2000 {
			foundGoDoc = true
		}
	}
	if !foundIndex || !foundGH || !foundGoDoc {
		t.Fatalf("expected skill_index(active=2), verdor-github-help(4000) and go-doc(2000) in SKILLS, got %+v", skillsCat.SubItems)
	}
	// 技能读取绝不能在 TOOL_ACTIVITY 重复记账。
	activityCat := findCategory(t, s1, corev1.ContextCategory_CONTEXT_CATEGORY_TOOL_ACTIVITY)
	if activityCat.Tokens != 0 {
		t.Fatalf("verdor_read_skill must not be double-counted in TOOL_ACTIVITY, got %+v", activityCat)
	}
}

func TestContextCompositionTop8TruncationAndNoLocalizedLabels(t *testing.T) {
	t.Parallel()

	tracker := NewContextCompositionTracker(ContextStaticBaseline{
		InstructionContent:     "Rule",
		RegisteredReposSummary: "Repos",
		SkillsSummary:          "Skills",
	})
	var blocks []*corev1.ContentBlock
	for i := 1; i <= 12; i++ {
		name := fmt.Sprintf("custom_tool_%02d", i)
		blocks = append(blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_ToolResult{
				ToolResult: &corev1.ToolResultContentBlock{
					ToolCallId: fmt.Sprintf("tc-%d", i),
					ToolName:   name,
					Output:     strings.Repeat("x", i*200),
				},
			},
		})
	}
	tracker.RecordMessageCommitted(&contracts.StoredMessage{
		Role:   corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
		Blocks: blocks,
	}, nil)

	snap := tracker.BuildSnapshot(0, 0, nil, nil)
	act := findCategory(t, snap, corev1.ContextCategory_CONTEXT_CATEGORY_TOOL_ACTIVITY)
	if len(act.SubItems) != 9 {
		t.Fatalf("expected Top 8 + other = 9 sub-items, got %d: %+v", len(act.SubItems), act.SubItems)
	}
	last := act.SubItems[8]
	if last.Key != "other" || last.Kind != "other" || last.Label != "" {
		t.Fatalf("overflow item must be key=other kind=other label='', got %+v", last)
	}
	// 核验结构性 sub_items 严禁出现本地化文案（Label 必须为空）。
	structuralKinds := map[string]bool{
		"instruction": true, "repos": true, "env_preamble": true,
		"skill_index": true, "skill_delta": true, "builtin_tools": true,
		"messages": true, "summary": true, "tool_input": true,
		"reasoning": true, "other": true,
	}
	for _, cat := range snap.Categories {
		for _, sub := range cat.SubItems {
			if structuralKinds[sub.Kind] && sub.Label != "" {
				t.Fatalf("structural sub-item kind=%q must leave Label empty for client i18n, got %q", sub.Kind, sub.Label)
			}
		}
	}
}

func TestContextCompositionRebuildSegmentAndDualCompactionWatermark(t *testing.T) {
	t.Parallel()

	tracker := NewContextCompositionTracker(ContextStaticBaseline{})
	msgs := []*contracts.StoredMessage{
		{Seq: 2, SegmentID: 1, TurnID: "t1", Role: corev1.MessageRole_MESSAGE_ROLE_USER, Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: strings.Repeat("seg1 ", 500)}}}}},
		{Seq: 5, SegmentID: 2, TurnID: "t2", Role: corev1.MessageRole_MESSAGE_ROLE_USER, Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: strings.Repeat("compacted ", 500)}}}}},
		{Seq: 12, SegmentID: 2, TurnID: "t3", Role: corev1.MessageRole_MESSAGE_ROLE_USER, Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "surviving turn message"}}}}},
	}
	// 双源水位：sessions.compacted_through_seq=3，但 compaction_updated(completed) seq=8 更高 -> 仅 seq>8 且 seg==2 存活。
	tracker.RebuildFromMessages(msgs, 2, 3, "old summary", 8, "newer event summary", nil)
	snap := tracker.BuildSnapshot(0, 0, nil, nil)
	conv := findCategory(t, snap, corev1.ContextCategory_CONTEXT_CATEGORY_CONVERSATION)
	if conv.ItemCount != 1 {
		t.Fatalf("expected only 1 surviving message after segment+dual-compaction filter, got %d (%+v)", conv.ItemCount, conv)
	}
	var hasSummary bool
	for _, s := range conv.SubItems {
		if s.Kind == "summary" && s.Tokens > 0 {
			hasSummary = true
		}
	}
	if !hasSummary {
		t.Fatalf("expected compaction summary sub-item from newer compaction event, got %+v", conv.SubItems)
	}

	// 防御性校验：空活跃段（仅存在其他段消息）重建时绝不残留旧 conv:summary。
	tracker.RebuildFromMessages(msgs[:1], 2, 10, "stale summary", 12, "stale ev summary", nil)
	emptySnap := tracker.BuildSnapshot(0, 0, nil, nil)
	if convEmpty := findCategory(t, emptySnap, corev1.ContextCategory_CONTEXT_CATEGORY_CONVERSATION); convEmpty.Tokens != 0 {
		t.Fatalf("empty active segment must clear stale summary, got %+v", convEmpty)
	}

	// Bamboo 透明模式配置全局 Instruction 时仍须同时累加内置系统人设（不因 instrTokens > 0 被跳过）。
	bOnlyInstr := NewContextCompositionTracker(ContextStaticBaseline{InstructionContent: "Custom user rule"})
	bWithPersona := NewContextCompositionTracker(ContextStaticBaseline{
		InstructionContent:  "Custom user rule",
		BambooBuiltinPrompt: contracts.BambooBuiltinPersonaPrompt,
		IsTransparent:       true,
	})
	sysPlain := findCategory(t, bOnlyInstr.BuildSnapshot(0, 0, nil, nil), corev1.ContextCategory_CONTEXT_CATEGORY_SYSTEM_INSTRUCTIONS)
	sysBamboo := findCategory(t, bWithPersona.BuildSnapshot(0, 0, nil, nil), corev1.ContextCategory_CONTEXT_CATEGORY_SYSTEM_INSTRUCTIONS)
	if sysBamboo.Tokens <= sysPlain.Tokens {
		t.Fatalf("Bamboo transparent mode with Instruction must still count BuiltinPersonaPrompt: bamboo=%d plain=%d", sysBamboo.Tokens, sysPlain.Tokens)
	}
}
