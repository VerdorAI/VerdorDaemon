package platformai

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

func TestPostTurnBundle_DynamicPromptPayloadAndStrictGatingMatrix(t *testing.T) {
	ctx := context.Background()
	existingTags := []ExistingTagHint{
		{TagID: "tag-bug", Name: "缺陷排查", Icon: "bug", ColorToken: "vermilion", AlreadyBound: true},
		{TagID: "tag-opt", Name: "进阶优化", Icon: "sparkles", ColorToken: "bamboo", AlreadyBound: false},
		{TagID: "tag-arch", Name: "架构重构", Icon: "layers", ColorToken: "lapis", AlreadyBound: false},
	}

	// 模型故意每次都吐出全量字段 + 已废弃旧字段 next/blockers + 未在白名单的新标签，
	// 用以验证：未开启开关对应字段 100% 被门控层静默忽略，绝不越权流出。
	rogueResponse := "```json\n" + `{
		"done": ["已完成单次合并调度器接线"],
		"next": ["旧版废弃下一步字段必须忽略"],
		"blockers": ["旧版废弃阻塞字段必须忽略"],
		"next_actions": ["1. 补充后端合并门控单测", "核查前端双主题渲染", "超长条目被允许截断或跳过"],
		"tags": {
			"add": ["进阶优化", "未在白名单的幻觉标签", "缺陷排查"],
			"remove": ["缺陷排查", "未绑定的架构重构"]
		},
		"unexpected_key": "should_be_ignored"
	}` + "\n```"

	for bits := 0; bits < 8; bits++ {
		wantMask := PostTurnMask{
			Recap:       bits&1 != 0,
			NextActions: bits&2 != 0,
			AutoTag:     bits&4 != 0,
		}
		name := strings.Join(wantMask.FeatureStrings(), "+")
		if name == "" {
			name = "none"
		}
		t.Run(name, func(t *testing.T) {
			m := assistanceConfig(t)
			setCapabilities(t, m, true, "vendor/C", map[string]bool{
				string(FeatureSessionRecap):          wantMask.Recap,
				string(FeatureNextActionSuggestions): wantMask.NextActions,
				string(FeatureAutoTag):               wantMask.AutoTag,
			})

			var (
				calls      int
				gotSystem  string
				gotPayload map[string]any
			)
			r := NewRunner(m).WithClientBuilder(func(ResolvedModelTarget) (bamboo.BambooClient, error) {
				return &mockBambooClient{
					completeFn: func(_ context.Context, messages []bamboo.BambooMessage, system string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
						calls++
						gotSystem = system
						if rawUser := extractBundleTestMessageText(messages); rawUser != "" {
							_ = json.Unmarshal([]byte(rawUser), &gotPayload)
						}
						return &bamboo.Response{
							Content: []bamboo.ContentBlock{bamboo.NewTextBlock(rogueResponse)},
							Usage:   bamboo.Usage{InputTokens: 60, OutputTokens: 35},
						}, nil
					},
				}, nil
			})

			grant, err := r.PreparePostTurnBundle(ctx, true)
			if !wantMask.Any() {
				if !errors.Is(err, contracts.ErrCapabilityDisabled) || grant != nil || calls != 0 {
					t.Fatalf("expected ErrCapabilityDisabled and 0 calls when all features off, got grant=%v err=%v calls=%d", grant, err, calls)
				}
				return
			}
			if err != nil || grant == nil {
				t.Fatalf("PreparePostTurnBundle failed: %v", err)
			}
			if grant.Mask() != wantMask {
				t.Fatalf("unexpected grant mask: got %+v want %+v", grant.Mask(), wantMask)
			}

			res, err := grant.Generate(ctx, wantMask, PostTurnBundleInput{
				Title:        "平台高阶能力优化",
				PreviousDone: []string{"历史已完成条目"},
				Turns:        []VisibleTurn{{User: "合并回合后整理请求", Assistant: "已完成合并底座设计"}},
				ExistingTags: existingTags,
			}, "auto")
			if err != nil {
				t.Fatalf("Generate failed: %v", err)
			}
			if calls != 1 {
				t.Fatalf("must execute exactly 1 LLM call, got %d", calls)
			}

			// 1. 校验按需 System Prompt 与最小 User Payload：未开启的能力绝不注入提示词与材料。
			if strings.Contains(gotSystem, `"done"`) != wantMask.Recap {
				t.Fatalf("system prompt recap mismatch (want=%v): %s", wantMask.Recap, gotSystem)
			}
			if strings.Contains(gotSystem, `"next_actions"`) != wantMask.NextActions {
				t.Fatalf("system prompt next_actions mismatch (want=%v): %s", wantMask.NextActions, gotSystem)
			}
			if strings.Contains(gotSystem, `"tags"`) != wantMask.AutoTag {
				t.Fatalf("system prompt tags mismatch (want=%v): %s", wantMask.AutoTag, gotSystem)
			}
			if _, hasPrev := gotPayload["previous_done"]; hasPrev != wantMask.Recap {
				t.Fatalf("payload previous_done mismatch (want=%v): %+v", wantMask.Recap, gotPayload)
			}
			if _, hasExisting := gotPayload["existing_tags"]; hasExisting != wantMask.AutoTag {
				t.Fatalf("payload existing_tags mismatch (want=%v): %+v", wantMask.AutoTag, gotPayload)
			}
			if _, hasCurrent := gotPayload["current_tags"]; hasCurrent != wantMask.AutoTag {
				t.Fatalf("payload current_tags mismatch (want=%v): %+v", wantMask.AutoTag, gotPayload)
			}

			// 2. 校验严格开关门控：未授权字段零流出；已授权字段清洗且符合白名单红线。
			if wantMask.Recap {
				if len(res.Done) != 1 || res.Done[0] != "已完成单次合并调度器接线" {
					t.Fatalf("unexpected done: %+v", res.Done)
				}
			} else if len(res.Done) != 0 {
				t.Fatalf("disabled recap leaked done: %+v", res.Done)
			}

			if wantMask.NextActions {
				if len(res.NextActions) != 3 || res.NextActions[0] != "补充后端合并门控单测" {
					t.Fatalf("unexpected next_actions: %+v", res.NextActions)
				}
			} else if len(res.NextActions) != 0 {
				t.Fatalf("disabled next_actions leaked: %+v", res.NextActions)
			}

			if wantMask.AutoTag {
				if len(res.TagSuggestions) != 2 {
					t.Fatalf("expected 1 add + 1 remove whitelisted tag suggestions, got %+v", res.TagSuggestions)
				}
				if res.TagSuggestions[0].Action != "add" || res.TagSuggestions[0].ExistingTagID != "tag-opt" {
					t.Fatalf("unexpected first tag suggestion: %+v", res.TagSuggestions[0])
				}
				if res.TagSuggestions[1].Action != "remove" || res.TagSuggestions[1].ExistingTagID != "tag-bug" {
					t.Fatalf("unexpected second tag suggestion: %+v", res.TagSuggestions[1])
				}
			} else if len(res.TagSuggestions) != 0 {
				t.Fatalf("disabled auto_tag leaked suggestions: %+v", res.TagSuggestions)
			}

			// 3. 校验脱敏调用记录包含 FeaturePostTurnBundle 及准确 IncludedFeatures。
			statusResp := r.CapabilityStatus(ctx)
			if len(statusResp.GetRecentActivities()) == 0 {
				t.Fatal("expected activity entry recorded")
			}
			latest := statusResp.GetRecentActivities()[0]
			if latest.GetFeature() != string(FeaturePostTurnBundle) {
				t.Fatalf("expected feature=%q, got %q", FeaturePostTurnBundle, latest.GetFeature())
			}
			wantFeats := wantMask.FeatureStrings()
			if len(latest.GetIncludedFeatures()) != len(wantFeats) {
				t.Fatalf("included_features mismatch: got %v want %v", latest.GetIncludedFeatures(), wantFeats)
			}
			for i, wf := range wantFeats {
				if latest.GetIncludedFeatures()[i] != wf {
					t.Fatalf("included_features[%d]: got %q want %q", i, latest.GetIncludedFeatures()[i], wf)
				}
			}
		})
	}
}

func TestPostTurnBundle_MidFlightPartialRevocationDropsRevokedFields(t *testing.T) {
	ctx := context.Background()
	m := assistanceConfig(t)
	setCapabilities(t, m, true, "vendor/C", map[string]bool{
		string(FeatureSessionRecap):          true,
		string(FeatureNextActionSuggestions): true,
		string(FeatureAutoTag):               true,
	})

	r := NewRunner(m).WithClientBuilder(func(ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &mockBambooClient{
			completeFn: func(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
				// 模拟推理途中用户在设置页关闭了 auto_tag 与 next_action_suggestions。
				setCapabilities(t, m, true, "vendor/C", map[string]bool{
					string(FeatureSessionRecap):          true,
					string(FeatureNextActionSuggestions): false,
					string(FeatureAutoTag):               false,
				})
				return &bamboo.Response{
					Content: []bamboo.ContentBlock{bamboo.NewTextBlock(`{
						"done": ["已完成配置热切换校验"],
						"next_actions": ["应被撤销丢弃"],
						"tags": {"add": ["进阶优化"], "remove": []}
					}`)},
				}, nil
			},
		}, nil
	})

	grant, err := r.PreparePostTurnBundle(ctx, true)
	if err != nil {
		t.Fatalf("PreparePostTurnBundle: %v", err)
	}
	res, err := grant.Generate(ctx, grant.Mask(), PostTurnBundleInput{
		Title: "竞态测试",
		Turns: []VisibleTurn{{User: "测试", Assistant: "回答"}},
		ExistingTags: []ExistingTagHint{
			{TagID: "tag-opt", Name: "进阶优化", Icon: "sparkles", ColorToken: "bamboo"},
		},
	}, "auto")
	if !errors.Is(err, contracts.ErrCapabilityDisabled) {
		// 撤销任何能力都会推进 AssistanceRevision，使整份旧 Grant 失效并丢弃结果，零越权写库。
		t.Fatalf("expected ErrCapabilityDisabled after mid-flight revocation, got res=%+v err=%v", res, err)
	}
}

func extractBundleTestMessageText(msgs []bamboo.BambooMessage) string {
	var b strings.Builder
	for _, msg := range msgs {
		for _, blk := range msg.Content {
			switch tb := blk.(type) {
			case *bamboo.TextBlock:
				if tb != nil {
					b.WriteString(tb.Text)
				}
			case bamboo.TextBlock:
				b.WriteString(tb.Text)
			}
		}
	}
	return b.String()
}

func TestPostTurnBundle_NextActionsPromptEnforcesIndependentChoicesAndCleansLabels(t *testing.T) {
	zhPrompt := buildPostTurnSystemPromptForLocale("zh-CN", PostTurnMask{NextActions: true})
	for _, want := range []string{
		"最后一条是刚刚结束的最新一轮对话",
		"最近 2–3 轮对话",
		"完整祈使句或问句",
		"严禁只说半截话",
		"独立快捷指令",
		"严禁把同一线性流程拆成",
		"第 1 条直接呼应最推荐的主线决定或执行动作",
		"发散收尾方向",
		"角色前缀",
		"输出 JSON 硬性格式约束",
		`"next_actions":["完整快捷指令1","完整快捷指令2"]`,
		"严禁使用 null",
	} {
		if !strings.Contains(zhPrompt, want) {
			t.Fatalf("zh next_actions prompt missing %q: %s", want, zhPrompt)
		}
	}

	enPrompt := buildPostTurnSystemPromptForLocale("en-US", PostTurnMask{NextActions: true})
	for _, want := range []string{
		"ordered chronologically from earliest to latest",
		"most recent 2–3 turns",
		"Complete sentences only",
		"Never output half-finished clauses",
		"independent, clickable English prompts",
		"Never split a single linear workflow",
		"top recommended next step",
		"exploratory alternatives",
		"Strict JSON output contract",
		`"next_actions":["complete prompt 1","complete prompt 2"]`,
		"use [] instead of null",
	} {
		if !strings.Contains(enPrompt, want) {
			t.Fatalf("en next_actions prompt missing %q: %s", want, enPrompt)
		}
	}

	raw := `{"next_actions":[
		"1. 推荐：先跑一轮全量单测验证改动",
		"【推荐】检查「下一步推荐」的边界情况",
		"「方案 A」和「方案 B」各自有什么取舍？"
	]}`
	res, err := parsePostTurnBundle(raw, PostTurnMask{NextActions: true}, nil)
	if err != nil {
		t.Fatalf("parsePostTurnBundle failed: %v", err)
	}
	want := []string{
		"先跑一轮全量单测验证改动",
		"检查「下一步推荐」的边界情况",
		"「方案 A」和「方案 B」各自有什么取舍？",
	}
	if len(res.NextActions) != len(want) {
		t.Fatalf("unexpected next_actions length: got %v want %v", res.NextActions, want)
	}
	for i := range want {
		if res.NextActions[i] != want[i] {
			t.Fatalf("next_actions[%d] = %q, want %q", i, res.NextActions[i], want[i])
		}
	}

	// 验证成对外层引号可正常剥离，尾随成对引号不被削尾，明显截断半句被拦截，56 字中文完整句不再被 48 字旧上限误杀。
	zhComplete56 := "请运行平台高阶能力与会话回顾相关的单元测试并核对最近三轮上下文窗口及提示词清洗逻辑有没有回归问题"
	rawMixed := `{"next_actions":[
		"帮我检查一下刚才修改的…",
		"补充单元测试，",
		"检查「下一步推荐」",
		"` + zhComplete56 + `",
		"「运行全量回归测试并检查结果」"
	]}`
	resMixed, err := parsePostTurnBundle(rawMixed, PostTurnMask{NextActions: true}, nil)
	if err != nil {
		t.Fatalf("parsePostTurnBundle(mixed) failed: %v", err)
	}
	wantMixed := []string{
		"检查「下一步推荐」",
		zhComplete56,
		"运行全量回归测试并检查结果",
	}
	if len(resMixed.NextActions) != len(wantMixed) {
		t.Fatalf("unexpected filtered next_actions: got %v want %v", resMixed.NextActions, wantMixed)
	}
	for i := range wantMixed {
		if resMixed.NextActions[i] != wantMixed[i] {
			t.Fatalf("mixed[%d] = %q, want %q", i, resMixed.NextActions[i], wantMixed[i])
		}
	}

	// 验证角色/建议前缀清洗，以及单条 done 仅略超字数上限时不连坐作废同批合法的 next_actions。
	overlongDone := strings.Repeat("完成本轮重构与验证步骤说明", 10) // 120 字 > 100 字中文上限
	rawOverlongDone := `{"done":["已完成提示词清洗逻辑打磨","` + overlongDone + `"],"next_actions":["用户：运行 platformai 单测验证提示词和清洗规则","建议：复核独立回顾与提交建议提示词"]}`
	resOverlong, err := parsePostTurnBundle(rawOverlongDone, PostTurnMask{Recap: true, NextActions: true}, nil)
	if err != nil {
		t.Fatalf("expected overlong single done not to fail whole bundle, got err=%v", err)
	}
	if len(resOverlong.Done) != 1 || resOverlong.Done[0] != "已完成提示词清洗逻辑打磨" {
		t.Fatalf("unexpected done after skipping single overlong item: %+v", resOverlong.Done)
	}
	wantCleaned := []string{
		"运行 platformai 单测验证提示词和清洗规则",
		"复核独立回顾与提交建议提示词",
	}
	if len(resOverlong.NextActions) != len(wantCleaned) || resOverlong.NextActions[0] != wantCleaned[0] || resOverlong.NextActions[1] != wantCleaned[1] {
		t.Fatalf("unexpected next_actions after speaker/label prefix cleaning: %+v", resOverlong.NextActions)
	}
}

func TestOtherJSONCapabilityPromptsEnforceStrictJSONContract(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prompt string
		wants  []string
	}{
		{
			name:   "session_recap_zh",
			prompt: sessionRecapInstruction("zh-CN"),
			wants:  []string{"简体中文", "最近 2–3 轮对话", "严禁半截话", "严禁 Markdown 代码围栏", "或 null"},
		},
		{
			name:   "session_recap_en",
			prompt: sessionRecapInstruction("en-US"),
			wants:  []string{"in English", "most recent 2–3 turns", "no half-finished clauses", "no Markdown fences", "or null"},
		},
		{
			name:   "auto_tag_zh",
			prompt: autoTagInstruction("zh-CN"),
			wants:  []string{"existing_tags", "严格输出单个合法 JSON 对象", "严禁 Markdown 代码围栏", "或 null"},
		},
		{
			name:   "auto_tag_en",
			prompt: autoTagInstruction("en-US"),
			wants:  []string{"existing_tags", "strictly valid JSON object", "no Markdown fences", "or null"},
		},
		{
			name:   "commit_assist_zh",
			prompt: commitAssistInstruction("zh-CN"),
			wants:  []string{"简体中文", "截断半句", `""（空字符串）`, "严禁 Markdown 代码围栏", "或 null"},
		},
		{
			name:   "commit_assist_en",
			prompt: commitAssistInstruction("en-US"),
			wants:  []string{"in English", "half-finished clauses", `"" (empty string)`, "no Markdown fences", "or null"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, w := range tc.wants {
				if !strings.Contains(tc.prompt, w) {
					t.Fatalf("%s prompt missing %q: %s", tc.name, w, tc.prompt)
				}
			}
		})
	}
}
