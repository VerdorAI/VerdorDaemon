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
	for _, want := range []string{"独立快捷指令", "严禁把同一线性流程拆成", "第 1 条为当前语境下最推荐的主线下一步", "发散可选项"} {
		if !strings.Contains(zhPrompt, want) {
			t.Fatalf("zh next_actions prompt missing %q: %s", want, zhPrompt)
		}
	}

	enPrompt := buildPostTurnSystemPromptForLocale("en-US", PostTurnMask{NextActions: true})
	for _, want := range []string{"independent, clickable English prompts", "Never split a single linear workflow", "top recommended next step", "exploratory alternatives"} {
		if !strings.Contains(enPrompt, want) {
			t.Fatalf("en next_actions prompt missing %q: %s", want, enPrompt)
		}
	}

	raw := `{"next_actions":["1. 推荐：先跑一轮全量单测验证改动","【推荐】检查接口异常边界处理","Recommended: 补充变更说明到文档"]}`
	res, err := parsePostTurnBundle(raw, PostTurnMask{NextActions: true}, nil)
	if err != nil {
		t.Fatalf("parsePostTurnBundle failed: %v", err)
	}
	want := []string{"先跑一轮全量单测验证改动", "检查接口异常边界处理", "补充变更说明到文档"}
	if len(res.NextActions) != len(want) {
		t.Fatalf("unexpected next_actions length: got %v want %v", res.NextActions, want)
	}
	for i := range want {
		if res.NextActions[i] != want[i] {
			t.Fatalf("next_actions[%d] = %q, want %q", i, res.NextActions[i], want[i])
		}
	}
}
