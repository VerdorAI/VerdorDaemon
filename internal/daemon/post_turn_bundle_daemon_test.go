//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

func TestPostTurnBundle_SingleCallRecapNextActionsAndTagDelta(t *testing.T) {
	var llmCalls atomic.Int32
	var lastSystem atomic.Value
	var lastUser atomic.Value

	f := newPlatformAISessionFixture(t, map[string]bool{
		string(platformai.FeatureSessionRecap):          true,
		string(platformai.FeatureNextActionSuggestions): true,
		string(platformai.FeatureAutoTag):               true,
	}, func(_ context.Context, messages []bamboo.BambooMessage, system string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
		n := llmCalls.Add(1)
		lastSystem.Store(system)
		if txt := extractDaemonBundleMessageText(messages); txt != "" {
			lastUser.Store(txt)
		}
		if n == 1 {
			// 首次自动回合后合并整理：返回 done + next_actions + add/remove 标签，外加伪造未存在标签与废弃 next 字段。
			return &bamboo.Response{
				Content: []bamboo.ContentBlock{bamboo.NewTextBlock(`{
					"done": ["已将回合后多项能力合并为单次请求"],
					"next": ["历史废弃字段应被静默忽略"],
					"next_actions": ["补充回归测试", "核查前端交互状态"],
					"tags": {
						"add": ["进阶优化", "不存在的幻觉标签"],
						"remove": ["缺陷排查"]
					}
				}`)},
				Usage: bamboo.Usage{InputTokens: 100, OutputTokens: 45},
			}, nil
		}
		// 第二次由手动刷新触发：即使模型偷偷返回 tags 也不应被应用。
		return &bamboo.Response{
			Content: []bamboo.ContentBlock{bamboo.NewTextBlock(`{
				"done": ["手动刷新后的进展要点"],
				"next_actions": ["继续下一步验证"],
				"tags": {"add": ["缺陷排查"], "remove": ["进阶优化"]}
			}`)},
			Usage: bamboo.Usage{InputTokens: 80, OutputTokens: 30},
		}, nil
	})
	f.pool.recaps.quiet = 20 * time.Millisecond

	ctx := withClient(context.Background(), "desktop", "desk-bundle")

	// 预置两条全局已有标签：缺陷排查（先绑在会话上）与 进阶优化（待 AI 添加）。
	tagBug, err := f.store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name: "缺陷排查", Icon: "bug", ColorToken: "vermilion",
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition(bug): %v", err)
	}
	tagOpt, err := f.store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name: "进阶优化", Icon: "sparkles", ColorToken: "bamboo",
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition(opt): %v", err)
	}

	created, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "高阶能力回合后合并测试",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	if _, err := f.store.AddSessionTags(ctx, sid, []*contracts.SessionTagBindingRecord{{
		SessionID: sid,
		TagID:     tagBug.TagID,
		Origin:    contracts.TagOriginUser,
	}}); err != nil {
		t.Fatalf("AddSessionTags: %v", err)
	}

	st, _ := watchAndAttach(t, ctx, f.pool, sid)
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-bundle-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "请把回顾和打标合并成一次请求"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	h := f.prov.sessions[0]
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "已经把回合后能力收敛成统一单次合并整理。"}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	waitDaemonFrame(t, st.recvCh, func(fr *corev1.SessionServerFrame) bool { return fr.GetTurnSettled() != nil }, "turn settled")

	waitPlatformAICondition(t, 3*time.Second, "bundled recap saved", func() bool {
		snap, sErr := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
		return sErr == nil && snap.GetRecap() != nil && len(snap.GetRecap().GetDone()) == 1
	})
	// 额外等待一小段时间确认不会再产生第二次独立打标调用。
	time.Sleep(80 * time.Millisecond)
	if got := llmCalls.Load(); got != 1 {
		t.Fatalf("expected strictly 1 post-turn LLM call for recap+next_actions+auto_tag, got %d", got)
	}

	snap, err := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	recap := snap.GetRecap()
	if len(recap.GetDone()) != 1 || recap.GetDone()[0] != "已将回合后多项能力合并为单次请求" {
		t.Fatalf("unexpected done: %v", recap.GetDone())
	}
	if len(recap.GetNext()) != 0 {
		t.Fatalf("deprecated next field must remain empty, got %v", recap.GetNext())
	}
	if len(recap.GetNextActions()) != 2 || recap.GetNextActions()[0] != "补充回归测试" {
		t.Fatalf("unexpected next_actions: %v", recap.GetNextActions())
	}
	if len(recap.GetAppliedTagChanges()) != 2 {
		t.Fatalf("expected 2 applied_tag_changes (1 add + 1 remove), got %+v", recap.GetAppliedTagChanges())
	}

	// 验证会话标签已完成 +进阶优化 / -缺陷排查，且全局标签库未被 AI 新建，且未写 session_context_deltas。
	tags, err := f.store.GetSessionTags(ctx, sid)
	if err != nil {
		t.Fatalf("GetSessionTags: %v", err)
	}
	if len(tags) != 1 || tags[0].TagID != tagOpt.TagID || tags[0].Origin != contracts.TagOriginAI {
		t.Fatalf("unexpected session tags after bundled add/remove: %+v", tags)
	}
	allDefs, err := f.store.ListTagDefinitions(ctx)
	if err != nil || len(allDefs) != 2 {
		t.Fatalf("AI must never create global tag definitions, got %d defs", len(allDefs))
	}
	pendingDeltas, err := f.store.ListPendingContextDeltas(ctx, sid)
	if err != nil || len(pendingDeltas) != 0 {
		t.Fatalf("AI bundled tags must not pollute session_context_deltas, got %d", len(pendingDeltas))
	}

	// 手动点击「刷新」：只更新 done 与 next_actions，不重复改动已稳定的标签，并保留同一轮的 applied_tag_changes。
	refreshResp, err := f.server.RefreshSessionRecap(ctx, &corev1.RefreshSessionRecapRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("RefreshSessionRecap: %v", err)
	}
	if got := llmCalls.Load(); got != 2 {
		t.Fatalf("expected 2nd call from manual refresh, got %d", got)
	}
	if sys, _ := lastSystem.Load().(string); strings.Contains(sys, `"tags"`) {
		t.Fatalf("manual refresh must not request tags in prompt: %s", sys)
	}
	if len(refreshResp.GetRecap().GetDone()) != 1 || refreshResp.GetRecap().GetDone()[0] != "手动刷新后的进展要点" {
		t.Fatalf("unexpected refreshed done: %v", refreshResp.GetRecap().GetDone())
	}
	if len(refreshResp.GetRecap().GetNextActions()) != 1 || refreshResp.GetRecap().GetNextActions()[0] != "继续下一步验证" {
		t.Fatalf("unexpected refreshed next_actions: %v", refreshResp.GetRecap().GetNextActions())
	}
	if len(refreshResp.GetRecap().GetAppliedTagChanges()) != 2 {
		t.Fatalf("manual refresh on same turn should preserve applied_tag_changes, got %+v", refreshResp.GetRecap().GetAppliedTagChanges())
	}
	tagsAfterRefresh, _ := f.store.GetSessionTags(ctx, sid)
	if len(tagsAfterRefresh) != 1 || tagsAfterRefresh[0].TagID != tagOpt.TagID {
		t.Fatalf("manual refresh must not mutate session tags: %+v", tagsAfterRefresh)
	}

	// 模拟用户点击「撤回此次标签变更」：还原回 [tagBug]，触发 AutoTagState=2 静默后续自动改标。
	if _, err := f.server.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId:  sid,
		UpdateTags: true,
		TagIds:     []string{tagBug.TagID},
	}); err != nil {
		t.Fatalf("UpdateSessionMetadata(undo tag changes): %v", err)
	}
	recAfterUndo, err := f.store.GetSession(ctx, sid)
	if err != nil || recAfterUndo.AutoTagState != 2 {
		t.Fatalf("expected AutoTagState=2 after user undid AI tag changes, got %+v err=%v", recAfterUndo, err)
	}

	// 再完成一轮：单次合并请求不得再携带 existing_tags，也不再修改标签。
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-bundle-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "继续第二轮验证"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn(2): %v", err)
	}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "第二轮验证完成。"}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	waitDaemonFrame(t, st.recvCh, func(fr *corev1.SessionServerFrame) bool { return fr.GetTurnSettled() != nil }, "turn 2 settled")
	waitPlatformAICondition(t, 3*time.Second, "turn 2 bundle finished", func() bool {
		return llmCalls.Load() == 3
	})
	var payload map[string]any
	if raw, ok := lastUser.Load().(string); ok {
		_ = json.Unmarshal([]byte(raw), &payload)
	}
	if _, hasTags := payload["existing_tags"]; hasTags {
		t.Fatalf("opted-out session must not transmit existing_tags: %+v", payload)
	}
	finalTags, _ := f.store.GetSessionTags(ctx, sid)
	if len(finalTags) != 1 || finalTags[0].TagID != tagBug.TagID {
		t.Fatalf("opted-out session tags must remain untouched, got %+v", finalTags)
	}
}

func extractDaemonBundleMessageText(msgs []bamboo.BambooMessage) string {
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

func TestPostTurnBundle_OnlyNextActionsIgnoresRogueDoneAndTags(t *testing.T) {
	var llmCalls atomic.Int32
	f := newPlatformAISessionFixture(t, map[string]bool{
		string(platformai.FeatureSessionRecap):          false,
		string(platformai.FeatureNextActionSuggestions): true,
		string(platformai.FeatureAutoTag):               false,
	}, func(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
		llmCalls.Add(1)
		return &bamboo.Response{
			Content: []bamboo.ContentBlock{bamboo.NewTextBlock(`{
				"done": ["未开启自动回顾时意外输出的回顾"],
				"next_actions": ["运行完整测试集", "构建桌面端产物"],
				"tags": {"add": ["进阶优化"], "remove": []}
			}`)},
		}, nil
	})
	f.pool.recaps.quiet = 20 * time.Millisecond

	ctx := withClient(context.Background(), "desktop", "desk-next-only")
	if _, err := f.store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name: "进阶优化", Icon: "sparkles", ColorToken: "bamboo",
	}); err != nil {
		t.Fatalf("UpsertTagDefinition: %v", err)
	}
	created, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "仅开启下一步推荐",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	st, _ := watchAndAttach(t, ctx, f.pool, sid)
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-next-only",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "只需要下一步建议"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	h := f.prov.sessions[0]
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "好的，核心实现已完成。"}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	waitDaemonFrame(t, st.recvCh, func(fr *corev1.SessionServerFrame) bool { return fr.GetTurnSettled() != nil }, "turn settled")

	waitPlatformAICondition(t, 3*time.Second, "next_actions persisted without done/tags", func() bool {
		snap, sErr := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
		return sErr == nil && snap.GetRecap() != nil && len(snap.GetRecap().GetNextActions()) == 2
	})
	if llmCalls.Load() != 1 {
		t.Fatalf("expected 1 call, got %d", llmCalls.Load())
	}
	snap, _ := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if len(snap.GetRecap().GetDone()) != 0 {
		t.Fatalf("disabled recap must ignore rogue done output, got %v", snap.GetRecap().GetDone())
	}
	if len(snap.GetRecap().GetAppliedTagChanges()) != 0 {
		t.Fatalf("disabled auto_tag must ignore rogue tags, got %v", snap.GetRecap().GetAppliedTagChanges())
	}
	tags, _ := f.store.GetSessionTags(ctx, sid)
	if len(tags) != 0 {
		t.Fatalf("disabled auto_tag must not write session tags, got %+v", tags)
	}
}

func TestPostTurnBundle_AskQuestionIntermediateStateSkipsBundleAndPropagatesWaitingForDecision(t *testing.T) {
	var llmCalls atomic.Int32
	f := newPlatformAISessionFixture(t, map[string]bool{
		string(platformai.FeatureSessionRecap):          true,
		string(platformai.FeatureNextActionSuggestions): true,
		string(platformai.FeatureAutoTag):               true,
	}, func(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
		llmCalls.Add(1)
		return &bamboo.Response{
			Content: []bamboo.ContentBlock{bamboo.NewTextBlock(`{
				"done": ["已按用户选定方案 B 完成部署准备"],
				"next_actions": ["执行上线前检查"],
				"tags": {"add": [], "remove": []}
			}`)},
		}, nil
	})
	f.pool.recaps.quiet = 25 * time.Millisecond

	ctx := withClient(context.Background(), "desktop", "desk-ask-intermediate")
	created, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "问答中间态与高阶总结隔离测试",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// 订阅全局 NoticeBus，验证侧栏所需的 SessionChangedNotice 准确透传 WaitingForDecision。
	noticeCh := make(chan *corev1.NoticeFrame, 64)
	f.pool.NoticeBus().SetPublishHook(func(fr *corev1.NoticeFrame) {
		select {
		case noticeCh <- fr:
		default:
		}
	})
	defer f.pool.NoticeBus().SetPublishHook(nil)

	st, _ := watchAndAttach(t, ctx, f.pool, sid)
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-ask-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "请帮我决定部署方案"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn(1): %v", err)
	}

	h := f.prov.sessions[0]
	h.events <- contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		TextDelta: "在继续之前需要确认一下你的偏好。",
	}
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		ToolCallID: "tc-ask-1",
		ToolName:   "ask_question",
		InputJSON:  `{"questions":[{"question":"请选择部署方案","options":["方案 A","方案 B"]}]}`,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		ToolCallID: "tc-ask-1",
		ToolName:   "ask_question",
		Output:     "",
	}
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitDaemonFrame(t, st.recvCh, func(fr *corev1.SessionServerFrame) bool {
		return fr.GetTurnSettled() != nil
	}, "ask_question turn settled")

	// 1. 核验全局通知中的 turn_settled 携带 WaitingForDecision=true。
	var sawWaitingSettledNotice bool
	deadline := time.After(2 * time.Second)
	for !sawWaitingSettledNotice {
		select {
		case fr := <-noticeCh:
			sc := fr.GetSessionChanged()
			if sc != nil && sc.GetSessionId() == sid && sc.GetAction() == "turn_settled" {
				if !sc.GetWaitingForDecision() {
					t.Fatalf("expected turn_settled notice to carry WaitingForDecision=true, got %+v", sc)
				}
				sawWaitingSettledNotice = true
			}
		case <-deadline:
			t.Fatal("timeout waiting for turn_settled SessionChangedNotice with WaitingForDecision=true")
		}
	}

	// 2. 核验 ListSessions 与 GetSessionSnapshot 均暴露 WaitingForDecision=true。
	listResp, err := f.server.ListSessions(ctx, &corev1.ListSessionsRequest{})
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	var foundWaiting bool
	for _, s := range listResp.GetSessions() {
		if s.GetSessionId() == sid {
			foundWaiting = s.GetWaitingForDecision()
		}
	}
	if !foundWaiting {
		t.Fatalf("expected ListSessions summary to report WaitingForDecision=true during ask_question")
	}
	snapAsk, err := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot(ask): %v", err)
	}
	if !snapAsk.GetSession().GetWaitingForDecision() || !snapAsk.GetRuntimeState().GetWaitingForDecision() {
		t.Fatalf("expected snapshot summary & runtimeState WaitingForDecision=true, got summary=%v rt=%v",
			snapAsk.GetSession().GetWaitingForDecision(), snapAsk.GetRuntimeState().GetWaitingForDecision())
	}

	// 3. 等待远超防抖窗口（25ms -> 150ms），确认不会把 ask_question 中间态误当已完成而触发高阶总结。
	time.Sleep(150 * time.Millisecond)
	if got := llmCalls.Load(); got != 0 {
		t.Fatalf("expected 0 post-turn bundle LLM calls during ask_question intermediate state, got %d", got)
	}
	snapAfterWait, _ := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if snapAfterWait.GetRecap() != nil {
		t.Fatalf("expected no recap saved during ask_question intermediate state, got %+v", snapAfterWait.GetRecap())
	}

	// 4. 用户直接打字发送文字回答（保留直发即回答能力），确认等待态清零且最终真正完成后恢复触发高阶总结。
	ack2, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-ask-turn-2-direct-text",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "直接打字回答：我选方案 B"},
		},
	})
	if err != nil || ack2.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("direct typed reply during ask_question must succeed, ack=%+v err=%v", ack2, err)
	}
	h.events <- contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		TextDelta: "好的，已按方案 B 完成部署准备。",
	}
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitDaemonFrame(t, st.recvCh, func(fr *corev1.SessionServerFrame) bool {
		return fr.GetTurnSettled() != nil && fr.GetTurnId() == ack2.GetTurnId()
	}, "final answered turn settled")

	waitPlatformAICondition(t, 3*time.Second, "post-turn bundle runs after real completion", func() bool {
		snap, sErr := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
		return sErr == nil && snap.GetRecap() != nil && len(snap.GetRecap().GetDone()) == 1
	})
	if got := llmCalls.Load(); got != 1 {
		t.Fatalf("expected strictly 1 post-turn bundle call after final completion, got %d", got)
	}
	listAfter, err := f.server.ListSessions(ctx, &corev1.ListSessionsRequest{})
	if err != nil {
		t.Fatalf("ListSessions(after): %v", err)
	}
	for _, s := range listAfter.GetSessions() {
		if s.GetSessionId() == sid && s.GetWaitingForDecision() {
			t.Fatalf("expected WaitingForDecision=false after answering and completing turn")
		}
	}
}
