//go:build unix

package daemon

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSessionRecap_RefreshSingleFlightAndFailureStatus(t *testing.T) {
	var calls atomic.Int32
	var shouldFail atomic.Bool
	inFlight := make(chan struct{})
	release := make(chan struct{})

	f := newPlatformAISessionFixture(t, map[string]bool{
		string(platformai.FeatureSessionRecap): true,
	}, func(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
		n := calls.Add(1)
		if n == 1 {
			close(inFlight)
			<-release
		}
		if shouldFail.Load() {
			return nil, errors.New("upstream 500 error")
		}
		return &bamboo.Response{
			Content: []bamboo.ContentBlock{bamboo.NewTextBlock(`{"done":["完成接口联调"],"next":["补齐单测"],"blockers":[]}`)},
			Usage:   bamboo.Usage{InputTokens: 40, OutputTokens: 20},
		}, nil
	})
	ctx := withClient(context.Background(), "desktop", "desk-1")

	// 构造一个未在本进程经历 enqueue 的存量非 Bamboo（Codex/ACP）老会话。
	legacyID := "sess-legacy-acp"
	nowMs := time.Now().UnixMilli()
	if err := f.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: legacyID, Title: "老会话", WorkspaceRoot: t.TempDir(),
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
		CreatedUnixMs: nowMs, UpdatedUnixMs: nowMs,
	}); err != nil {
		t.Fatalf("CreateSession(legacy): %v", err)
	}
	if _, err := f.store.AppendEventTx(ctx, legacyID, &contracts.StoredEvent{
		SessionID: legacyID, TurnID: "t1", EventType: "user_turn_committed", TimestampUnixMs: nowMs,
		Frame: &corev1.SessionServerFrame{SessionId: legacyID, TurnId: "t1", TimestampUnixMs: nowMs},
	}, &contracts.StoredMessage{
		MessageID: "m1", SessionID: legacyID, TurnID: "t1", Role: corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "帮我联调接口"}}}},
	}, nil); err != nil {
		t.Fatalf("AppendEventTx(user): %v", err)
	}
	if _, err := f.store.AppendEventTx(ctx, legacyID, &contracts.StoredEvent{
		SessionID: legacyID, TurnID: "t1", EventType: "turn_settled", TimestampUnixMs: nowMs,
		Frame: &corev1.SessionServerFrame{SessionId: legacyID, TurnId: "t1", TimestampUnixMs: nowMs},
	}, &contracts.StoredMessage{
		MessageID: "m2", SessionID: legacyID, TurnID: "t1", Role: corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
		Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "已完成接口联调，下一步补齐单测"}}}},
	}, nil); err != nil {
		t.Fatalf("AppendEventTx(assistant): %v", err)
	}

	// 并发两次 RefreshSessionRecap：单飞防重复扣费，仅调用 1 次模型且两端均获 READY。
	var wg sync.WaitGroup
	resps := make([]*corev1.RefreshSessionRecapResponse, 2)
	errs := make([]error, 2)
	wg.Add(1)
	go func() {
		defer wg.Done()
		resps[0], errs[0] = f.server.RefreshSessionRecap(ctx, &corev1.RefreshSessionRecapRequest{SessionId: legacyID})
	}()
	<-inFlight
	wg.Add(1)
	go func() {
		defer wg.Done()
		resps[1], errs[1] = f.server.RefreshSessionRecap(ctx, &corev1.RefreshSessionRecapRequest{SessionId: legacyID})
	}()
	time.Sleep(30 * time.Millisecond)
	close(release)
	wg.Wait()

	if calls.Load() != 1 {
		t.Fatalf("expected single-flight 1 model call, got %d", calls.Load())
	}
	for i := range 2 {
		if errs[i] != nil {
			t.Fatalf("RefreshSessionRecap[%d] err: %v", i, errs[i])
		}
		if resps[i].GetStatus().GetState() != corev1.SessionRecapState_SESSION_RECAP_STATE_READY || len(resps[i].GetRecap().GetDone()) != 1 {
			t.Fatalf("RefreshSessionRecap[%d] unexpected resp: %+v", i, resps[i])
		}
	}

	// GetSessionSnapshot 返回已保存回顾与 READY 状态。
	snap, err := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: legacyID})
	if err != nil || snap.GetRecap() == nil || snap.GetRecapStatus().GetState() != corev1.SessionRecapState_SESSION_RECAP_STATE_READY {
		t.Fatalf("snapshot mismatch: %+v, err=%v", snap, err)
	}

	// 再次刷新失败：上报 FAILED 且不清空已有旧版回顾。
	shouldFail.Store(true)
	failResp, err := f.server.RefreshSessionRecap(ctx, &corev1.RefreshSessionRecapRequest{SessionId: legacyID})
	if err != nil {
		t.Fatalf("RefreshSessionRecap(fail) returned unexpected gRPC err: %v", err)
	}
	if failResp.GetStatus().GetState() != corev1.SessionRecapState_SESSION_RECAP_STATE_FAILED ||
		failResp.GetStatus().GetErrorCode() == "" || failResp.GetStatus().GetErrorMessage() == "" {
		t.Fatalf("expected FAILED status with sanitized error, got %+v", failResp.GetStatus())
	}
	if failResp.GetRecap() == nil || len(failResp.GetRecap().GetDone()) != 1 {
		t.Fatalf("failed refresh must preserve previous recap, got %+v", failResp.GetRecap())
	}
	snapFail, err := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: legacyID})
	if err != nil || snapFail.GetRecap() == nil || snapFail.GetRecapStatus().GetState() != corev1.SessionRecapState_SESSION_RECAP_STATE_FAILED {
		t.Fatalf("snapshot after failed refresh mismatch: recap=%v status=%v err=%v", snapFail.GetRecap(), snapFail.GetRecapStatus(), err)
	}

	// ClearSessionRecap 重置为 IDLE 且拒绝子会话刷新。
	if _, err := f.server.ClearSessionRecap(ctx, &corev1.ClearSessionRecapRequest{SessionId: legacyID}); err != nil {
		t.Fatalf("ClearSessionRecap: %v", err)
	}
	snapCleared, err := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: legacyID})
	if err != nil || snapCleared.GetRecap() != nil || snapCleared.GetRecapStatus().GetState() != corev1.SessionRecapState_SESSION_RECAP_STATE_IDLE {
		t.Fatalf("snapshot after clear mismatch: recap=%v status=%v err=%v", snapCleared.GetRecap(), snapCleared.GetRecapStatus(), err)
	}
	if err := f.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: "sess-sub-recap", ParentSessionID: legacyID, SubSessionDepth: 1,
		Title: "Sub", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}); err != nil {
		t.Fatalf("CreateSession(sub): %v", err)
	}
	if _, err := f.server.RefreshSessionRecap(ctx, &corev1.RefreshSessionRecapRequest{SessionId: "sess-sub-recap"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for subsession recap refresh, got %v", err)
	}
}

func TestAutoTag_BackgroundSingleFlightDismissAndSuggestRPC(t *testing.T) {
	var calls atomic.Int32
	var returnRemove atomic.Bool
	f := newPlatformAISessionFixture(t, map[string]bool{
		string(platformai.FeatureAutoTag): true,
	}, func(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
		calls.Add(1)
		if returnRemove.Load() {
			return &bamboo.Response{
				Content: []bamboo.ContentBlock{bamboo.NewTextBlock(`{"suggestions":[
					{"action":"remove","name":"架构重构","reason":"已转向接口发布"},
					{"action":"add","name":"发布检查","reason":"当前讨论发布准备"},
					{"action":"add","name":"AI违规新建标签","reason":"严禁放行"},
					{"action":"delete","name":"架构重构","reason":"严禁删除全局定义"}
				]}`)},
				Usage: bamboo.Usage{InputTokens: 30, OutputTokens: 25},
			}, nil
		}
		return &bamboo.Response{
			Content: []bamboo.ContentBlock{bamboo.NewTextBlock(`{"tags":{"add":[
				{"name":"架构重构","reason":"涉及后端架构整理"},
				{"name":"性能优化","reason":"不存在于全局标签库，必须被丢弃"},
				{"name":"多余标签","reason":"不存在于全局标签库，必须被丢弃"}
			]},"suggestions":[
				{"action":"add","name":"架构重构","reason":"涉及后端架构整理"},
				{"action":"add","name":"性能优化","reason":"不存在于全局标签库，必须被丢弃"},
				{"action":"add","name":"多余标签","reason":"不存在于全局标签库，必须被丢弃"}
			]}`)},
			Usage: bamboo.Usage{InputTokens: 30, OutputTokens: 25},
		}, nil
	})
	f.pool.autoTagger.delay = 10 * time.Millisecond
	f.pool.recaps.quiet = 10 * time.Millisecond
	ctx := withClient(context.Background(), "desktop", "desk-1")

	// 0. 全局标签库为空时：后台自动打标与手动建议均直接短路跳过，零模型调用、零新建全局标签（BUG 0157）。
	emptySess, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "空标签库测试",
	})
	if err != nil {
		t.Fatalf("CreateSession(empty): %v", err)
	}
	emptyID := emptySess.GetSession().GetSessionId()
	stEmpty, _ := watchAndAttach(t, ctx, f.pool, emptyID)
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: emptyID, ClientCmdId: "cmd-empty-tag-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "空标签库测试"}},
	}); err != nil {
		t.Fatalf("SubmitTurn(empty): %v", err)
	}
	hEmpty := f.prov.sessions[0]
	hEmpty.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "收到空标签库测试"}
	hEmpty.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	waitDaemonFrame(t, stEmpty.recvCh, func(fr *corev1.SessionServerFrame) bool { return fr.GetTurnSettled() != nil }, "empty turn settled")
	time.Sleep(60 * time.Millisecond)
	if calls.Load() != 0 {
		t.Fatalf("empty tag library must short-circuit auto_tag without model call, got %d calls", calls.Load())
	}
	emptySug, err := f.server.SuggestSessionTags(ctx, &corev1.SuggestSessionTagsRequest{SessionId: emptyID})
	if err != nil || len(emptySug.GetSuggestions()) != 0 {
		t.Fatalf("expected empty suggestions with nil error when tag library is empty, got %+v err=%v", emptySug, err)
	}
	if calls.Load() != 0 {
		t.Fatalf("empty tag library manual suggest must not call model, got %d calls", calls.Load())
	}
	if defs, _ := f.store.ListTagDefinitions(ctx); len(defs) != 0 {
		t.Fatalf("empty tag library must remain 0 definitions, got %+v", defs)
	}

	// 1. 预置 2 个用户已有标签；后台自动打标仅绑定命中的「架构重构」，严禁创建「性能优化」或「多余标签」。
	existingDef, err := f.store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name: "架构重构", Icon: "layers", ColorToken: "lapis",
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition(1): %v", err)
	}
	releaseDef, err := f.store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name: "发布检查", Icon: "rocket", ColorToken: "bamboo",
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition(2): %v", err)
	}

	created, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "架构与性能讨论",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	st, _ := watchAndAttach(t, ctx, f.pool, sid)

	// 完成首轮可见回复触发后台自动打标。
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd-tag-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "请帮我优化后端架构性能"}},
	}); err != nil {
		t.Fatalf("SubmitTurn(1): %v", err)
	}
	h := f.prov.sessions[1]
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "已梳理出分层重构与缓存优化方案"}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	waitDaemonFrame(t, st.recvCh, func(fr *corev1.SessionServerFrame) bool { return fr.GetTurnSettled() != nil }, "turn1 settled")

	waitPlatformAICondition(t, 3*time.Second, "auto tag applied", func() bool {
		rec, rErr := f.store.GetSession(ctx, sid)
		return rErr == nil && rec.AutoTagState == 1 && len(rec.Tags) == 1
	})

	bindings, err := f.store.GetSessionTags(ctx, sid)
	if err != nil || len(bindings) != 1 || bindings[0].TagID != existingDef.TagID {
		t.Fatalf("expected strictly 1 existing auto tag (%q), got %+v err=%v", existingDef.TagID, bindings, err)
	}
	if bindings[0].Origin != contracts.TagOriginAI || bindings[0].TaggedByModel != "openai-compat/deepseek-flash" || bindings[0].Reason == "" {
		t.Fatalf("unexpected AI tag metadata: %+v", bindings[0])
	}
	// 硬红线：全局标签定义数量必须仍为 2，绝不新建也不广播 tag_definition_upserted！
	if allDefs, _ := f.store.ListTagDefinitions(ctx); len(allDefs) != 2 {
		t.Fatalf("auto_tag must NEVER create global tag definitions, got %d: %+v", len(allDefs), allDefs)
	}
	// 严格禁写 session_context_deltas，避免 AI 打标自激循环，同时确认广播了 updated 通知且未广播 tag_definition_upserted。
	if deltas, dErr := f.store.ListPendingContextDeltas(ctx, sid); dErr != nil || len(deltas) != 0 {
		t.Fatalf("auto tag must not write session_context_deltas, got %+v err=%v", deltas, dErr)
	}
	sawUpdatedNotice := false
	f.bus.mu.RLock()
	for _, n := range f.bus.history {
		if sc := n.GetSessionChanged(); sc != nil {
			if sc.GetAction() == "tag_definition_upserted" {
				t.Fatalf("auto_tag must NEVER publish tag_definition_upserted notice")
			}
			if sc.GetSessionId() == sid && sc.GetAction() == "updated" {
				sawUpdatedNotice = true
			}
		}
	}
	f.bus.mu.RUnlock()
	if !sawUpdatedNotice {
		t.Fatalf("expected SessionChangedNotice(action=updated) after auto tag")
	}

	// 2. 手动 SuggestSessionTags RPC：支持返回已有标签的 remove（已绑定）与 add（未绑定）双态建议，严禁放行未知或 delete。
	returnRemove.Store(true)
	sugResp, err := f.server.SuggestSessionTags(ctx, &corev1.SuggestSessionTagsRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("SuggestSessionTags: %v", err)
	}
	if len(sugResp.GetSuggestions()) != 2 {
		t.Fatalf("expected strictly 2 existing suggestions (1 remove + 1 add), got %+v", sugResp.GetSuggestions())
	}
	if sugResp.GetSuggestions()[0].GetAction() != "remove" || sugResp.GetSuggestions()[0].GetExistingTagId() != existingDef.TagID {
		t.Fatalf("expected first suggestion to be remove(%q), got %+v", existingDef.TagID, sugResp.GetSuggestions()[0])
	}
	if sugResp.GetSuggestions()[1].GetAction() != "add" || sugResp.GetSuggestions()[1].GetExistingTagId() != releaseDef.TagID {
		t.Fatalf("expected second suggestion to be add(%q), got %+v", releaseDef.TagID, sugResp.GetSuggestions()[1])
	}
	// 只读建议不修改绑定也不修改全局定义
	if afterManual, _ := f.store.GetSessionTags(ctx, sid); len(afterManual) != 1 {
		t.Fatalf("SuggestSessionTags must not mutate session tags, got %+v", afterManual)
	}
	if allDefs, _ := f.store.ListTagDefinitions(ctx); len(allDefs) != 2 {
		t.Fatalf("SuggestSessionTags must not create/modify/delete global tag definitions, got %d", len(allDefs))
	}

	// 3. 用户手动移除 AI 标签 -> AutoTagState 置 2，后续回合不再自动回打。
	if _, err := f.server.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId:  sid,
		UpdateTags: true,
		TagIds:     nil,
	}); err != nil {
		t.Fatalf("UpdateSessionMetadata(remove tags): %v", err)
	}
	if rec, _ := f.store.GetSession(ctx, sid); rec.AutoTagState != 2 {
		t.Fatalf("expected AutoTagState=2 after removing AI tag, got %d", rec.AutoTagState)
	}
	callsAfterDismiss := calls.Load()
	if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd-tag-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "继续第二轮"}},
	}); err != nil {
		t.Fatalf("SubmitTurn(2): %v", err)
	}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "第二轮已完成"}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	waitDaemonFrame(t, st.recvCh, func(fr *corev1.SessionServerFrame) bool { return fr.GetTurnSettled() != nil }, "turn2 settled")
	time.Sleep(80 * time.Millisecond)
	if calls.Load() != callsAfterDismiss {
		t.Fatalf("dismissed session must not re-run auto tag")
	}

	// 4. 子会话不触发后台自动打标，且手动调用返回 FailedPrecondition。
	subCreated, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:   t.TempDir(),
		ParentSessionId: sid,
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:           "SubTask",
	})
	if err != nil {
		t.Fatalf("CreateSession(sub): %v", err)
	}
	subID := subCreated.GetSession().GetSessionId()
	if _, err := f.server.SuggestSessionTags(ctx, &corev1.SuggestSessionTagsRequest{SessionId: subID}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for subsession SuggestSessionTags, got %v", err)
	}
}
