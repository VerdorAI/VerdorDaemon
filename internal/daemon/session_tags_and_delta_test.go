//go:build unix

package daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func TestFormatContextDeltaPrefixOrderAndOverflow(t *testing.T) {
	deltas := []*contracts.ContextDeltaRecord{
		{Category: contracts.ContextDeltaCategorySkill, Op: contracts.ContextDeltaOpAdd, TargetKey: "ts-doc", DisplayLabel: "ts-doc", CreatedUnixMs: 1},
		{Category: contracts.ContextDeltaCategoryFile, Op: contracts.ContextDeltaOpRemove, TargetKey: "old.ts", DisplayLabel: "old.ts", CreatedUnixMs: 2},
		{Category: contracts.ContextDeltaCategoryTag, Op: contracts.ContextDeltaOpAdd, TargetKey: "t1", DisplayLabel: "排障", CreatedUnixMs: 3},
		{Category: contracts.ContextDeltaCategoryProject, Op: contracts.ContextDeltaOpAdd, TargetKey: "r1", DisplayLabel: "VerdorDesktop", CreatedUnixMs: 4},
	}

	got := FormatContextDeltaPrefix(deltas)
	want := "【本轮上下文变更：用户关联了项目「VerdorDesktop」、添加了标签「排障」、移除了文件「old.ts」、启用了技能「ts-doc」】"
	if got != want {
		t.Fatalf("FormatContextDeltaPrefix mismatch:\ngot:  %s\nwant: %s", got, want)
	}

	// 验证超过 12 条合并为「其余 N 项变更」。
	many := make([]*contracts.ContextDeltaRecord, 0, 15)
	for i := 1; i <= 15; i++ {
		many = append(many, &contracts.ContextDeltaRecord{
			Category:      contracts.ContextDeltaCategoryTag,
			Op:            contracts.ContextDeltaOpAdd,
			TargetKey:     fmt.Sprintf("t%d", i),
			DisplayLabel:  fmt.Sprintf("标签%d", i),
			CreatedUnixMs: int64(i),
		})
	}
	overflowGot := FormatContextDeltaPrefix(many)
	if !strings.HasSuffix(overflowGot, "、其余 3 项变更】") {
		t.Fatalf("expected overflow suffix '、其余 3 项变更】', got: %s", overflowGot)
	}
	if strings.Contains(overflowGot, "标签13") {
		t.Fatalf("expected item 13 to be collapsed into overflow summary, got: %s", overflowGot)
	}
}

func TestUpdateSessionMetadataTagsProjectsAndBasicFields(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	pm := newMockProjectManager(t.TempDir())

	repoADir := filepath.Join(t.TempDir(), "VerdorDaemon")
	repoBDir := filepath.Join(t.TempDir(), "VerdorDesktop")
	if err := os.MkdirAll(repoADir, 0o755); err != nil {
		t.Fatalf("mkdir repoA: %v", err)
	}
	if err := os.MkdirAll(repoBDir, 0o755); err != nil {
		t.Fatalf("mkdir repoB: %v", err)
	}
	repoA, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoADir, DisplayName: "VerdorDaemon"})
	if err != nil {
		t.Fatalf("RegisterRepo A: %v", err)
	}
	repoB, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoBDir, DisplayName: "VerdorDesktop"})
	if err != nil {
		t.Fatalf("RegisterRepo B: %v", err)
	}

	harnessProv := &mockHarnessProvider{
		factory: func(_ contracts.OpenSessionOptions) *mockHarnessSession {
			return newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{})
		},
	}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Projects:  pm,
		Harnesses: harnessProv,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	srv := NewSessionServer(pool)

	// 创建初始挂了 repoA 的会话。
	createResp, err := srv.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:   "初始标题",
		RepoIds: []string{repoA.RepoID},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := createResp.GetSession().GetSessionId()

	// 1. 创建全局标签定义并验证列举。
	tag1Resp, err := srv.UpsertTagDefinition(ctx, &corev1.UpsertTagDefinitionRequest{
		Name:       "排障",
		Icon:       "bug",
		ColorToken: "vermilion",
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition 1: %v", err)
	}
	tag2Resp, err := srv.UpsertTagDefinition(ctx, &corev1.UpsertTagDefinitionRequest{
		Name:       "重构",
		Icon:       "wrench",
		ColorToken: "bamboo",
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition 2: %v", err)
	}
	listTagsResp, err := srv.ListTagDefinitions(ctx, &corev1.ListTagDefinitionsRequest{})
	if err != nil || len(listTagsResp.GetTags()) != 2 {
		t.Fatalf("ListTagDefinitions got %d (err=%v)", len(listTagsResp.GetTags()), err)
	}

	// 2. 仅更新 title / pinned / last_read_seq：必须落盘，且绝不产生 context delta！
	updTitle := "更新后标题"
	updPinned := true
	updLastRead := uint64(99)
	metaResp, err := srv.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId:   sessionID,
		Title:       proto.String(updTitle),
		Pinned:      proto.Bool(updPinned),
		LastReadSeq: proto.Uint64(updLastRead),
	})
	if err != nil {
		t.Fatalf("UpdateSessionMetadata basic: %v", err)
	}
	sum := metaResp.GetSession()
	if sum.GetTitle() != updTitle || !sum.GetPinned() || sum.GetLastReadSeq() != updLastRead {
		t.Fatalf("unexpected basic metadata summary: title=%q pinned=%v last_read_seq=%d", sum.GetTitle(), sum.GetPinned(), sum.GetLastReadSeq())
	}
	if sum.GetPendingContextDeltaCount() != 0 {
		t.Fatalf("title/pinned/last_read_seq must NOT generate context deltas, got %d", sum.GetPendingContextDeltaCount())
	}

	// 3. 绑定标签 tag1 & tag2，随后取消 tag2（验证同轮反向抵消，仅剩 tag1 add）。
	if _, err := srv.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId:  sessionID,
		UpdateTags: true,
		TagIds:     []string{tag1Resp.GetTag().GetTagId(), tag2Resp.GetTag().GetTagId()},
	}); err != nil {
		t.Fatalf("UpdateSessionMetadata add tags: %v", err)
	}
	metaResp, err = srv.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId:  sessionID,
		UpdateTags: true,
		TagIds:     []string{tag1Resp.GetTag().GetTagId()},
	})
	if err != nil {
		t.Fatalf("UpdateSessionMetadata remove tag2: %v", err)
	}
	if len(metaResp.GetSession().GetTags()) != 1 || metaResp.GetSession().GetTags()[0].GetName() != "排障" {
		t.Fatalf("unexpected tags after replace: %+v", metaResp.GetSession().GetTags())
	}
	if metaResp.GetSession().GetPendingContextDeltaCount() != 1 {
		t.Fatalf("expected 1 net pending delta after tag2 add+remove compaction, got %d", metaResp.GetSession().GetPendingContextDeltaCount())
	}

	// 4. 多选项目变更：从 [repoA] 切换为 [repoA, repoB]（净增 repoB）。
	metaResp, err = srv.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId:          sessionID,
		UpdateMountedRepos: true,
		RepoIds:            []string{repoA.RepoID, repoB.RepoID},
	})
	if err != nil {
		t.Fatalf("UpdateSessionMetadata mount repoB: %v", err)
	}
	if len(metaResp.GetSession().GetMountedRepos()) != 2 {
		t.Fatalf("expected 2 mounted repos, got %d", len(metaResp.GetSession().GetMountedRepos()))
	}
	if metaResp.GetSession().GetPendingContextDeltaCount() != 2 {
		t.Fatalf("expected 2 pending deltas (1 tag + 1 project), got %d", metaResp.GetSession().GetPendingContextDeltaCount())
	}

	// 5. 清空关联项目（update_mounted_repos=true, repo_ids=[]）切回无项目自由对话：
	//    repoB 同轮先加后删被抵消，repoA 记为 remove，加上 tag1 add 共 2 条净变更。
	metaResp, err = srv.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId:          sessionID,
		UpdateMountedRepos: true,
		RepoIds:            nil,
	})
	if err != nil {
		t.Fatalf("UpdateSessionMetadata detach all to free chat: %v", err)
	}
	if len(metaResp.GetSession().GetMountedRepos()) != 0 {
		t.Fatalf("expected 0 mounted repos in free chat mode, got %d", len(metaResp.GetSession().GetMountedRepos()))
	}
	if metaResp.GetSession().GetWorkspaceRoot() != "" {
		t.Fatalf("expected empty workspace_root in free chat mode, got %q", metaResp.GetSession().GetWorkspaceRoot())
	}
	deltas, err := store.ListPendingContextDeltas(ctx, sessionID)
	if err != nil {
		t.Fatalf("ListPendingContextDeltas: %v", err)
	}
	if len(deltas) != 2 {
		t.Fatalf("expected 2 net deltas (remove repoA + add tag1), got %d: %+v", len(deltas), deltas)
	}
	prefix := FormatContextDeltaPrefix(deltas)
	wantPrefix := "【本轮上下文变更：用户移除了项目「VerdorDaemon」、添加了标签「排障」】"
	if prefix != wantPrefix {
		t.Fatalf("unexpected net delta prefix:\ngot:  %s\nwant: %s", prefix, wantPrefix)
	}

	// 6. 删除标签定义验证级联清理。
	if _, err := srv.DeleteTagDefinition(ctx, &corev1.DeleteTagDefinitionRequest{TagId: tag1Resp.GetTag().GetTagId()}); err != nil {
		t.Fatalf("DeleteTagDefinition: %v", err)
	}
	snapResp, err := srv.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessionID})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if len(snapResp.GetSession().GetTags()) != 0 {
		t.Fatalf("expected 0 tags after tag definition delete, got %d", len(snapResp.GetSession().GetTags()))
	}
}

type failingThenOkHarnessSession struct {
	*mockHarnessSession
	mu              sync.Mutex
	failNext        bool
	receivedPrompts []string
}

func (h *failingThenOkHarnessSession) StartTurn(ctx context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	h.mu.Lock()
	h.receivedPrompts = append(h.receivedPrompts, in.Prompt)
	shouldFail := h.failNext
	h.failNext = false
	h.mu.Unlock()
	if shouldFail {
		return contracts.TurnHandle{}, errors.New("simulated network failure")
	}
	return h.mockHarnessSession.StartTurn(ctx, in)
}

func TestSubmitTurnContextDeltaInjectionAndFailurePreservation(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	origInstruction := contracts.InstructionSnapshot{
		Source:  corev1.InstructionSource_INSTRUCTION_SOURCE_VERDOR,
		Content: "SYSTEM_PROMPT_FROZEN_DO_NOT_MUTATE",
	}
	sessRec := &contracts.SessionRecord{
		SessionID:     "sess-inject-1",
		Title:         "前置注入验证",
		WorkspaceRoot: "/tmp/ws",
		EffectiveCWD:  "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Instruction:   origInstruction,
	}
	if err := store.CreateSession(ctx, sessRec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 入队两条跨维度待注入变更。
	if err := store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
		SessionID:    sessRec.SessionID,
		Category:     contracts.ContextDeltaCategoryTag,
		Op:           contracts.ContextDeltaOpAdd,
		TargetKey:    "tag_bug",
		DisplayLabel: "排障",
	}); err != nil {
		t.Fatalf("RecordContextDelta tag: %v", err)
	}
	if err := store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
		SessionID:    sessRec.SessionID,
		Category:     contracts.ContextDeltaCategoryProject,
		Op:           contracts.ContextDeltaOpAdd,
		TargetKey:    "repo_desk",
		DisplayLabel: "VerdorDesktop",
	}); err != nil {
		t.Fatalf("RecordContextDelta project: %v", err)
	}

	harness := &failingThenOkHarnessSession{
		mockHarnessSession: newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{}),
		failNext:           true,
	}
	actor := NewSessionActor(SessionActorConfig{
		Session: sessRec,
		Harness: harness,
		Store:   store,
	})
	defer func() { _ = actor.Close(context.Background()) }()

	// 1. 首次提交因 Harness 返回错误失败 -> 绝不能消费待注入变更！
	_, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessRec.SessionID,
		ClientCmdId: "cmd-fail-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "请排查列表渲染问题"},
		},
	}, ClientIdentity{ID: "cli-1"})
	if err == nil {
		t.Fatalf("expected error on simulated StartTurn failure")
	}
	pendingAfterFail, err := store.CountPendingContextDeltas(ctx, sessRec.SessionID)
	if err != nil {
		t.Fatalf("CountPendingContextDeltas after fail: %v", err)
	}
	if pendingAfterFail != 2 {
		t.Fatalf("failed turn MUST preserve pending context deltas, got %d", pendingAfterFail)
	}

	// 2. 重试提交成功 -> 前置提示随用户消息拼装发送并落库，System Prompt 保持原封不动，且变更被消费归零。
	ack, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessRec.SessionID,
		ClientCmdId: "cmd-ok-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "请排查列表渲染问题"},
		},
	}, ClientIdentity{ID: "cli-1"})
	if err != nil {
		t.Fatalf("retry SendCommand failed: %v", err)
	}
	if ack.GetTurnId() == "" {
		t.Fatalf("expected non-empty turn_id")
	}

	wantCombined := "【本轮上下文变更：用户关联了项目「VerdorDesktop」、添加了标签「排障」】\n\n请排查列表渲染问题"
	harness.mu.Lock()
	if len(harness.receivedPrompts) != 2 || harness.receivedPrompts[1] != wantCombined {
		t.Fatalf("unexpected harness prompt:\ngot:  %q\nwant: %q", harness.receivedPrompts, wantCombined)
	}
	harness.mu.Unlock()

	// 验证 System Prompt / Instruction 未被修改（100% 保护 Prompt Cache）。
	latestSess, err := store.GetSession(ctx, sessRec.SessionID)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if latestSess.Instruction.Content != origInstruction.Content {
		t.Fatalf("System Prompt instruction must never be mutated: got %q", latestSess.Instruction.Content)
	}
	if latestSess.PendingContextDeltaCount != 0 {
		t.Fatalf("expected pending context deltas to be consumed (0), got %d", latestSess.PendingContextDeltaCount)
	}

	// 验证持久化用户消息携带前置提示，供前端解析折叠。
	snap, err := store.GetSnapshotData(ctx, sessRec.SessionID, 20)
	if err != nil {
		t.Fatalf("GetSnapshotData: %v", err)
	}
	if len(snap.Messages) == 0 {
		t.Fatalf("expected persisted user messages")
	}
	lastMsg := snap.Messages[len(snap.Messages)-1]
	if len(lastMsg.Blocks) == 0 || lastMsg.Blocks[0].GetText().GetText() != wantCombined {
		t.Fatalf("expected persisted user message to retain context delta prefix, got: %+v", lastMsg.Blocks)
	}

	// 3. 下一轮无新变更 -> 干净发送原始 prompt，无前缀噪音。
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessRec.SessionID,
		ClientCmdId: "cmd-ok-3",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "继续下一步"},
		},
	}, ClientIdentity{ID: "cli-1"}); err != nil {
		t.Fatalf("third SendCommand failed: %v", err)
	}
	harness.mu.Lock()
	thirdPrompt := harness.receivedPrompts[2]
	harness.mu.Unlock()
	if thirdPrompt != "继续下一步" {
		t.Fatalf("expected clean prompt when no pending deltas, got %q", thirdPrompt)
	}
}
