package storage

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestMigrationV19ControlModeOriginApprovalAndSubSessionDelta(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	// 1. 验证顶层会话、SubSession 与首轮 AI_MANAGED 的 NewSession 持久化与恢复。
	parent := &contracts.SessionRecord{
		SessionID:     "sess_parent",
		Title:         "主对话",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ControlMode:   corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD,
	}
	if err := store.CreateSession(ctx, parent); err != nil {
		t.Fatalf("CreateSession(parent) failed: %v", err)
	}

	sub := &contracts.SessionRecord{
		SessionID:       "sess_sub",
		ParentSessionID: parent.SessionID,
		SubSessionDepth: 1,
		SubSessionState: contracts.SubSessionStateRunning,
		SpawnPurpose:    "审查路由鉴权",
		Title:           "Codex 审查",
		WorkspaceRoot:   "/tmp/ws",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CODEX,
		ModelID:         "gpt-5.3-codex",
	}
	if err := store.CreateSession(ctx, sub); err != nil {
		t.Fatalf("CreateSession(sub) failed: %v", err)
	}
	gotSub, err := store.GetSession(ctx, sub.SessionID)
	if err != nil {
		t.Fatalf("GetSession(sub) failed: %v", err)
	}
	if gotSub.ControlMode != corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		t.Fatalf("expected subsession control_mode AI_MANAGED, got %v", gotSub.ControlMode)
	}

	newSess := &contracts.SessionRecord{
		SessionID:          "sess_new_top",
		Title:              "独立新课题",
		WorkspaceRoot:      "/tmp/ws",
		HarnessKind:        corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ControlMode:        corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED,
		SpawnedBySessionID: parent.SessionID,
		HandoverToUser:     true,
	}
	if err := store.CreateSession(ctx, newSess); err != nil {
		t.Fatalf("CreateSession(newSess) failed: %v", err)
	}

	unrelated := &contracts.SessionRecord{
		SessionID:     "sess_other",
		Title:         "无关会话",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}
	if err := store.CreateSession(ctx, unrelated); err != nil {
		t.Fatalf("CreateSession(unrelated) failed: %v", err)
	}

	// 2. 验证 ListAttentionManagedSessions 涵盖 SubSession + 首轮 AI_MANAGED NewSession。
	managed, err := store.ListAttentionManagedSessions(ctx, parent.SessionID)
	if err != nil {
		t.Fatalf("ListAttentionManagedSessions failed: %v", err)
	}
	if len(managed) != 2 {
		t.Fatalf("expected 2 attention-managed sessions, got %d", len(managed))
	}

	// 3. 验证自包含审批列落盘，以及主会话代批首轮 AI_MANAGED NewSession、拦截无关会话越权。
	approval := &contracts.ApprovalRecord{
		ApprovalID:        "apr_new_1",
		SessionID:         newSess.SessionID,
		OriginSessionID:   newSess.SessionID,
		TurnID:            "turn_1",
		ToolCallID:        "tc_1",
		ToolName:          "run_command",
		InputJSON:         `{"cmd":"go test ./..."}`,
		Reason:            "执行测试",
		OriginHarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		OriginModelID:     "gemini-2.5-pro",
		OriginTitle:       "独立新课题",
		DecisionContext:   "已完成路由分析，准备运行单测验证。",
		Status:            "pending",
	}
	if err := store.RecordApproval(ctx, approval); err != nil {
		t.Fatalf("RecordApproval failed: %v", err)
	}

	// 无关会话越权代批必须被阻断。
	if _, _, err := store.ResolveApprovalForSessionOrParent(
		ctx,
		unrelated.SessionID,
		approval.ApprovalID,
		contracts.ApprovalDecision{Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW},
		"attacker",
		time.Now().UnixMilli(),
	); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unrelated session, got %v", err)
	}

	// 源主会话在 NewSession 仍处于 AI_MANAGED 时可代批，并保留自包含字段。
	resolved, already, err := store.ResolveApprovalForSessionOrParent(
		ctx,
		parent.SessionID,
		approval.ApprovalID,
		contracts.ApprovalDecision{Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW},
		"desktop_user",
		time.Now().UnixMilli(),
	)
	if err != nil {
		t.Fatalf("ResolveApprovalForSessionOrParent(parent) failed: %v", err)
	}
	if already {
		t.Fatalf("expected first resolution not alreadyResolved")
	}
	if resolved.OriginHarnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO ||
		resolved.OriginModelID != "gemini-2.5-pro" ||
		resolved.OriginTitle != "独立新课题" ||
		resolved.DecisionContext != "已完成路由分析，准备运行单测验证。" {
		t.Fatalf("unexpected origin approval fields: %+v", resolved)
	}

	// 4. 当 NewSession 转交为 USER_STANDARD 后，原主会话不再拥有代批权。
	userStd := corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD
	handoverDone := false
	nowMs := time.Now().UnixMilli()
	if _, err := store.AppendEventTx(ctx, newSess.SessionID, nil, nil, &contracts.SessionStatusUpdate{
		ControlMode:          &userStd,
		ControlUpdatedUnixMs: &nowMs,
		HandoverToUser:       &handoverDone,
	}); err != nil {
		t.Fatalf("AppendEventTx(handover) failed: %v", err)
	}

	approval2 := &contracts.ApprovalRecord{
		ApprovalID:      "apr_new_2",
		SessionID:       newSess.SessionID,
		OriginSessionID: newSess.SessionID,
		TurnID:          "turn_2",
		ToolCallID:      "tc_2",
		ToolName:        "run_command",
		Status:          "pending",
	}
	if err := store.RecordApproval(ctx, approval2); err != nil {
		t.Fatalf("RecordApproval(2) failed: %v", err)
	}
	if _, _, err := store.ResolveApprovalForSessionOrParent(
		ctx,
		parent.SessionID,
		approval2.ApprovalID,
		contracts.ApprovalDecision{Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW},
		"desktop_user",
		time.Now().UnixMilli(),
	); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected parent denied after handover to USER_STANDARD, got %v", err)
	}

	// 5. 验证 session_context_deltas 支持 'subsession' 分类。
	if err := store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
		SessionID:    parent.SessionID,
		Category:     contracts.ContextDeltaCategorySubSession,
		Op:           contracts.ContextDeltaOpAdd,
		TargetKey:    sub.SessionID,
		DisplayLabel: "子任务「Codex 审查」人工介入 1 轮并已归还控制权",
	}); err != nil {
		t.Fatalf("RecordContextDelta(subsession) failed: %v", err)
	}
	deltas, err := store.ListPendingContextDeltas(ctx, parent.SessionID)
	if err != nil {
		t.Fatalf("ListPendingContextDeltas failed: %v", err)
	}
	if len(deltas) != 1 || deltas[0].Category != contracts.ContextDeltaCategorySubSession {
		t.Fatalf("unexpected pending deltas: %+v", deltas)
	}
}

func TestMigrationV19IdempotentBackfillFromPreV19(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy_v18.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	// 写入一条顶层会话与一条子会话，然后手工把子会话 control_mode 重置为 0 并删掉 v19 迁移记录模拟旧库升级。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_top_legacy",
		Title:         "旧顶层",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}); err != nil {
		t.Fatalf("CreateSession(top) failed: %v", err)
	}
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:       "sess_sub_legacy",
		ParentSessionID: "sess_top_legacy",
		SubSessionDepth: 1,
		SubSessionState: contracts.SubSessionStateRunning,
		Title:           "旧子会话",
		WorkspaceRoot:   "/tmp/ws",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CODEX,
	}); err != nil {
		t.Fatalf("CreateSession(sub) failed: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `UPDATE sessions SET control_mode = 0 WHERE session_id = 'sess_sub_legacy'`); err != nil {
		t.Fatalf("reset control_mode failed: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `DELETE FROM schema_migrations WHERE version = 19`); err != nil {
		t.Fatalf("delete v19 migration record failed: %v", err)
	}
	_ = rawDB.Close()

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen Open failed: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	gotTop, err := reopened.GetSession(ctx, "sess_top_legacy")
	if err != nil {
		t.Fatalf("GetSession(top) failed: %v", err)
	}
	if gotTop.ControlMode != corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD {
		t.Fatalf("expected legacy top session USER_STANDARD, got %v", gotTop.ControlMode)
	}
	gotSub, err := reopened.GetSession(ctx, "sess_sub_legacy")
	if err != nil {
		t.Fatalf("GetSession(sub) failed: %v", err)
	}
	if gotSub.ControlMode != corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		t.Fatalf("expected legacy subsession backfilled to AI_MANAGED, got %v", gotSub.ControlMode)
	}
}
