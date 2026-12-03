package storage_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestSQLiteStoreResolveApprovalCrossSessionIsolation(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Now().UnixMilli()
	for _, sid := range []string{"sess-a", "sess-b"} {
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:     sid,
			Title:         sid,
			WorkspaceRoot: "/tmp/" + sid,
			EffectiveCWD:  "/tmp/" + sid,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			CreatedUnixMs: now,
			UpdatedUnixMs: now,
		}); err != nil {
			t.Fatalf("CreateSession(%s): %v", sid, err)
		}
	}

	if err := store.RecordApproval(ctx, &contracts.ApprovalRecord{
		ApprovalID:    "apr-sess-a",
		SessionID:     "sess-a",
		ToolCallID:    "tc-1",
		ToolName:      "mcp__srv__exec",
		InputJSON:     `{}`,
		Reason:        "needs approval",
		Status:        "pending",
		CreatedUnixMs: now,
	}); err != nil {
		t.Fatalf("RecordApproval: %v", err)
	}

	// 错误会话 sess-b 尝试裁决 sess-a 的审批：必须返回 ErrNotFound，且绝不消费数据库记录。
	_, _, err = store.ResolveApprovalForSession(ctx, "sess-b", "apr-sess-a", contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	}, "client-attacker", now+1)
	if !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for cross-session resolve, got %v", err)
	}

	// 确认 sess-a 的待审批仍保持 pending。
	pending, err := store.ListPendingApprovals(ctx, "sess-a")
	if err != nil {
		t.Fatalf("ListPendingApprovals: %v", err)
	}
	if len(pending) != 1 || pending[0].ApprovalID != "apr-sess-a" || pending[0].Status != "pending" {
		t.Fatalf("expected apr-sess-a to remain pending after cross-session attempt, got %+v", pending)
	}

	// 合法会话 sess-a 随后可正常原子消费。
	rec, already, err := store.ResolveApprovalForSession(ctx, "sess-a", "apr-sess-a", contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
	}, "client-owner", now+2)
	if err != nil {
		t.Fatalf("ResolveApprovalForSession(owner): %v", err)
	}
	if already || rec == nil || rec.Status != "resolved" || rec.ResolvedByClientID != "client-owner" {
		t.Fatalf("unexpected owner resolve result: rec=%+v already=%v", rec, already)
	}
}
