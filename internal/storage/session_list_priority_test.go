package storage

import (
	"context"
	"fmt"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestListSessionsFilteredPrioritizesPinnedAndActiveOnFirstPage(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	// 写入 12 条较新的普通空闲会话（时间戳 1001..1012）
	for i := 1; i <= 12; i++ {
		ts := int64(1000 + i)
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:     fmt.Sprintf("idle-%02d", i),
			Title:         fmt.Sprintf("普通会话 %02d", i),
			WorkspaceRoot: "/ws",
			CreatedUnixMs: ts,
			UpdatedUnixMs: ts,
		}); err != nil {
			t.Fatalf("create idle-%02d: %v", i, err)
		}
	}

	// 写入 3 条很早之前的特殊会话：已置顶、运行中、待审批
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "old-pinned",
		Title:         "早期置顶会话",
		WorkspaceRoot: "/ws",
		Pinned:        true,
		CreatedUnixMs: 100,
		UpdatedUnixMs: 100,
	}); err != nil {
		t.Fatalf("create old-pinned: %v", err)
	}
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "old-running",
		Title:         "早期运行中会话",
		WorkspaceRoot: "/ws",
		ActiveTurnID:  "turn-active",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
		CreatedUnixMs: 200,
		UpdatedUnixMs: 200,
	}); err != nil {
		t.Fatalf("create old-running: %v", err)
	}
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "old-approval",
		Title:         "早期审批会话",
		WorkspaceRoot: "/ws",
		CreatedUnixMs: 300,
		UpdatedUnixMs: 300,
	}); err != nil {
		t.Fatalf("create old-approval: %v", err)
	}
	if _, err := store.sqlDB.ExecContext(ctx,
		`INSERT INTO approvals(approval_id, session_id, status, created_unix_ms) VALUES ('ap-1', 'old-approval', 'pending', 301)`); err != nil {
		t.Fatalf("insert pending approval: %v", err)
	}

	// 第一页仅拉 5 条：应优先包含 old-pinned -> old-approval(300) / old-running(200) -> idle-12 -> idle-11
	page1, total, err := store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{
		Limit:  5,
		Offset: 0,
	})
	if err != nil {
		t.Fatalf("ListSessionsFiltered page1: %v", err)
	}
	if total != 15 || len(page1) != 5 {
		t.Fatalf("page1 = (%d, total=%d), want (5, 15)", len(page1), total)
	}
	wantFirst5 := []string{"old-pinned", "old-approval", "old-running", "idle-12", "idle-11"}
	for idx, wantID := range wantFirst5 {
		if page1[idx].SessionID != wantID {
			t.Fatalf("page1[%d] = %s, want %s", idx, page1[idx].SessionID, wantID)
		}
	}

	// 连续翻完剩余两页，确保全量 15 条无重复无遗漏
	seen := make(map[string]bool, 15)
	for _, r := range page1 {
		seen[r.SessionID] = true
	}
	for _, offset := range []uint32{5, 10} {
		page, gotTotal, err := store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{
			Limit:  5,
			Offset: offset,
		})
		if err != nil {
			t.Fatalf("ListSessionsFiltered offset=%d: %v", offset, err)
		}
		if gotTotal != 15 || len(page) != 5 {
			t.Fatalf("offset=%d got (%d, total=%d), want (5, 15)", offset, len(page), gotTotal)
		}
		for _, r := range page {
			if seen[r.SessionID] {
				t.Fatalf("duplicate session %s across pages", r.SessionID)
			}
			seen[r.SessionID] = true
		}
	}
	if len(seen) != 15 {
		t.Fatalf("total unique sessions = %d, want 15", len(seen))
	}
}
