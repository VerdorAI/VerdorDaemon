package daemon

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBug0197ReconcileFailClosedOnCorruptSummariesAndPreservesWatermark(t *testing.T) {
	ctx := context.Background()
	store, cfgMgr, stateDir := openBug0197StoreAndConfig(t)
	now := time.Now()
	oldTime := now.Add(-48 * time.Hour)

	cleanDir := filepath.Join(stateDir, "harness-profiles", "agy-clean")
	orphanID := uuid.NewString()
	writeTestAgyDBFile(t, cleanDir, orphanID, 4096, oldTime)

	// 写入损坏的 conversation_summaries.db -> P0-3 必须 Fail-Closed 拒删孤儿且不封死升级水印！
	summariesPath := filepath.Join(cleanDir, "antigravity-cli", "conversation_summaries.db")
	if err := os.WriteFile(summariesPath, []byte("corrupt-sqlite-bytes"), 0o600); err != nil {
		t.Fatalf("write corrupt summaries: %v", err)
	}

	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Config: cfgMgr, SkipStartupRecovery: false})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	pool.runUpgradeStorageReconcile(ctx)

	purges, err := store.ListDueExternalPurges(ctx, now.UnixMilli()+100000, 32)
	if err != nil {
		t.Fatalf("ListDueExternalPurges: %v", err)
	}
	if len(purges) != 0 {
		t.Fatalf("P0-3 Fail-Closed violation: corrupt summaries must block Class 4 orphan purge, got %+v", purges)
	}
	if st := loadStorageGCState(stateDir); st.CompletedMigrations[antigravityReconcileVersionV1] != 0 {
		t.Fatalf("P0-3 Fail-Closed violation: upgrade watermark must not seal when summaries read failed")
	}

	// 修复 summaries db 后重试 -> 孤儿被正常入队且升级水印封死落盘。
	if err := os.Remove(summariesPath); err != nil {
		t.Fatalf("remove corrupt summaries: %v", err)
	}
	writeTestSummariesDB(t, cleanDir, nil)
	pool.runUpgradeStorageReconcile(ctx)

	purges, err = store.ListDueExternalPurges(ctx, now.UnixMilli()+100000, 32)
	if err != nil {
		t.Fatalf("ListDueExternalPurges after repair: %v", err)
	}
	if len(purges) != 1 || purges[0].ExternalSessionID != orphanID {
		t.Fatalf("expected orphan %s enqueued after summaries repair, got %+v", orphanID, purges)
	}
	if st := loadStorageGCState(stateDir); st.CompletedMigrations[antigravityReconcileVersionV1] == 0 {
		t.Fatalf("expected upgrade watermark sealed after clean reconcile")
	}
}

func TestBug0197ReconcileNeverWipesPassthroughCheckpointsAndDedupesRepeatedRuns(t *testing.T) {
	ctx := context.Background()
	store, cfgMgr, stateDir := openBug0197StoreAndConfig(t)
	now := time.Now()
	nowMs := now.UnixMilli()
	oldTime := now.Add(-48 * time.Hour)

	cleanDir := filepath.Join(stateDir, "harness-profiles", "agy-clean")
	managedOrphan := uuid.NewString()
	writeTestAgyDBFile(t, cleanDir, managedOrphan, 4096, oldTime)

	// P1-2：passthrough 会话的检查点文件位于宿主 ~/.gemini，并不存在于受管 agy-clean 目录。
	// 运行受管目录对账时，绝不能提前清空该 passthrough 会话在 DB 中的 PreTurnExternalID！
	passMain := uuid.NewString()
	passSnap := uuid.NewString()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess-passthrough-live",
		WorkspaceRoot:     "/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		AccountID:         "default",
		ExternalSessionID: passMain,
		CreatedUnixMs:     nowMs,
		UpdatedUnixMs:     nowMs,
	}); err != nil {
		t.Fatalf("CreateSession passthrough: %v", err)
	}
	// 放 6 个 active 检查点（超过默认窄窗 5），但它们的 .db 均不在受管目录内。
	var oldestTurnID string
	for i := 0; i < 6; i++ {
		tid := uuid.NewString()
		extID := uuid.NewString()
		if i == 0 {
			oldestTurnID = tid
			extID = passSnap
		}
		if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
			SessionID:         "sess-passthrough-live",
			TurnID:            tid,
			TurnSeq:           uint64(i + 1),
			PreTurnExternalID: extID,
			Status:            contracts.TurnCheckpointStatusActive,
			CreatedUnixMs:     nowMs + int64(i),
		}); err != nil {
			t.Fatalf("SaveTurnCheckpoint %d: %v", i, err)
		}
	}

	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Config: cfgMgr, SkipStartupRecovery: false})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	// 连续调用两次 ReconcileAntigravityStorageNow，同时验证 P1-2 与 P2-3（DedupKey 零重复入队）。
	if _, err := pool.ReconcileAntigravityStorageNow(ctx, true); err != nil {
		t.Fatalf("ReconcileAntigravityStorageNow #1: %v", err)
	}
	if _, err := pool.ReconcileAntigravityStorageNow(ctx, true); err != nil {
		t.Fatalf("ReconcileAntigravityStorageNow #2: %v", err)
	}

	// 验证 P1-2：passthrough 会话最老检查点的 DB 外部句柄仍完好保留！
	cps, err := store.ListTurnCheckpoints(ctx, "sess-passthrough-live", contracts.TurnCheckpointStatusActive)
	if err != nil {
		t.Fatalf("ListTurnCheckpoints: %v", err)
	}
	foundOldest := false
	for _, cp := range cps {
		if cp.TurnID == oldestTurnID {
			foundOldest = true
			if cp.PreTurnExternalID != passSnap {
				t.Fatalf("P1-2 violation: passthrough checkpoint PreTurnExternalID was wiped (got %q, want %q)", cp.PreTurnExternalID, passSnap)
			}
		}
	}
	if !foundOldest {
		t.Fatalf("expected oldest passthrough checkpoint %s to remain active", oldestTurnID)
	}

	// 验证 P2-3：重复执行对账后，managedOrphan 在 pending_external_purges 中仅有唯一 1 条去重记录。
	purges, err := store.ListDueExternalPurges(ctx, nowMs+100000, 32)
	if err != nil {
		t.Fatalf("ListDueExternalPurges: %v", err)
	}
	if len(purges) != 1 || purges[0].ExternalSessionID != managedOrphan {
		t.Fatalf("P2-3 violation: expected exactly 1 deduplicated purge row for %s, got %+v", managedOrphan, purges)
	}
	if purges[0].DedupKey == "" || purges[0].NamespaceKey == "" {
		t.Fatalf("expected non-empty DedupKey and NamespaceKey, got %+v", purges[0])
	}
}
