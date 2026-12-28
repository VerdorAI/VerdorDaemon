package daemon

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

type fakeHeavyPreForkStrat struct {
	seq int
}

func (f *fakeHeavyPreForkStrat) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{SupportsConversation: true, RequiresPreTurnCapture: true}
}

func (f *fakeHeavyPreForkStrat) BeforeTurn(_ context.Context, turnIndex int, turnID string) (*contracts.TurnRollbackAnchor, error) {
	if turnIndex == 0 {
		return nil, nil
	}
	f.seq++
	return &contracts.TurnRollbackAnchor{
		TurnID:            turnID,
		PreTurnExternalID: fmt.Sprintf("prefork-%d", f.seq),
	}, nil
}

func (f *fakeHeavyPreForkStrat) Rollback(context.Context, bool, contracts.TurnRollbackAnchor, []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	return nil, nil
}

func (f *fakeHeavyPreForkStrat) Redo(context.Context, contracts.RollbackRedoToken, []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	return nil, nil
}

func (f *fakeHeavyPreForkStrat) BuildPurgeTargets(anchors []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	var out []contracts.HarnessStoragePurgeTarget
	for _, a := range anchors {
		if a.PreTurnExternalID != "" {
			out = append(out, contracts.HarnessStoragePurgeTarget{
				OriginSessionID:   a.SessionID,
				HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				ProviderID:        "antigravity",
				ExternalSessionID: a.PreTurnExternalID,
			})
		}
	}
	return out
}

type fakeWSCheckpointer struct{}

func (fakeWSCheckpointer) SupportsWorkspace(context.Context, contracts.WorkspaceScope) bool { return true }
func (fakeWSCheckpointer) CaptureTurnStart(_ context.Context, _ contracts.WorkspaceScope, turnID string) (*contracts.WorkspaceTurnSnapshot, error) {
	return &contracts.WorkspaceTurnSnapshot{
		Version: 1,
		Mounts:  []contracts.MountTreeSnapshot{{MountKey: "primary", WorktreeTreeSHA: "sha-" + turnID, PinnedRef: "refs/verdor/checkpoints/s/" + turnID}},
	}, nil
}
func (fakeWSCheckpointer) FinalizeTurnEnd(context.Context, contracts.WorkspaceScope, *contracts.WorkspaceTurnSnapshot) (*contracts.WorkspaceTurnSnapshot, error) {
	return nil, nil
}
func (fakeWSCheckpointer) DetectExternalDrift(context.Context, contracts.WorkspaceScope, *contracts.WorkspaceTurnSnapshot) ([]string, error) {
	return nil, nil
}
func (fakeWSCheckpointer) CaptureRedoSnapshot(context.Context, contracts.WorkspaceScope, string) (*contracts.WorkspaceTurnSnapshot, error) {
	return nil, nil
}
func (fakeWSCheckpointer) RestoreSnapshot(context.Context, contracts.WorkspaceScope, *contracts.WorkspaceTurnSnapshot) (uint32, error) {
	return 0, nil
}
func (fakeWSCheckpointer) DiffToCurrent(context.Context, contracts.WorkspaceScope, *contracts.WorkspaceTurnSnapshot, contracts.CheckpointDiffOptions) (*contracts.CheckpointDiffResult, error) {
	return &contracts.CheckpointDiffResult{}, nil
}
func (fakeWSCheckpointer) PruneSessionRefs(context.Context, string, []*contracts.WorkspaceTurnSnapshot, bool) error {
	return nil
}

func TestBug0197DualTrackWindowDecouplingAndO1ActiveTurnCount(t *testing.T) {
	ctx := context.Background()
	store, _, _ := openBug0197StoreAndConfig(t)
	now := time.Now().UnixMilli()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-dual",
		WorkspaceRoot: "/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:    "antigravity",
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	coord := harness.NewRollbackCoordinator("sess-dual", corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, &fakeHeavyPreForkStrat{}, store, 20, nil)
	coord.SetHeavyPreForkMaxCheckpoints(5)
	coord.SetWorkspace(contracts.WorkspaceScope{SessionID: "sess-dual", WorkspaceRoot: "/ws"}, fakeWSCheckpointer{})

	// 跑 8 轮（turn-0 为首轮免对话预分叉，turn-1..turn-7 共产生 7 个对话预分叉 + 8 个 Git 快照）。
	for i := 0; i < 8; i++ {
		tid := fmt.Sprintf("turn-%d", i)
		if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
			SessionID:       "sess-dual",
			TurnID:          tid,
			TimestampUnixMs: now + int64(i),
			Event: &contracts.StoredEvent{
				SessionID:       "sess-dual",
				TurnID:          tid,
				EventType:       "user_turn_committed",
				TimestampUnixMs: now + int64(i),
				Frame:           &corev1.SessionServerFrame{SessionId: "sess-dual", TurnId: tid},
			},
			Message: &contracts.StoredMessage{
				MessageID:     "msg-" + tid,
				SessionID:     "sess-dual",
				TurnID:        tid,
				Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
				CreatedUnixMs: now + int64(i),
			},
		}); err != nil {
			t.Fatalf("CommitTurnTx %d: %v", i, err)
		}
		if err := coord.PrepareTurn(ctx, i, tid, uint64(i+1)); err != nil {
			t.Fatalf("PrepareTurn %d: %v", i, err)
		}
	}

	// 验证 O(1) SQL CountActiveTurns 精确返回 8。
	cnt, err := store.CountActiveTurns(ctx, "sess-dual")
	if err != nil || cnt != 8 {
		t.Fatalf("CountActiveTurns: got %d err=%v, want 8", cnt, err)
	}

	// 验证 ListCheckpoints：turn-1, turn-2 对话轨被裁剪（can_rollback_conversation=false），但 Git 文件轨全 8 轮保留！
	resp, err := coord.ListCheckpoints(ctx, false)
	if err != nil {
		t.Fatalf("ListCheckpoints: %v", err)
	}
	if len(resp.Checkpoints) != 8 {
		t.Fatalf("expected 8 checkpoints, got %d", len(resp.Checkpoints))
	}
	for i, cp := range resp.Checkpoints {
		if !cp.CanRollbackFiles {
			t.Fatalf("turn-%d must retain git file rollback (window=20)", i)
		}
		wantConv := i == 0 || i >= 3 // Turn 0 免分叉 + 最近 5 轮 (turn-3..turn-7)
		if cp.CanRollbackConversation != wantConv {
			t.Fatalf("turn-%d CanRollbackConversation=%v, want %v", i, cp.CanRollbackConversation, wantConv)
		}
	}

	// 验证超出的 2 个最老预分叉（prefork-1, prefork-2）已原子入队销毁发件箱。
	purges, err := store.ListDueExternalPurges(ctx, now+100000, 32)
	if err != nil {
		t.Fatalf("ListDueExternalPurges: %v", err)
	}
	if len(purges) != 2 {
		t.Fatalf("expected 2 evicted heavy pre-fork purges, got %d (%+v)", len(purges), purges)
	}
}

func TestBug0197DormantListTurnCheckpointsHonorsZeroMaxCheckpoints(t *testing.T) {
	ctx := context.Background()
	store, _, _ := openBug0197StoreAndConfig(t)
	now := time.Now().UnixMilli()

	rec := &contracts.SessionRecord{
		SessionID:     "sess-dormant-zero",
		WorkspaceRoot: "/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:    "antigravity",
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	for i := 0; i < 2; i++ {
		tid := fmt.Sprintf("turn-d-%d", i)
		if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
			SessionID:       rec.SessionID,
			TurnID:          tid,
			TimestampUnixMs: now + int64(i),
			Event: &contracts.StoredEvent{
				SessionID:       rec.SessionID,
				TurnID:          tid,
				EventType:       "user_turn_committed",
				TimestampUnixMs: now + int64(i),
				Frame:           &corev1.SessionServerFrame{SessionId: rec.SessionID, TurnId: tid},
			},
			Message: &contracts.StoredMessage{
				MessageID:     "msg-" + tid,
				SessionID:     rec.SessionID,
				TurnID:        tid,
				Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
				CreatedUnixMs: now + int64(i),
			},
		}); err != nil {
			t.Fatalf("CommitTurnTx %d: %v", i, err)
		}
		if i == 1 {
			if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
				SessionID:         rec.SessionID,
				TurnID:            tid,
				TurnSeq:           uint64(i + 1),
				PreTurnExternalID: "ext-snap-1",
				Status:            contracts.TurnCheckpointStatusActive,
				CreatedUnixMs:     now + int64(i),
			}); err != nil {
				t.Fatalf("SaveTurnCheckpoint: %v", err)
			}
		}
	}

	limit := 20
	h := &dummyHibernateHarness{events: make(chan contracts.CanonicalEvent, 4)}
	actor := NewSessionActor(SessionActorConfig{
		Session:         rec,
		Harness:         h,
		Store:           store,
		RollbackFactory: harness.NewRollbackCoordinatorFactory(),
		OnResolveMaxCheckpoints: func() int { return limit },
		OnResolveHeavyPreForkMaxCheckpoints: func() int {
			if limit == 0 {
				return 0
			}
			return 5
		},
	})
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = actor.Close(cctx)
	}()

	// 先经真实 HibernateIfIdle 进入休眠态（保留历史 capabilities 镜像且 harness 置 nil），随后将配置热切换为 0。
	if !actor.HibernateIfIdle(ctx, 0, true) {
		t.Fatalf("expected HibernateIfIdle to transition actor into dormant state")
	}
	limit = 0

	// P1-5.1：当用户显式设置 max_checkpoints = 0 时，休眠态 capabilities 与 ListTurnCheckpoints 均须诚实关闭对话回退！
	if actor.capabilities().GetSupportsConversationRollback() {
		t.Fatalf("P1-5.1 violation: dormant capabilities must report SupportsConversationRollback=false when max_checkpoints=0")
	}
	respZero, err := actor.ListTurnCheckpoints(ctx, false)
	if err != nil {
		t.Fatalf("ListTurnCheckpoints(0): %v", err)
	}
	for _, cp := range respZero.GetCheckpoints() {
		if cp.GetCanRollbackConversation() {
			t.Fatalf("P1-5.1 violation: turn %s reported CanRollbackConversation=true when max_checkpoints=0", cp.GetTurnId())
		}
	}

	// 动态恢复非 0 配置后，休眠态 ListTurnCheckpoints 立即恢复准确标记（Turn 0 免分叉 + Turn 1 有锚点）。
	limit = 20
	if !actor.capabilities().GetSupportsConversationRollback() {
		t.Fatalf("expected dormant capabilities to restore SupportsConversationRollback=true when limit=20")
	}
	respRestored, err := actor.ListTurnCheckpoints(ctx, false)
	if err != nil {
		t.Fatalf("ListTurnCheckpoints(20): %v", err)
	}
	if len(respRestored.GetCheckpoints()) != 2 {
		t.Fatalf("expected 2 checkpoints, got %d", len(respRestored.GetCheckpoints()))
	}
	for _, cp := range respRestored.GetCheckpoints() {
		if !cp.GetCanRollbackConversation() {
			t.Fatalf("expected turn %s CanRollbackConversation=true after restoring limit=20", cp.GetTurnId())
		}
	}
}
