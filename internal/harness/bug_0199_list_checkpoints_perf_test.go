package harness_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

type headerOnlyRollbackStore struct {
	contracts.Store
	headers            []contracts.ActiveUserTurnHeader
	anchors            []contracts.TurnRollbackAnchor
	listAllMsgCalled   atomic.Int32
	listHeadersCalled  atomic.Int32
}

func (s *headerOnlyRollbackStore) ListActiveUserTurnHeaders(_ context.Context, _ string) ([]contracts.ActiveUserTurnHeader, error) {
	s.listHeadersCalled.Add(1)
	return append([]contracts.ActiveUserTurnHeader(nil), s.headers...), nil
}

func (s *headerOnlyRollbackStore) ListAllActiveMessages(_ context.Context, _ string) ([]*contracts.StoredMessage, error) {
	s.listAllMsgCalled.Add(1)
	return nil, nil
}

func (s *headerOnlyRollbackStore) ListTurnCheckpoints(_ context.Context, _, _ string) ([]contracts.TurnRollbackAnchor, error) {
	return append([]contracts.TurnRollbackAnchor(nil), s.anchors...), nil
}

type countingDiffCheckpointer struct {
	contracts.WorkspaceCheckpointer
	diffCalls      atomic.Int32
	driftCalls     atomic.Int32
	lastDiffOpts   contracts.CheckpointDiffOptions
	driftFiles     []string
}

func (c *countingDiffCheckpointer) SupportsWorkspace(_ context.Context, _ contracts.WorkspaceScope) bool {
	return true
}

func (c *countingDiffCheckpointer) DiffToCurrent(
	_ context.Context,
	_ contracts.WorkspaceScope,
	_ *contracts.WorkspaceTurnSnapshot,
	opts contracts.CheckpointDiffOptions,
) (*contracts.CheckpointDiffResult, error) {
	c.diffCalls.Add(1)
	c.lastDiffOpts = opts
	return &contracts.CheckpointDiffResult{
		FilesChanged: 1,
		Additions:    3,
		Deletions:    1,
		Files: []*corev1.CheckpointFileChange{
			{Path: "main.go", Additions: 3, Deletions: 1},
		},
	}, nil
}

func (c *countingDiffCheckpointer) DetectExternalDrift(_ context.Context, _ contracts.WorkspaceScope, _ *contracts.WorkspaceTurnSnapshot) ([]string, error) {
	c.driftCalls.Add(1)
	return append([]string(nil), c.driftFiles...), nil
}

func TestBug0199_ListCheckpointsUsesHeaderListerAndDiffMemoDeepClone(t *testing.T) {
	marshalSnap := func(capturedAt, settledAt int64, pinnedRef, postTurnTree, worktreeTree string) string {
		t.Helper()
		raw, err := json.Marshal(&contracts.WorkspaceTurnSnapshot{
			Version:      1,
			CapturedAtMs: capturedAt,
			SettledAtMs:  settledAt,
			Mounts: []contracts.MountTreeSnapshot{
				{
					MountKey:                "primary",
					MountAlias:              "repo-a",
					Kind:                    contracts.MountCheckpointGitCommon,
					TargetPath:              "/tmp/ws/repo-a",
					GitDir:                  "/tmp/ws/repo-a/.git",
					GitCommonDir:            "/tmp/ws/repo-a/.git",
					WorktreeTreeSHA:         worktreeTree,
					PostTurnWorktreeTreeSHA: postTurnTree,
					PinnedRef:               pinnedRef,
					TurnFilesChanged:        1,
				},
			},
		})
		if err != nil {
			t.Fatalf("marshal snapshot: %v", err)
		}
		return string(raw)
	}

	// 真实多轮快照：每轮拥有唯一 PinnedRef 与不同 CapturedAtMs/SettledAtMs，但 WorktreeTreeSHA 等差异元组完全等价。
	snapTurn1 := marshalSnap(1000, 1500, "refs/verdor/checkpoints/sess-1/turn-1/primary", "post-1", "tree-shared-abc")
	snapTurn2 := marshalSnap(2000, 2500, "refs/verdor/checkpoints/sess-1/turn-2/primary", "post-2", "tree-shared-abc")
	snapTurn3 := marshalSnap(3000, 3500, "refs/verdor/checkpoints/sess-1/turn-3/primary", "post-3", "tree-shared-abc")

	store := &headerOnlyRollbackStore{
		headers: []contracts.ActiveUserTurnHeader{
			{TurnID: "turn-1", FirstSeq: 1},
			{TurnID: "turn-2", FirstSeq: 5},
			{TurnID: "turn-3", FirstSeq: 9},
		},
		anchors: []contracts.TurnRollbackAnchor{
			{SessionID: "sess-1", TurnID: "turn-1", TurnSeq: 1, WorkspaceSnapshotJSON: snapTurn1, Status: contracts.TurnCheckpointStatusActive},
			{SessionID: "sess-1", TurnID: "turn-2", TurnSeq: 5, WorkspaceSnapshotJSON: snapTurn2, Status: contracts.TurnCheckpointStatusActive},
			{SessionID: "sess-1", TurnID: "turn-3", TurnSeq: 9, WorkspaceSnapshotJSON: snapTurn3, Status: contracts.TurnCheckpointStatusActive},
		},
	}

	coord := harness.NewRollbackCoordinator("sess-1", corev1.HarnessKind_HARNESS_KIND_BAMBOO, nil, store, 10, nil)
	wsCP := &countingDiffCheckpointer{}
	coord.SetWorkspace(contracts.WorkspaceScope{SessionID: "sess-1", WorkspaceRoot: "/tmp/ws"}, wsCP)

	resp, err := coord.ListCheckpoints(context.Background(), true)
	if err != nil {
		t.Fatalf("ListCheckpoints: %v", err)
	}
	if store.listHeadersCalled.Load() != 1 {
		t.Fatalf("expected ListActiveUserTurnHeaders called once, got %d", store.listHeadersCalled.Load())
	}
	if store.listAllMsgCalled.Load() != 0 {
		t.Fatalf("expected ListAllActiveMessages NOT called when ActiveUserTurnHeaderLister is supported, got %d", store.listAllMsgCalled.Load())
	}
	if wsCP.diffCalls.Load() != 1 {
		t.Fatalf("expected diffMemo to deduplicate equivalent mount tuples across distinct PinnedRef/CapturedAtMs into 1 DiffToCurrent call, got %d", wsCP.diffCalls.Load())
	}
	if len(resp.Checkpoints) != 3 {
		t.Fatalf("expected 3 checkpoints, got %d", len(resp.Checkpoints))
	}
	if len(resp.Checkpoints[0].Files) != 1 || len(resp.Checkpoints[1].Files) != 1 || len(resp.Checkpoints[2].Files) != 1 {
		t.Fatalf("expected Files populated on all memoized checkpoints")
	}

	// 验证 Protobuf 元素深拷贝隔离：指针地址互不共享，且原位修改字段绝不污染其它轮次。
	if resp.Checkpoints[0].Files[0] == resp.Checkpoints[1].Files[0] || resp.Checkpoints[1].Files[0] == resp.Checkpoints[2].Files[0] {
		t.Fatal("expected deep-cloned CheckpointFileChange pointers across memoized checkpoints")
	}
	resp.Checkpoints[0].Files[0].Path = "mutated-in-place.go"
	resp.Checkpoints[0].Files[0].Additions = 999
	if resp.Checkpoints[1].Files[0].GetPath() != "main.go" || resp.Checkpoints[1].Files[0].GetAdditions() != 3 {
		t.Fatalf("expected proto.Clone deep isolation, got %+v", resp.Checkpoints[1].Files[0])
	}

	// 追加一轮不同 WorktreeTreeSHA 的快照，验证等价元组键不会发生误碰撞。
	snapTurn4 := marshalSnap(4000, 4500, "refs/verdor/checkpoints/sess-1/turn-4/primary", "post-4", "tree-distinct-xyz")
	store.headers = append(store.headers, contracts.ActiveUserTurnHeader{TurnID: "turn-4", FirstSeq: 13})
	store.anchors = append(store.anchors, contracts.TurnRollbackAnchor{
		SessionID: "sess-1", TurnID: "turn-4", TurnSeq: 13, WorkspaceSnapshotJSON: snapTurn4, Status: contracts.TurnCheckpointStatusActive,
	})
	wsCP.diffCalls.Store(0)
	if _, err := coord.ListCheckpoints(context.Background(), true); err != nil {
		t.Fatalf("ListCheckpoints with distinct tree: %v", err)
	}
	if wsCP.diffCalls.Load() != 2 {
		t.Fatalf("expected 2 DiffToCurrent calls (1 shared + 1 distinct tree), got %d", wsCP.diffCalls.Load())
	}
}

func TestSummaryOnlyListSkipsGitAndDetailFetchesSingleTurnOnDemand(t *testing.T) {
	marshalSnap := func(treeSHA string, filesChanged, add, del uint32) string {
		t.Helper()
		raw, err := json.Marshal(&contracts.WorkspaceTurnSnapshot{
			Version: 1,
			Mounts: []contracts.MountTreeSnapshot{
				{
					MountKey:         "primary",
					MountAlias:       "repo-a",
					Kind:             contracts.MountCheckpointGitCommon,
					TargetPath:       "/tmp/ws/repo-a",
					GitCommonDir:     "/tmp/ws/repo-a/.git",
					WorktreeTreeSHA:  treeSHA,
					TurnFilesChanged: filesChanged,
					TurnAdditions:    add,
					TurnDeletions:    del,
				},
			},
		})
		if err != nil {
			t.Fatalf("marshal snapshot: %v", err)
		}
		return string(raw)
	}

	store := &headerOnlyRollbackStore{
		headers: []contracts.ActiveUserTurnHeader{
			{TurnID: "turn-1", FirstSeq: 1},
			{TurnID: "turn-2", FirstSeq: 5},
		},
		anchors: []contracts.TurnRollbackAnchor{
			{SessionID: "sess-summary", TurnID: "turn-1", TurnSeq: 1, WorkspaceSnapshotJSON: marshalSnap("tree-1", 0, 0, 0), Status: contracts.TurnCheckpointStatusActive},
			{SessionID: "sess-summary", TurnID: "turn-2", TurnSeq: 5, WorkspaceSnapshotJSON: marshalSnap("tree-2", 2, 18, 4), Status: contracts.TurnCheckpointStatusActive},
		},
	}

	coord := harness.NewRollbackCoordinator("sess-summary", corev1.HarnessKind_HARNESS_KIND_BAMBOO, nil, store, 10, nil)
	wsCP := &countingDiffCheckpointer{driftFiles: []string{"dirty.go"}}
	coord.SetWorkspace(contracts.WorkspaceScope{SessionID: "sess-summary", WorkspaceRoot: "/tmp/ws"}, wsCP)

	// 1. SummaryOnly 列表：零 DiffToCurrent / 零 DetectExternalDrift，但透传 SQLite 持久化本轮概览统计。
	listResp, err := coord.ListCheckpointsWithOptions(context.Background(), contracts.ListCheckpointsOptions{
		SummaryOnly: true,
	})
	if err != nil {
		t.Fatalf("ListCheckpointsWithOptions(SummaryOnly): %v", err)
	}
	if wsCP.diffCalls.Load() != 0 {
		t.Fatalf("expected 0 DiffToCurrent calls in SummaryOnly mode, got %d", wsCP.diffCalls.Load())
	}
	if wsCP.driftCalls.Load() != 0 {
		t.Fatalf("expected 0 DetectExternalDrift calls in SummaryOnly mode, got %d", wsCP.driftCalls.Load())
	}
	if len(listResp.Checkpoints) != 2 {
		t.Fatalf("expected 2 checkpoints, got %d", len(listResp.Checkpoints))
	}
	cp2 := listResp.Checkpoints[1]
	if cp2.GetStatsComputed() {
		t.Fatalf("expected StatsComputed=false in SummaryOnly mode")
	}
	if len(cp2.GetFiles()) != 0 {
		t.Fatalf("expected empty Files in SummaryOnly mode, got %d", len(cp2.GetFiles()))
	}
	if cp2.GetTurnFilesChanged() != 2 || cp2.GetTurnAdditions() != 18 || cp2.GetTurnDeletions() != 4 {
		t.Fatalf("expected SQLite persisted turn overview (2/+18/-4), got (%d/+%d/-%d)",
			cp2.GetTurnFilesChanged(), cp2.GetTurnAdditions(), cp2.GetTurnDeletions())
	}

	// 2. GetCheckpointDetail：按需仅计算目标单轮的文件明细与外部漂移状态。
	detailResp, err := coord.GetCheckpointDetail(context.Background(), &corev1.GetTurnCheckpointDetailRequest{
		SessionId: "sess-summary",
		TurnId:    "turn-2",
	})
	if err != nil {
		t.Fatalf("GetCheckpointDetail: %v", err)
	}
	if wsCP.diffCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 DiffToCurrent call for single turn detail, got %d", wsCP.diffCalls.Load())
	}
	if !wsCP.lastDiffOpts.IncludeFileList || wsCP.lastDiffOpts.IncludePatch {
		t.Fatalf("expected IncludeFileList=true IncludePatch=false, got %+v", wsCP.lastDiffOpts)
	}
	if !detailResp.GetCheckpoint().GetStatsComputed() || len(detailResp.GetCheckpoint().GetFiles()) != 1 {
		t.Fatalf("expected StatsComputed=true with 1 file, got %+v", detailResp.GetCheckpoint())
	}
	if !detailResp.GetHasExternalUncommittedDrift() || len(detailResp.GetExternalDriftFiles()) != 1 {
		t.Fatalf("expected external drift reported in detail response, got %+v", detailResp)
	}

	// 3. 不存在的轮次返回 NotFound。
	if _, err := coord.GetCheckpointDetail(context.Background(), &corev1.GetTurnCheckpointDetailRequest{
		SessionId: "sess-summary",
		TurnId:    "turn-missing",
	}); err == nil {
		t.Fatal("expected error for missing turn_id")
	}
}
