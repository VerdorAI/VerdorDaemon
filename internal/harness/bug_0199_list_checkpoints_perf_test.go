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
	diffCalls atomic.Int32
}

func (c *countingDiffCheckpointer) SupportsWorkspace(_ context.Context, _ contracts.WorkspaceScope) bool {
	return true
}

func (c *countingDiffCheckpointer) DiffToCurrent(
	_ context.Context,
	_ contracts.WorkspaceScope,
	_ *contracts.WorkspaceTurnSnapshot,
	_ contracts.CheckpointDiffOptions,
) (*contracts.CheckpointDiffResult, error) {
	c.diffCalls.Add(1)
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
	return nil, nil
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
