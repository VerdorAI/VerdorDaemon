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

func TestBug0199_ListCheckpointsUsesHeaderListerAndDiffMemoShallowCopy(t *testing.T) {
	snapRaw, err := json.Marshal(&contracts.WorkspaceTurnSnapshot{
		Version:      1,
		CapturedAtMs: 1000,
		Mounts: []contracts.MountTreeSnapshot{
			{MountKey: "primary", WorktreeTreeSHA: "tree-shared-abc"},
		},
	})
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	sharedSnap := string(snapRaw)

	store := &headerOnlyRollbackStore{
		headers: []contracts.ActiveUserTurnHeader{
			{TurnID: "turn-1", FirstSeq: 1},
			{TurnID: "turn-2", FirstSeq: 5},
			{TurnID: "turn-3", FirstSeq: 9},
		},
		anchors: []contracts.TurnRollbackAnchor{
			{SessionID: "sess-1", TurnID: "turn-1", TurnSeq: 1, WorkspaceSnapshotJSON: sharedSnap, Status: contracts.TurnCheckpointStatusActive},
			{SessionID: "sess-1", TurnID: "turn-2", TurnSeq: 5, WorkspaceSnapshotJSON: sharedSnap, Status: contracts.TurnCheckpointStatusActive},
			{SessionID: "sess-1", TurnID: "turn-3", TurnSeq: 9, WorkspaceSnapshotJSON: sharedSnap, Status: contracts.TurnCheckpointStatusActive},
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
		t.Fatalf("expected diffMemo to deduplicate identical WorkspaceSnapshotJSON into 1 DiffToCurrent call, got %d", wsCP.diffCalls.Load())
	}
	if len(resp.Checkpoints) != 3 {
		t.Fatalf("expected 3 checkpoints, got %d", len(resp.Checkpoints))
	}
	if len(resp.Checkpoints[0].Files) != 1 || len(resp.Checkpoints[1].Files) != 1 {
		t.Fatalf("expected Files populated on all memoized checkpoints")
	}

	// 验证 summary.Files 浅拷贝隔离：修改第 0 个检查点切片元素引用绝不污染第 1 个检查点。
	resp.Checkpoints[0].Files[0] = &corev1.CheckpointFileChange{Path: "mutated.go"}
	if resp.Checkpoints[1].Files[0].GetPath() != "main.go" {
		t.Fatalf("expected shallow-copied Files slice isolation, got %q", resp.Checkpoints[1].Files[0].GetPath())
	}
}
