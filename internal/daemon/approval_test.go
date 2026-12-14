//go:build unix

package daemon

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestMultiClientSyncIdempotencyAndFirstDecisionWinsApproval(t *testing.T) {
	store := newMemStore()
	var hSess *mockHarnessSession
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			hSess = newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{
				SupportsSteer:        true,
				SupportsFollowUp:     true,
				SupportsToolApproval: true,
			})
			return hSess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-sync-1",
		HeartbeatInterval: 10 * time.Second,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	createResp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:         "Multi-Client Sync",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := createResp.GetSession().GetSessionId()

	// 同时附着两个客户端观察流。
	ctx1, cancel1 := context.WithCancel(withClient(context.Background(), "cli", "client-1"))
	defer cancel1()
	ctx2, cancel2 := context.WithCancel(withClient(context.Background(), "desktop", "client-2"))
	defer cancel2()

	s1 := newFakeSessionStream(ctx1, false)
	s2 := newFakeSessionStream(ctx2, false)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s1) }()
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s2) }()

	// 等待双端均收到 WatchAttached 握手帧。
	for idx, st := range []*fakeSessionStream{s1, s2} {
		select {
		case f := <-st.recvCh:
			if f.GetWatchAttached() == nil {
				t.Fatalf("client %d expected WatchAttached first, got %T", idx+1, f.Event)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("client %d timeout waiting WatchAttached", idx+1)
		}
	}

	// 以 client_cmd_id = "cmd-1" 提交回合。
	ack1, err := pool.SendSessionCommand(ctx1, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello world"},
		},
	})
	if err != nil {
		t.Fatalf("SendSessionCommand submit: %v", err)
	}
	if ack1.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED || ack1.GetSeq() == 0 {
		t.Fatalf("unexpected ack1: %+v", ack1)
	}

	// 使用相同 client_cmd_id 重复提交必须返回 DUPLICATE，且 seq/turn_id 一致、不能重复调用 StartTurn。
	ackDup, err := pool.SendSessionCommand(ctx1, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello world"},
		},
	})
	if err != nil {
		t.Fatalf("duplicate SendSessionCommand: %v", err)
	}
	if ackDup.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE ||
		ackDup.GetSeq() != ack1.GetSeq() || ackDup.GetTurnId() != ack1.GetTurnId() {
		t.Fatalf("expected DUPLICATE matching ack1, got %+v", ackDup)
	}
	if hSess.startTurnCount.Load() != 1 {
		t.Fatalf("expected StartTurn called once, got %d", hSess.startTurnCount.Load())
	}

	// 两个客户端均应收到带一致 seq 的 UserTurnCommitted 广播帧。
	for idx, st := range []*fakeSessionStream{s1, s2} {
		select {
		case f := <-st.recvCh:
			if f.GetUserTurnCommitted() == nil || f.GetSeq() != ack1.GetSeq() {
				t.Fatalf("client %d expected UserTurnCommitted seq=%d, got %+v", idx+1, ack1.GetSeq(), f)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("client %d timeout waiting UserTurnCommitted", idx+1)
		}
	}

	// 从 Harness 注入工具审批请求事件。
	hSess.events <- contracts.CanonicalEvent{
		Kind:           contracts.CanonicalEventApprovalRequested,
		TurnID:         ack1.GetTurnId(),
		ApprovalID:     "apr-race-1",
		ToolCallID:     "tc-1",
		ToolName:       "bash",
		InputJSON:      `{"cmd":"rm -rf /tmp/foo"}`,
		ApprovalReason: "shell execution",
	}

	// 确认两端均接收到 ApprovalRequested 帧。
	for idx, st := range []*fakeSessionStream{s1, s2} {
		select {
		case f := <-st.recvCh:
			if f.GetApprovalRequested() == nil || f.GetApprovalRequested().GetApproval().GetApprovalId() != "apr-race-1" {
				t.Fatalf("client %d expected ApprovalRequested, got %+v", idx+1, f)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("client %d timeout waiting ApprovalRequested", idx+1)
		}
	}

	// 核验会话快照包含待审批记录，保障重连客户端可恢复审批状态。
	snap, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil || len(snap.GetPendingApprovals()) != 1 {
		t.Fatalf("expected 1 pending approval in snapshot, got %d err=%v", len(snap.GetPendingApprovals()), err)
	}

	// First-Decision-Wins 并发竞争：client-1 与 client-2 同时裁决同一审批。
	var wg sync.WaitGroup
	results := make([]*corev1.SendSessionCommandResponse, 2)
	errs := make([]error, 2)
	for i, cctx := range []context.Context{ctx1, ctx2} {
		wg.Add(1)
		go func(idx int, c context.Context) {
			defer wg.Done()
			results[idx], errs[idx] = pool.SendSessionCommand(c, &corev1.SendSessionCommandRequest{
				SessionId:   sid,
				ClientCmdId: fmt.Sprintf("approve-%d", idx+1),
				Command: &corev1.SendSessionCommandRequest_ResolveApproval{
					ResolveApproval: &corev1.ResolveApprovalCommand{
						ApprovalId: "apr-race-1",
						Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
					},
				},
			})
		}(i, cctx)
	}
	wg.Wait()

	for i, e := range errs {
		if e != nil {
			t.Fatalf("client %d ResolveApproval err: %v", i+1, e)
		}
	}

	acceptedCount := 0
	alreadyCount := 0
	winnerID := ""
	for _, r := range results {
		switch r.GetStatus() {
		case corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED:
			acceptedCount++
			winnerID = r.GetResolvedByClientId()
		case corev1.CommandAckStatus_COMMAND_ACK_STATUS_ALREADY_RESOLVED:
			alreadyCount++
		}
	}
	if acceptedCount != 1 || alreadyCount != 1 {
		t.Fatalf("expected 1 ACCEPTED and 1 ALREADY_RESOLVED, got results=%+v", results)
	}
	for _, r := range results {
		if r.GetResolvedByClientId() != winnerID {
			t.Fatalf("expected winner %q reported on both acks, got %+v", winnerID, r)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for hSess.resolveCount.Load() != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if hSess.resolveCount.Load() != 1 {
		t.Fatalf("expected Harness.ResolveApproval called exactly once, got %d", hSess.resolveCount.Load())
	}
}
