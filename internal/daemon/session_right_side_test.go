package daemon

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSessionServerRightSideRPCAndNoticeBroadcast(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "verdor.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_rpc_rs",
		Title:         "RPC Right Side",
		WorkspaceRoot: "/tmp/ws",
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}); err != nil {
		t.Fatalf("create session: %v", err)
	}

	bus := NewNoticeBus("epoch-rs-test", time.Minute)
	defer bus.Close()

	var (
		mu      sync.Mutex
		notices []*corev1.SessionRightSideChangedNotice
	)
	bus.SetPublishHook(func(frame *corev1.NoticeFrame) {
		if n := frame.GetSessionRightSideChanged(); n != nil {
			mu.Lock()
			notices = append(notices, n)
			mu.Unlock()
		}
	})

	pool := &DaemonCorePool{
		store:     store,
		noticeBus: bus,
		actors:    make(map[string]*SessionActor),
	}
	server := NewSessionServer(pool)

	// 1. 参数校验与不存在会话。
	if _, err := server.GetSessionRightSideState(ctx, &corev1.GetSessionRightSideStateRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for empty session_id, got %v", err)
	}
	if _, err := server.UpsertSessionRightSideState(ctx, &corev1.UpsertSessionRightSideStateRequest{
		SessionId: "sess_rpc_rs",
		StateJson: "",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for empty state_json, got %v", err)
	}
	if _, err := server.UpsertSessionRightSideState(ctx, &corev1.UpsertSessionRightSideStateRequest{
		SessionId: "sess_missing",
		StateJson: `{"right_open":true}`,
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for missing session, got %v", err)
	}
	if _, err := server.UpsertSessionRightSideState(ctx, &corev1.UpsertSessionRightSideStateRequest{
		SessionId: "sess_rpc_rs",
		StateJson: `{"secret":"forbidden"}`,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for forbidden key, got %v", err)
	}

	// 2. 首次写入成功并触发 NoticeBus 广播。
	up1, err := server.UpsertSessionRightSideState(ctx, &corev1.UpsertSessionRightSideStateRequest{
		SessionId: "sess_rpc_rs",
		StateJson: `{"right_open":true,"right_base_width":440}`,
		ClientId:  "desktop-win-1",
	})
	if err != nil || up1.GetConflict() || up1.GetState().GetRevision() != 1 {
		t.Fatalf("first upsert failed: resp=%+v err=%v", up1, err)
	}

	getResp, err := server.GetSessionRightSideState(ctx, &corev1.GetSessionRightSideStateRequest{SessionId: "sess_rpc_rs"})
	if err != nil || getResp.GetState().GetStateJson() != `{"right_open":true,"right_base_width":440}` {
		t.Fatalf("get right side failed: resp=%+v err=%v", getResp, err)
	}

	snapResp, err := server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: "sess_rpc_rs"})
	if err != nil {
		t.Fatalf("get session snapshot failed: %v", err)
	}
	if snapResp.GetLatestSeq() != 0 {
		t.Fatalf("expected latest_seq=0, got %d", snapResp.GetLatestSeq())
	}
	if snapResp.GetRightSideState().GetRevision() != 1 ||
		snapResp.GetRightSideState().GetStateJson() != `{"right_open":true,"right_base_width":440}` {
		t.Fatalf("snapshot missing right_side_state: %+v", snapResp.GetRightSideState())
	}

	// 3. 正常递增写入（expected_revision=1 -> revision=2）应广播第 2 条通知。
	up2, err := server.UpsertSessionRightSideState(ctx, &corev1.UpsertSessionRightSideStateRequest{
		SessionId:        "sess_rpc_rs",
		SchemaVersion:    1,
		ExpectedRevision: 1,
		StateJson:        `{"right_open":true,"right_base_width":500}`,
		ClientId:         "desktop-win-2",
	})
	if err != nil || up2.GetConflict() || up2.GetState().GetRevision() != 2 {
		t.Fatalf("second upsert failed: resp=%+v err=%v", up2, err)
	}

	// 4. 冲突写入（expected_revision=1 < 2）返回 conflict=true 与权威状态，且绝不广播新通知。
	conflictResp, err := server.UpsertSessionRightSideState(ctx, &corev1.UpsertSessionRightSideStateRequest{
		SessionId:        "sess_rpc_rs",
		ExpectedRevision: 1,
		StateJson:        `{"right_open":false}`,
		ClientId:         "desktop-win-1",
	})
	if err != nil || !conflictResp.GetConflict() || conflictResp.GetState().GetRevision() != 2 {
		t.Fatalf("expected conflict with authoritative revision 2, got resp=%+v err=%v", conflictResp, err)
	}

	mu.Lock()
	gotNotices := append([]*corev1.SessionRightSideChangedNotice(nil), notices...)
	mu.Unlock()
	if len(gotNotices) != 2 {
		t.Fatalf("expected exactly 2 notices (none on conflict), got %d: %+v", len(gotNotices), gotNotices)
	}
	if gotNotices[0].GetSessionId() != "sess_rpc_rs" || gotNotices[0].GetRevision() != 1 || gotNotices[0].GetUpdatedByClientId() != "desktop-win-1" || gotNotices[0].GetUpdatedUnixMs() <= 0 {
		t.Fatalf("unexpected notice[0]: %+v", gotNotices[0])
	}
	if gotNotices[1].GetSessionId() != "sess_rpc_rs" || gotNotices[1].GetRevision() != 2 || gotNotices[1].GetUpdatedByClientId() != "desktop-win-2" || gotNotices[1].GetUpdatedUnixMs() <= 0 {
		t.Fatalf("unexpected notice[1]: %+v", gotNotices[1])
	}

	// 5. 幂等删除并验证读取与快照均返回 nil。
	if _, err := server.DeleteSessionRightSideState(ctx, &corev1.DeleteSessionRightSideStateRequest{SessionId: "sess_rpc_rs"}); err != nil {
		t.Fatalf("delete right side failed: %v", err)
	}
	afterDel, err := server.GetSessionRightSideState(ctx, &corev1.GetSessionRightSideStateRequest{SessionId: "sess_rpc_rs"})
	if err != nil || afterDel.GetState() != nil {
		t.Fatalf("expected nil state after delete, got resp=%+v err=%v", afterDel, err)
	}
	snapAfterDel, err := server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: "sess_rpc_rs"})
	if err != nil || snapAfterDel.GetRightSideState() != nil {
		t.Fatalf("expected nil snapshot right_side_state after delete, got resp=%+v err=%v", snapAfterDel.GetRightSideState(), err)
	}

	// 6. 全程绝不唤醒休眠 SessionActor。
	pool.mu.RLock()
	actorCount := len(pool.actors)
	pool.mu.RUnlock()
	if actorCount != 0 {
		t.Fatalf("expected zero awakened actors, got %d", actorCount)
	}
}
