package daemon

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type bug0112MockNoticeStream struct {
	grpc.ServerStream
	ctx    context.Context
	frames chan *corev1.NoticeFrame
}

func (m *bug0112MockNoticeStream) Context() context.Context { return m.ctx }
func (m *bug0112MockNoticeStream) Send(f *corev1.NoticeFrame) error {
	select {
	case m.frames <- f:
		return nil
	case <-m.ctx.Done():
		return m.ctx.Err()
	}
}

func startBug0112NoticeStream(t *testing.T, bus *NoticeBus) (chan *corev1.NoticeFrame, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stream := &bug0112MockNoticeStream{
		ctx:    ctx,
		frames: make(chan *corev1.NoticeFrame, 32),
	}
	go func() {
		_ = bus.WatchNotices(&corev1.WatchNoticesRequest{}, stream)
	}()
	// 等待初始心跳帧确认订阅已挂载
	select {
	case f := <-stream.frames:
		if f.GetHeartbeat() == nil {
			t.Fatalf("expected initial heartbeat, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for initial notice heartbeat")
	}
	return stream.frames, cancel
}

func TestBug0112_StructuredErrorInfoReasons(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantCode   codes.Code
		wantReason string
	}{
		{"not_found", contracts.ErrNotFound, codes.NotFound, "NOT_FOUND"},
		{"dirty_worktree", contracts.ErrDirtyWorktree, codes.FailedPrecondition, "WORKTREE_DIRTY"},
		{"external_drift", contracts.ErrWorkspaceExternalDrift, codes.FailedPrecondition, "WORKSPACE_EXTERNAL_DRIFT"},
		{"preset_conflict", contracts.ErrWorkspacePresetConflict, codes.Aborted, "PRESET_REVISION_MISMATCH"},
		{"preset_name_taken", contracts.ErrWorkspacePresetNameTaken, codes.AlreadyExists, "PRESET_NAME_TAKEN"},
		{"custom_reason", errorWithReason(codes.FailedPrecondition, "SESSION_RUNNING", "busy"), codes.FailedPrecondition, "SESSION_RUNNING"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mapped := mapDomainError(tc.err)
			st, ok := status.FromError(mapped)
			if !ok {
				t.Fatalf("expected gRPC status error, got %v", mapped)
			}
			if st.Code() != tc.wantCode {
				t.Fatalf("code=%v, want %v", st.Code(), tc.wantCode)
			}
			var found *errdetails.ErrorInfo
			for _, d := range st.Details() {
				if info, ok := d.(*errdetails.ErrorInfo); ok {
					found = info
					break
				}
			}
			if found == nil {
				t.Fatalf("expected google.rpc.ErrorInfo detail, got none (details=%v)", st.Details())
			}
			if found.GetDomain() != ErrorDomainVerdor {
				t.Fatalf("domain=%q, want %q", found.GetDomain(), ErrorDomainVerdor)
			}
			if found.GetReason() != tc.wantReason {
				t.Fatalf("reason=%q, want %q", found.GetReason(), tc.wantReason)
			}
		})
	}
}

func TestBug0112_NoticeBusPublishesConfigHarnessAndRepoNotices(t *testing.T) {
	bus := NewNoticeBus("epoch-112", time.Hour)
	defer bus.Close()

	frames, cancel := startBug0112NoticeStream(t, bus)
	defer cancel()

	bus.PublishConfigChanged("settings", 7)
	bus.PublishHarnessCatalogChanged("codex", "auth_updated")
	bus.PublishRepoLibraryChanged("repo-42", "registered")

	wantTypes := []string{"config", "harness", "repo"}
	for _, want := range wantTypes {
		select {
		case frame := <-frames:
			switch want {
			case "config":
				cc := frame.GetConfigChanged()
				if cc == nil || cc.GetScope() != "settings" || cc.GetRevision() != 7 {
					t.Fatalf("unexpected config notice: %+v", frame)
				}
			case "harness":
				hc := frame.GetHarnessCatalogChanged()
				if hc == nil || hc.GetProviderId() != "codex" || hc.GetAction() != "auth_updated" {
					t.Fatalf("unexpected harness notice: %+v", frame)
				}
			case "repo":
				rc := frame.GetRepoLibraryChanged()
				if rc == nil || rc.GetRepoId() != "repo-42" || rc.GetAction() != "registered" {
					t.Fatalf("unexpected repo notice: %+v", frame)
				}
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %s notice", want)
		}
	}
}

func TestBug0112_InterruptPublishesSessionChangedAndRuntimeState(t *testing.T) {
	bus := NewNoticeBus("epoch-112-int", time.Hour)
	defer bus.Close()

	frames, cancel := startBug0112NoticeStream(t, bus)
	defer cancel()

	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:    "sess-112",
			Title:        "Interrupt Notice Test",
			ActiveTurnID: "turn-1",
			TurnStatus:   corev1.TurnStatus_TURN_STATUS_RUNNING,
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		},
		NoticeBus:   bus,
		DaemonEpoch: "epoch-112-int",
	})
	defer actor.Close(context.Background())

	ctx, cmdCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cmdCancel()

	resp, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess-112",
		ClientCmdId: "cmd-int-112",
		Command: &corev1.SendSessionCommandRequest_Interrupt{
			Interrupt: &corev1.InterruptCommand{TurnId: "turn-1", Reason: "user_stop"},
		},
	}, ClientIdentity{ID: "cli-1"})
	if err != nil {
		t.Fatalf("Interrupt failed: %v", err)
	}
	if resp.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("unexpected interrupt ack status: %v", resp.GetStatus())
	}

	// 验证全局 NoticeBus 立即收到 turn_aborted 通知
	select {
	case frame := <-frames:
		sc := frame.GetSessionChanged()
		if sc == nil || sc.GetSessionId() != "sess-112" || sc.GetAction() != "turn_aborted" || sc.GetTurnStatus() != corev1.TurnStatus_TURN_STATUS_ABORTED {
			t.Fatalf("expected turn_aborted SessionChangedNotice, got %+v", frame)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for turn_aborted SessionChangedNotice")
	}

	// 验证权威 SessionRuntimeState 镜像修订号推进且已清零运行态
	rs := actor.SnapshotRuntimeState()
	if rs == nil || rs.GetRevision() == 0 {
		t.Fatalf("expected non-zero SessionRuntimeState revision, got %+v", rs)
	}
	if rs.GetActiveTurnId() != "" || rs.GetTurnStatus() != corev1.TurnStatus_TURN_STATUS_ABORTED {
		t.Fatalf("unexpected runtime state after interrupt: %+v", rs)
	}
}
