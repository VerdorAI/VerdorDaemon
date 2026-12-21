package daemon_test

import (
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func openBugTestSQLiteStore(t *testing.T) *storage.SQLiteStore {
	t.Helper()
	st, err := storage.Open(filepath.Join(t.TempDir(), "verdor.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

type captureSlogHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *captureSlogHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }
func (h *captureSlogHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.records = append(h.records, r.Clone())
	h.mu.Unlock()
	return nil
}
func (h *captureSlogHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *captureSlogHandler) WithGroup(_ string) slog.Handler      { return h }

func (h *captureSlogHandler) snapshot() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]slog.Record, len(h.records))
	copy(out, h.records)
	return out
}

type cancelableWatchSessionStream struct {
	ctx      context.Context
	attached chan struct{}
	once     sync.Once
}

func (s *cancelableWatchSessionStream) Send(frame *corev1.SessionServerFrame) error {
	if frame.GetWatchAttached() != nil {
		s.once.Do(func() { close(s.attached) })
	}
	return nil
}
func (s *cancelableWatchSessionStream) SetHeader(metadata.MD) error  { return nil }
func (s *cancelableWatchSessionStream) SendHeader(metadata.MD) error { return nil }
func (s *cancelableWatchSessionStream) SetTrailer(metadata.MD)       {}
func (s *cancelableWatchSessionStream) Context() context.Context     { return s.ctx }
func (s *cancelableWatchSessionStream) SendMsg(any) error            { return nil }
func (s *cancelableWatchSessionStream) RecvMsg(any) error            { return nil }

type cancelableNoticeStream struct {
	ctx    context.Context
	synced chan struct{}
	once   sync.Once
}

func (s *cancelableNoticeStream) Send(*corev1.NoticeFrame) error {
	s.once.Do(func() { close(s.synced) })
	return nil
}
func (s *cancelableNoticeStream) SetHeader(metadata.MD) error  { return nil }
func (s *cancelableNoticeStream) SendHeader(metadata.MD) error { return nil }
func (s *cancelableNoticeStream) SetTrailer(metadata.MD)       {}
func (s *cancelableNoticeStream) Context() context.Context     { return s.ctx }
func (s *cancelableNoticeStream) SendMsg(any) error            { return nil }
func (s *cancelableNoticeStream) RecvMsg(any) error            { return nil }

type cancelableCallbackStream struct {
	ctx   context.Context
	ready chan struct{}
	once  sync.Once
}

func (s *cancelableCallbackStream) Send(*corev1.CallbackFrame) error {
	s.once.Do(func() { close(s.ready) })
	return nil
}
func (s *cancelableCallbackStream) SetHeader(metadata.MD) error  { return nil }
func (s *cancelableCallbackStream) SendHeader(metadata.MD) error { return nil }
func (s *cancelableCallbackStream) SetTrailer(metadata.MD)       {}
func (s *cancelableCallbackStream) Context() context.Context     { return s.ctx }
func (s *cancelableCallbackStream) SendMsg(any) error            { return nil }
func (s *cancelableCallbackStream) RecvMsg(any) error            { return nil }

func TestBug0180_StreamCancelReturnsCanceledAndSuppressesWarn(t *testing.T) {
	recHandler := &captureSlogHandler{}
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(recHandler))
	defer slog.SetDefault(prevLogger)

	store := openBugTestSQLiteStore(t)
	pool := daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:             store,
		HeartbeatInterval: time.Hour,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	const sid = "sess_bug0180_cancel"
	nowMs := time.Now().UnixMilli()
	if err := store.CreateSession(context.Background(), &contracts.SessionRecord{
		SessionID:     sid,
		Title:         "bug0180",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ProviderID:    "bamboo",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	srv := daemon.NewSessionServer(pool)

	// 1. WatchSession 客户端主动取消应返回 codes.Canceled 且不产生 WARN。
	ctx, cancel := context.WithCancel(context.Background())
	ws := &cancelableWatchSessionStream{ctx: ctx, attached: make(chan struct{})}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, ws)
	}()
	select {
	case <-ws.attached:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WatchAttached")
	}
	cancel()
	err := <-errCh
	if got := status.Code(err); got != codes.Canceled {
		t.Fatalf("WatchSession cancel code = %v (err=%v), want codes.Canceled", got, err)
	}

	for _, r := range recHandler.snapshot() {
		if r.Level >= slog.LevelWarn && strings.Contains(r.Message, "WatchSession") {
			t.Fatalf("unexpected WatchSession WARN on client cancel: %s", r.Message)
		}
	}

	// 2. WatchSession 超时应返回 codes.DeadlineExceeded 并记录 WARN。
	dlCtx, dlCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer dlCancel()
	wsDL := &cancelableWatchSessionStream{ctx: dlCtx, attached: make(chan struct{})}
	dlErr := srv.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, wsDL)
	if got := status.Code(dlErr); got != codes.DeadlineExceeded {
		t.Fatalf("WatchSession timeout code = %v (err=%v), want codes.DeadlineExceeded", got, dlErr)
	}
	foundTimeoutWarn := false
	for _, r := range recHandler.snapshot() {
		if r.Level == slog.LevelWarn && strings.Contains(r.Message, "WatchSession") {
			foundTimeoutWarn = true
			break
		}
	}
	if !foundTimeoutWarn {
		t.Fatal("expected WARN log when WatchSession ends with DeadlineExceeded")
	}

	// 3. NoticeBus.WatchNotices 与 CallbackBus.SubscribeCallbacks 取消均返回 codes.Canceled。
	nb := daemon.NewNoticeBus("epoch-1", time.Hour)
	defer nb.Close()
	nCtx, nCancel := context.WithCancel(context.Background())
	ns := &cancelableNoticeStream{ctx: nCtx, synced: make(chan struct{})}
	nErrCh := make(chan error, 1)
	go func() { nErrCh <- nb.WatchNotices(&corev1.WatchNoticesRequest{}, ns) }()
	<-ns.synced
	nCancel()
	if got := status.Code(<-nErrCh); got != codes.Canceled {
		t.Fatalf("WatchNotices cancel code = %v, want codes.Canceled", got)
	}

	cb := daemon.NewCallbackBus("epoch-1", time.Hour)
	defer cb.Close()
	cCtx, cCancel := context.WithCancel(context.Background())
	cs := &cancelableCallbackStream{ctx: cCtx, ready: make(chan struct{})}
	cErrCh := make(chan error, 1)
	go func() { cErrCh <- cb.SubscribeCallbacks(&corev1.SubscribeCallbacksRequest{}, cs) }()
	<-cs.ready
	cCancel()
	if got := status.Code(<-cErrCh); got != codes.Canceled {
		t.Fatalf("SubscribeCallbacks cancel code = %v, want codes.Canceled", got)
	}
}

func TestBug0181_SendSessionCommandLogsFailureWithoutPromptLeak(t *testing.T) {
	recHandler := &captureSlogHandler{}
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(recHandler))
	defer slog.SetDefault(prevLogger)

	store := openBugTestSQLiteStore(t)
	pool := daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:             store,
		HeartbeatInterval: time.Hour,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	srv := daemon.NewSessionServer(pool)
	const secretPrompt = "TOP_SECRET_PROMPT_DO_NOT_LOG_12345"
	_, err := srv.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   "sess_missing_for_log_check",
		ClientCmdId: "cmd-1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Content: &corev1.SubmitTurnCommand{Prompt: secretPrompt},
			},
		},
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected codes.NotFound, got %v (%v)", status.Code(err), err)
	}

	var matched bool
	for _, r := range recHandler.snapshot() {
		if r.Level == slog.LevelWarn && r.Message == "SendSessionCommand failed" {
			matched = true
			r.Attrs(func(a slog.Attr) bool {
				val := a.Value.String()
				if strings.Contains(val, secretPrompt) {
					t.Fatalf("SendSessionCommand log leaked user prompt in attr %s", a.Key)
				}
				return true
			})
		}
	}
	if !matched {
		t.Fatal("expected SendSessionCommand failed WARN log")
	}
}
