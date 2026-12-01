package main

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/app"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/config"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/storage"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

type checkpointHarnessProvider struct {
	mu       sync.Mutex
	sessions map[string]*checkpointHarnessSession
}

func newCheckpointHarnessProvider() *checkpointHarnessProvider {
	return &checkpointHarnessProvider{sessions: make(map[string]*checkpointHarnessSession)}
}

func (p *checkpointHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{
		{
			Kind:        corev1.HarnessKind_HARNESS_KIND_PI,
			Id:          "pi",
			DisplayName: "Pi (Checkpoint Mock)",
			Available:   true,
			Version:     "mock",
			Capabilities: &corev1.HarnessCapabilities{
				SupportsStreaming:    true,
				SupportsToolApproval: true,
			},
		},
	}, nil
}

func (p *checkpointHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	sess := &checkpointHarnessSession{
		kind:   opts.HarnessKind,
		events: make(chan contracts.CanonicalEvent, 32),
		caps: &corev1.HarnessCapabilities{
			SupportsStreaming:    true,
			SupportsToolApproval: true,
		},
	}
	p.sessions[opts.SessionID] = sess
	return sess, nil
}

type checkpointHarnessSession struct {
	kind   corev1.HarnessKind
	caps   *corev1.HarnessCapabilities
	events chan contracts.CanonicalEvent
	once   sync.Once
}

func (s *checkpointHarnessSession) Kind() corev1.HarnessKind                  { return s.kind }
func (s *checkpointHarnessSession) Capabilities() *corev1.HarnessCapabilities { return s.caps }
func (s *checkpointHarnessSession) ExternalSessionID() string                 { return "ext-cp1" }
func (s *checkpointHarnessSession) Steer(_ context.Context, _ string) error   { return contracts.ErrUnsupported }
func (s *checkpointHarnessSession) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (s *checkpointHarnessSession) Interrupt(_ context.Context, _ string, _ string) error { return nil }
func (s *checkpointHarnessSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (s *checkpointHarnessSession) Events() <-chan contracts.CanonicalEvent { return s.events }
func (s *checkpointHarnessSession) Close(_ context.Context) error {
	s.once.Do(func() { close(s.events) })
	return nil
}

func (s *checkpointHarnessSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	go func() {
		now := time.Now().UnixMilli()
		s.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTextDelta,
			TurnID:          input.TurnID,
			ItemID:          "item-1",
			TextDelta:       "hello from checkpoint1: " + input.Prompt,
			TimestampUnixMs: now,
		}
		s.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTurnSettled,
			TurnID:          input.TurnID,
			TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
	}()
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: "ext-cp1"}, nil
}

func dialUDS(t *testing.T, sockPath string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(
		"passthrough:///"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sockPath)
		}),
	)
	if err != nil {
		t.Fatalf("dial uds: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestCheckpoint1RealSQLiteRestartAndSidecarCoexistence(t *testing.T) {
	// Use a short temporary home directory so default UDS path stays strictly < 100 bytes on macOS.
	homeDir, err := os.MkdirTemp("/tmp", "zcp1-")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(homeDir) })

	wsDir := filepath.Join(homeDir, "ws")
	if err := os.MkdirAll(wsDir, 0o700); err != nil {
		t.Fatalf("mkdir ws: %v", err)
	}

	startPersistent := func(t *testing.T) (*app.Runtime, func()) {
		t.Helper()
		cfgMgr, err := config.NewManager(config.WithHomeDir(homeDir), config.WithMachineID("cp1-machine"))
		if err != nil {
			t.Fatalf("new config manager: %v", err)
		}
		store, err := storage.Open(cfgMgr.Paths().DatabaseFile)
		if err != nil {
			t.Fatalf("open sqlite: %v", err)
		}
		wsMgr := workspace.NewManager(workspace.WithDaemonDir(cfgMgr.Paths().DaemonDir))
		rt, err := app.NewRuntime(app.RuntimeDeps{
			Config:          cfgMgr,
			Store:           store,
			Workspace:       wsMgr,
			Harnesses:       newCheckpointHarnessProvider(),
			DaemonVersion:   "0.1.0-test",
			ConfigServer:    config.NewConfigServiceHandler(cfgMgr, store),
			WorkspaceServer: workspace.NewWorkspaceServiceHandler(wsMgr, nil),
		})
		if err != nil {
			_ = store.Close()
			t.Fatalf("new runtime: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- rt.Run(ctx) }()

		select {
		case <-rt.Ready():
		case err := <-errCh:
			cancel()
			_ = store.Close()
			t.Fatalf("runtime exited early: %v", err)
		case <-time.After(5 * time.Second):
			cancel()
			_ = store.Close()
			t.Fatalf("timeout waiting for runtime ready")
		}

		stop := func() {
			cancel()
			select {
			case err := <-errCh:
				if err != nil {
					t.Errorf("runtime stop error: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Errorf("timeout stopping runtime")
			}
			_ = store.Close()
		}
		return rt, stop
	}

	// 1. Start persistent daemon #1, create session, submit a turn, wait for settlement.
	rt1, stop1 := startPersistent(t)
	conn1 := dialUDS(t, rt1.SocketPath())
	sessClient1 := corev1.NewSessionServiceClient(conn1)
	nodeClient1 := corev1.NewNodeServiceClient(conn1)

	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		contracts.MetadataClientKind, "cli",
		contracts.MetadataClientID, "cli-cp1",
	))

	hs1, err := nodeClient1.Handshake(ctx, &corev1.HandshakeRequest{
		ClientKind:      "cli",
		ClientId:        "cli-cp1",
		ProtocolVersion: contracts.ProtocolVersion,
	})
	if err != nil {
		stop1()
		t.Fatalf("handshake 1: %v", err)
	}
	if hs1.Ephemeral {
		stop1()
		t.Fatalf("expected persistent daemon, got ephemeral=true")
	}

	created, err := sessClient1.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		Title:         "Checkpoint1 Persistence",
	})
	if err != nil {
		stop1()
		t.Fatalf("create session: %v", err)
	}
	sessionID := created.Session.SessionId

	watchCtx, watchCancel := context.WithTimeout(ctx, 5*time.Second)
	stream, err := sessClient1.WatchSession(watchCtx, &corev1.WatchSessionRequest{SessionId: sessionID})
	if err != nil {
		watchCancel()
		stop1()
		t.Fatalf("watch session: %v", err)
	}
	// First frame must be WatchAttachedEvent.
	first, err := stream.Recv()
	if err != nil || first.GetWatchAttached() == nil {
		watchCancel()
		stop1()
		t.Fatalf("expected WatchAttached, got frame=%v err=%v", first, err)
	}

	ack, err := sessClient1.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-cp1-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "ping sqlite"},
		},
	})
	if err != nil || ack.Status != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		watchCancel()
		stop1()
		t.Fatalf("submit turn failed: ack=%v err=%v", ack, err)
	}

	var settledSeq uint64
	for {
		frame, err := stream.Recv()
		if err != nil {
			watchCancel()
			stop1()
			t.Fatalf("stream recv before settled: %v", err)
		}
		if frame.GetTurnSettled() != nil {
			settledSeq = frame.Seq
			break
		}
	}
	watchCancel()
	if settledSeq < 2 {
		stop1()
		t.Fatalf("expected settledSeq >= 2, got %d", settledSeq)
	}

	// 2. While persistent daemon #1 is running, start an --ephemeral sidecar in the same $HOME.
	pr, pw := io.Pipe()
	sidecarSock := filepath.Join(homeDir, "sidecar.sock")
	cfgSidecar, err := config.NewManager(config.WithHomeDir(homeDir), config.WithMachineID("cp1-machine"))
	if err != nil {
		stop1()
		t.Fatalf("sidecar config: %v", err)
	}
	storeSidecar, err := storage.Open(cfgSidecar.Paths().DatabaseFile)
	if err != nil {
		stop1()
		t.Fatalf("sidecar sqlite: %v", err)
	}
	sidecarRT, err := app.NewRuntime(app.RuntimeDeps{
		Config:                cfgSidecar,
		Store:                 storeSidecar,
		Workspace:             workspace.NewManager(workspace.WithDaemonDir(cfgSidecar.Paths().DaemonDir)),
		Harnesses:             newCheckpointHarnessProvider(),
		Ephemeral:             true,
		SocketPath:            sidecarSock,
		ParentWatchReader:     pr,
		DisableParentPIDWatch: true,
	})
	if err != nil {
		_ = storeSidecar.Close()
		stop1()
		t.Fatalf("new sidecar runtime: %v", err)
	}
	sidecarErrCh := make(chan error, 1)
	go func() { sidecarErrCh <- sidecarRT.Run(context.Background()) }()
	select {
	case <-sidecarRT.Ready():
	case err := <-sidecarErrCh:
		_ = storeSidecar.Close()
		stop1()
		t.Fatalf("sidecar exited early: %v", err)
	case <-time.After(5 * time.Second):
		_ = storeSidecar.Close()
		stop1()
		t.Fatalf("timeout waiting for sidecar")
	}

	sidecarConn := dialUDS(t, sidecarSock)
	sidecarHS, err := corev1.NewNodeServiceClient(sidecarConn).Handshake(ctx, &corev1.HandshakeRequest{
		ClientKind:      "desktop",
		ClientId:        "desk-sidecar",
		ProtocolVersion: contracts.ProtocolVersion,
	})
	if err != nil || !sidecarHS.Ephemeral {
		_ = pw.Close()
		_ = storeSidecar.Close()
		stop1()
		t.Fatalf("sidecar handshake failed: hs=%v err=%v", sidecarHS, err)
	}

	// Close parent pipe -> sidecar must exit automatically while persistent daemon #1 stays healthy.
	_ = pw.Close()
	select {
	case err := <-sidecarErrCh:
		if err != nil {
			_ = storeSidecar.Close()
			stop1()
			t.Fatalf("sidecar exit error: %v", err)
		}
	case <-time.After(5 * time.Second):
		_ = storeSidecar.Close()
		stop1()
		t.Fatalf("sidecar did not exit after parent EOF")
	}
	_ = storeSidecar.Close()

	// Persistent daemon #1 still responds and endpoint.json still points to daemon #1.
	if _, err := nodeClient1.Handshake(ctx, &corev1.HandshakeRequest{ClientKind: "cli", ClientId: "cli-check", ProtocolVersion: 1}); err != nil {
		stop1()
		t.Fatalf("persistent daemon broken after sidecar exit: %v", err)
	}

	// 3. Stop persistent daemon #1 and start persistent daemon #2 -> verify SQLite snapshot recovery.
	stop1()

	rt2, stop2 := startPersistent(t)
	defer stop2()

	conn2 := dialUDS(t, rt2.SocketPath())
	hs2, err := corev1.NewNodeServiceClient(conn2).Handshake(ctx, &corev1.HandshakeRequest{
		ClientKind:      "cli",
		ClientId:        "cli-cp1-reconnected",
		ProtocolVersion: contracts.ProtocolVersion,
	})
	if err != nil {
		t.Fatalf("handshake 2: %v", err)
	}
	if hs2.DaemonId != hs1.DaemonId {
		t.Fatalf("expected same persistent daemon_id across restart, got %q vs %q", hs2.DaemonId, hs1.DaemonId)
	}
	if hs2.DaemonEpoch == hs1.DaemonEpoch {
		t.Fatalf("expected new daemon_epoch after restart")
	}

	snap, err := corev1.NewSessionServiceClient(conn2).GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
		SessionId: sessionID,
	})
	if err != nil {
		t.Fatalf("get snapshot after restart: %v", err)
	}
	if snap.LatestSeq < settledSeq {
		t.Fatalf("expected persisted latest_seq >= %d, got %d", settledSeq, snap.LatestSeq)
	}
	if len(snap.Messages) == 0 {
		t.Fatalf("expected persisted messages in sqlite snapshot, got 0")
	}
	if len(snap.RecentEvents) < 2 {
		t.Fatalf("expected persisted events in sqlite snapshot, got %d", len(snap.RecentEvents))
	}
}
