package transport

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type probeComputerServer struct {
	corev1.UnimplementedComputerServiceServer

	mu         sync.Mutex
	lastOrigin RequestOrigin
	lastPeer   contracts.LocalPeerInfo
	hasPeer    bool
}

func (s *probeComputerServer) GetComputerControlStatus(ctx context.Context, _ *corev1.GetComputerControlStatusRequest) (*corev1.GetComputerControlStatusResponse, error) {
	origin := RequestOriginFromContext(ctx)
	peerInfo, ok := contracts.LocalPeerInfoFromContext(ctx)
	s.mu.Lock()
	s.lastOrigin = origin
	s.lastPeer = peerInfo
	s.hasPeer = ok
	s.mu.Unlock()
	if origin != OriginLocalUDS {
		return nil, status.Error(codes.PermissionDenied, "computer service requires local uds transport")
	}
	if !ok || !peerInfo.Verified || !peerInfo.GraphicalSessionVerified || peerInfo.ScreenLocked {
		return nil, status.Errorf(codes.PermissionDenied, "local peer rejected: %s", peerInfo.RejectReason)
	}
	return &corev1.GetComputerControlStatusResponse{
		LocalClientAttached: true,
	}, nil
}

func (s *probeComputerServer) AttachComputerClient(stream corev1.ComputerService_AttachComputerClientServer) error {
	ctx := stream.Context()
	origin := RequestOriginFromContext(ctx)
	peerInfo, ok := contracts.LocalPeerInfoFromContext(ctx)
	if origin != OriginLocalUDS || !ok || !peerInfo.Verified || !peerInfo.GraphicalSessionVerified || peerInfo.ScreenLocked {
		return status.Errorf(codes.PermissionDenied, "local peer rejected: %s", peerInfo.RejectReason)
	}
	return nil
}

func TestComputerServiceIsIsolatedToLocalUDSAndPeerVerified(t *testing.T) {
	var sockPath string
	if runtime.GOOS == "windows" {
		sockPath = fmt.Sprintf(`\\.\pipe\verdor-cu-test-%d-%d`, os.Getpid(), time.Now().UnixNano())
	} else {
		shortDir, err := os.MkdirTemp("/tmp", "vcu-*")
		if err != nil {
			t.Fatalf("MkdirTemp: %v", err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(shortDir) })
		sockPath = filepath.Join(shortDir, "cu.sock")
	}

	probe := &probeComputerServer{}
	var verifierMu sync.Mutex
	verifierMode := "verified_desktop"

	_, factory := NewUDSPlugin(UDSPluginConfig{
		SocketPath:       sockPath,
		UnlinkOwnOnClose: true,
		Services:         Services{},
		LocalComputer:    probe,
		LocalPeerVerifier: LocalPeerSessionVerifierFunc(func(_ context.Context, pid int32, uid, gid uint32) contracts.LocalPeerInfo {
			verifierMu.Lock()
			mode := verifierMode
			verifierMu.Unlock()
			switch mode {
			case "ssh_forwarded":
				return contracts.LocalPeerInfo{
					PID:                      pid,
					UID:                      uid,
					GID:                      gid,
					ExecutablePath:           "/usr/sbin/sshd",
					Verified:                 false,
					GraphicalSessionVerified: false,
					RejectReason:             "rejected tunnel/relay peer executable",
				}
			case "screen_locked":
				return contracts.LocalPeerInfo{
					PID:                      pid,
					UID:                      uid,
					GID:                      gid,
					ExecutablePath:           "/Applications/Verdor.app/Contents/MacOS/Verdor",
					Verified:                 true,
					GraphicalSessionVerified: true,
					SessionType:              "macos_aqua",
					ScreenLocked:             true,
					RejectReason:             "console screen is locked",
				}
			default:
				return contracts.LocalPeerInfo{
					PID:                      pid,
					UID:                      uid,
					GID:                      gid,
					ExecutablePath:           "/Applications/Verdor.app/Contents/MacOS/Verdor",
					Verified:                 true,
					GraphicalSessionVerified: true,
					SessionType:              "macos_aqua",
					ScreenLocked:             false,
				}
			}
		}),
	})

	p := factory()
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("UDS Start: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = p.Run(runCtx)
	}()
	defer func() {
		cancel()
		_ = p.Stop(context.Background())
		<-done
	}()

	conn, err := NewLocalGRPCClient(sockPath)
	if err != nil {
		t.Fatalf("dial UDS: %v", err)
	}
	defer func() { _ = conn.Close() }()
	client := corev1.NewComputerServiceClient(conn)

	ctx, cCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cCancel()

	// 1. 已验证本机图形端（即使连接后台 Daemon）可访问并拿到 OS 内核 PID。
	if _, err := client.GetComputerControlStatus(ctx, &corev1.GetComputerControlStatusRequest{}); err != nil {
		t.Fatalf("expected verified local graphical peer to succeed, got: %v", err)
	}
	probe.mu.Lock()
	if !probe.hasPeer || probe.lastPeer.PID != int32(os.Getpid()) || probe.lastOrigin != OriginLocalUDS {
		probe.mu.Unlock()
		t.Fatalf("unexpected peer info: has=%v pid=%d (want %d) origin=%q", probe.hasPeer, probe.lastPeer.PID, os.Getpid(), probe.lastOrigin)
	}
	probe.mu.Unlock()

	// 2. 同用户 SSH 转发代理连接（需新 TCP/UDS 连接触发新 ServerHandshake）必须被拒绝。
	verifierMu.Lock()
	verifierMode = "ssh_forwarded"
	verifierMu.Unlock()

	connSSH, err := NewLocalGRPCClient(sockPath)
	if err != nil {
		t.Fatalf("dial UDS (ssh): %v", err)
	}
	defer func() { _ = connSSH.Close() }()
	_, sshErr := corev1.NewComputerServiceClient(connSSH).GetComputerControlStatus(ctx, &corev1.GetComputerControlStatusRequest{})
	if status.Code(sshErr) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for ssh forwarded peer, got: %v", sshErr)
	}

	// 3. 锁屏状态必须立即拒绝。
	verifierMu.Lock()
	verifierMode = "screen_locked"
	verifierMu.Unlock()

	connLocked, err := NewLocalGRPCClient(sockPath)
	if err != nil {
		t.Fatalf("dial UDS (locked): %v", err)
	}
	defer func() { _ = connLocked.Close() }()
	_, lockedErr := corev1.NewComputerServiceClient(connLocked).GetComputerControlStatus(ctx, &corev1.GetComputerControlStatusRequest{})
	if status.Code(lockedErr) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied when screen locked, got: %v", lockedErr)
	}
}

func TestComputerServiceUnreachableOnDirectTLSAndHubConnect(t *testing.T) {
	// 1. Direct TLS 不注册 ComputerService -> Unimplemented
	bundle := generateTestTLSBundle(t)
	addrCh := make(chan string, 1)
	_, factory := NewDirectTLSPlugin(DirectTLSPluginConfig{
		ListenAddr: "127.0.0.1:0",
		TLSBundle: func(context.Context) (*contracts.DirectTLSBundle, error) {
			return bundle, nil
		},
		TokenProvider: func(context.Context) (string, error) {
			return "direct-token", nil
		},
		Services: Services{},
		OnListen: func(addr net.Addr) { addrCh <- addr.String() },
	})
	p := factory()
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("DirectTLS Start: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = p.Run(runCtx)
	}()
	defer func() {
		cancel()
		_ = p.Stop(context.Background())
		<-done
	}()

	actualAddr := <-addrCh
	tlsCreds := credentials.NewTLS(ClientTLSConfigWithPin(bundle.CertSHA256))
	conn, err := grpc.NewClient(actualAddr, grpc.WithTransportCredentials(tlsCreds))
	if err != nil {
		t.Fatalf("dial DirectTLS: %v", err)
	}
	defer func() { _ = conn.Close() }()

	ctx, cCancel := context.WithTimeout(
		metadata.NewOutgoingContext(context.Background(), metadata.Pairs(contracts.MetadataAuthorization, "Bearer direct-token")),
		3*time.Second,
	)
	defer cCancel()
	_, err = corev1.NewComputerServiceClient(conn).GetComputerControlStatus(ctx, &corev1.GetComputerControlStatusRequest{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected DirectTLS ComputerService Unimplemented, got %v", err)
	}

	// 2. Hub Connect HTTP/1.1 Bridge 不注册 ComputerService -> 404
	h := NewConnectHTTP1Handler(Services{})
	req := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.ComputerService/GetComputerControlStatus", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on ConnectHTTP1Handler for ComputerService, got %d: %s", rec.Code, rec.Body.String())
	}
}
