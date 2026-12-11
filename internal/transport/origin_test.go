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
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

type originProbeNodeServer struct {
	corev1.UnimplementedNodeServiceServer

	mu           sync.Mutex
	unaryOrigin  RequestOrigin
	streamOrigin RequestOrigin
}

func (s *originProbeNodeServer) Handshake(ctx context.Context, _ *corev1.HandshakeRequest) (*corev1.HandshakeResponse, error) {
	s.mu.Lock()
	s.unaryOrigin = RequestOriginFromContext(ctx)
	s.mu.Unlock()
	return &corev1.HandshakeResponse{DaemonVersion: "test"}, nil
}

func (s *originProbeNodeServer) UpdateDaemon(_ *corev1.UpdateDaemonRequest, stream corev1.NodeService_UpdateDaemonServer) error {
	s.mu.Lock()
	s.streamOrigin = RequestOriginFromContext(stream.Context())
	s.mu.Unlock()
	return stream.Send(&corev1.UpdateDaemonResponse{
		Stage: corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_UP_TO_DATE,
	})
}

func TestRequestOriginHelpers(t *testing.T) {
	if IsRemoteOrigin(context.Background()) {
		t.Fatal("empty context must not be remote")
	}
	if IsRemoteOrigin(WithRequestOrigin(context.Background(), OriginLocalUDS)) {
		t.Fatal("OriginLocalUDS must not be remote")
	}
	if !IsRemoteOrigin(WithRequestOrigin(context.Background(), OriginDirectTLS)) {
		t.Fatal("OriginDirectTLS must be remote")
	}
	if !IsRemoteOrigin(WithRequestOrigin(context.Background(), OriginHubRelay)) {
		t.Fatal("OriginHubRelay must be remote")
	}
}

func TestTransportPluginsInjectOriginForUnaryAndStream(t *testing.T) {
	t.Run("UDS", func(t *testing.T) {
		probe := &originProbeNodeServer{}
		var sockPath string
		if runtime.GOOS == "windows" {
			sockPath = fmt.Sprintf(`\\.\pipe\verdor-test-origin-%d-%d`, os.Getpid(), time.Now().UnixNano())
		} else {
			shortDir, err := os.MkdirTemp("/tmp", "vto-*")
			if err != nil {
				t.Fatalf("MkdirTemp: %v", err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(shortDir) })
			sockPath = filepath.Join(shortDir, "o.sock")
		}
		_, factory := NewUDSPlugin(UDSPluginConfig{
			SocketPath:       sockPath,
			UnlinkOwnOnClose: true,
			Services:         Services{Node: probe},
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
			t.Fatalf("dial local endpoint: %v", err)
		}
		defer func() { _ = conn.Close() }()

		client := corev1.NewNodeServiceClient(conn)
		ctx, cCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cCancel()
		if _, err := client.Handshake(ctx, &corev1.HandshakeRequest{}); err != nil {
			t.Fatalf("UDS Handshake: %v", err)
		}
		st, err := client.UpdateDaemon(ctx, &corev1.UpdateDaemonRequest{})
		if err != nil {
			t.Fatalf("UDS UpdateDaemon: %v", err)
		}
		if _, err := st.Recv(); err != nil {
			t.Fatalf("UDS UpdateDaemon Recv: %v", err)
		}

		probe.mu.Lock()
		defer probe.mu.Unlock()
		if probe.unaryOrigin != OriginLocalUDS || probe.streamOrigin != OriginLocalUDS {
			t.Fatalf("expected OriginLocalUDS for unary/stream, got unary=%q stream=%q", probe.unaryOrigin, probe.streamOrigin)
		}
	})

	t.Run("DirectTLS", func(t *testing.T) {
		probe := &originProbeNodeServer{}
		bundle := generateTestTLSBundle(t)
		var actualAddr string
		addrCh := make(chan string, 1)
		_, factory := NewDirectTLSPlugin(DirectTLSPluginConfig{
			ListenAddr: "127.0.0.1:0",
			TLSBundle: func(context.Context) (*contracts.DirectTLSBundle, error) {
				return bundle, nil
			},
			TokenProvider: func(context.Context) (string, error) {
				return "secret-token", nil
			},
			Services: Services{Node: probe},
			OnListen: func(addr net.Addr) {
				addrCh <- addr.String()
			},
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

		select {
		case actualAddr = <-addrCh:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for DirectTLS addr")
		}

		tlsCreds := credentials.NewTLS(ClientTLSConfigWithPin(bundle.CertSHA256))
		conn, err := grpc.NewClient(actualAddr, grpc.WithTransportCredentials(tlsCreds))
		if err != nil {
			t.Fatalf("dial DirectTLS: %v", err)
		}
		defer func() { _ = conn.Close() }()

		client := corev1.NewNodeServiceClient(conn)
		ctx, cCancel := context.WithTimeout(
			metadata.NewOutgoingContext(context.Background(), metadata.Pairs(contracts.MetadataAuthorization, "Bearer secret-token")),
			3*time.Second,
		)
		defer cCancel()
		if _, err := client.Handshake(ctx, &corev1.HandshakeRequest{}); err != nil {
			t.Fatalf("DirectTLS Handshake: %v", err)
		}
		st, err := client.UpdateDaemon(ctx, &corev1.UpdateDaemonRequest{})
		if err != nil {
			t.Fatalf("DirectTLS UpdateDaemon: %v", err)
		}
		if _, err := st.Recv(); err != nil {
			t.Fatalf("DirectTLS UpdateDaemon Recv: %v", err)
		}

		probe.mu.Lock()
		defer probe.mu.Unlock()
		if probe.unaryOrigin != OriginDirectTLS || probe.streamOrigin != OriginDirectTLS {
			t.Fatalf("expected OriginDirectTLS for unary/stream, got unary=%q stream=%q", probe.unaryOrigin, probe.streamOrigin)
		}
	})

	t.Run("HubConnectHTTP1Bridge", func(t *testing.T) {
		probe := &originProbeNodeServer{}
		h := NewConnectHTTP1Handler(Services{Node: probe})

		req := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NodeService/Handshake", strings.NewReader(`{}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Connect Handshake status=%d body=%s", rec.Code, rec.Body.String())
		}

		streamReq := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NodeService/UpdateDaemon", strings.NewReader(`{}`))
		streamReq.Header.Set("Content-Type", "application/json")
		streamRec := httptest.NewRecorder()
		h.ServeHTTP(streamRec, streamReq)
		if streamRec.Code != http.StatusOK {
			t.Fatalf("Connect UpdateDaemon status=%d body=%s", streamRec.Code, streamRec.Body.String())
		}

		probe.mu.Lock()
		defer probe.mu.Unlock()
		if probe.unaryOrigin != OriginHubRelay || probe.streamOrigin != OriginHubRelay {
			t.Fatalf("expected OriginHubRelay for Connect unary/stream, got unary=%q stream=%q", probe.unaryOrigin, probe.streamOrigin)
		}
	})
}
