//go:build unix

package transport

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/ctxkey"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func generateTestTLSBundle(t *testing.T) *contracts.DirectTLSBundle {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "verdor-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	sum := sha256.Sum256(der)
	cert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}
	return &contracts.DirectTLSBundle{
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{cert},
		},
		CertSHA256: hex.EncodeToString(sum[:]),
	}
}

type readySignalTool struct {
	readyCh chan struct{} // 启动就绪信号通道
}

func (r *readySignalTool) Start(_ context.Context) *apperr.Error {
	close(r.readyCh)
	return nil
}

func (r *readySignalTool) Stop(_ context.Context) *apperr.Error { return nil }

func TestAtomicUDSValidationLiveRejectionDeadTakeoverAndInodeProtection(t *testing.T) {
	// 1. 超过 100 字节上限的路径必须返回 ErrSocketPathTooLong。
	tooLong := filepath.Join("/tmp", strings.Repeat("a", 105)+".sock")
	if _, err := ListenAtomicUDS(tooLong, UDSListenOptions{}); !errors.Is(err, contracts.ErrSocketPathTooLong) {
		t.Fatalf("expected ErrSocketPathTooLong, got %v", err)
	}

	// macOS 下 t.TempDir() 路径较长，改用 /tmp 下短目录以满足 UDS 字节上限。
	tmpDir, err := os.MkdirTemp("/tmp", "zuds-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })
	sockPath := filepath.Join(tmpDir, "d.sock")

	// 2. 首个监听器应能正常绑定。
	ln1, err := ListenAtomicUDS(sockPath, UDSListenOptions{UnlinkOwnOnClose: true})
	if err != nil {
		t.Fatalf("ListenAtomicUDS first: %v", err)
	}

	// 3. 第二个监听器必须拒绝覆盖仍存活的套接字。
	if _, err := ListenAtomicUDS(sockPath, UDSListenOptions{}); !errors.Is(err, ErrLiveSocketExists) {
		t.Fatalf("expected ErrLiveSocketExists when active listener holds socket, got %v", err)
	}

	// 4. 模拟旧实例未清理套接字文件即崩溃退出后，继任者接管并验证旧实例 Close 不会误删继任者文件。
	ln1NoUnlink, err := ListenAtomicUDS(filepath.Join(tmpDir, "takeover.sock"), UDSListenOptions{UnlinkOwnOnClose: true})
	if err != nil {
		t.Fatalf("ListenAtomicUDS takeover1: %v", err)
	}
	_ = ln1.Close()

	// 直接关闭底层监听句柄以保留磁盘上的失效套接字路径，触发 ECONNREFUSED 探活失败。
	_ = ln1NoUnlink.inner.Close()
	if _, err := os.Lstat(ln1NoUnlink.sockPath); err != nil {
		t.Fatalf("expected stale socket path on disk: %v", err)
	}

	// 继任者通过原子重命名完成接管。
	ln2, err := ListenAtomicUDS(ln1NoUnlink.sockPath, UDSListenOptions{UnlinkOwnOnClose: true})
	if err != nil {
		t.Fatalf("ListenAtomicUDS successor takeover: %v", err)
	}
	defer func() { _ = ln2.Close() }()

	// 退场中的 ln1NoUnlink 重复调用 Close 必须幂等且绝不能删除 ln2 的新套接字。
	_ = ln1NoUnlink.Close()
	_ = ln1NoUnlink.Close()

	conn, err := net.DialTimeout("unix", ln2.sockPath, time.Second)
	if err != nil {
		t.Fatalf("successor socket must remain dialable after retiring listener closed: %v", err)
	}
	_ = conn.Close()
}

func TestDualListenerUDSAndDirectTLSTCPBearerAuth(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "zdual-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })
	sockPath := filepath.Join(tmpDir, "daemon.sock")

	bundle := generateTestTLSBundle(t)
	const secretToken = "super-secret-direct-token-123"

	nodeSrv := daemon.NewNodeServer(daemon.NodeServerConfig{
		DaemonID:      "daemon-dual-1",
		DaemonEpoch:   "epoch-dual-1",
		Hostname:      "test-host",
		DaemonVersion: "0.1.0-test",
	})
	noticeBus := daemon.NewNoticeBus("epoch-dual-1", 10*time.Second)
	defer noticeBus.Close()
	svcs := Services{
		Node:   nodeSrv,
		Notice: daemon.NewNoticeServer(noticeBus),
	}

	var directAddr string
	readyCh := make(chan struct{})

	app := application.New(
		application.WithGraceTimeout(2*time.Second),
		application.WithShutdownTimeout(5*time.Second),
	)

	udsInfo, udsFactory := NewUDSPlugin(UDSPluginConfig{
		SocketPath:       sockPath,
		UnlinkOwnOnClose: true,
		Services:         svcs,
	})
	if err := app.RegisterWorker(udsInfo, udsFactory); err != nil {
		t.Fatalf("RegisterWorker UDS: %v", err)
	}

	tlsInfo, tlsFactory := NewDirectTLSPlugin(DirectTLSPluginConfig{
		ListenAddr: "127.0.0.1:0",
		TLSBundle: func(_ context.Context) (*contracts.DirectTLSBundle, error) {
			return bundle, nil
		},
		TokenProvider: func(_ context.Context) (string, error) {
			return secretToken, nil
		},
		Services: svcs,
		OnListen: func(addr net.Addr) {
			directAddr = addr.String()
		},
	})
	if err := app.RegisterWorker(tlsInfo, tlsFactory); err != nil {
		t.Fatalf("RegisterWorker DirectTLS: %v", err)
	}

	if err := app.RegisterTool(application.PluginInfo{
		Key:      ctxkey.Key("test_ready_signal"),
		Name:     "TestReadySignal",
		Requires: []ctxkey.Key{PluginKeyUDS, PluginKeyDirectTLS},
	}, func() application.Plugin {
		return &readySignalTool{readyCh: readyCh}
	}); err != nil {
		t.Fatalf("RegisterTool ready: %v", err)
	}

	runDone := make(chan *apperr.Error, 1)
	go func() {
		runDone <- app.Run()
	}()

	select {
	case <-readyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for dual-listener app ready")
	}
	defer func() {
		_ = app.Shutdown()
		<-runDone
	}()

	// 1. 本地 UDS 无需 Bearer 令牌即可直接完成 Handshake。
	udsConn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial UDS: %v", err)
	}
	defer func() { _ = udsConn.Close() }()

	udsClient := corev1.NewNodeServiceClient(udsConn)
	hsUDS, err := udsClient.Handshake(context.Background(), &corev1.HandshakeRequest{
		ClientKind:      "cli",
		ClientId:        "cli-local",
		ProtocolVersion: contracts.ProtocolVersion,
	})
	if err != nil {
		t.Fatalf("UDS Handshake: %v", err)
	}
	if hsUDS.GetDaemonId() != "daemon-dual-1" || hsUDS.GetDaemonEpoch() != "epoch-dual-1" {
		t.Fatalf("unexpected UDS Handshake: %+v", hsUDS)
	}

	// 2. Direct TLS TCP 使用错误指纹时必须在 TLS 握手阶段失败。
	wrongPinConn, err := grpc.NewClient(
		directAddr,
		grpc.WithTransportCredentials(credentials.NewTLS(ClientTLSConfigWithPin(strings.Repeat("0", 64)))),
	)
	if err != nil {
		t.Fatalf("NewClient wrong pin: %v", err)
	}
	defer func() { _ = wrongPinConn.Close() }()
	ctxShort, cancelShort := context.WithTimeout(context.Background(), 2*time.Second)
	_, err = corev1.NewNodeServiceClient(wrongPinConn).Handshake(ctxShort, &corev1.HandshakeRequest{})
	cancelShort()
	if err == nil {
		t.Fatal("expected TLS handshake failure with wrong certificate fingerprint")
	}

	// 3. Direct TLS TCP 使用匹配的 SHA-256 指纹建立连接并测试令牌校验。
	tlsConn, err := grpc.NewClient(
		directAddr,
		grpc.WithTransportCredentials(credentials.NewTLS(ClientTLSConfigWithPin(bundle.CertSHA256))),
	)
	if err != nil {
		t.Fatalf("dial DirectTLS: %v", err)
	}
	defer func() { _ = tlsConn.Close() }()
	tlsClient := corev1.NewNodeServiceClient(tlsConn)

	// 3a. 缺少令牌应返回 codes.Unauthenticated。
	_, err = tlsClient.Handshake(context.Background(), &corev1.HandshakeRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated without token, got %v", err)
	}

	// 3b. 错误令牌应返回 codes.Unauthenticated。
	badCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		contracts.MetadataAuthorization, "Bearer wrong-token",
	))
	_, err = tlsClient.Handshake(badCtx, &corev1.HandshakeRequest{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated with wrong token, got %v", err)
	}

	// 3c. 正确 Bearer 令牌配合固定 TLS 指纹应成功完成 Handshake。
	okCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		contracts.MetadataAuthorization, "Bearer "+secretToken,
	))
	hsTLS, err := tlsClient.Handshake(okCtx, &corev1.HandshakeRequest{
		ClientKind:      "desktop",
		ClientId:        "desk-remote",
		ProtocolVersion: contracts.ProtocolVersion,
	})
	if err != nil {
		t.Fatalf("DirectTLS Handshake with valid token: %v", err)
	}
	if hsTLS.GetDaemonId() != "daemon-dual-1" || hsTLS.GetDaemonEpoch() != "epoch-dual-1" {
		t.Fatalf("unexpected DirectTLS Handshake: %+v", hsTLS)
	}
}

type largeSnapshotSessionServer struct {
	corev1.UnimplementedSessionServiceServer
	payload string
}

func (s *largeSnapshotSessionServer) GetSessionSnapshot(_ context.Context, req *corev1.GetSessionSnapshotRequest) (*corev1.GetSessionSnapshotResponse, error) {
	return &corev1.GetSessionSnapshotResponse{
		Session: &corev1.SessionSummary{
			SessionId: req.GetSessionId(),
		},
		Messages: []*corev1.StoredMessage{
			{
				MessageId: "msg-large-1",
				SessionId: req.GetSessionId(),
				Role:      corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
				Blocks: []*corev1.ContentBlock{
					{
						Block: &corev1.ContentBlock_Text{
							Text: &corev1.TextContentBlock{Text: s.payload},
						},
					},
				},
			},
		},
	}, nil
}

func TestDefaultServerOptionsSupports64MiBMessages(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "z64m-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })
	sockPath := filepath.Join(tmpDir, "large.sock")

	const testPayloadBytes = 20 * 1024 * 1024 // 超过旧 16 MiB 上限但低于新 64 MiB 上限
	largePayload := strings.Repeat("x", testPayloadBytes)
	readyCh := make(chan struct{})

	app := application.New(
		application.WithGraceTimeout(2*time.Second),
		application.WithShutdownTimeout(5*time.Second),
	)
	udsInfo, udsFactory := NewUDSPlugin(UDSPluginConfig{
		SocketPath:       sockPath,
		UnlinkOwnOnClose: true,
		Services: Services{
			Session: &largeSnapshotSessionServer{payload: largePayload},
		},
	})
	if err := app.RegisterWorker(udsInfo, udsFactory); err != nil {
		t.Fatalf("RegisterWorker UDS: %v", err)
	}
	if err := app.RegisterTool(application.PluginInfo{
		Key:      ctxkey.Key("test_ready_64m"),
		Name:     "TestReady64M",
		Requires: []ctxkey.Key{PluginKeyUDS},
	}, func() application.Plugin {
		return &readySignalTool{readyCh: readyCh}
	}); err != nil {
		t.Fatalf("RegisterTool ready: %v", err)
	}

	runDone := make(chan *apperr.Error, 1)
	go func() {
		runDone <- app.Run()
	}()

	select {
	case <-readyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for UDS app ready")
	}
	defer func() {
		_ = app.Shutdown()
		<-runDone
	}()

	conn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64*1024*1024)),
	)
	if err != nil {
		t.Fatalf("dial UDS: %v", err)
	}
	defer func() { _ = conn.Close() }()

	snap, err := corev1.NewSessionServiceClient(conn).GetSessionSnapshot(
		context.Background(),
		&corev1.GetSessionSnapshotRequest{SessionId: "sess-large-1"},
	)
	if err != nil {
		t.Fatalf("GetSessionSnapshot 20 MiB failed: %v", err)
	}
	if got := len(snap.GetMessages()[0].GetBlocks()[0].GetText().GetText()); got != testPayloadBytes {
		t.Fatalf("unexpected payload length: got=%d want=%d", got, testPayloadBytes)
	}
}
