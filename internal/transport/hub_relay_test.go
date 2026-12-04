package transport

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/coder/websocket"
	"github.com/flynn/noise"
	"github.com/hashicorp/yamux"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func generateTestX25519Identity(t *testing.T, daemonID, hostname string) (*contracts.HostIdentity, []byte, []byte) {
	t.Helper()
	privKey, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate X25519 key: %v", err)
	}
	privBytes := privKey.Bytes()
	pubBytes := privKey.PublicKey().Bytes()
	sum := sha256.Sum256(pubBytes)
	return &contracts.HostIdentity{
		SchemaVersion:              1,
		DaemonID:                   daemonID,
		HostHash:                   "deadbeef01234567",
		Hostname:                   hostname,
		StaticPublicKeyHex:         hex.EncodeToString(pubBytes),
		StaticPrivateKeyHex:        hex.EncodeToString(privBytes),
		StaticPublicKeyFingerprint: hex.EncodeToString(sum[:]),
	}, privBytes, pubBytes
}

// testNoiseNKInitiatorConn 实现测试用客户端 Noise NK Initiator（严格匹配冻结的跨语言 1:1 二进制帧线协议）。
type testNoiseNKInitiatorConn struct {
	ws      *websocket.Conn
	ctx     context.Context
	cancel  context.CancelFunc
	sendCS  *noise.CipherState
	recvCS  *noise.CipherState
	readMu  sync.Mutex
	writeMu sync.Mutex
	readBuf []byte
}

func handshakeTestNoiseNKInitiator(ctx context.Context, ws *websocket.Conn, peerPub32 []byte, prologue string) (*testNoiseNKInitiatorConn, error) {
	ws.SetReadLimit(NoiseWSReadLimitBytes)
	hs, err := noise.NewHandshakeState(noise.Config{
		CipherSuite: noise.NewCipherSuite(noise.DH25519, noise.CipherChaChaPoly, noise.HashSHA256),
		Random:      rand.Reader,
		Pattern:     noise.HandshakeNK,
		Initiator:   true,
		Prologue:    []byte(prologue),
		PeerStatic:  peerPub32,
	})
	if err != nil {
		return nil, err
	}
	msg1, _, _, err := hs.WriteMessage(nil, nil)
	if err != nil {
		return nil, err
	}
	if err := ws.Write(ctx, websocket.MessageBinary, msg1); err != nil {
		return nil, err
	}
	typ, msg2, err := ws.Read(ctx)
	if err != nil {
		return nil, err
	}
	if typ != websocket.MessageBinary {
		return nil, errors.New("expected binary msg2")
	}
	_, cs1, cs2, err := hs.ReadMessage(nil, msg2)
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithCancel(context.Background())
	return &testNoiseNKInitiatorConn{
		ws:     ws,
		ctx:    cctx,
		cancel: cancel,
		sendCS: cs1,
		recvCS: cs2,
	}, nil
}

func (c *testNoiseNKInitiatorConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	for len(c.readBuf) == 0 {
		typ, payload, err := c.ws.Read(c.ctx)
		if err != nil {
			return 0, err
		}
		if typ != websocket.MessageBinary {
			return 0, errors.New("expected binary frame")
		}
		plain, err := c.recvCS.Decrypt(nil, nil, payload)
		if err != nil {
			return 0, err
		}
		c.readBuf = plain
	}
	n := copy(p, c.readBuf)
	if n == len(c.readBuf) {
		c.readBuf = nil
	} else {
		c.readBuf = c.readBuf[n:]
	}
	return n, nil
}

func (c *testNoiseNKInitiatorConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	total := 0
	for len(p) > 0 {
		n := len(p)
		if n > NoiseMaxPlaintextBytes {
			n = NoiseMaxPlaintextBytes
		}
		ct, err := c.sendCS.Encrypt(nil, nil, p[:n])
		if err != nil {
			return total, err
		}
		if err := c.ws.Write(c.ctx, websocket.MessageBinary, ct); err != nil {
			return total, err
		}
		total += n
		p = p[n:]
	}
	return total, nil
}

func (c *testNoiseNKInitiatorConn) Close() error {
	c.cancel()
	return c.ws.CloseNow()
}
func (c *testNoiseNKInitiatorConn) LocalAddr() net.Addr                { return relayNetAddr{"noise-ws", "client"} }
func (c *testNoiseNKInitiatorConn) RemoteAddr() net.Addr               { return relayNetAddr{"noise-ws", "daemon"} }
func (c *testNoiseNKInitiatorConn) SetDeadline(_ time.Time) error      { return nil }
func (c *testNoiseNKInitiatorConn) SetReadDeadline(_ time.Time) error  { return nil }
func (c *testNoiseNKInitiatorConn) SetWriteDeadline(_ time.Time) error { return nil }

func TestDeriveHubWSBaseURLAndResolveRelayCredential(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "https://hub.verdor.dev/", want: "wss://hub.verdor.dev"},
		{in: "http://127.0.0.1:8080///", want: "ws://127.0.0.1:8080"},
		{in: "wss://hub.verdor.dev/relay/", want: "wss://hub.verdor.dev/relay"},
		{in: "ws://localhost:9000", want: "ws://localhost:9000"},
		{in: "ftp://hub.verdor.dev", wantErr: true},
		{in: "", wantErr: true},
		{in: "https://", wantErr: true},
	}
	for _, tc := range cases {
		got, err := DeriveHubWSBaseURL(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("DeriveHubWSBaseURL(%q): expected error, got %q", tc.in, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("DeriveHubWSBaseURL(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}

	t.Setenv("VERDOR_TEST_RELAY_CRED", "vhub_env_secret_123")
	if got, err := ResolveRelayCredential("env:VERDOR_TEST_RELAY_CRED"); err != nil || got != "vhub_env_secret_123" {
		t.Fatalf("ResolveRelayCredential env: = (%q, %v)", got, err)
	}
	if got, err := ResolveRelayCredential("${VERDOR_TEST_RELAY_CRED}"); err != nil || got != "vhub_env_secret_123" {
		t.Fatalf("ResolveRelayCredential ${} = (%q, %v)", got, err)
	}
	if got, err := ResolveRelayCredential("  vhub_literal_456  "); err != nil || got != "vhub_literal_456" {
		t.Fatalf("ResolveRelayCredential literal = (%q, %v)", got, err)
	}
	if _, err := ResolveRelayCredential("!echo secret"); err == nil {
		t.Fatal("expected error for !command credential")
	}
	if _, err := ResolveRelayCredential("env:VERDOR_NONEXISTENT_VAR_999"); err == nil {
		t.Fatal("expected error for unset env: variable")
	}
}

func TestNoiseNKResponderHandshakeStreamingAndWireProtocol(t *testing.T) {
	_, priv32, pub32 := generateTestX25519Identity(t, "daemon-noise-1", "mac-noise")

	// 核验 8 位短指纹格式 XXXX-XXXX。
	fp := FormatShortPubKeyFingerprint(pub32)
	sum := sha256.Sum256(pub32)
	wantHex := strings.ToUpper(hex.EncodeToString(sum[:4]))
	wantFP := wantHex[:4] + "-" + wantHex[4:]
	if fp != wantFP || len(fp) != 9 || fp[4] != '-' {
		t.Fatalf("unexpected short fingerprint: got %q want %q", fp, wantFP)
	}

	// 建立内存 WebSocket 对端，测试真实 Noise NK 握手与超过 65519 字节的大载荷分片加解密。
	responderDone := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			responderDone <- err
			return
		}
		defer func() { _ = ws.CloseNow() }()

		nc, err := HandshakeNoiseNKResponder(r.Context(), ws, priv32, pub32)
		if err != nil {
			responderDone <- err
			return
		}
		defer func() { _ = nc.Close() }()

		// 读取 200 KiB（跨越 4 个 65519 字节分片）并原样回显。
		buf := make([]byte, 200*1024)
		if _, err := io.ReadFull(nc, buf); err != nil {
			responderDone <- err
			return
		}
		if _, err := nc.Write(buf); err != nil {
			responderDone <- err
			return
		}
		responderDone <- nil
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	clientWS, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer func() { _ = clientWS.CloseNow() }()

	clientConn, err := handshakeTestNoiseNKInitiator(ctx, clientWS, pub32, NoiseRelayPrologue)
	if err != nil {
		t.Fatalf("initiator handshake: %v", err)
	}
	defer func() { _ = clientConn.Close() }()

	payload := make([]byte, 200*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	if _, err := clientConn.Write(payload); err != nil {
		t.Fatalf("client write 200KiB: %v", err)
	}

	got := make([]byte, len(payload))
	if _, err := io.ReadFull(clientConn, got); err != nil {
		t.Fatalf("client read 200KiB: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("200KiB roundtrip plaintext mismatch")
	}

	if err := <-responderDone; err != nil {
		t.Fatalf("responder error: %v", err)
	}

	// 验证错误的 Prologue 在握手阶段即被拒绝。
	badWS, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("dial bad prologue ws: %v", err)
	}
	defer func() { _ = badWS.CloseNow() }()
	if _, err := handshakeTestNoiseNKInitiator(ctx, badWS, pub32, "wrong-prologue"); err == nil {
		t.Fatal("expected handshake failure for mismatched prologue")
	}
	<-responderDone
}

func TestHubRelayPluginEndToEndGRPCAndLifecycle(t *testing.T) {
	ident, _, pub32 := generateTestX25519Identity(t, "daemon-hub-e2e", "studio-host")
	const relaySecret = "vhub_e2e_secret_token_99"
	t.Setenv("VERDOR_TEST_HUB_TOKEN", relaySecret)

	var (
		gotAuthHeader atomic.Value
		gotRegFrame   atomic.Value
		gotPongCh     = make(chan hubPongFrame, 1)
		ctrlReadyCh   = make(chan struct{})
		ctrlOnce      sync.Once
		ctrlWriteMu   sync.Mutex
		activeCtrlWS  *websocket.Conn
		dataPairMu    sync.Mutex
		pendingClient = make(chan *websocket.Conn, 1)
		pendingDaemon = make(chan *websocket.Conn, 1)
	)

	mockHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case HubDaemonControlWSPath:
			gotAuthHeader.Store(r.Header.Get("Authorization"))
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = ws.CloseNow() }()

			_, raw, err := ws.Read(r.Context())
			if err != nil {
				return
			}
			var reg hubRegisterControlFrame
			if err := json.Unmarshal(raw, &reg); err != nil {
				return
			}
			gotRegFrame.Store(reg)

			ackBytes, _ := json.Marshal(hubRegisterAckFrame{
				Type:                 hubFrameRegisterAck,
				ConnGen:              1,
				HeartbeatIntervalSec: 20,
			})
			ctrlWriteMu.Lock()
			activeCtrlWS = ws
			_ = ws.Write(r.Context(), websocket.MessageText, ackBytes)
			// 立即下发一条 ping 验证心跳应答。
			pingBytes, _ := json.Marshal(hubPingFrame{Type: hubFramePing, TsMs: 123456789})
			_ = ws.Write(r.Context(), websocket.MessageText, pingBytes)
			ctrlWriteMu.Unlock()

			ctrlOnce.Do(func() { close(ctrlReadyCh) })

			for {
				_, msg, rErr := ws.Read(r.Context())
				if rErr != nil {
					return
				}
				var env hubControlEnvelope
				if json.Unmarshal(msg, &env) == nil && env.Type == hubFramePong {
					var pong hubPongFrame
					if json.Unmarshal(msg, &pong) == nil {
						select {
						case gotPongCh <- pong:
						default:
						}
					}
				}
			}

		case HubDaemonDataWSPath:
			if r.URL.Query().Get("ticket") != "dticket-1" {
				http.Error(w, "invalid ticket", http.StatusUnauthorized)
				return
			}
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			pendingDaemon <- ws
			<-r.Context().Done()

		case "/bridge/v1/relay/client":
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			dataPairMu.Lock()
			pendingClient <- ws
			dataPairMu.Unlock()
			<-r.Context().Done()

		default:
			http.NotFound(w, r)
		}
	}))
	defer mockHub.Close()

	// 后台盲转发协程：配对 client WS 与 daemon WS 后双向拷贝 Binary 帧。
	pipeCtx, pipeCancel := context.WithCancel(context.Background())
	defer pipeCancel()
	go func() {
		var cws, dws *websocket.Conn
		select {
		case cws = <-pendingClient:
		case <-pipeCtx.Done():
			return
		}
		select {
		case dws = <-pendingDaemon:
		case <-pipeCtx.Done():
			_ = cws.CloseNow()
			return
		}
		cws.SetReadLimit(NoiseWSReadLimitBytes)
		dws.SetReadLimit(NoiseWSReadLimitBytes)
		var wg sync.WaitGroup
		wg.Add(2)
		forward := func(src, dst *websocket.Conn) {
			defer wg.Done()
			for {
				typ, payload, err := src.Read(pipeCtx)
				if err != nil {
					_ = dst.CloseNow()
					return
				}
				if err := dst.Write(pipeCtx, typ, payload); err != nil {
					_ = src.CloseNow()
					return
				}
			}
		}
		go forward(cws, dws)
		go forward(dws, cws)
		wg.Wait()
	}()

	// 装配 bamboo-base App + HubRelayPlugin（提供真实 verdor.core.v1 NodeService）。
	nodeSrv := daemon.NewNodeServer(daemon.NodeServerConfig{
		DaemonID:      ident.DaemonID,
		DaemonEpoch:   "epoch-hub-e2e",
		Hostname:      ident.Hostname,
		DaemonVersion: "0.2.0-hub-test",
	})
	baseApp := application.New(
		application.WithStartTimeout(5*time.Second),
		application.WithGraceTimeout(2*time.Second),
		application.WithCleanupTimeout(3*time.Second),
		application.WithShutdownTimeout(5*time.Second),
	)
	hubInfo, hubFactory := NewHubRelayPlugin(HubRelayPluginConfig{
		Endpoint: mockHub.URL,
		IdentityProvider: func(_ context.Context) (*contracts.HostIdentity, error) {
			return ident, nil
		},
		TokenProvider: func(_ context.Context) (string, error) {
			return "env:VERDOR_TEST_HUB_TOKEN", nil
		},
		Services: Services{
			Node: nodeSrv,
		},
		InitialBackoff: 50 * time.Millisecond,
		MaxBackoff:     200 * time.Millisecond,
	})
	if err := baseApp.RegisterWorker(hubInfo, hubFactory); err != nil {
		t.Fatalf("RegisterWorker HubRelay: %v", err)
	}

	runDone := make(chan *apperr.Error, 1)
	go func() {
		runDone <- baseApp.Run()
	}()

	select {
	case <-ctrlReadyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for daemon control registration")
	}

	// 验证 Authorization 头、register_control 字段与 pong 应答。
	if got, _ := gotAuthHeader.Load().(string); got != "Bearer "+relaySecret {
		t.Fatalf("unexpected Authorization header: %q", got)
	}
	reg, _ := gotRegFrame.Load().(hubRegisterControlFrame)
	if reg.Type != hubFrameRegisterControl ||
		reg.DaemonID != ident.DaemonID ||
		reg.Hostname != ident.Hostname ||
		reg.OSArch != runtime.GOOS+"/"+runtime.GOARCH ||
		reg.DaemonStaticPubKey != base64.StdEncoding.EncodeToString(pub32) {
		t.Fatalf("unexpected register_control frame: %+v", reg)
	}
	select {
	case pong := <-gotPongCh:
		if pong.Type != hubFramePong || pong.TsMs != 123456789 {
			t.Fatalf("unexpected pong frame: %+v", pong)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for pong frame")
	}

	// 模拟客户端连入盲转发端点，同时 Hub 向 Daemon 控制通道推送 connect_request。
	wsBase := "ws" + strings.TrimPrefix(mockHub.URL, "http")
	callCtx, callCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer callCancel()

	clientWS, _, err := websocket.Dial(callCtx, wsBase+"/bridge/v1/relay/client", nil)
	if err != nil {
		t.Fatalf("dial client relay ws: %v", err)
	}
	defer func() { _ = clientWS.CloseNow() }()

	reqBytes, _ := json.Marshal(hubConnectRequestFrame{
		Type:            hubFrameConnectRequest,
		SessionID:       "sess-hub-1",
		DaemonTicket:    "dticket-1",
		RelayWSPath:     HubDaemonDataWSPath,
		ExpiresAtUnixMs: time.Now().Add(30 * time.Second).UnixMilli(),
	})
	ctrlWriteMu.Lock()
	writeErr := activeCtrlWS.Write(callCtx, websocket.MessageText, reqBytes)
	ctrlWriteMu.Unlock()
	if writeErr != nil {
		t.Fatalf("send connect_request: %v", writeErr)
	}

	// 客户端完成 Noise NK Initiator 握手并建立 yamux.Client，随后发起真实 gRPC Handshake RPC。
	clientNoise, err := handshakeTestNoiseNKInitiator(callCtx, clientWS, pub32, NoiseRelayPrologue)
	if err != nil {
		t.Fatalf("client noise handshake: %v", err)
	}
	defer func() { _ = clientNoise.Close() }()

	ycfg := yamux.DefaultConfig()
	ycfg.LogOutput = io.Discard
	clientYamux, err := yamux.Client(clientNoise, ycfg)
	if err != nil {
		t.Fatalf("yamux.Client: %v", err)
	}
	defer func() { _ = clientYamux.Close() }()

	grpcConn, err := grpc.NewClient(
		"passthrough:///verdor-hub-relay",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(_ context.Context, _ string) (net.Conn, error) {
			return clientYamux.OpenStream()
		}),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient over yamux: %v", err)
	}
	defer func() { _ = grpcConn.Close() }()

	hsResp, err := corev1.NewNodeServiceClient(grpcConn).Handshake(callCtx, &corev1.HandshakeRequest{
		ClientKind:      "cli",
		ClientId:        "remote-cli-1",
		ProtocolVersion: contracts.ProtocolVersion,
	})
	if err != nil {
		t.Fatalf("gRPC Handshake over Hub relay failed: %v", err)
	}
	if hsResp.GetDaemonId() != ident.DaemonID || hsResp.GetDaemonEpoch() != "epoch-hub-e2e" {
		t.Fatalf("unexpected HandshakeResponse: %+v", hsResp)
	}

	// 关闭客户端连接并优雅停机 App，验证 0 错误返回。
	_ = grpcConn.Close()
	_ = clientYamux.Close()
	pipeCancel()
	if err := baseApp.Shutdown(); err != nil {
		t.Fatalf("baseApp.Shutdown: %v", err)
	}
	if runErr := <-runDone; runErr != nil {
		t.Fatalf("baseApp.Run returned error on shutdown: %v", runErr)
	}
}

func TestHubConnectorBackoffAndPermanentStop(t *testing.T) {
	ident, _, _ := generateTestX25519Identity(t, "daemon-backoff", "backoff-host")

	t.Run("http_401_and_403_permanent_stop", func(t *testing.T) {
		for _, statusCode := range []int{http.StatusUnauthorized, http.StatusForbidden} {
			var dials atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				dials.Add(1)
				http.Error(w, "denied", statusCode)
			}))

			revokedCh := make(chan struct{}, 1)
			ln := NewHubVirtualListener()
			conn, err := NewHubConnector(HubConnectorConfig{
				Endpoint: srv.URL,
				IdentityProvider: func(_ context.Context) (*contracts.HostIdentity, error) {
					return ident, nil
				},
				TokenProvider: func(_ context.Context) (string, error) {
					return "vhub_bad_token", nil
				},
				Listener:       ln,
				InitialBackoff: 15 * time.Millisecond,
				MaxBackoff:     50 * time.Millisecond,
				OnStateChange: func(state HubConnectorState, _ string) {
					if state == HubStateRevoked {
						select {
						case revokedCh <- struct{}{}:
						default:
						}
					}
				},
			})
			if err != nil {
				t.Fatalf("NewHubConnector: %v", err)
			}
			_ = conn.Start(context.Background())

			select {
			case <-revokedCh:
			case <-time.After(3 * time.Second):
				t.Fatalf("status %d: timed out waiting for HubStateRevoked", statusCode)
			}
			time.Sleep(80 * time.Millisecond)
			if got := dials.Load(); got != 1 {
				t.Fatalf("status %d: expected exactly 1 dial before permanent stop, got %d", statusCode, got)
			}
			// 验证 HubVirtualListener 仍保持开放（不会导致 Daemon gRPC Worker 崩溃退出）。
			if ln.isClosed() {
				t.Fatalf("status %d: HubVirtualListener must remain open after permanent revoke", statusCode)
			}

			_ = conn.Stop(context.Background())
			_ = ln.Close()
			srv.Close()
		}
	})

	t.Run("revoke_notice_permanent_vs_replaced_backoff", func(t *testing.T) {
		for _, permanentReason := range []string{hubRevokeReasonTokenRevoked, hubRevokeReasonNodeRemoved} {
			var dials atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				dials.Add(1)
				ws, err := websocket.Accept(w, r, nil)
				if err != nil {
					return
				}
				defer func() { _ = ws.CloseNow() }()
				_, _, _ = ws.Read(r.Context())
				notice, _ := json.Marshal(hubRevokeNoticeFrame{
					Type:   hubFrameRevokeNotice,
					Reason: permanentReason,
				})
				_ = ws.Write(r.Context(), websocket.MessageText, notice)
				_ = ws.Close(websocket.StatusPolicyViolation, permanentReason)
			}))

			revokedCh := make(chan struct{}, 1)
			ln := NewHubVirtualListener()
			conn, err := NewHubConnector(HubConnectorConfig{
				Endpoint: srv.URL,
				IdentityProvider: func(_ context.Context) (*contracts.HostIdentity, error) {
					return ident, nil
				},
				TokenProvider: func(_ context.Context) (string, error) {
					return "vhub_revoked", nil
				},
				Listener:       ln,
				InitialBackoff: 15 * time.Millisecond,
				MaxBackoff:     50 * time.Millisecond,
				OnStateChange: func(state HubConnectorState, _ string) {
					if state == HubStateRevoked {
						select {
						case revokedCh <- struct{}{}:
						default:
						}
					}
				},
			})
			if err != nil {
				t.Fatalf("NewHubConnector: %v", err)
			}
			_ = conn.Start(context.Background())

			select {
			case <-revokedCh:
			case <-time.After(3 * time.Second):
				t.Fatalf("reason %s: timed out waiting for HubStateRevoked", permanentReason)
			}
			time.Sleep(80 * time.Millisecond)
			if got := dials.Load(); got != 1 {
				t.Fatalf("reason %s: expected exactly 1 dial, got %d", permanentReason, got)
			}

			_ = conn.Stop(context.Background())
			_ = ln.Close()
			srv.Close()
		}

		// 验证 replaced_by_new_connection 会触发退避重连而非永久止连。
		var replaceDials atomic.Int32
		reconnectedCh := make(chan struct{}, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := replaceDials.Add(1)
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = ws.CloseNow() }()
			_, _, _ = ws.Read(r.Context())
			if n == 1 {
				notice, _ := json.Marshal(hubRevokeNoticeFrame{
					Type:   hubFrameRevokeNotice,
					Reason: hubRevokeReasonReplacedByNewConn,
				})
				_ = ws.Write(r.Context(), websocket.MessageText, notice)
				_ = ws.Close(websocket.StatusGoingAway, hubRevokeReasonReplacedByNewConn)
				return
			}
			ack, _ := json.Marshal(hubRegisterAckFrame{
				Type:                 hubFrameRegisterAck,
				ConnGen:              uint64(n),
				HeartbeatIntervalSec: 20,
			})
			_ = ws.Write(r.Context(), websocket.MessageText, ack)
			select {
			case reconnectedCh <- struct{}{}:
			default:
			}
			<-r.Context().Done()
		}))
		defer srv.Close()

		ln := NewHubVirtualListener()
		defer func() { _ = ln.Close() }()
		conn, err := NewHubConnector(HubConnectorConfig{
			Endpoint: srv.URL,
			IdentityProvider: func(_ context.Context) (*contracts.HostIdentity, error) {
				return ident, nil
			},
			TokenProvider: func(_ context.Context) (string, error) {
				return "vhub_replace", nil
			},
			Listener:       ln,
			InitialBackoff: 20 * time.Millisecond,
			MaxBackoff:     80 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewHubConnector: %v", err)
		}
		_ = conn.Start(context.Background())
		defer func() { _ = conn.Stop(context.Background()) }()

		select {
		case <-reconnectedCh:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for reconnect after replaced_by_new_connection")
		}
		if replaceDials.Load() < 2 {
			t.Fatalf("expected >= 2 dials after replaced_by_new_connection, got %d", replaceDials.Load())
		}
	})
}
