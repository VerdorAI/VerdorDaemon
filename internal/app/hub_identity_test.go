//go:build unix

package app

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
	"github.com/coder/websocket"
	"github.com/flynn/noise"
	"github.com/hashicorp/yamux"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func attachValidX25519Identity(t *testing.T, cfgMgr *stubConfigManager) ([]byte, []byte) {
	t.Helper()
	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate X25519 key: %v", err)
	}
	privBytes := priv.Bytes()
	pubBytes := priv.PublicKey().Bytes()
	sum := sha256.Sum256(pubBytes)
	cfgMgr.identity.StaticPrivateKeyHex = hex.EncodeToString(privBytes)
	cfgMgr.identity.StaticPublicKeyHex = hex.EncodeToString(pubBytes)
	cfgMgr.identity.StaticPublicKeyFingerprint = hex.EncodeToString(sum[:])
	return privBytes, pubBytes
}

func TestRuntimeHubUnreachableDoesNotBlockLocalUDSAndEphemeralDisablesHub(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "zhub-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	// 找一个已立即关闭的本地端口模拟不可达 Hub。
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen temp port: %v", err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()

	cfgMgr := newStubConfigManager(t, tmpDir)
	attachValidX25519Identity(t, cfgMgr)
	cfgMgr.settings.Direct = nil
	cfgMgr.settings.Hub = &contracts.HubConfig{Endpoint: "http://" + deadAddr}
	cfgMgr.auth.Relay = &contracts.RelayAuthConfig{NodeCredential: "vhub_unreachable_token"}

	rt, err := NewRuntime(RuntimeDeps{
		Config:        cfgMgr,
		Harnesses:     &stubHarnessProvider{},
		DaemonVersion: "0.2.0-autonomy",
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- rt.Run(ctx)
	}()

	// 本地自治红线：Hub 不可达时 Ready() 必须极速就绪，绝不被阻塞。
	select {
	case <-rt.Ready():
	case <-time.After(3 * time.Second):
		t.Fatal("Runtime.Ready() blocked when Hub is unreachable")
	}

	// 验证本机 endpoint.json 已发布且 UDS Handshake 100% 正常。
	ep, err := ReadEndpoint(cfgMgr.Paths().EndpointFile)
	if err != nil || ep.DaemonEpoch != rt.DaemonEpoch() {
		t.Fatalf("endpoint.json not published cleanly: ep=%+v err=%v", ep, err)
	}
	hs := dialHandshake(t, rt.SocketPath())
	if hs.GetDaemonId() != cfgMgr.identity.DaemonID {
		t.Fatalf("unexpected UDS Handshake: %+v", hs)
	}

	cancel()
	_ = rt.Shutdown()
	select {
	case runErr := <-errCh:
		if runErr != nil {
			t.Fatalf("Runtime.Run returned error on shutdown: %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Runtime.Run did not exit cleanly after Shutdown")
	}

	// 验证 --ephemeral 模式下即使配置了 Hub 与凭据也绝不发起任何拨号。
	var ephemDials atomic.Int32
	mockHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ephemDials.Add(1)
		http.Error(w, "should not be dialed in ephemeral mode", http.StatusForbidden)
	}))
	defer mockHub.Close()

	cfgMgr.settings.Hub = &contracts.HubConfig{Endpoint: mockHub.URL}
	pipeR, pipeW := io.Pipe()
	ephemSock := filepath.Join(tmpDir, "eph.sock")
	ephemRT, err := NewRuntime(RuntimeDeps{
		Config:                cfgMgr,
		Harnesses:             &stubHarnessProvider{},
		Ephemeral:             true,
		SocketPath:            ephemSock,
		ParentWatchReader:     pipeR,
		DisableParentPIDWatch: true,
	})
	if err != nil {
		t.Fatalf("NewRuntime ephemeral: %v", err)
	}
	ephemErrCh := make(chan error, 1)
	go func() {
		ephemErrCh <- ephemRT.Run(context.Background())
	}()
	select {
	case <-ephemRT.Ready():
	case <-time.After(3 * time.Second):
		t.Fatal("ephemeral Ready timeout")
	}
	time.Sleep(100 * time.Millisecond)
	_ = pipeW.Close()
	if err := <-ephemErrCh; err != nil {
		t.Fatalf("ephemeral Run error: %v", err)
	}
	if ephemDials.Load() != 0 {
		t.Fatalf("expected 0 Hub dials in --ephemeral mode, got %d", ephemDials.Load())
	}
}

func TestRuntimeHubRelayGRPCAndLocalUDSCoexist(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "zhubco-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	cfgMgr := newStubConfigManager(t, tmpDir)
	_, pub32 := attachValidX25519Identity(t, cfgMgr)
	cfgMgr.settings.Direct = nil

	ctrlReady := make(chan struct{})
	var (
		ctrlOnce      sync.Once
		ctrlMu        sync.Mutex
		activeCtrlWS  *websocket.Conn
		pendingClient = make(chan *websocket.Conn, 1)
		pendingDaemon = make(chan *websocket.Conn, 1)
	)
	mockHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case transport.HubDaemonControlWSPath:
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = ws.CloseNow() }()
			_, _, err = ws.Read(r.Context())
			if err != nil {
				return
			}
			ack, _ := json.Marshal(map[string]any{
				"type":                   "register_ack",
				"conn_gen":               1,
				"heartbeat_interval_sec": 20,
			})
			ctrlMu.Lock()
			activeCtrlWS = ws
			_ = ws.Write(r.Context(), websocket.MessageText, ack)
			ctrlMu.Unlock()
			ctrlOnce.Do(func() { close(ctrlReady) })
			for {
				if _, _, err := ws.Read(r.Context()); err != nil {
					return
				}
			}
		case transport.HubDaemonDataWSPath:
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
			pendingClient <- ws
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockHub.Close()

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
		cws.SetReadLimit(transport.NoiseWSReadLimitBytes)
		dws.SetReadLimit(transport.NoiseWSReadLimitBytes)
		var wg sync.WaitGroup
		wg.Add(2)
		fwd := func(src, dst *websocket.Conn) {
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
		go fwd(cws, dws)
		go fwd(dws, cws)
		wg.Wait()
	}()

	cfgMgr.settings.Hub = &contracts.HubConfig{Endpoint: mockHub.URL}
	cfgMgr.auth.Relay = &contracts.RelayAuthConfig{NodeCredential: "vhub_coexist_token"}

	rt, err := NewRuntime(RuntimeDeps{
		Config:        cfgMgr,
		Harnesses:     &stubHarnessProvider{},
		DaemonVersion: "0.2.0-coexist",
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	rtCtx, rtCancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- rt.Run(rtCtx)
	}()

	select {
	case <-rt.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("Runtime.Ready timeout")
	}
	select {
	case <-ctrlReady:
	case <-time.After(5 * time.Second):
		t.Fatal("Hub control registration timeout")
	}
	defer func() {
		pipeCancel()
		rtCancel()
		_ = rt.Shutdown()
		if runErr := <-errCh; runErr != nil {
			t.Errorf("Runtime.Run error on shutdown: %v", runErr)
		}
	}()

	// 1. 本地 UDS 握手正常。
	hsLocal := dialHandshake(t, rt.SocketPath())

	// 2. 经 Hub 中继 + Noise NK + yamux 发起远端 gRPC 握手。
	callCtx, callCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer callCancel()

	wsBase := "ws" + strings.TrimPrefix(mockHub.URL, "http")
	clientWS, _, err := websocket.Dial(callCtx, wsBase+"/bridge/v1/relay/client", nil)
	if err != nil {
		t.Fatalf("dial client ws: %v", err)
	}
	defer func() { _ = clientWS.CloseNow() }()

	reqBytes, _ := json.Marshal(map[string]any{
		"type":               "connect_request",
		"session_id":         "sess-coexist-1",
		"daemon_ticket":      "dticket-coexist",
		"relay_ws_path":      transport.HubDaemonDataWSPath,
		"expires_at_unix_ms": time.Now().Add(30 * time.Second).UnixMilli(),
	})
	ctrlMu.Lock()
	writeErr := activeCtrlWS.Write(callCtx, websocket.MessageText, reqBytes)
	ctrlMu.Unlock()
	if writeErr != nil {
		t.Fatalf("write connect_request: %v", writeErr)
	}

	clientNoise, err := dialAppTestNoiseInitiator(callCtx, clientWS, pub32)
	if err != nil {
		t.Fatalf("client noise handshake: %v", err)
	}
	defer func() { _ = clientNoise.Close() }()

	ycfg := yamux.DefaultConfig()
	ycfg.LogOutput = io.Discard
	ymSess, err := yamux.Client(clientNoise, ycfg)
	if err != nil {
		t.Fatalf("yamux.Client: %v", err)
	}
	defer func() { _ = ymSess.Close() }()

	grpcConn, err := grpc.NewClient(
		"passthrough:///verdor-hub-coexist",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(_ context.Context, _ string) (net.Conn, error) {
			return ymSess.OpenStream()
		}),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = grpcConn.Close() }()

	hsHub, err := corev1.NewNodeServiceClient(grpcConn).Handshake(callCtx, &corev1.HandshakeRequest{
		ClientKind:      "cli",
		ClientId:        "remote-coexist",
		ProtocolVersion: contracts.ProtocolVersion,
	})
	if err != nil {
		t.Fatalf("Hub gRPC Handshake failed: %v", err)
	}
	if hsHub.GetDaemonId() != hsLocal.GetDaemonId() || hsHub.GetDaemonEpoch() != hsLocal.GetDaemonEpoch() {
		t.Fatalf("Hub vs UDS Handshake mismatch: hub=%+v local=%+v", hsHub, hsLocal)
	}
}

func TestCLIIdentitySubcommandAndShortFingerprintNoPrivateKey(t *testing.T) {
	tmpDir := t.TempDir()
	cfgMgr := newStubConfigManager(t, tmpDir)
	_, pub32 := attachValidX25519Identity(t, cfgMgr)
	wantShortFP := transport.FormatShortPubKeyFingerprint(pub32)
	if len(wantShortFP) != 9 || wantShortFP[4] != '-' {
		t.Fatalf("unexpected short fingerprint format: %q", wantShortFP)
	}

	var out bytes.Buffer
	factory := DependencyFactory{
		NewConfig: func(_ string) (contracts.ConfigManager, error) {
			return cfgMgr, nil
		},
		Stdout: &out,
		Stderr: &out,
	}

	// 1. 顶层 `verdor identity` 文本输出。
	if err := RunCLI(context.Background(), []string{"identity"}, factory); err != nil {
		t.Fatalf("verdor identity: %v", err)
	}
	textOut := out.String()
	for _, want := range []string{
		"daemon_id: " + cfgMgr.identity.DaemonID,
		"hostname: " + cfgMgr.identity.Hostname,
		"static_public_key_hex: " + cfgMgr.identity.StaticPublicKeyHex,
		"pubkey_short_fingerprint: " + wantShortFP,
	} {
		if !strings.Contains(textOut, want) {
			t.Fatalf("verdor identity output missing %q:\n%s", want, textOut)
		}
	}
	if strings.Contains(textOut, cfgMgr.identity.StaticPrivateKeyHex) || strings.Contains(textOut, "private_key") {
		t.Fatalf("SECURITY VIOLATION: verdor identity leaked private key:\n%s", textOut)
	}

	// 2. 顶层 `verdor identity --json` 与 `verdor ctl identity --json` 一致性核验。
	for _, cmdArgs := range [][]string{
		{"identity", "--json"},
		{"ctl", "identity", "--json"},
	} {
		out.Reset()
		if err := RunCLI(context.Background(), cmdArgs, factory); err != nil {
			t.Fatalf("verdor %v: %v", cmdArgs, err)
		}
		rawJSON := out.String()
		if strings.Contains(rawJSON, cfgMgr.identity.StaticPrivateKeyHex) || strings.Contains(rawJSON, "private_key") {
			t.Fatalf("SECURITY VIOLATION: %v leaked private key:\n%s", cmdArgs, rawJSON)
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(rawJSON), &payload); err != nil {
			t.Fatalf("unmarshal %v json: %v", cmdArgs, err)
		}
		if payload["daemon_id"] != cfgMgr.identity.DaemonID ||
			payload["hostname"] != cfgMgr.identity.Hostname ||
			payload["static_public_key_hex"] != cfgMgr.identity.StaticPublicKeyHex ||
			payload["pubkey_short_fingerprint"] != wantShortFP {
			t.Fatalf("unexpected %v json payload: %+v", cmdArgs, payload)
		}
	}
}

// appTestNoiseConn 是仅供本测试使用的极简 Noise NK Initiator 封装。
type appTestNoiseConn struct {
	ws      *websocket.Conn
	ctx     context.Context
	cancel  context.CancelFunc
	sendCS  *noise.CipherState
	recvCS  *noise.CipherState
	readMu  sync.Mutex
	writeMu sync.Mutex
	readBuf []byte
}

func dialAppTestNoiseInitiator(ctx context.Context, ws *websocket.Conn, peerPub32 []byte) (*appTestNoiseConn, error) {
	ws.SetReadLimit(transport.NoiseWSReadLimitBytes)
	hs, err := noise.NewHandshakeState(noise.Config{
		CipherSuite: noise.NewCipherSuite(noise.DH25519, noise.CipherChaChaPoly, noise.HashSHA256),
		Random:      rand.Reader,
		Pattern:     noise.HandshakeNK,
		Initiator:   true,
		Prologue:    []byte(transport.NoiseRelayPrologue),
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
	return &appTestNoiseConn{
		ws:     ws,
		ctx:    cctx,
		cancel: cancel,
		sendCS: cs1,
		recvCS: cs2,
	}, nil
}

func (c *appTestNoiseConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	for len(c.readBuf) == 0 {
		typ, payload, err := c.ws.Read(c.ctx)
		if err != nil {
			return 0, err
		}
		if typ != websocket.MessageBinary {
			return 0, errors.New("non-binary")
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

func (c *appTestNoiseConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	total := 0
	for len(p) > 0 {
		n := len(p)
		if n > transport.NoiseMaxPlaintextBytes {
			n = transport.NoiseMaxPlaintextBytes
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

func (c *appTestNoiseConn) Close() error                       { c.cancel(); return c.ws.CloseNow() }
func (c *appTestNoiseConn) LocalAddr() net.Addr                { return &net.TCPAddr{} }
func (c *appTestNoiseConn) RemoteAddr() net.Addr               { return &net.TCPAddr{} }
func (c *appTestNoiseConn) SetDeadline(_ time.Time) error      { return nil }
func (c *appTestNoiseConn) SetReadDeadline(_ time.Time) error  { return nil }
func (c *appTestNoiseConn) SetWriteDeadline(_ time.Time) error { return nil }
