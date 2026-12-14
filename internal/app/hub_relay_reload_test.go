package app

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
	"github.com/coder/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestRuntimeDynamicSetHubRelayConfigStartAndStop(t *testing.T) {
	t.Parallel()

	ctrlReady := make(chan struct{}, 1)
	ctrlDisconnected := make(chan struct{}, 1)
	mockHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != transport.HubDaemonControlWSPath {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer vhub_dynamic_token_001" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() {
			_ = ws.CloseNow()
			select {
			case ctrlDisconnected <- struct{}{}:
			default:
			}
		}()
		if _, _, err := ws.Read(r.Context()); err != nil {
			return
		}
		ack, _ := json.Marshal(map[string]any{
			"type":                   "register_ack",
			"conn_gen":               1,
			"heartbeat_interval_sec": 20,
		})
		_ = ws.Write(r.Context(), websocket.MessageText, ack)
		select {
		case ctrlReady <- struct{}{}:
		default:
		}
		for {
			if _, _, err := ws.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	defer mockHub.Close()

	cfgMgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	sockDir, err := os.MkdirTemp("", "vhd-")
	if err != nil {
		t.Fatalf("MkdirTemp sockDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	// 使用简短 SocketPath 防止 macOS 100 字节 UDS 路径长度限制。
	if _, err := cfgMgr.UpdateSettings(context.Background(), contracts.SettingsPatch{
		SocketPath: new(filepath.Join(sockDir, "d.sock")),
	}); err != nil {
		t.Fatalf("UpdateSettings SocketPath: %v", err)
	}

	rt, err := NewRuntime(RuntimeDeps{
		Config:                   cfgMgr,
		Harnesses:                &stubHarnessProvider{},
		DaemonVersion:            "0.2.1-dynamic-hub",
		DisableModelCatalogFetch: true,
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	rtCtx, rtCancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- rt.Run(rtCtx) }()

	select {
	case <-rt.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("Runtime.Ready timeout")
	}
	defer func() {
		rtCancel()
		_ = rt.Shutdown()
		if runErr := <-errCh; runErr != nil {
			t.Errorf("Runtime.Run shutdown error: %v", runErr)
		}
	}()

	conn, err := grpc.NewClient(
		"unix://"+rt.SocketPath(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient UDS: %v", err)
	}
	defer func() { _ = conn.Close() }()

	cfgClient := corev1.NewConfigServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. 初始尚未配置 VerdorHub。
	initial, err := cfgClient.GetHubRelayStatus(ctx, &corev1.GetHubRelayStatusRequest{})
	if err != nil {
		t.Fatalf("initial GetHubRelayStatus: %v", err)
	}
	if initial.GetConfigured() || initial.GetState() != "stopped" {
		t.Fatalf("expected initial stopped unconfigured state, got %+v", initial)
	}

	// 2. 通过 SetHubRelayConfig 热注入端点与长期 vhub_ 令牌，无需重启即外拨上线。
	setResp, err := cfgClient.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: mockHub.URL,
		RelayToken:  "vhub_dynamic_token_001",
	})
	if err != nil {
		t.Fatalf("SetHubRelayConfig: %v", err)
	}
	if !setResp.GetStatus().GetConfigured() || setResp.GetStatus().GetTokenPrefix() != "vhub_dynamic_…" {
		t.Fatalf("unexpected SetHubRelayConfig status: %+v", setResp.GetStatus())
	}

	select {
	case <-ctrlReady:
	case <-time.After(5 * time.Second):
		t.Fatal("HubConnector failed to connect after dynamic SetHubRelayConfig")
	}

	// 轮询状态变为 connected。
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := cfgClient.GetHubRelayStatus(ctx, &corev1.GetHubRelayStatusRequest{})
		if cur.GetState() == "connected" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cur, err := cfgClient.GetHubRelayStatus(ctx, &corev1.GetHubRelayStatusRequest{})
	if err != nil || cur.GetState() != "connected" {
		t.Fatalf("expected connected state, got %+v (err=%v)", cur, err)
	}

	// 3. clear=true 立即停机断连。
	clrResp, err := cfgClient.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{Clear: true})
	if err != nil {
		t.Fatalf("SetHubRelayConfig(clear): %v", err)
	}
	if clrResp.GetStatus().GetConfigured() || clrResp.GetStatus().GetState() != "stopped" {
		t.Fatalf("expected cleared stopped state, got %+v", clrResp.GetStatus())
	}

	select {
	case <-ctrlDisconnected:
	case <-time.After(5 * time.Second):
		t.Fatal("HubConnector control WS did not disconnect after clear")
	}
}

type mockControllableHub struct {
	server      *httptest.Server
	connects    atomic.Int32
	disconnects atomic.Int32
	mu          sync.Mutex
	expectedTok string
	activeWS    *websocket.Conn
}

func newMockControllableHub(initialTok string) *mockControllableHub {
	m := &mockControllableHub{expectedTok: initialTok}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != transport.HubDaemonControlWSPath {
			http.NotFound(w, r)
			return
		}
		m.mu.Lock()
		want := "Bearer " + m.expectedTok
		m.mu.Unlock()
		if r.Header.Get("Authorization") != want {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		m.mu.Lock()
		m.activeWS = ws
		m.mu.Unlock()
		defer func() {
			m.mu.Lock()
			if m.activeWS == ws {
				m.activeWS = nil
			}
			m.mu.Unlock()
			_ = ws.CloseNow()
			m.disconnects.Add(1)
		}()

		if _, _, err := ws.Read(r.Context()); err != nil {
			return
		}
		ack, _ := json.Marshal(map[string]any{
			"type":                   "register_ack",
			"conn_gen":               m.connects.Add(1),
			"heartbeat_interval_sec": 20,
		})
		if err := ws.Write(r.Context(), websocket.MessageText, ack); err != nil {
			return
		}
		for {
			if _, _, err := ws.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	return m
}

func (m *mockControllableHub) setExpectedToken(tok string) {
	m.mu.Lock()
	m.expectedTok = tok
	m.mu.Unlock()
}

func (m *mockControllableHub) sendRevoke(reason string) error {
	m.mu.Lock()
	ws := m.activeWS
	m.mu.Unlock()
	if ws == nil {
		return nil
	}
	frame, _ := json.Marshal(map[string]any{
		"type":   "revoke_notice",
		"reason": reason,
	})
	return ws.Write(context.Background(), websocket.MessageText, frame)
}

func (m *mockControllableHub) close() {
	m.server.Close()
}

func waitHubEndpointState(t *testing.T, client corev1.ConfigServiceClient, endpoint, wantState string) *corev1.GetHubRelayStatusResponse {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var last *corev1.GetHubRelayStatusResponse
	for time.Now().Before(deadline) {
		resp, err := client.GetHubRelayStatus(context.Background(), &corev1.GetHubRelayStatusRequest{})
		if err == nil {
			last = resp
			for _, h := range resp.GetHubs() {
				if h.GetHubEndpoint() == endpoint && h.GetState() == wantState {
					return resp
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for hub %s state=%s, last=%+v", endpoint, wantState, last)
	return nil
}

func TestRuntimeMultiHubZeroJitterRevokeRecoveryAndSingleClear(t *testing.T) {
	t.Parallel()

	hubA := newMockControllableHub("vhub_hub_a_token_001")
	defer hubA.close()
	hubB := newMockControllableHub("vhub_hub_b_token_001")
	defer hubB.close()

	cfgMgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	sockDir, err := os.MkdirTemp("", "vmhub-")
	if err != nil {
		t.Fatalf("MkdirTemp sockDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	if _, err := cfgMgr.UpdateSettings(context.Background(), contracts.SettingsPatch{
		SocketPath: new(filepath.Join(sockDir, "d.sock")),
	}); err != nil {
		t.Fatalf("UpdateSettings SocketPath: %v", err)
	}

	rt, err := NewRuntime(RuntimeDeps{
		Config:                   cfgMgr,
		Harnesses:                &stubHarnessProvider{},
		DaemonVersion:            "0.2.2-multi-hub",
		DisableModelCatalogFetch: true,
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	rtCtx, rtCancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- rt.Run(rtCtx) }()
	select {
	case <-rt.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("Runtime.Ready timeout")
	}

	shutdownOnce := false
	shutdownRuntime := func() {
		if shutdownOnce {
			return
		}
		shutdownOnce = true
		rtCancel()
		if sErr := rt.Shutdown(); sErr != nil {
			t.Errorf("Runtime.Shutdown error: %v", sErr)
		}
		if runErr := <-errCh; runErr != nil {
			t.Errorf("Runtime.Run error: %v", runErr)
		}
	}
	defer shutdownRuntime()

	conn, err := grpc.NewClient(
		"unix://"+rt.SocketPath(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient UDS: %v", err)
	}
	defer func() { _ = conn.Close() }()

	cfgClient := corev1.NewConfigServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. 先接入 Hub A。
	if _, err := cfgClient.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: hubA.server.URL,
		RelayToken:  "vhub_hub_a_token_001",
	}); err != nil {
		t.Fatalf("SetHubRelayConfig hubA: %v", err)
	}
	waitHubEndpointState(t, cfgClient, hubA.server.URL, "connected")

	// 2. 新增 Hub B：Hub A 必须保持 connected 不中断（零抖动）。
	if _, err := cfgClient.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: hubB.server.URL,
		RelayToken:  "vhub_hub_b_token_001",
	}); err != nil {
		t.Fatalf("SetHubRelayConfig hubB: %v", err)
	}
	stBoth := waitHubEndpointState(t, cfgClient, hubB.server.URL, "connected")
	if len(stBoth.GetHubs()) != 2 {
		t.Fatalf("expected 2 hubs connected, got %+v", stBoth.GetHubs())
	}
	if hubA.connects.Load() != 1 || hubA.disconnects.Load() != 0 {
		t.Fatalf("hubA should remain connected without jitter: connects=%d disconnects=%d", hubA.connects.Load(), hubA.disconnects.Load())
	}

	// 3. Hub A 被吊销进入 revoked，随后仅替换 Hub A 凭据恢复 connected，全程不中断 Hub B。
	if err := hubA.sendRevoke("token_revoked"); err != nil {
		t.Fatalf("hubA sendRevoke: %v", err)
	}
	waitHubEndpointState(t, cfgClient, hubA.server.URL, "revoked")
	if hubB.disconnects.Load() != 0 {
		t.Fatalf("hubB should stay connected when hubA is revoked, disconnects=%d", hubB.disconnects.Load())
	}

	hubA.setExpectedToken("vhub_hub_a_token_002")
	if _, err := cfgClient.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: hubA.server.URL,
		RelayToken:  "vhub_hub_a_token_002",
	}); err != nil {
		t.Fatalf("rebind hubA token: %v", err)
	}
	waitHubEndpointState(t, cfgClient, hubA.server.URL, "connected")
	if hubA.connects.Load() != 2 || hubB.connects.Load() != 1 || hubB.disconnects.Load() != 0 {
		t.Fatalf("unexpected connection counters after hubA recovery: hubA=(%d,%d) hubB=(%d,%d)",
			hubA.connects.Load(), hubA.disconnects.Load(), hubB.connects.Load(), hubB.disconnects.Load())
	}

	// 4. 单点移除 Hub A 后 Hub A 停止，Hub B 仍保持 connected。
	clrA, err := cfgClient.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: hubA.server.URL,
		Clear:       true,
	})
	if err != nil {
		t.Fatalf("single clear hubA: %v", err)
	}
	if len(clrA.GetStatus().GetHubs()) != 1 || clrA.GetStatus().GetHubs()[0].GetHubEndpoint() != hubB.server.URL {
		t.Fatalf("expected only hubB left after clearing hubA, got %+v", clrA.GetStatus().GetHubs())
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && hubA.disconnects.Load() < 2 {
		time.Sleep(20 * time.Millisecond)
	}
	if hubA.disconnects.Load() < 2 {
		t.Fatalf("expected hubA WS closed after single clear, disconnects=%d", hubA.disconnects.Load())
	}
	if hubB.disconnects.Load() != 0 {
		t.Fatalf("hubB should remain connected after hubA single clear, disconnects=%d", hubB.disconnects.Load())
	}

	// 5. Stop()/Shutdown 清理全部剩余连接器无泄漏（等待模拟服务端异步读循环观察到 TCP 关闭）。
	shutdownRuntime()
	stopDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(stopDeadline) && hubB.disconnects.Load() < 1 {
		time.Sleep(20 * time.Millisecond)
	}
	if hubB.disconnects.Load() != 1 {
		t.Fatalf("expected hubB disconnected cleanly on Stop, disconnects=%d", hubB.disconnects.Load())
	}
	if states := rt.hubCtrl.HubRelayStates(); len(states) != 0 {
		t.Fatalf("expected empty hubCtrl states after Stop, got %+v", states)
	}
}
