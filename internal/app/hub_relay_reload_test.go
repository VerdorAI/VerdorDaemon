package app

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
