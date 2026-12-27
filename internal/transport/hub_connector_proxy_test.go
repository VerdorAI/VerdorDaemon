package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/coder/websocket"
)

func TestHubConnector_OnNetworkProxyChangedWakesBackoffAndRedials(t *testing.T) {
	var connCount atomic.Int32
	connectedCh := make(chan int32, 8)
	var failFirst atomic.Bool
	failFirst.Store(true)

	hubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != HubDaemonControlWSPath {
			http.NotFound(w, r)
			return
		}
		if failFirst.Load() {
			http.Error(w, "temporary unavailable", http.StatusServiceUnavailable)
			return
		}
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.CloseNow() }()

		// 读取 register_control 并回复 register_ack。
		if _, _, err := ws.Read(r.Context()); err != nil {
			return
		}
		n := connCount.Add(1)
		ack, _ := json.Marshal(hubRegisterAckFrame{
			Type:                 hubFrameRegisterAck,
			ConnGen:              uint64(n),
			HeartbeatIntervalSec: 30,
		})
		if err := ws.Write(r.Context(), websocket.MessageText, ack); err != nil {
			return
		}
		select {
		case connectedCh <- n:
		default:
		}
		for {
			if _, _, err := ws.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	defer hubSrv.Close()

	ident, _, _ := generateTestX25519Identity(t, "daemon-proxy-test", "test-host")
	ln := NewHubVirtualListener()
	defer func() { _ = ln.Close() }()

	// 设置较长初始退避（10s），验证 OnNetworkProxyChanged 能立即唤醒退避并平滑重拨。
	conn, err := NewHubConnector(HubConnectorConfig{
		Endpoint: hubSrv.URL,
		IdentityProvider: func(context.Context) (*contracts.HostIdentity, error) {
			return ident, nil
		},
		TokenProvider: func(context.Context) (string, error) {
			return "vhub_test_token", nil
		},
		Listener:       ln,
		InitialBackoff: 10 * time.Second,
		MaxBackoff:     30 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHubConnector: %v", err)
	}
	if err := conn.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = conn.Stop(context.Background()) }()

	// 等待首轮 503 进入长退避后恢复服务端，并立即调用 OnNetworkProxyChanged 唤醒。
	time.Sleep(100 * time.Millisecond)
	failFirst.Store(false)
	if woke := conn.OnNetworkProxyChanged(context.Background()); !woke {
		t.Fatal("expected OnNetworkProxyChanged to wake backoff")
	}

	select {
	case n := <-connectedCh:
		if n != 1 {
			t.Fatalf("expected first connection gen=1, got %d", n)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for hub connector to wake from backoff and connect")
	}

	// 已连接态再次触发 OnNetworkProxyChanged：应平滑断开旧连接并立即重连（gen=2）。
	if woke := conn.OnNetworkProxyChanged(context.Background()); !woke {
		t.Fatal("expected OnNetworkProxyChanged to trigger redial while connected")
	}
	select {
	case n := <-connectedCh:
		if n != 2 {
			t.Fatalf("expected redial connection gen=2, got %d", n)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for hub connector smooth redial")
	}
}

func TestHubConnector_ProxyRouteFingerprintSkipsUnchangedBypass(t *testing.T) {
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer proxySrv.Close()
	pu, _ := url.Parse(proxySrv.URL)
	pPort, _ := strconv.Atoi(pu.Port())

	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeDirect,
	}, nil)
	defer func() { _ = mgr.Close() }()

	// 回环端点无论切换至何种 manual 代理，始终命中锁定回环绕过，因此路由指纹保持不变。
	before := effectiveHubRouteFingerprint(mgr.Snapshot(), "ws://127.0.0.1:9999"+HubDaemonControlWSPath)
	mgr.Reload(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(pPort),
		},
	}, nil)
	afterLoopback := effectiveHubRouteFingerprint(mgr.Snapshot(), "ws://127.0.0.1:9999"+HubDaemonControlWSPath)
	if before != afterLoopback {
		t.Fatalf("loopback hub route should remain direct across proxy changes: %q vs %q", before, afterLoopback)
	}

	// 公网 Hub 端点从 direct 切到 manual 代理时，路由指纹必然发生变化。
	pubDirect := effectiveHubRouteFingerprint(netproxy.ResolveConfigSnapshot(1, &contracts.NetworkProxyConfig{Mode: contracts.ProxyModeDirect}, nil, netproxy.DetectedSystemProxy{}), "wss://hub.verdor.dev"+HubDaemonControlWSPath)
	pubManual := effectiveHubRouteFingerprint(mgr.Snapshot(), "wss://hub.verdor.dev"+HubDaemonControlWSPath)
	if pubDirect == pubManual {
		t.Fatalf("expected public hub route fingerprint to change from direct to manual: %q", pubManual)
	}
}

func TestHubConnector_ProxiedPlainWS403RetriesInsteadOfRevoked(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxyHits.Add(1)
		w.Header().Set("Via", "1.1 corp-squid")
		http.Error(w, "plain websocket upgrade denied by corporate proxy", http.StatusForbidden)
	}))
	defer proxySrv.Close()

	pu, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}
	pPort, _ := strconv.Atoi(pu.Port())
	bypassPriv := false
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(pPort),
		},
		BypassPrivateRanges: &bypassPriv,
	}, nil)
	defer func() { _ = mgr.Close() }()

	ident, _, _ := generateTestX25519Identity(t, "daemon-ws403-test", "test-host")
	ln := NewHubVirtualListener()
	defer func() { _ = ln.Close() }()

	var sawRevoked atomic.Bool
	conn, err := NewHubConnector(HubConnectorConfig{
		Endpoint: "http://hub.corp.example",
		IdentityProvider: func(context.Context) (*contracts.HostIdentity, error) {
			return ident, nil
		},
		TokenProvider: func(context.Context) (string, error) {
			return "vhub_test_token", nil
		},
		Listener:       ln,
		NetworkProxy:   mgr,
		InitialBackoff: 40 * time.Millisecond,
		MaxBackoff:     80 * time.Millisecond,
		OnStateChange: func(state HubConnectorState, _ string) {
			if state == HubStateRevoked {
				sawRevoked.Store(true)
			}
		},
	})
	if err != nil {
		t.Fatalf("NewHubConnector: %v", err)
	}
	if err := conn.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = conn.Stop(context.Background()) }()

	// 等待至少 2 次重试命中代理，证明收到明文 ws:// 代理 403 后走退避重连且绝不误入 HubStateRevoked。
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if proxyHits.Load() >= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if proxyHits.Load() < 2 {
		t.Fatalf("expected connector to retry after proxied ws:// 403, hits=%d state=%s", proxyHits.Load(), conn.State())
	}
	if sawRevoked.Load() || conn.State() == HubStateRevoked {
		t.Fatalf("proxied plain ws:// 403 must NOT enter HubStateRevoked (state=%s)", conn.State())
	}
}
