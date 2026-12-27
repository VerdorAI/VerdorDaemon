package platformai

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	bws "github.com/bamboo-services/bamboo-messages/pkg/ws"
)

func TestBuildBambooClientWithHTTPClient_RoutesThroughProxy(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello-proxied\"},\"finish_reason\":null}]}\n\n"))
		_, _ = w.Write([]byte("data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer proxySrv.Close()

	u, _ := url.Parse(proxySrv.URL)
	port, _ := strconv.Atoi(u.Port())
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(port),
		},
	}, nil)
	defer func() { _ = mgr.Close() }()

	client, err := BuildBambooClientWithHTTPClient(ResolvedModelTarget{
		ProviderID: "openai",
		ModelID:    "gpt-4o-mini",
		Provider: contracts.ModelProviderConfig{
			API:     "openai-completions",
			BaseURL: "http://llm.example.com/v1",
		},
		Auth: &contracts.ModelProviderAuthConfig{Type: "api_key", Key: "sk-test"},
	}, mgr.HTTPClient(netproxy.ProfileHarness, 0))
	if err != nil {
		t.Fatalf("BuildBambooClientWithHTTPClient failed: %v", err)
	}

	res, err := invokeStream(
		context.Background(),
		client,
		[]bamboo.BambooMessage{bamboo.NewUserMessage("hi")},
		"",
		&bamboo.RequestConfig{Model: "gpt-4o-mini", MaxTokens: 32},
	)
	if err != nil {
		t.Fatalf("invokeStream via proxy failed: %v", err)
	}
	if proxyHits.Load() != 1 || strings.TrimSpace(res.text) != "hello-proxied" {
		t.Fatalf("expected proxied stream response, hits=%d text=%q", proxyHits.Load(), res.text)
	}
}

func TestRunner_SetNetworkProxyInjectsHTTPClient(t *testing.T) {
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeDirect,
	}, nil)
	defer func() { _ = mgr.Close() }()

	var captured *http.Client
	r := NewRunner(nil).WithClientBuilder(func(target ResolvedModelTarget) (bamboo.BambooClient, error) {
		captured = target.HTTPClient
		return nil, nil
	})
	r.SetNetworkProxy(mgr)

	if _, err := r.buildClient(ResolvedModelTarget{ProviderID: "p", ModelID: "m"}); err != nil {
		t.Fatalf("buildClient failed: %v", err)
	}
	if captured == nil {
		t.Fatal("expected Runner.SetNetworkProxy to inject HTTPClient into ResolvedModelTarget")
	}

	r.SetNetworkProxy(nil)
	if _, err := r.buildClient(ResolvedModelTarget{ProviderID: "p", ModelID: "m"}); err != nil {
		t.Fatalf("buildClient after nil reset failed: %v", err)
	}
	if captured != nil {
		t.Fatal("expected nil HTTPClient after SetNetworkProxy(nil)")
	}
}

func TestConfigProviderProbe_RoutesThroughNetworkProxy(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		if r.URL.Hostname() != "api.provider.example.com" || r.Header.Get("Authorization") != "Bearer sk-probe-123" {
			http.Error(w, "bad request", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"demo-model-1","context_length":128000}]}`))
	}))
	defer proxySrv.Close()

	u, _ := url.Parse(proxySrv.URL)
	port, _ := strconv.Atoi(u.Port())
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(port),
		},
	}, nil)
	defer func() { _ = mgr.Close() }()

	prov := contracts.ModelProviderConfig{
		API:     config.APIOpenAICompletions,
		BaseURL: "http://api.provider.example.com/v1",
	}
	auth := &contracts.ModelProviderAuthConfig{Type: "api_key", Key: "sk-probe-123"}

	tester := config.NewProviderConnectionTester(mgr)
	msg, err := tester(context.Background(), prov, auth, "")
	if err != nil || !strings.Contains(msg, "1 models") {
		t.Fatalf("NewProviderConnectionTester via proxy failed: msg=%q err=%v", msg, err)
	}

	res, err := config.FetchProviderModelsFromUpstreamWithProxy(context.Background(), "demo", prov, auth, nil, mgr)
	if err != nil || !res.OK || len(res.Models) != 1 || res.Models[0].GetId() != "demo-model-1" {
		t.Fatalf("FetchProviderModelsFromUpstreamWithProxy failed: res=%+v err=%v", res, err)
	}

	config.SetDefaultProviderProbeProxy(mgr)
	t.Cleanup(func() { config.SetDefaultProviderProbeProxy(nil) })
	resDefault, err := config.FetchProviderModelsFromUpstream(context.Background(), "demo", prov, auth, nil)
	if err != nil || !resDefault.OK {
		t.Fatalf("FetchProviderModelsFromUpstream with default proxy failed: res=%+v err=%v", resDefault, err)
	}
	if proxyHits.Load() != 3 {
		t.Fatalf("expected 3 proxied probe hits, got %d", proxyHits.Load())
	}
}

func TestBuildBambooClientWithHTTPClient_OpenAIResponsesWebSocketUsesDynamicTransportProxy(t *testing.T) {
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := bws.Upgrade(w, r)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
		for _, frame := range []string{
			`{"type":"response.created","response":{"id":"resp_dyn_ws_1"}}`,
			`{"type":"response.output_text.delta","delta":"ws-via-dynamic-proxy"}`,
			`{"type":"response.completed","response":{"id":"resp_dyn_ws_1","status":"completed"}}`,
		} {
			if err := conn.WriteText([]byte(frame)); err != nil {
				return
			}
		}
	}))
	defer wsSrv.Close()

	var connectHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "connect required", http.StatusMethodNotAllowed)
			return
		}
		connectHits.Add(1)
		up, err := net.DialTimeout("tcp", wsSrv.Listener.Addr().String(), 2*time.Second)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			_ = up.Close()
			return
		}
		cli, bufRW, err := hj.Hijack()
		if err != nil {
			_ = up.Close()
			return
		}
		_, _ = cli.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
		var reader io.Reader = cli
		if bufRW != nil && bufRW.Reader.Buffered() > 0 {
			reader = io.MultiReader(bufRW.Reader, cli)
		}
		go func() {
			_, _ = io.Copy(up, reader)
			_ = up.Close()
		}()
		go func() {
			_, _ = io.Copy(cli, up)
			_ = cli.Close()
		}()
	}))
	defer proxySrv.Close()

	u, _ := url.Parse(proxySrv.URL)
	port, _ := strconv.Atoi(u.Port())
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(port),
		},
	}, nil)
	defer func() { _ = mgr.Close() }()

	client, err := BuildBambooClientWithHTTPClient(ResolvedModelTarget{
		ProviderID: "openai",
		ModelID:    "gpt-5",
		Provider: contracts.ModelProviderConfig{
			API:     "openai-responses",
			BaseURL: "ws://unreachable-openai.invalid:80/v1",
		},
		Auth: &contracts.ModelProviderAuthConfig{Type: "api_key", Key: "sk-test"},
	}, mgr.HTTPClient(netproxy.ProfileHarness, 0))
	if err != nil {
		t.Fatalf("BuildBambooClientWithHTTPClient failed: %v", err)
	}

	res, err := invokeStream(
		context.Background(),
		client,
		[]bamboo.BambooMessage{bamboo.NewUserMessage("hi")},
		"",
		&bamboo.RequestConfig{Model: "gpt-5", MaxTokens: 32},
	)
	if err != nil {
		t.Fatalf("invokeStream via Responses WebSocket + DynamicTransport failed: %v", err)
	}
	if connectHits.Load() != 1 || strings.TrimSpace(res.text) != "ws-via-dynamic-proxy" {
		t.Fatalf("expected Responses WS routed through DynamicTransport proxy, hits=%d text=%q", connectHits.Load(), res.text)
	}
}
