package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// Connect HTTP/1.1 PluginService v2 切片查询与看板状态路由测试
// ==============================

type connectStubPlugin struct{}

func (connectStubPlugin) GetView(context.Context, *pluginsdk.HostClient, *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	return &pluginv1.GetViewResponse{Document: &pluginv1.ViewDocument{ViewId: "main"}}, nil
}

func (connectStubPlugin) InvokeAction(context.Context, *pluginsdk.HostClient, *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	return &pluginv1.InvokeActionResponse{Ok: true}, nil
}

func (connectStubPlugin) QueryData(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.QueryDataRequest) (*pluginv1.QueryDataResponse, error) {
	return &pluginv1.QueryDataResponse{
		Etag:         `"connect-etag-251"`,
		PayloadJson:  `{"dataKey":"` + req.GetDataKey() + `"}`,
		StaleAfterMs: 15000,
	}, nil
}

func (connectStubPlugin) GetBoardStatus(context.Context, *pluginsdk.HostClient, *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	return &pluginv1.GetBoardStatusResponse{}, nil
}

func (connectStubPlugin) TrackBoardStatus(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.TrackBoardStatusRequest) (*pluginv1.TrackBoardStatusResponse, error) {
	it := &pluginv1.BoardStatusItem{
		Id:          req.GetTargetKey(),
		Label:       req.GetDisplayHint(),
		Lifecycle:   "active",
		TrackSource: req.GetSource(),
		OpenViewId:  "pr-251",
		OpenSheet:   true,
		Removable:   true,
	}
	return &pluginv1.TrackBoardStatusResponse{Ok: true, Item: it, Items: []*pluginv1.BoardStatusItem{it}}, nil
}

func (connectStubPlugin) UntrackBoardStatus(context.Context, *pluginsdk.HostClient, *pluginv1.UntrackBoardStatusRequest) (*pluginv1.UntrackBoardStatusResponse, error) {
	return &pluginv1.UntrackBoardStatusResponse{Ok: true}, nil
}

func TestConnectHTTP1PluginServiceV2DataAndBoardRoutes(t *testing.T) {
	broker := plugin.NewBroker(plugin.BrokerConfig{PluginDataDir: t.TempDir()})
	defer func() { _ = broker.Close() }()

	defaultOn := true
	m := &plugin.Manifest{
		SchemaVersion: 1,
		ID:            "verdor-connect-v2",
		DisplayName:   "Connect V2",
		Version:       "0.2.0",
		Runtime:       plugin.RuntimeConfig{Kind: "builtin", MinHostProtocol: 1},
		Builtin:       &plugin.BuiltinManifestConfig{Stage: plugin.BuiltinStageStable, DefaultEnabled: &defaultOn},
		Abilities: plugin.AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityUIRightSide, pluginsdk.AbilityUISDUI, pluginsdk.AbilityBoardStatus},
		},
		RightSide: &plugin.RightSideConfig{
			Register: true,
			Sheet:    &plugin.RightSideSheetConfig{Enabled: true, Policy: "sheet-on-select"},
		},
	}
	impl := connectStubPlugin{}
	if err := broker.RegisterBuiltin(plugin.BuiltinPluginEntry{
		Manifest: m,
		Server: pluginsdk.NewServer(pluginsdk.ServeConfig{
			PluginID:     m.ID,
			Version:      m.Version,
			Views:        impl,
			DataQueries:  impl,
			BoardStatus:  impl,
			BoardTracker: impl,
		}),
	}); err != nil {
		t.Fatalf("RegisterBuiltin: %v", err)
	}

	handler := NewConnectHTTP1Handler(Services{
		Plugin: daemon.NewPluginServerWithRuntime(nil, broker),
	})

	// 1. 确认三个新增 Unary 路由均已注册到 ConnectHTTP1Handler。
	procs := handler.UnaryProcedures()
	for _, want := range []string{
		corev1.PluginService_QueryPluginData_FullMethodName,
		corev1.PluginService_TrackPluginBoardStatus_FullMethodName,
		corev1.PluginService_UntrackPluginBoardStatus_FullMethodName,
	} {
		if !slices.Contains(procs, want) {
			t.Fatalf("expected Connect HTTP/1.1 unary route %q registered, got %v", want, procs)
		}
	}

	postJSON := func(procedure, body string) map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, procedure, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST %s status=%d body=%s", procedure, rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode %s json: %v (%s)", procedure, err, rec.Body.String())
		}
		return out
	}

	// 2. QueryPluginData 正常拉取与 KnownEtag 304 协商。
	qOut := postJSON(corev1.PluginService_QueryPluginData_FullMethodName,
		`{"pluginId":"verdor-connect-v2","dataKey":"pr:251:files"}`)
	if qOut["etag"] != `"connect-etag-251"` || !strings.Contains(qOut["payloadJson"].(string), "pr:251:files") {
		t.Fatalf("unexpected QueryPluginData JSON response: %v", qOut)
	}
	q304 := postJSON(corev1.PluginService_QueryPluginData_FullMethodName,
		`{"pluginId":"verdor-connect-v2","dataKey":"pr:251:files","knownEtag":"\"connect-etag-251\""}`)
	if q304["notModified"] != true {
		t.Fatalf("expected notModified=true on matching knownEtag, got %v", q304)
	}

	// 3. TrackPluginBoardStatus 与 UntrackPluginBoardStatus Connect JSON 往返。
	trackOut := postJSON(corev1.PluginService_TrackPluginBoardStatus_FullMethodName,
		`{"pluginId":"verdor-connect-v2","sessionId":"sess-web-1","targetKey":"pr-251","displayHint":"#251","source":"manual"}`)
	if trackOut["ok"] != true {
		t.Fatalf("unexpected TrackPluginBoardStatus JSON response: %v", trackOut)
	}
	untrackOut := postJSON(corev1.PluginService_UntrackPluginBoardStatus_FullMethodName,
		`{"pluginId":"verdor-connect-v2","sessionId":"sess-web-1","itemId":"pr-251"}`)
	if untrackOut["ok"] != true {
		t.Fatalf("unexpected UntrackPluginBoardStatus JSON response: %v", untrackOut)
	}
}
