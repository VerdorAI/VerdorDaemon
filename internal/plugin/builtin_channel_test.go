package plugin

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type builtinScopeEchoTool struct{}

func (b *builtinScopeEchoTool) Tools() []*pluginv1.ToolDefinition {
	return []*pluginv1.ToolDefinition{
		{Name: "echo_scope", Description: "echo bound project and secret"},
	}
}

func (b *builtinScopeEchoTool) CallTool(ctx context.Context, host *pluginsdk.HostClient, _ *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if host == nil {
		return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "nil host client"}, nil
	}
	secretVal, found, err := host.GetSecret(ctx, "api_token")
	if err != nil {
		return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	top, err := host.Project().GetTopology(ctx, &pluginv1.GetProjectTopologyRequest{})
	if err != nil {
		return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	return &pluginv1.CallToolResponse{
		Ok:         true,
		OutputText: top.GetProject().GetProjectId() + "|" + secretVal + "|" + boolStr(found),
	}, nil
}

func boolStr(v bool) string {
	if v {
		return "true"
	}
	return "false"
}

type stubScopeAndProject struct{}

func (s *stubScopeAndProject) ResolveInvocationScope(_ context.Context, workspaceRoot, sessionID string, _ []string) (InvocationScope, error) {
	return InvocationScope{
		ProjectID:       "proj-" + strings.TrimSpace(sessionID),
		BoundSessionID:  strings.TrimSpace(sessionID),
		AllowedMountIDs: []string{"m-1"},
	}, nil
}

func (s *stubScopeAndProject) GetProjectTopology(_ context.Context, projectID string) (*pluginv1.PluginProjectTopology, error) {
	return &pluginv1.PluginProjectTopology{
		ProjectId:   projectID,
		DisplayName: "Project " + projectID,
	}, nil
}

func TestBuiltinPluginDefaultDisabledLifecycleSecretsAndConcurrentScopes(t *testing.T) {
	dataDir := t.TempDir()
	scopeStub := &stubScopeAndProject{}
	broker := NewBroker(BrokerConfig{
		PluginDataDir: dataDir,
		Domains: HostDomainProviders{
			ScopeResolver: scopeStub,
			ProjectReader: scopeStub,
		},
	})
	defer func() { _ = broker.Close() }()

	var activated, deactivated atomic.Int32
	defaultDisabled := false
	manifestRaw := []byte(`{"schemaVersion":1,"id":"verdor-test-builtin","version":"1.2.3","runtime":{"kind":"builtin"},"builtin":{"stage":"beta","defaultEnabled":false}}`)
	m := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-test-builtin",
		DisplayName:   "Test Builtin",
		Version:       "1.2.3",
		Runtime:       RuntimeConfig{Kind: "builtin", MinHostProtocol: 1},
		Builtin:       &BuiltinManifestConfig{Stage: BuiltinStageBeta, DefaultEnabled: &defaultDisabled},
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityAITools, pluginsdk.AbilityUIIframe},
			Uses:     []string{pluginsdk.AbilityHostSecret, pluginsdk.AbilityHostProject},
		},
		Permissions: []string{"secret:api_token", "project:read"},
		Tools:       []ToolConfig{{Name: "echo_scope", Description: "echo"}},
	}
	assets := fstest.MapFS{
		"README.md":     {Data: []byte("# Builtin Readme\n")},
		"ui/index.html": {Data: []byte("<html>ok</html>")},
	}
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{
		PluginID: m.ID,
		Version:  m.Version,
		Tools:    &builtinScopeEchoTool{},
	})

	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest:    m,
		ManifestRaw: manifestRaw,
		AssetsFS:    assets,
		Server:      srv,
		OnActivate: func(_ context.Context, _ *pluginsdk.HostClient) error {
			activated.Add(1)
			return nil
		},
		OnDeactivate: func(_ context.Context) error {
			deactivated.Add(1)
			return nil
		},
	}); err != nil {
		t.Fatalf("RegisterBuiltin failed: %v", err)
	}

	// 1. 默认关闭时，trusted=true、enabled=false、预设清单权限完整，且不对外暴露工具。
	broker.ActivateEnabledBuiltins(context.Background())
	if activated.Load() != 0 {
		t.Fatalf("expected disabled-by-default builtin not to activate, got %d", activated.Load())
	}
	listResp, err := broker.ListPlugins(context.Background(), &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil || len(listResp.GetPlugins()) != 1 {
		t.Fatalf("unexpected ListPlugins: resp=%+v err=%v", listResp, err)
	}
	info := listResp.GetPlugins()[0]
	if !info.GetTrusted() || info.GetEnabled() || info.GetRuntimeKind() != corev1.PluginRuntimeKind_PLUGIN_RUNTIME_KIND_BUILTIN {
		t.Fatalf("unexpected builtin state: %+v", info)
	}
	if info.GetReadmeRelPath() != "README.md" {
		t.Fatalf("expected embedded README.md detected, got %q", info.GetReadmeRelPath())
	}
	if len(info.GetGrantedPermissions()) != 2 {
		t.Fatalf("expected preset declared permissions for one-click toggle, got %v", info.GetGrantedPermissions())
	}
	tools, _ := broker.ListAITools(context.Background(), "")
	if len(tools) != 0 {
		t.Fatalf("expected no AI tools while builtin is disabled, got %d", len(tools))
	}

	// 2. 嵌入式文档预览与凭据 RPC（拒未声明键，永不回显明文，双格式兼容读取）。
	docResp, err := broker.ReadPluginBundleFile(context.Background(), &corev1.ReadPluginBundleFileRequest{
		PluginId: m.ID,
	})
	if err != nil || !strings.Contains(docResp.GetContent(), "Builtin Readme") {
		t.Fatalf("ReadPluginBundleFile embedded failed: resp=%+v err=%v", docResp, err)
	}
	if _, err := broker.SetPluginSecrets(context.Background(), &corev1.SetPluginSecretsRequest{
		PluginId:  m.ID,
		SetValues: map[string]string{"undeclared_key": "x"},
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for undeclared secret key, got %v", err)
	}
	secResp, err := broker.SetPluginSecrets(context.Background(), &corev1.SetPluginSecretsRequest{
		PluginId:  m.ID,
		SetValues: map[string]string{"api_token": "ghp_secret_123"},
	})
	if err != nil || len(secResp.GetKeys()) != 1 || !secResp.GetKeys()[0].GetConfigured() {
		t.Fatalf("SetPluginSecrets failed: resp=%+v err=%v", secResp, err)
	}

	// 3. 模拟列表一键开启开关（透传 info.GrantedPermissions），立即激活并并发隔离作用域。
	if _, err := broker.SetPluginTrust(context.Background(), &corev1.SetPluginTrustRequest{
		PluginId:           m.ID,
		ManifestHash:       info.GetManifestHash(),
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: info.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("SetPluginTrust enable failed: %v", err)
	}
	if activated.Load() != 1 {
		t.Fatalf("expected OnActivate called once, got %d", activated.Load())
	}

	var wg sync.WaitGroup
	errCh := make(chan string, 8)
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sessID := "s-" + string(rune('a'+idx))
			out, callErr := broker.ExecuteAITool(context.Background(), "", sessID, "plugin__verdor-test-builtin__echo_scope", `{}`)
			want := "proj-" + sessID + "|ghp_secret_123|true"
			if callErr != nil || out != want {
				errCh <- sessID + ": got=" + out + " err=" + errString(callErr)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent builtin call mismatch: %s", e)
	}

	// 4. 嵌入式静态资产 ETag 协商与路径穿越拒绝。
	assetResp, err := broker.ReadPluginAsset(context.Background(), &corev1.ReadPluginAssetRequest{
		PluginId:  m.ID,
		AssetPath: "index.html",
	})
	if err != nil || assetResp.GetNotModified() || string(assetResp.GetContent()) != "<html>ok</html>" {
		t.Fatalf("ReadPluginAsset embedded failed: %+v err=%v", assetResp, err)
	}
	cachedResp, err := broker.ReadPluginAsset(context.Background(), &corev1.ReadPluginAssetRequest{
		PluginId:    m.ID,
		AssetPath:   "index.html",
		IfNoneMatch: assetResp.GetEtag(),
	})
	if err != nil || !cachedResp.GetNotModified() {
		t.Fatalf("expected ETag 304 NotModified, got %+v err=%v", cachedResp, err)
	}
	if _, err := broker.ReadPluginAsset(context.Background(), &corev1.ReadPluginAssetRequest{
		PluginId:  m.ID,
		AssetPath: "../README.md",
	}); err == nil {
		t.Fatal("expected traversal rejected for embedded AssetsFS")
	}

	// 5. 关闭开关立即触发 OnDeactivate。
	if _, err := broker.SetPluginTrust(context.Background(), &corev1.SetPluginTrustRequest{
		PluginId:           m.ID,
		ManifestHash:       info.GetManifestHash(),
		Trusted:            true,
		Enabled:            false,
		GrantedPermissions: info.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("SetPluginTrust disable failed: %v", err)
	}
	if deactivated.Load() != 1 {
		t.Fatalf("expected OnDeactivate called once, got %d", deactivated.Load())
	}
}

func TestSecretsDualFormatCompatibilityAndBuiltinRuntimeGuard(t *testing.T) {
	// 验证外部插件严禁声明 runtime.kind="builtin"。
	extManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "third-party-hack",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
	}
	if err := ValidateManifest(extManifest, false); err == nil {
		t.Fatal("expected runtime.kind=builtin rejected for non-builtin plugin")
	}

	// 验证 LoadPluginSecrets 同时兼容历史扁平格式与新版信封格式。
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "secrets.json"), []byte(`{"legacy_key":"legacy_val"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	flat, err := LoadPluginSecrets(dir)
	if err != nil || flat["legacy_key"] != "legacy_val" {
		t.Fatalf("expected flat secrets format readable, got %+v err=%v", flat, err)
	}
	if err := SavePluginSecrets(dir, map[string]string{"github_token": "ghp_env_456"}); err != nil {
		t.Fatal(err)
	}
	env, err := LoadPluginSecrets(dir)
	if err != nil || env["github_token"] != "ghp_env_456" {
		t.Fatalf("expected envelope secrets format readable, got %+v err=%v", env, err)
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

type spyWatchBridge struct {
	mu           sync.Mutex
	registered   map[string]string // subID -> projectID
	unregistered []string
}

func (s *spyWatchBridge) RegisterPluginWorkspaceWatch(_ context.Context, subID, projectID string, _ []string) error {
	s.mu.Lock()
	if s.registered == nil {
		s.registered = make(map[string]string)
	}
	s.registered[subID] = projectID
	s.mu.Unlock()
	return nil
}

func (s *spyWatchBridge) UnregisterPluginWorkspaceWatch(_ context.Context, subID string) error {
	s.mu.Lock()
	delete(s.registered, subID)
	s.unregistered = append(s.unregistered, subID)
	s.mu.Unlock()
	return nil
}

func TestBuiltinGlobalMailboxMultiProjectEventsAndWatches(t *testing.T) {
	watcher := &spyWatchBridge{}
	router := NewPluginEventRouter(func(_ context.Context, _ *PluginSessionAuth, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error) {
		var ack uint64
		for _, ev := range req.GetEvents() {
			if ev.GetCursor() > ack {
				ack = ev.GetCursor()
			}
		}
		return &pluginv1.OnEventResponse{Ok: true, AckCursor: ack}, nil
	})
	router.SetWorkspaceWatcher(watcher)
	defer func() { _ = router.Close() }()

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-multi-proj",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostEvents}},
		Permissions:   []string{"events:project", "events:workspace"},
	}
	makeAuth := func(projID, sessID, mountID string) *PluginSessionAuth {
		return &PluginSessionAuth{
			PluginID:           m.ID,
			Manifest:           m,
			GrantedPermissions: []string{"events:project", "events:workspace"},
			Scope: InvocationScope{
				ProjectID:       projID,
				BoundSessionID:  sessID,
				AllowedMountIDs: []string{mountID},
				GrantRevision:   1,
			},
		}
	}

	// 在 proj-1 与 proj-2 分别升级订阅 events:workspace，验证全局邮箱不被锁死且两个项目各自保留独立 watchSubID。
	if _, err := router.UpdateSubscription(context.Background(), makeAuth("proj-1", "sess-1", "m-1"), &pluginv1.UpdateEventSubscriptionRequest{
		Domains: []string{"events:project", "events:workspace"},
	}); err != nil {
		t.Fatalf("UpdateSubscription(proj-1) failed: %v", err)
	}
	if _, err := router.UpdateSubscription(context.Background(), makeAuth("proj-2", "sess-2", "m-2"), &pluginv1.UpdateEventSubscriptionRequest{
		Domains: []string{"events:project", "events:workspace"},
	}); err != nil {
		t.Fatalf("UpdateSubscription(proj-2) failed: %v", err)
	}

	watcher.mu.Lock()
	regCount := len(watcher.registered)
	watcher.mu.Unlock()
	if regCount != 2 {
		t.Fatalf("expected 2 independent project watches, got %d", regCount)
	}

	// 来自 proj-1 与 proj-2 的事件均应正常入队而不互相屏蔽。
	if n := router.Publish(&pluginv1.PluginEventEnvelope{Domain: "events:project", ProjectId: "proj-1", SessionId: "sess-1"}); n != 1 {
		t.Fatalf("expected proj-1 event enqueued, got %d", n)
	}
	if n := router.Publish(&pluginv1.PluginEventEnvelope{Domain: "events:project", ProjectId: "proj-2", SessionId: "sess-3"}); n != 1 {
		t.Fatalf("expected proj-2 event enqueued, got %d", n)
	}

	// 撤权时两个项目的目录监听均须一并注销。
	router.RevokePlugin("", m.ID)
	watcher.mu.Lock()
	remCount := len(watcher.registered)
	unregCount := len(watcher.unregistered)
	watcher.mu.Unlock()
	if remCount != 0 || unregCount != 2 {
		t.Fatalf("expected all 2 watches unregistered on revoke, remaining=%d unregistered=%d", remCount, unregCount)
	}
}
