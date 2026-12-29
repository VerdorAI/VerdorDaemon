package plugins_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	builtinplugins "github.com/VerdorAI/VerdorDaemon/plugins"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func newGitHubConformanceHTTPTestServer(t *testing.T) (*httptest.Server, *http.Client) {
	t.Helper()
	var prETagHits atomic.Int32
	mux := http.NewServeMux()

	mux.HandleFunc("/graphql", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"message":"Requires authentication"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"repository":{"pullRequest":{
			"number":251,"title":"Builtin GitHub Plugin PR","body":"gql pr body","state":"OPEN","isDraft":false,"merged":false,
			"url":"https://github.com/VerdorAI/VerdorDaemon/pull/251","updatedAt":"2026-12-25T10:00:00Z",
			"additions":42,"deletions":3,"changedFiles":1,"reviewDecision":"APPROVED",
			"headRefName":"feat/42-plugins","headRefOid":"951e094","baseRefName":"main","baseRefOid":"000111",
			"author":{"login":"xiao_lfeng"},
			"labels":{"nodes":[{"name":"v2","color":"8e3562"}]},
			"comments":{"nodes":[{"databaseId":101,"body":"LGTM","createdAt":"2026-12-25T10:01:00Z","author":{"login":"alice"}}]},
			"reviewThreads":{"nodes":[]},
			"commits":{"nodes":[{"commit":{"statusCheckRollup":{"contexts":{"nodes":[
				{"__typename":"CheckRun","name":"go test","status":"COMPLETED","conclusion":"SUCCESS","detailsUrl":"https://ci/1"}
			]}}}}]}
		}}}}`))
	})
	mux.HandleFunc("/login/device/code", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"device_code":"dev_e2e_1","user_code":"VERD-2026","verification_uri":"https://github.com/login/device","expires_in":60,"interval":1}`))
	})
	mux.HandleFunc("/login/oauth/access_token", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"gho_e2e_device_tok","token_type":"bearer","scope":"repo,read:user"}`))
	})
	mux.HandleFunc("/user", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-OAuth-Scopes", "repo, read:user")
		_, _ = w.Write([]byte(`{"login":"xiao_lfeng","name":"Xiao Lfeng"}`))
	})
	mux.HandleFunc("/repos/VerdorAI/VerdorDaemon/pulls/251/files", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"filename":"plugins/registry.go","status":"modified","additions":42,"deletions":3,"changes":45,"patch":"@@ -1,2 +1,3 @@\n package plugins\n+// v2"}]`))
	})
	mux.HandleFunc("/repos/VerdorAI/VerdorDaemon/pulls/251/comments", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":501,"path":"plugins/registry.go","line":2,"html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/251#discussion_r501"}`))
			return
		}
		_, _ = w.Write([]byte(`[]`))
	})
	mux.HandleFunc("/repos/VerdorAI/VerdorDaemon/pulls/251", func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Accept"), "diff") {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("diff --git a/plugins/registry.go b/plugins/registry.go\n--- a/plugins/registry.go\n+++ b/plugins/registry.go\n@@ -1 +1,2 @@\n package plugins\n+// v2\n"))
			return
		}
		if r.Header.Get("If-None-Match") == `"pr-251-etag"` {
			prETagHits.Add(1)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"pr-251-etag"`)
		_, _ = w.Write([]byte(`{"number":251,"title":"Builtin GitHub Plugin PR","body":"rest body","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/251","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/42-plugins","sha":"951e094"},"base":{"ref":"main"},"additions":42,"deletions":3}`))
	})
	mux.HandleFunc("/repos/VerdorAI/VerdorDaemon/pulls", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"number":251,"title":"Builtin GitHub Plugin PR","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/251","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/42-plugins","sha":"951e094"},"base":{"ref":"main"}}]`))
	})
	mux.HandleFunc("/repos/VerdorAI/VerdorDaemon/issues", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"number":12,"title":"Add builtin plugins","state":"open","user":{"login":"xiao_lfeng"}}]`))
	})
	mux.HandleFunc("/repos/VerdorAI/VerdorDaemon/commits/951e094/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"total_count":1,"check_runs":[{"name":"go test","status":"completed","conclusion":"success"}]}`))
	})

	ts := httptest.NewServer(mux)
	targetURL, _ := url.Parse(ts.URL)
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			cloned := req.Clone(req.Context())
			cloned.URL.Scheme = targetURL.Scheme
			cloned.URL.Host = targetURL.Host
			cloned.Host = targetURL.Host
			resp, err := ts.Client().Transport.RoundTrip(cloned)
			if resp != nil {
				resp.Request = req
			}
			return resp, err
		}),
	}
	return ts, client
}

// TestOpenPluginAPIConformance 串联真实 plugin.Broker、HostCallbackHub、httptest GitHub 桩、
// 内置 verdor-github v2、内置标杆 verdor-pet（覆盖 ui.window@v1 + host.window@v1）与测试探针，
// 端到端核验 spec/0005 与 design/0091/0097 登记的全部 28 项开放 Ability 与 61 个 HostCallbackService 全 Unary RPC（永久无 EraseArtifact）。
func TestOpenPluginAPIConformance(t *testing.T) {
	ctx := context.Background()
	domains := &stubConformanceDomains{}
	artifactFacade := newStubConformanceArtifactFacade()
	notices := &spyNoticePublisher{}
	dataDir := t.TempDir()

	if got := len(plugin.KnownOpenAbilities); got != 28 {
		t.Fatalf("expected 28 KnownOpenAbilities per spec/0005 & design/0091, got %d", got)
	}
	if got := len(plugin.HostSupportedAbilities); got != 28 {
		t.Fatalf("expected 28 HostSupportedAbilities per spec/0005 & design/0091, got %d", got)
	}
	if got := len(pluginv1.HostCallbackService_ServiceDesc.Methods); got != 61 {
		t.Fatalf("expected 61 open HostCallbackService RPCs (all Unary), got %d", got)
	}
	if got := len(pluginv1.HostCallbackService_ServiceDesc.Streams); got != 0 {
		t.Fatalf("HostCallbackService must remain strictly Unary (0 streams), got %d", got)
	}
	for _, m := range pluginv1.HostCallbackService_ServiceDesc.Methods {
		if strings.Contains(strings.ToLower(m.MethodName), "erase") {
			t.Fatalf("forbidden irreversible erase RPC %q found on HostCallbackService", m.MethodName)
		}
	}

	ts, httpClient := newGitHubConformanceHTTPTestServer(t)
	defer ts.Close()

	broker := plugin.NewBroker(plugin.BrokerConfig{
		PluginDataDir: dataDir,
		Notices:       notices,
		PromptSink:    &stubPromptSink{},
		Domains: plugin.HostDomainProviders{
			ScopeResolver:    domains,
			SessionReader:    domains,
			ProjectReader:    domains,
			WorkspaceReader:  domains,
			GitReader:        domains,
			UsageReader:      domains,
			CatalogReader:    domains,
			SessionDelivery:  domains,
			WorkspaceWriter:  domains,
			GitWriter:        domains,
			WorkspaceWatcher: domains,
			Artifacts:        artifactFacade,
		},
		CallbackOptions: []plugin.HostCallbackOption{
			plugin.WithCallbackHTTPClientForTest(httpClient),
			plugin.WithCallbackAllowPrivateForTest(),
		},
	})
	defer func() { _ = broker.Close() }()

	covered := make(map[string]bool)
	for _, spec := range builtinplugins.BuiltinSpecs() {
		var m plugin.Manifest
		if err := json.Unmarshal(spec.ManifestRaw, &m); err != nil {
			t.Fatalf("unmarshal %s manifest: %v", spec.ID, err)
		}
		for _, ab := range m.Abilities.Provides {
			covered[ab] = true
		}
		for _, ab := range m.Abilities.Uses {
			covered[ab] = true
		}
		if err := broker.RegisterBuiltin(plugin.BuiltinPluginEntry{
			Manifest:     &m,
			ManifestRaw:  spec.ManifestRaw,
			AssetsFS:     spec.AssetsFS,
			Server:       spec.Server,
			OnActivate:   spec.OnActivate,
			OnDeactivate: spec.OnDeactivate,
		}); err != nil {
			t.Fatalf("register %s: %v", spec.ID, err)
		}
	}
	registerConformanceProbe(t, broker)

	listAll, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins failed: %v", err)
	}
	var (
		ghInfo  *corev1.PluginInfo
		petInfo *corev1.PluginInfo
	)
	for _, p := range listAll.GetPlugins() {
		for _, ab := range p.GetAbilitiesProvides() {
			covered[ab] = true
		}
		for _, ab := range p.GetAbilitiesUses() {
			covered[ab] = true
		}
		switch p.GetPluginId() {
		case "verdor-github":
			ghInfo = p
		case "verdor-pet":
			petInfo = p
		}
	}
	for ab := range plugin.KnownOpenAbilities {
		if !covered[ab] {
			t.Fatalf("open ability %q is NOT covered by conformance suite", ab)
		}
	}
	if ghInfo == nil || !ghInfo.GetTrusted() || ghInfo.GetEnabled() || !ghInfo.GetSupportsBoardTracking() ||
		ghInfo.GetRightSide().GetChromeMode() != "edge" || !ghInfo.GetRightSide().GetKeepAlive() {
		t.Fatalf("unexpected verdor-github v2 PluginInfo: %+v", ghInfo)
	}

	// 1. 启用 verdor-github（匿名态验证 REST 回退 -> Device Flow 启动与取消 -> host.auth@v1 save_manual_pat 0600 落盘升级至 GraphQL）。
	t.Setenv("VERDOR_GITHUB_OAUTH_CLIENT_ID", "Iv1.e2e_conformance_client")
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "verdor-github",
		ManifestHash:       ghInfo.GetManifestHash(),
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: ghInfo.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("enable verdor-github failed: %v", err)
	}
	if anonOut, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__verdor-github__get_pull_request", `{"number":251}`); err != nil || !strings.Contains(anonOut, `"via_graphql":false`) {
		t.Fatalf("expected anonymous REST fallback, got out=%q err=%v", anonOut, err)
	}
	devStart, err := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId: "verdor-github", SessionId: "sess-1", ViewId: "main", ActionId: "start_device_auth",
	})
	if err != nil || !devStart.GetOk() || !strings.Contains(devStart.GetUpdatedDocument().GetRoot().String(), "VERD-2026") {
		t.Fatalf("expected httptest device_auth_card with VERD-2026, got %+v err=%v", devStart, err)
	}
	_, _ = broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId: "verdor-github", SessionId: "sess-1", ViewId: "main", ActionId: "cancel_device_auth",
	})
	savePatAct, err := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId:    "verdor-github",
		SessionId:   "sess-1",
		ViewId:      "main",
		ActionId:    "save_manual_pat",
		PayloadJson: `{"token":"ghp_conformance_123"}`,
	})
	if err != nil || !savePatAct.GetOk() {
		t.Fatalf("save_manual_pat via host.auth@v1 failed: %+v err=%v", savePatAct, err)
	}
	accSt, err := os.Lstat(filepath.Join(dataDir, "verdor-github", "auth_accounts.json"))
	if err != nil || accSt.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 auth_accounts.json, got st=%+v err=%v", accSt, err)
	}
	if gqlOut, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__verdor-github__get_pull_request", `{"number":251}`); err != nil || !strings.Contains(gqlOut, `"via_graphql":true`) {
		t.Fatalf("expected GraphQL bundle after auth, got out=%q err=%v", gqlOut, err)
	}

	// 2. 验证 QueryPluginData（ETag 304 + 本地 host.git@v1 优先）、两栏视图、ui:navigate、看板双向登记、Slash(4) 与 Mention。
	q1, err := broker.QueryPluginData(ctx, &corev1.QueryPluginDataRequest{PluginId: "verdor-github", SessionId: "sess-1", DataKey: "pr:251:files"})
	if err != nil || !strings.Contains(q1.GetPayloadJson(), "plugins/registry.go") {
		t.Fatalf("QueryPluginData(pr:251:files) failed: %+v err=%v", q1, err)
	}
	q304, err := broker.QueryPluginData(ctx, &corev1.QueryPluginDataRequest{PluginId: "verdor-github", SessionId: "sess-1", DataKey: "pr:251:files", KnownEtag: q1.GetEtag()})
	if err != nil || !q304.GetNotModified() {
		t.Fatalf("expected QueryPluginData NotModified=true, got %+v err=%v", q304, err)
	}
	qCommit, err := broker.QueryPluginData(ctx, &corev1.QueryPluginDataRequest{PluginId: "verdor-github", SessionId: "sess-1", DataKey: "commit:HEAD:files"})
	if err != nil || !strings.Contains(qCommit.GetPayloadJson(), `"source":"local_git"`) {
		t.Fatalf("QueryPluginData(commit:HEAD:files) local git failed: %+v err=%v", qCommit, err)
	}
	railView, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{PluginId: "verdor-github", SessionId: "sess-1", ViewId: "pr-VerdorAI/VerdorDaemon#251:rail", Slot: "compact"})
	if err != nil || railView.GetDocument().GetChromeMode() != "edge" {
		t.Fatalf("GetPluginView(:rail) failed: %+v err=%v", railView, err)
	}
	navAct, err := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId: "verdor-github", SessionId: "sess-1", ViewId: "pr-VerdorAI/VerdorDaemon#251",
		ActionId: "open_workspace_file", PayloadJson: `{"mountId":"m-1","relativePath":"plugins/registry.go","line":10}`,
	})
	if err != nil || navAct.GetNavigateTarget().GetMountId() != "m-1" {
		t.Fatalf("ui:navigate positive check failed: %+v err=%v", navAct, err)
	}
	if _, badNavErr := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId: "verdor-github", SessionId: "sess-1", ViewId: "main",
		ActionId: "open_workspace_file", PayloadJson: `{"mountId":"m-outside","relativePath":"a.go"}`,
	}); badNavErr == nil {
		t.Fatal("expected out-of-scope ui:navigate mount rejected")
	}

	bsAuto, err := broker.ListPluginBoardStatus(ctx, &corev1.ListPluginBoardStatusRequest{SessionId: "sess-1"})
	if err != nil || len(bsAuto.GetItems()) != 1 || bsAuto.GetItems()[0].GetTrackSource() != "mcp" {
		t.Fatalf("expected 1 MCP auto-tracked board item in sess-1, got %+v err=%v", bsAuto, err)
	}
	pinResp, err := broker.TrackPluginBoardStatus(ctx, &corev1.TrackPluginBoardStatusRequest{
		PluginId: "verdor-github", SessionId: "sess-1", CanonicalUrl: "https://github.com/VerdorAI/VerdorDaemon/pull/251", Source: "manual",
	})
	if err != nil || !pinResp.GetOk() || pinResp.GetItem().GetTrackSource() != "manual" {
		t.Fatalf("TrackPluginBoardStatus(manual) failed: %+v err=%v", pinResp, err)
	}
	unpinResp, err := broker.UntrackPluginBoardStatus(ctx, &corev1.UntrackPluginBoardStatusRequest{
		PluginId: "verdor-github", SessionId: "sess-1", ItemId: pinResp.GetItem().GetId(),
	})
	if err != nil || !unpinResp.GetOk() || len(unpinResp.GetItems()) != 0 {
		t.Fatalf("UntrackPluginBoardStatus failed: %+v err=%v", unpinResp, err)
	}
	if lcResp, matched, err := broker.ResolveLinkCard(ctx, &corev1.PreviewLinkRequest{Url: "https://github.com/VerdorAI/VerdorDaemon/pull/251"}); err != nil || !matched || !lcResp.GetCard().GetOpenSheet() {
		t.Fatalf("ResolveLinkCard v2 failed: matched=%v resp=%+v err=%v", matched, lcResp, err)
	}
	if scResp, err := broker.ListPluginSlashCommands(ctx, &corev1.ListPluginSlashCommandsRequest{SessionId: "sess-1"}); err != nil || len(scResp.GetCommands()) != 4 {
		t.Fatalf("expected 4 verdor-github slash commands, got %+v err=%v", scResp, err)
	}
	if mResp, err := broker.CompletePluginMention(ctx, &corev1.CompletePluginMentionRequest{SessionId: "sess-1", Query: "951e094"}); err != nil || len(mResp.GetCandidates()) == 0 {
		t.Fatalf("CompletePluginMention failed: %+v err=%v", mResp, err)
	}
	if cmResp, err := broker.SuggestPluginCommitMessage(ctx, &corev1.SuggestPluginCommitMessageRequest{PluginId: "verdor-github", ProjectId: "proj-1", MountId: "m-1"}); err != nil || !cmResp.GetOk() {
		t.Fatalf("SuggestPluginCommitMessage failed: %+v err=%v", cmResp, err)
	}

	// 3. 验证内置标杆插件 verdor-pet 的双形态独立窗口蓝图、分片资产读取与 host.window@v1 全部 4 个 RPC。
	runPetConformanceAssertions(t, ctx, broker, petInfo, notices)

	// 4. 验证探针剩余开放 Ability、产物类型回调、refs/verdor/* 拦截、跨作用域隔离与关闭即时撤权。
	runConformanceProbeAssertions(t, ctx, broker, ghInfo)
	_ = contracts.ReasonPluginGitRefForbidden
	_ = pluginsdk.ProtocolVersion
}
