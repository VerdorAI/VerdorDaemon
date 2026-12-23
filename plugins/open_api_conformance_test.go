package plugins_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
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

func newStubGitHubHTTPClient() *http.Client {
	return &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			u := r.URL.String()
			var body string
			switch {
			case strings.Contains(u, "/pulls/251"):
				body = `{"number":251,"title":"Builtin GitHub Plugin PR","body":"body","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/251","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/42-plugins","sha":"951e094"},"base":{"ref":"main"},"additions":42,"deletions":3}`
			case strings.Contains(u, "/pulls?"):
				body = `[{"number":251,"title":"Builtin GitHub Plugin PR","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/251","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/42-plugins","sha":"951e094"},"base":{"ref":"main"}}]`
			case strings.Contains(u, "/issues?"):
				body = `[{"number":12,"title":"Add builtin plugins","state":"open","user":{"login":"xiao_lfeng"}}]`
			case strings.Contains(u, "/check-runs"):
				body = `{"total_count":1,"check_runs":[{"name":"go test","status":"completed","conclusion":"success"}]}`
			default:
				body = `{"message":"Not Found"}`
			}
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		}),
	}
}

// TestOpenPluginAPIConformance 串联真实 plugin.Broker、HostCallbackHub、PluginEventRouter、
// PluginActionApprovalBroker、内置 verdor-github（覆盖 17 项开放 Ability）与测试探针（覆盖剩余 8 项，
// 含 artifact.type@v1 与 host.artifact@v1），端到端核验 spec/0005 登记的全部 25 项开放插件 API
// 与 49 个 HostCallbackService 开放 Unary RPC（39 项既有 + 10 项 host.artifact@v1，严禁暴露 EraseArtifact）。
func TestOpenPluginAPIConformance(t *testing.T) {
	ctx := context.Background()
	domains := &stubConformanceDomains{}
	artifactFacade := newStubConformanceArtifactFacade()
	notices := &spyNoticePublisher{}

	// 0. 核验开放 Ability 注册表（25 项）与 HostCallbackService RPC 数量（49 个全 Unary：39 项既有 + 10 项 host.artifact@v1，永久无 EraseArtifact）。
	if got := len(plugin.KnownOpenAbilities); got != 25 {
		t.Fatalf("expected 25 KnownOpenAbilities per spec/0005, got %d", got)
	}
	if got := len(plugin.HostSupportedAbilities); got != 25 {
		t.Fatalf("expected 25 HostSupportedAbilities per spec/0005, got %d", got)
	}
	if got := len(pluginv1.HostCallbackService_ServiceDesc.Methods); got != 49 {
		t.Fatalf("expected 49 open HostCallbackService RPCs (all Unary), got %d", got)
	}
	if got := len(pluginv1.HostCallbackService_ServiceDesc.Streams); got != 0 {
		t.Fatalf("HostCallbackService must remain strictly Unary (0 streams), got %d", got)
	}
	for _, m := range pluginv1.HostCallbackService_ServiceDesc.Methods {
		if strings.Contains(strings.ToLower(m.MethodName), "erase") {
			t.Fatalf("forbidden irreversible erase RPC %q found on HostCallbackService", m.MethodName)
		}
	}

	broker := plugin.NewBroker(plugin.BrokerConfig{
		PluginDataDir: t.TempDir(),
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
			plugin.WithCallbackHTTPClientForTest(newStubGitHubHTTPClient()),
			plugin.WithCallbackAllowPrivateForTest(),
		},
	})
	defer func() { _ = broker.Close() }()

	// 注册全部生产内置插件（verdor-github）与测试探针，并确认 25 项开放 Ability 全覆盖。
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
			Manifest:        &m,
			ManifestRaw:     spec.ManifestRaw,
			AssetsFS:        spec.AssetsFS,
			Server:          spec.Server,
			DefaultDisabled: !spec.DefaultEnabled,
			OnActivate:      spec.OnActivate,
			OnDeactivate:    spec.OnDeactivate,
		}); err != nil {
			t.Fatalf("register %s: %v", spec.ID, err)
		}
	}
	registerConformanceProbe(t, broker)

	listAll, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins failed: %v", err)
	}
	var ghInfo *corev1.PluginInfo
	for _, p := range listAll.GetPlugins() {
		for _, ab := range p.GetAbilitiesProvides() {
			covered[ab] = true
		}
		for _, ab := range p.GetAbilitiesUses() {
			covered[ab] = true
		}
		if p.GetPluginId() == "verdor-github" {
			ghInfo = p
		}
	}
	for ab := range plugin.KnownOpenAbilities {
		if !covered[ab] {
			t.Fatalf("open ability %q is NOT covered by conformance suite", ab)
		}
	}
	if ghInfo == nil || !ghInfo.GetTrusted() || ghInfo.GetEnabled() {
		t.Fatalf("expected verdor-github trusted=true enabled=false by default, got %+v", ghInfo)
	}

	// 1. 写入 GitHub 凭据并一键开启 verdor-github。
	if _, err := broker.SetPluginSecrets(ctx, &corev1.SetPluginSecretsRequest{
		PluginId:  "verdor-github",
		SetValues: map[string]string{"github_token": "ghp_conformance_123"},
	}); err != nil {
		t.Fatalf("SetPluginSecrets failed: %v", err)
	}
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "verdor-github",
		ManifestHash:       ghInfo.GetManifestHash(),
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: ghInfo.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("enable verdor-github failed: %v", err)
	}

	// 2. 端到端验证 verdor-github 17 项开放 Ability。
	if out, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__verdor-github__get_pull_request", `{"number":251}`); err != nil || !strings.Contains(out, "Builtin GitHub Plugin PR") {
		t.Fatalf("verdor-github CallTool failed: out=%q err=%v", out, err)
	}
	if viewResp, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{PluginId: "verdor-github", SessionId: "sess-1"}); err != nil || viewResp.GetDocument() == nil {
		t.Fatalf("verdor-github GetPluginView failed: %+v err=%v", viewResp, err)
	}
	if lcResp, matched, err := broker.ResolveLinkCard(ctx, &corev1.PreviewLinkRequest{Url: "https://github.com/VerdorAI/VerdorDaemon/pull/251"}); err != nil || !matched || !lcResp.GetOk() {
		t.Fatalf("verdor-github ResolveLinkCard failed: matched=%v resp=%+v err=%v", matched, lcResp, err)
	}
	if lcFiles, matched, err := broker.ResolveLinkCard(ctx, &corev1.PreviewLinkRequest{Url: "http://github.com/VerdorAI/VerdorDaemon/pull/251/files"}); err != nil || !matched || !lcFiles.GetOk() {
		t.Fatalf("verdor-github ResolveLinkCard(/files + http) failed: matched=%v resp=%+v err=%v", matched, lcFiles, err)
	}
	if bsResp, err := broker.ListPluginBoardStatus(ctx, &corev1.ListPluginBoardStatusRequest{}); err != nil || len(bsResp.GetItems()) == 0 {
		t.Fatalf("verdor-github ListPluginBoardStatus failed: %+v err=%v", bsResp, err)
	}
	if scResp, err := broker.ListPluginSlashCommands(ctx, &corev1.ListPluginSlashCommandsRequest{SessionId: "sess-1"}); err != nil || len(scResp.GetCommands()) != 3 {
		t.Fatalf("verdor-github ListPluginSlashCommands failed: %+v err=%v", scResp, err)
	}
	if mResp, err := broker.CompletePluginMention(ctx, &corev1.CompletePluginMentionRequest{SessionId: "sess-1", Query: "251"}); err != nil || len(mResp.GetCandidates()) == 0 {
		t.Fatalf("verdor-github CompletePluginMention failed: %+v err=%v", mResp, err)
	}
	if cmResp, err := broker.SuggestPluginCommitMessage(ctx, &corev1.SuggestPluginCommitMessageRequest{PluginId: "verdor-github", ProjectId: "proj-1", MountId: "m-1"}); err != nil || !cmResp.GetOk() {
		t.Fatalf("verdor-github SuggestPluginCommitMessage failed: %+v err=%v", cmResp, err)
	}

	// 3. 端到端验证探针补齐的剩余 8 项开放 Ability（iframe / tui_canvas / session / delivery / usage / catalog / host.artifact@v1 / artifact.type@v1）。
	assetResp, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{PluginId: "verdor-conformance-probe", AssetPath: "index.html"})
	if err != nil || !strings.Contains(string(assetResp.GetContent()), "iframe-ok") {
		t.Fatalf("ui.iframe@v1 embedded read failed: %+v err=%v", assetResp, err)
	}
	tuiResp, err := broker.RenderPluginTui(ctx, &corev1.RenderPluginTuiRequest{PluginId: "verdor-conformance-probe", Cols: 80, Rows: 24})
	if err != nil || !strings.Contains(tuiResp.GetAnsiFrame(), "Verdor TUI Probe Frame") {
		t.Fatalf("ui.tui_canvas@v1 failed: %+v err=%v", tuiResp, err)
	}
	probeOut, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__verdor-conformance-probe__exercise_remaining", `{}`)
	if err != nil {
		t.Fatalf("conformance probe exercise_remaining failed: %v", err)
	}
	var approvals struct {
		ProposalID   string `json:"proposal_id"`
		EditApproval string `json:"edit_approval"`
		GitApproval  string `json:"git_approval"`
		ArtifactID   string `json:"artifact_id"`
	}
	if err := json.Unmarshal([]byte(probeOut), &approvals); err != nil {
		t.Fatalf("unmarshal probe approvals: %v", err)
	}
	for _, aid := range []string{approvals.EditApproval, approvals.GitApproval} {
		if _, err := broker.ResolvePluginApproval(ctx, &corev1.ResolvePluginApprovalRequest{ApprovalId: aid, Approve: true}); err != nil {
			t.Fatalf("ResolvePluginApproval(%s) failed: %v", aid, err)
		}
	}
	if appliedOut, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__verdor-conformance-probe__apply_approved", probeOut); err != nil || appliedOut != "applied" {
		t.Fatalf("apply_approved failed: out=%q err=%v", appliedOut, err)
	}

	// 4. 端到端验证 artifact.type@v1 注册表与 5 项插件回调（List/Guidance/Validate/Diff/Migrate/Export）。
	types := broker.ListPluginArtifactTypes(ctx, "")
	if len(types) != 1 || types[0].GetTypeName() != "probe-diagram" || types[0].GetViewerKind() != "sdui" {
		t.Fatalf("expected 1 probe-diagram artifact type, got %+v", types)
	}
	guidanceResp, err := broker.GetPluginArtifactTypeGuidance(ctx, "probe-diagram", "syntax", "", "zh-CN")
	if err != nil || !strings.Contains(guidanceResp.GetGuidanceMarkdown(), "Dynamic Guidance") || !strings.Contains(guidanceResp.GetReferenceMarkdown(), "graph TD") {
		t.Fatalf("GetPluginArtifactTypeGuidance failed: resp=%+v err=%v", guidanceResp, err)
	}
	valRes, err := broker.ValidatePluginArtifact(ctx, "verdor-conformance-probe", "probe-diagram", 1, []contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd"}}, "zh-CN")
	if err != nil || !valRes.Valid {
		t.Fatalf("ValidatePluginArtifact failed: res=%+v err=%v", valRes, err)
	}
	diffEntries, err := broker.DiffPluginArtifact(ctx, "verdor-conformance-probe", "probe-diagram", 1, 1,
		[]contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd"}},
		[]contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd"}}, "zh-CN")
	if err != nil || len(diffEntries) != 1 || diffEntries[0].GetChangeKind() != corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_MODIFIED {
		t.Fatalf("DiffPluginArtifact failed: entries=%+v err=%v", diffEntries, err)
	}
	migrated, newFmt, outFiles, err := broker.MigratePluginArtifact(ctx, "verdor-conformance-probe", "probe-diagram", 1, 2,
		[]contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd"}}, "zh-CN")
	if err != nil || !migrated || newFmt != 2 || len(outFiles) != 1 {
		t.Fatalf("MigratePluginArtifact failed: migrated=%v fmt=%d files=%+v err=%v", migrated, newFmt, outFiles, err)
	}
	expRes, err := broker.ExportPluginArtifact(ctx, "verdor-conformance-probe", approvals.ArtifactID, 2, "probe-diagram", 1, "svg",
		[]contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd"}}, "zh-CN")
	if err != nil || expRes.BlobSHA256 == "" || expRes.MimeType != "image/svg+xml" || expRes.SuggestedFilename != "diagram.svg" {
		t.Fatalf("ExportPluginArtifact failed: res=%+v err=%v", expRes, err)
	}

	// 5. 跨作用域隔离断言（session + artifact + cross-artifact blob probing 全部 SCOPE_MISMATCH）与关闭即时撤权断言。
	scopeOut, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__verdor-conformance-probe__cross_scope_probe", `{}`)
	if err != nil || !strings.Contains(scopeOut, "session=PLUGIN_ERROR_CODE_SCOPE_MISMATCH") ||
		!strings.Contains(scopeOut, "artifact=PLUGIN_ERROR_CODE_SCOPE_MISMATCH") ||
		!strings.Contains(scopeOut, "blob=PLUGIN_ERROR_CODE_SCOPE_MISMATCH") {
		t.Fatalf("expected SCOPE_MISMATCH on cross-scope session/artifact/blob probes, got out=%q err=%v", scopeOut, err)
	}
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "verdor-github",
		ManifestHash:       ghInfo.GetManifestHash(),
		Trusted:            true,
		Enabled:            false,
		GrantedPermissions: ghInfo.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("disable verdor-github failed: %v", err)
	}
	if _, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__verdor-github__get_pull_request", `{"number":251}`); err == nil {
		t.Fatal("expected disabled verdor-github tool call rejected")
	}
	_ = pluginsdk.ProtocolVersion
}
