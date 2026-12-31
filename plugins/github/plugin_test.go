package github

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
)

type mockMountSpec struct {
	mountID    string
	alias      string
	remoteHost string
	remoteSlug string
	branch     string
	headSHA    string
	sortOrder  uint32
}

type mockHostClient struct {
	pluginv1.HostCallbackServiceClient

	mu                 sync.Mutex
	token              string
	accountMeta        *pluginv1.PluginAuthAccountMeta
	settings           map[string]string
	remoteHost         string
	remoteSlug         string
	branch             string
	headSHA            string
	mounts             []mockMountSpec
	localCommits       []*pluginv1.PluginGitCommitSummary
	localCommitDetails map[string]*pluginv1.GetGitCommitDetailResponse
	localCommitDiffs   map[string]string
	compareResp        *pluginv1.CompareGitRefsResponse
	httpHandler        func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse
	uiEffects          []*pluginv1.EmitUiEffectRequest
	progressReports    []*pluginv1.ReportToolProgressRequest
	subscribed         []string
	prTemplate         string
	loggedEvents       []string
}

func (m *mockHostClient) HttpFetch(_ context.Context, in *pluginv1.HttpFetchRequest, _ ...grpc.CallOption) (*pluginv1.HttpFetchResponse, error) {
	m.mu.Lock()
	h := m.httpHandler
	m.mu.Unlock()
	if h != nil {
		return h(in), nil
	}
	return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound, Body: []byte(`{"message":"Not Found"}`)}, nil
}

func (m *mockHostClient) GetSecret(_ context.Context, in *pluginv1.GetSecretRequest, _ ...grpc.CallOption) (*pluginv1.GetSecretResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if in.GetKey() == "github_token" && m.token != "" {
		return &pluginv1.GetSecretResponse{Found: true, Value: m.token}, nil
	}
	return &pluginv1.GetSecretResponse{Found: false}, nil
}

func (m *mockHostClient) GetAuthAccount(_ context.Context, in *pluginv1.GetAuthAccountRequest, _ ...grpc.CallOption) (*pluginv1.GetAuthAccountResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if in.GetSecretKey() != "github_token" || m.token == "" {
		if in.GetSecretKey() == "github_token" && m.accountMeta != nil && m.accountMeta.GetAuthMethod() == "gh_cli_available" {
			return &pluginv1.GetAuthAccountResponse{Configured: false, Account: m.accountMeta}, nil
		}
		return &pluginv1.GetAuthAccountResponse{Configured: false}, nil
	}
	meta := m.accountMeta
	if meta == nil {
		meta = &pluginv1.PluginAuthAccountMeta{Provider: "github", Host: "github.com", AuthMethod: "pat"}
	}
	return &pluginv1.GetAuthAccountResponse{Configured: true, Account: meta}, nil
}

func (m *mockHostClient) SaveAuthAccount(_ context.Context, in *pluginv1.SaveAuthAccountRequest, _ ...grpc.CallOption) (*pluginv1.SaveAuthAccountResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if in.GetSecretKey() == "github_token" {
		m.token = in.GetSecretValue()
		m.accountMeta = in.GetAccount()
	}
	return &pluginv1.SaveAuthAccountResponse{Ok: true, Account: in.GetAccount()}, nil
}

func (m *mockHostClient) ClearAuthAccount(_ context.Context, in *pluginv1.ClearAuthAccountRequest, _ ...grpc.CallOption) (*pluginv1.ClearAuthAccountResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if in.GetSecretKey() == "github_token" {
		m.token = ""
		m.accountMeta = nil
	}
	return &pluginv1.ClearAuthAccountResponse{Ok: true}, nil
}

func (m *mockHostClient) GetSetting(_ context.Context, in *pluginv1.GetSettingRequest, _ ...grpc.CallOption) (*pluginv1.GetSettingResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if val, ok := m.settings[in.GetKey()]; ok {
		return &pluginv1.GetSettingResponse{Found: true, ValueJson: val}, nil
	}
	return &pluginv1.GetSettingResponse{Found: false}, nil
}

func (m *mockHostClient) SetSetting(_ context.Context, in *pluginv1.SetSettingRequest, _ ...grpc.CallOption) (*pluginv1.SetSettingResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.settings == nil {
		m.settings = make(map[string]string)
	}
	m.settings[in.GetKey()] = in.GetValueJson()
	return &pluginv1.SetSettingResponse{Ok: true, Revision: 1}, nil
}

func (m *mockHostClient) DeleteSetting(_ context.Context, in *pluginv1.DeleteSettingRequest, _ ...grpc.CallOption) (*pluginv1.DeleteSettingResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.settings, in.GetKey())
	return &pluginv1.DeleteSettingResponse{Ok: true}, nil
}

func (m *mockHostClient) EmitPluginLog(_ context.Context, in *pluginv1.EmitPluginLogRequest, _ ...grpc.CallOption) (*pluginv1.EmitPluginLogResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.loggedEvents = append(m.loggedEvents, in.GetMessage())
	return &pluginv1.EmitPluginLogResponse{Ok: true}, nil
}

func (m *mockHostClient) EmitUiEffect(_ context.Context, in *pluginv1.EmitUiEffectRequest, _ ...grpc.CallOption) (*pluginv1.EmitUiEffectResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.uiEffects = append(m.uiEffects, in)
	return &pluginv1.EmitUiEffectResponse{Ok: true}, nil
}

func (m *mockHostClient) GetSessionContext(_ context.Context, _ *pluginv1.GetSessionContextRequest, _ ...grpc.CallOption) (*pluginv1.GetSessionContextResponse, error) {
	return &pluginv1.GetSessionContextResponse{
		Context: &pluginv1.PluginSessionContext{SessionId: "sess-1", ProjectId: "proj-1"},
	}, nil
}

func (m *mockHostClient) GetProjectTopology(_ context.Context, _ *pluginv1.GetProjectTopologyRequest, _ ...grpc.CallOption) (*pluginv1.GetProjectTopologyResponse, error) {
	m.mu.Lock()
	mounts := append([]mockMountSpec(nil), m.mounts...)
	branch := m.branch
	m.mu.Unlock()
	if len(mounts) > 0 {
		out := make([]*pluginv1.PluginProjectMount, 0, len(mounts))
		for _, mt := range mounts {
			out = append(out, &pluginv1.PluginProjectMount{
				MountId: mt.mountID, MountAlias: mt.alias, Status: "attached", ActiveBranch: mt.branch, SortOrder: mt.sortOrder,
			})
		}
		return &pluginv1.GetProjectTopologyResponse{Project: &pluginv1.PluginProjectTopology{ProjectId: "proj-1", Mounts: out}}, nil
	}
	return &pluginv1.GetProjectTopologyResponse{
		Project: &pluginv1.PluginProjectTopology{
			ProjectId: "proj-1",
			Mounts:    []*pluginv1.PluginProjectMount{{MountId: "m-1", MountAlias: "billing-service", Status: "attached", ActiveBranch: branch}},
		},
	}, nil
}

func (m *mockHostClient) GetGitSummary(_ context.Context, in *pluginv1.GetGitSummaryRequest, _ ...grpc.CallOption) (*pluginv1.GetGitSummaryResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, mt := range m.mounts {
		if in.GetMountId() == "" || in.GetMountId() == mt.mountID {
			return &pluginv1.GetGitSummaryResponse{
				Summary: &pluginv1.PluginGitSummary{
					MountId: mt.mountID, MountAlias: mt.alias, IsGitRepo: true,
					Branch: mt.branch, HeadSha: mt.headSHA, RemoteHost: mt.remoteHost, RemoteSlug: mt.remoteSlug,
				},
			}, nil
		}
	}
	return &pluginv1.GetGitSummaryResponse{
		Summary: &pluginv1.PluginGitSummary{
			MountId: "m-1", MountAlias: "billing-service", IsGitRepo: true,
			Branch: m.branch, HeadSha: m.headSHA, RemoteHost: m.remoteHost, RemoteSlug: m.remoteSlug,
		},
	}, nil
}

func (m *mockHostClient) ListWorktreeTopology(_ context.Context, _ *pluginv1.ListWorktreeTopologyRequest, _ ...grpc.CallOption) (*pluginv1.ListWorktreeTopologyResponse, error) {
	return &pluginv1.ListWorktreeTopologyResponse{MountId: "m-1"}, nil
}

func (m *mockHostClient) GetWorkspaceFileDiff(_ context.Context, in *pluginv1.GetWorkspaceFileDiffRequest, _ ...grpc.CallOption) (*pluginv1.GetWorkspaceFileDiffResponse, error) {
	return &pluginv1.GetWorkspaceFileDiffResponse{MountId: in.GetMountId(), RelativePath: in.GetRelativePath(), Additions: 4, Deletions: 1, UnifiedDiff: "@@ -1 +1 @@\n-old\n+new\n"}, nil
}

func (m *mockHostClient) ListGitCommits(_ context.Context, _ *pluginv1.ListGitCommitsRequest, _ ...grpc.CallOption) (*pluginv1.ListGitCommitsResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &pluginv1.ListGitCommitsResponse{MountId: "m-1", Commits: m.localCommits}, nil
}

func (m *mockHostClient) GetGitCommitDetail(_ context.Context, in *pluginv1.GetGitCommitDetailRequest, _ ...grpc.CallOption) (*pluginv1.GetGitCommitDetailResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if resp, ok := m.localCommitDetails[in.GetCommitSha()]; ok {
		return resp, nil
	}
	return &pluginv1.GetGitCommitDetailResponse{Error: &pluginv1.PluginErrorInfo{Code: pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, Message: "not in local git"}}, nil
}

func (m *mockHostClient) GetGitCommitFileDiff(_ context.Context, in *pluginv1.GetGitCommitFileDiffRequest, _ ...grpc.CallOption) (*pluginv1.GetGitCommitFileDiffResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := in.GetCommitSha() + ":" + in.GetRelativePath()
	if diff, ok := m.localCommitDiffs[key]; ok {
		return &pluginv1.GetGitCommitFileDiffResponse{MountId: "m-1", CommitSha: in.GetCommitSha(), RelativePath: in.GetRelativePath(), Additions: 3, Deletions: 1, UnifiedDiff: diff}, nil
	}
	return &pluginv1.GetGitCommitFileDiffResponse{Error: &pluginv1.PluginErrorInfo{Code: pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, Message: "diff not found"}}, nil
}

func (m *mockHostClient) CompareGitRefs(_ context.Context, in *pluginv1.CompareGitRefsRequest, _ ...grpc.CallOption) (*pluginv1.CompareGitRefsResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.compareResp != nil {
		return m.compareResp, nil
	}
	return &pluginv1.CompareGitRefsResponse{MountId: "m-1", BaseRef: in.GetBaseRef(), HeadRef: in.GetHeadRef(), AheadCount: 1}, nil
}

func (m *mockHostClient) ReadWorkspaceFile(_ context.Context, in *pluginv1.ReadWorkspaceFileRequest, _ ...grpc.CallOption) (*pluginv1.ReadWorkspaceFileResponse, error) {
	if in.GetRelativePath() == ".github/PULL_REQUEST_TEMPLATE.md" && m.prTemplate != "" {
		return &pluginv1.ReadWorkspaceFileResponse{Content: m.prTemplate}, nil
	}
	return &pluginv1.ReadWorkspaceFileResponse{}, nil
}

func (m *mockHostClient) UpdateEventSubscription(_ context.Context, in *pluginv1.UpdateEventSubscriptionRequest, _ ...grpc.CallOption) (*pluginv1.UpdateEventSubscriptionResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subscribed = append([]string(nil), in.GetDomains()...)
	return &pluginv1.UpdateEventSubscriptionResponse{Ok: true, ActiveDomains: in.GetDomains()}, nil
}

func (m *mockHostClient) ReportToolProgress(_ context.Context, in *pluginv1.ReportToolProgressRequest, _ ...grpc.CallOption) (*pluginv1.ReportToolProgressResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.progressReports = append(m.progressReports, in)
	return &pluginv1.ReportToolProgressResponse{Accepted: true, DeliveredSubscribers: 1}, nil
}

func newTestMockHost(token string) *mockHostClient {
	return &mockHostClient{
		token:      token,
		settings:   make(map[string]string),
		remoteHost: "github.com",
		remoteSlug: "momentstream/billing-service",
		branch:     "feat/251",
		headSHA:    "951e094abcdef",
		prTemplate: "## Summary\n- fill me",
		localCommits: []*pluginv1.PluginGitCommitSummary{{
			Hash: "951e094abcdef", ShortHash: "951e094", Subject: "feat: decimal duration",
			AuthorName: "xiao_lfeng", AuthorTimeUnix: 1700000000, IsHead: true, Unpushed: true, Additions: 10, Deletions: 2,
		}},
		localCommitDetails: buildMockLocalCommitDetails(),
		localCommitDiffs: map[string]string{
			"951e094abcdef:calc.go": "diff --git a/calc.go b/calc.go\n--- a/calc.go\n+++ b/calc.go\n@@ -1 +1,2 @@\n-old\n+new\n+line2\n",
		},
		httpHandler: defaultMockGitHubHTTP,
	}
}

func buildMockLocalCommitDetails() map[string]*pluginv1.GetGitCommitDetailResponse {
	entry := &pluginv1.GetGitCommitDetailResponse{
		MountId: "m-1", Body: "detailed commit body",
		Commit: &pluginv1.PluginGitCommitSummary{Hash: "951e094abcdef", ShortHash: "951e094", Subject: "feat: decimal duration", AuthorName: "xiao_lfeng", Additions: 10, Deletions: 2, Unpushed: true},
		Files:  []*pluginv1.PluginGitCommitFileChange{{RelativePath: "calc.go", Status: "M", Additions: 10, Deletions: 2}},
	}
	return map[string]*pluginv1.GetGitCommitDetailResponse{"HEAD": entry, "951e094abcdef": entry}
}

func defaultMockGitHubHTTP(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
	u := req.GetUrl()
	jsonOK := func(code int32, body string) *pluginv1.HttpFetchResponse {
		return &pluginv1.HttpFetchResponse{StatusCode: code, Body: []byte(body)}
	}
	switch {
	case req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251/files"):
		return jsonOK(200, `[{"filename":"internal/billing/calc.go","status":"modified","additions":12,"deletions":3,"changes":15,"patch":"@@ -1,2 +1,3 @@\n line1\n+added"}]`)
	case req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251/comments"):
		return jsonOK(200, `[{"id":701,"path":"internal/billing/calc.go","line":2,"side":"RIGHT","body":"Check precision","user":{"login":"reviewer"}}]`)
	case req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251/commits"):
		return jsonOK(200, `[{"sha":"951e094abcdef","commit":{"message":"feat: decimal duration","author":{"name":"xiao_lfeng","date":"2026-12-25T10:00:00Z"}},"author":{"login":"xiao_lfeng"}}]`)
	case req.GetMethod() == http.MethodGet && strings.Contains(u, "/issues/251/comments"):
		return jsonOK(200, `[{"id":801,"body":"Looks solid","created_at":"2026-12-25T10:05:00Z","user":{"login":"alice"}}]`)
	case req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251"):
		if strings.Contains(req.GetHeaders()["Accept"], "diff") {
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200, Headers: map[string]string{"Content-Type": "text/plain"},
				Body: []byte("diff --git a/internal/billing/calc.go b/internal/billing/calc.go\n--- a/internal/billing/calc.go\n+++ b/internal/billing/calc.go\n@@ -1,2 +1,3 @@\n line1\n+added\n"),
			}
		}
		return &pluginv1.HttpFetchResponse{
			StatusCode: 200, Headers: map[string]string{"ETag": `"pr-251-v1"`},
			Body: []byte(`{"number":251,"title":"feat(contract): decimal duration","body":"PR details","state":"open","html_url":"https://github.com/momentstream/billing-service/pull/251","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/251","sha":"951e094abcdef"},"base":{"ref":"main"},"additions":1159,"deletions":49}`),
		}
	case req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls?"):
		return jsonOK(200, `[{"number":240,"title":"chore: older pr","state":"open","html_url":"https://github.com/momentstream/billing-service/pull/240","user":{"login":"bob"},"head":{"ref":"chore/deps","sha":"1111111"},"base":{"ref":"main"}},{"number":251,"title":"feat(contract): decimal duration","state":"open","html_url":"https://github.com/momentstream/billing-service/pull/251","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/251","sha":"951e094abcdef"},"base":{"ref":"main"},"additions":12,"deletions":3}]`)
	case req.GetMethod() == http.MethodGet && strings.Contains(u, "/issues/77"):
		return jsonOK(200, `{"number":77,"title":"Support billing check","body":"Issue body","state":"open","html_url":"https://github.com/momentstream/billing-service/issues/77","user":{"login":"alice"}}`)
	case req.GetMethod() == http.MethodGet && strings.Contains(u, "/issues?"):
		return jsonOK(200, `[{"number":77,"title":"Support billing check","state":"open","user":{"login":"alice"}},{"number":251,"title":"PR filtered","state":"open","pull_request":{}}]`)
	case req.GetMethod() == http.MethodGet && strings.Contains(u, "/check-runs"):
		return jsonOK(200, `{"total_count":2,"check_runs":[{"name":"ci/test","status":"completed","conclusion":"success"},{"name":"ci/lint","status":"completed","conclusion":"success"}]}`)
	case req.GetMethod() == http.MethodGet && strings.Contains(u, "/commits/deadbeef"):
		return jsonOK(200, `{"sha":"deadbeef1234","html_url":"https://github.com/momentstream/billing-service/commit/deadbeef1234","commit":{"message":"fix: remote patch","author":{"name":"bob","date":"2026-12-24T09:00:00Z"}},"author":{"login":"bob"},"stats":{"additions":5,"deletions":1},"files":[{"filename":"remote.go","status":"modified","additions":5,"deletions":1,"patch":"@@ -1 +1 @@\n-a\n+b"}]}`)
	case req.GetMethod() == http.MethodPost && strings.Contains(u, "/pulls/251/comments/701/replies"):
		return jsonOK(201, `{"id":702,"body":"replied","html_url":"https://github.com/momentstream/billing-service/pull/251#discussion_r702"}`)
	case req.GetMethod() == http.MethodPost && strings.Contains(u, "/pulls/251/comments"):
		return jsonOK(201, `{"id":703,"path":"internal/billing/calc.go","line":2,"html_url":"https://github.com/momentstream/billing-service/pull/251#discussion_r703"}`)
	case req.GetMethod() == http.MethodPost && strings.Contains(u, "/pulls/251/reviews"):
		return jsonOK(200, `{"id":990,"state":"COMMENTED"}`)
	case req.GetMethod() == http.MethodPost && strings.Contains(u, "/issues/251/comments"):
		return jsonOK(201, `{"id":9001,"html_url":"https://github.com/momentstream/billing-service/pull/251#issuecomment-9001"}`)
	case req.GetMethod() == http.MethodPost && strings.HasSuffix(u, "/issues"):
		return jsonOK(201, `{"number":88,"title":"Created Issue","state":"open","html_url":"https://github.com/momentstream/billing-service/issues/88"}`)
	case req.GetMethod() == http.MethodPost && strings.HasSuffix(u, "/pulls"):
		return jsonOK(201, `{"number":252,"title":"New PR","state":"open","html_url":"https://github.com/momentstream/billing-service/pull/252"}`)
	default:
		return jsonOK(404, `{"message":"Not Found"}`)
	}
}

func TestManifestV2SyncAndLocaleCatalogSymmetry(t *testing.T) {
	p := NewPlugin()
	var m struct {
		Version     string `json:"version"`
		Abilities   struct{ Provides, Uses []string }
		Permissions []string `json:"permissions"`
		RightSide   struct {
			ChromeMode string            `json:"chromeMode"`
			KeepAlive  bool              `json:"keepAlive"`
			Views      []json.RawMessage `json:"views"`
		} `json:"rightSide"`
		Links []struct {
			OpenViewIDTemplate string `json:"openViewIdTemplate"`
			OpenSheet          bool   `json:"openSheet"`
		} `json:"links"`
		Tools []struct {
			Name             string `json:"name"`
			RequiresApproval bool   `json:"requiresApproval"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(ManifestRaw(), &m); err != nil {
		t.Fatalf("unmarshal embedded manifest.json: %v", err)
	}
	if m.Version != PluginVersion {
		t.Fatalf("expected version %q, got manifest=%q", PluginVersion, m.Version)
	}
	if !slices.Contains(m.Abilities.Uses, pluginsdk.AbilityHostAuth) || len(m.Abilities.Uses) != 10 {
		t.Fatalf("expected 10 used abilities including host.auth@v1, got %v", m.Abilities.Uses)
	}
	if m.RightSide.ChromeMode != "edge" || !m.RightSide.KeepAlive || len(m.RightSide.Views) != 6 {
		t.Fatalf("unexpected rightSide v2 config: %+v", m.RightSide)
	}
	for _, lr := range m.Links {
		if lr.OpenViewIDTemplate == "" || !lr.OpenSheet {
			t.Fatalf("expected link rule openViewIdTemplate & openSheet=true, got %+v", lr)
		}
	}
	defs := p.Tools()
	if len(m.Tools) != 16 || len(defs) != 16 {
		t.Fatalf("expected 16 tools in both manifest and Tools(), got manifest=%d code=%d", len(m.Tools), len(defs))
	}
	for i, td := range defs {
		if m.Tools[i].Name != td.GetName() || m.Tools[i].RequiresApproval != td.GetRequiresApproval() {
			t.Fatalf("tool[%d] mismatch: manifest=%+v code=%+v", i, m.Tools[i], td)
		}
	}

	zh := pluginCatalogs[pluginsdk.LocaleZhCN]
	en := pluginCatalogs[pluginsdk.LocaleEnUS]
	if len(zh) == 0 || len(zh) != len(en) {
		t.Fatalf("locale catalog size mismatch: zh=%d en=%d", len(zh), len(en))
	}
	for k, v := range zh {
		if strings.TrimSpace(v) == "" || strings.TrimSpace(en[k]) == "" {
			t.Errorf("locale key %q missing or empty in zh/en", k)
		}
	}
}
