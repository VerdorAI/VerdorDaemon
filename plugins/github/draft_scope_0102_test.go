package github

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type draftMockHostClient struct {
	*mockHostClient
}

func (d *draftMockHostClient) GetSessionContext(_ context.Context, _ *pluginv1.GetSessionContextRequest, _ ...grpc.CallOption) (*pluginv1.GetSessionContextResponse, error) {
	return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(
		pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_FAILED_PRECONDITION,
		"session callbacks unavailable in welcome draft scope",
	))
}

func (d *draftMockHostClient) GetProjectTopology(_ context.Context, in *pluginv1.GetProjectTopologyRequest, _ ...grpc.CallOption) (*pluginv1.GetProjectTopologyResponse, error) {
	if strings.TrimSpace(in.GetProjectId()) != "" {
		return nil, status.Error(codes.PermissionDenied, "explicit project_id forbidden in draft scope")
	}
	d.mu.Lock()
	mounts := append([]mockMountSpec(nil), d.mounts...)
	d.mu.Unlock()
	out := make([]*pluginv1.PluginProjectMount, 0, len(mounts))
	for _, mt := range mounts {
		out = append(out, &pluginv1.PluginProjectMount{
			MountId: mt.mountID, MountAlias: mt.alias, Status: "active", ActiveBranch: mt.branch, SortOrder: mt.sortOrder,
		})
	}
	return &pluginv1.GetProjectTopologyResponse{
		Project: &pluginv1.PluginProjectTopology{ProjectId: "", Mounts: out},
	}, nil
}

func (d *draftMockHostClient) UpdateEventSubscription(_ context.Context, _ *pluginv1.UpdateEventSubscriptionRequest, _ ...grpc.CallOption) (*pluginv1.UpdateEventSubscriptionResponse, error) {
	return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(
		pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_FAILED_PRECONDITION,
		"events unavailable in draft scope",
	))
}

func TestManifestContainsThreeBranchActivationAndI18nHint(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("manifest.json"))
	if err != nil {
		t.Fatalf("read manifest.json: %v", err)
	}
	var parsed struct {
		I18n map[string]struct {
			RightSideInactiveHint string `json:"rightSideInactiveHint"`
		} `json:"i18n"`
		RightSide struct {
			Activation struct {
				Contexts       []string `json:"contexts"`
				InactiveHint   string   `json:"inactiveHint"`
				InactiveAction string   `json:"inactiveAction"`
				AnyOf          []struct {
					GitHostKinds     []string `json:"gitHostKinds"`
					RequiresGitRepo  bool     `json:"requiresGitRepo"`
					RequiredSettings []string `json:"requiredSettings"`
				} `json:"anyOf"`
			} `json:"activation"`
		} `json:"rightSide"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal manifest.json: %v", err)
	}
	act := parsed.RightSide.Activation
	if len(act.AnyOf) != 3 {
		t.Fatalf("expected 3 anyOf branches, got %d", len(act.AnyOf))
	}
	if len(act.AnyOf[0].GitHostKinds) != 1 || act.AnyOf[0].GitHostKinds[0] != "github" {
		t.Fatalf("branch 0 mismatch: %+v", act.AnyOf[0])
	}
	if !act.AnyOf[1].RequiresGitRepo || len(act.AnyOf[1].RequiredSettings) != 1 || act.AnyOf[1].RequiredSettings[0] != "github_host" {
		t.Fatalf("branch 1 mismatch: %+v", act.AnyOf[1])
	}
	if len(act.AnyOf[2].RequiredSettings) != 1 || act.AnyOf[2].RequiredSettings[0] != "default_repo:{project_id}" {
		t.Fatalf("branch 2 mismatch: %+v", act.AnyOf[2])
	}
	if parsed.I18n["en-US"].RightSideInactiveHint != "Select a GitHub repository project to enable" {
		t.Fatalf("en-US rightSideInactiveHint = %q", parsed.I18n["en-US"].RightSideInactiveHint)
	}
}

func TestDraftScopeUsesOpenListAndIsolatedScopeKey(t *testing.T) {
	// 1. 欢迎态（sessionID="" 且 rawQuery=""）绝不设置 BoardOnly，并对 PR/Issue 默认注入 is:open。
	qDraftPR := parseGitHubSearchQueryForSession("", "", true)
	if qDraftPR.BoardOnly {
		t.Fatalf("welcome draft scope should not default to BoardOnly")
	}
	if st, ok := extractSimpleListState(qDraftPR, "prs"); !ok || st != "open" {
		t.Fatalf("welcome draft PR query expected simple state=open, got state=%q ok=%v", st, ok)
	}
	qSessPR := parseGitHubSearchQueryForSession("", "sess-1", true)
	if !qSessPR.BoardOnly {
		t.Fatalf("session scope with empty query should keep BoardOnly=true")
	}

	// 2. 草稿多仓作用域通过 draft:<12hex> 隔离 default_repo 与 filter_state，绝不污染全局无后缀键。
	base := &mockHostClient{
		token:    "ghp_draft_test_token",
		settings: map[string]string{},
		mounts: []mockMountSpec{
			{mountID: "draft:repo-b", alias: "beta", remoteHost: "github.com", remoteSlug: "org/beta", branch: "main", sortOrder: 2},
			{mountID: "draft:repo-a", alias: "alpha", remoteHost: "github.com", remoteSlug: "org/alpha", branch: "main", sortOrder: 1},
		},
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			if strings.Contains(req.GetUrl(), "/pulls") {
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[]`)}
			}
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"items":[]}`)}
		},
	}
	draftHost := pluginsdk.NewHostClient(&draftMockHostClient{mockHostClient: base}, "")
	p := NewPlugin()

	scopeKey := p.currentProjectOrDraftScopeKey(context.Background(), draftHost)
	if !strings.HasPrefix(scopeKey, "draft:") || len(scopeKey) != len("draft:")+12 {
		t.Fatalf("expected draft:<12hex> scopeKey, got %q", scopeKey)
	}

	// 切仓库写入必须落在 default_repo:draft:<12hex>，不得覆盖全局 default_repo。
	resp, err := p.InvokeAction(context.Background(), draftHost, &pluginv1.InvokeActionRequest{
		ActionId:    "select_repo",
		PayloadJson: `{"slug":"org/beta"}`,
		Locale:      "zh-CN",
	})
	if err != nil || !resp.GetOk() {
		t.Fatalf("select_repo in draft scope failed: resp=%+v err=%v", resp, err)
	}
	if _, polluted := base.settings[defaultRepoSettingKey("")]; polluted {
		t.Fatalf("draft select_repo must NOT write unsuffixed global default_repo key")
	}
	expectedKey := defaultRepoSettingKey(scopeKey)
	if got := base.settings[expectedKey]; got != `"org/beta"` {
		t.Fatalf("expected %q=%q, got %q (all=%+v)", expectedKey, `"org/beta"`, got, base.settings)
	}

	// 确认草稿态 resolveTargetRepo 保持 ProjectID=""（不会触发会话级事件订阅）。
	resolved, err := p.resolveTargetRepo(context.Background(), draftHost, "", "", "")
	if err != nil {
		t.Fatalf("resolveTargetRepo in draft scope: %v", err)
	}
	if resolved.ProjectID != "" || resolved.ScopeKey != scopeKey || resolved.Slug() != "org/beta" {
		t.Fatalf("unexpected resolved draft repo: %+v", resolved)
	}
}

func TestSaveGitHubHostDeletesOnEmptyOrDefaultHost(t *testing.T) {
	base := &mockHostClient{
		token:    "ghp_test",
		settings: map[string]string{},
		httpHandler: func(_ *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[]`)}
		},
	}
	host := pluginsdk.NewHostClient(base, "")
	p := NewPlugin()
	ctx := context.Background()

	// 1. 保存 GHE 域名应写入规范化值。
	resp, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId:    "save_github_host",
		PayloadJson: `{"host":"https://GHE.Corp.Internal/"}`,
		Locale:      "zh-CN",
	})
	if err != nil || !resp.GetOk() {
		t.Fatalf("save_github_host(ghe) failed: %+v err=%v", resp, err)
	}
	if got := base.settings[settingGitHubHostKey]; got != `"ghe.corp.internal"` {
		t.Fatalf("github_host setting = %q, want %q", got, `"ghe.corp.internal"`)
	}

	// 2. 保存 "github.com" 必须调用 DeleteSetting 删除 github_host，而不是落盘 "github.com"。
	resp, err = p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId:    "save_github_host",
		PayloadJson: `{"host":"github.com"}`,
		Locale:      "zh-CN",
	})
	if err != nil || !resp.GetOk() {
		t.Fatalf("save_github_host(github.com) failed: %+v err=%v", resp, err)
	}
	if _, exists := base.settings[settingGitHubHostKey]; exists {
		t.Fatalf("saving github.com should delete github_host setting, got %+v", base.settings)
	}

	// 3. 保存空串也必须调用 DeleteSetting。
	base.settings[settingGitHubHostKey] = `"ghe.corp.internal"`
	resp, err = p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId:    "save_github_host",
		PayloadJson: `{"host":"   "}`,
		Locale:      "zh-CN",
	})
	if err != nil || !resp.GetOk() {
		t.Fatalf("save_github_host(empty) failed: %+v err=%v", resp, err)
	}
	if _, exists := base.settings[settingGitHubHostKey]; exists {
		t.Fatalf("saving empty host should delete github_host setting, got %+v", base.settings)
	}
}

func TestGetViewExposesEnterpriseHostConfigControl(t *testing.T) {
	base := &mockHostClient{
		token:    "ghp_test",
		settings: map[string]string{settingGitHubHostKey: `"ghe.corp.internal"`},
		httpHandler: func(_ *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[]`)}
		},
	}
	host := pluginsdk.NewHostClient(base, "")
	p := NewPlugin()

	view, err := p.GetView(context.Background(), host, &pluginv1.GetViewRequest{
		ViewId: "main",
		Locale: "zh-CN",
	})
	if err != nil {
		t.Fatalf("GetView(main) failed: %v", err)
	}
	doc := view.GetDocument()
	if !strings.Contains(doc.GetStateJson(), `"githubHostInput":"ghe.corp.internal"`) {
		t.Fatalf("GetView state_json missing githubHostInput: %s", doc.GetStateJson())
	}
	var hasSaveBtn bool
	var walk func(node *pluginv1.ViewNode)
	walk = func(node *pluginv1.ViewNode) {
		if node == nil {
			return
		}
		if node.GetId() == "gh-enterprise-host-save-btn" && node.GetActionId() == "save_github_host" {
			hasSaveBtn = true
		}
		for _, child := range node.GetChildren() {
			walk(child)
		}
	}
	walk(doc.GetRoot())
	if !hasSaveBtn {
		t.Fatalf("GetView(main) missing gh-enterprise-host-save-btn bound to save_github_host")
	}
}
