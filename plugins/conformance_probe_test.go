package plugins_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"testing/fstest"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// conformanceProbe 仅用于测试期注册，补齐 verdor-github 未索取的 6 项开放 Ability 与两阶段写回审批测试，
// 使本套件完整端到端覆盖 spec/0005 登记的全部 23 项开放插件 API。
type conformanceProbe struct {
	lastEventCount int
}

func (p *conformanceProbe) Tools() []*pluginv1.ToolDefinition {
	return []*pluginv1.ToolDefinition{{Name: "exercise_remaining", Description: "exercise remaining open abilities"}}
}

func (p *conformanceProbe) CallTool(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if host == nil {
		return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "nil host"}, nil
	}
	switch req.GetToolName() {
	case "exercise_remaining":
		// 1. host.session@v1（仅引用模式）
		if _, err := host.SendSessionPrompt(ctx, &pluginv1.SendSessionPromptRequest{
			SessionId: "sess-1",
			Prompt:    "quoted context",
			QuoteOnly: true,
		}); err != nil {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "host.session: " + err.Error()}, nil
		}
		// 2. host.session_delivery@v1
		deliv, err := host.Delivery().DeliverTurn(ctx, &pluginv1.DeliverSessionTurnRequest{
			SessionId:      "sess-1",
			Prompt:         "enqueue turn",
			Intent:         pluginv1.PluginDeliveryIntent_PLUGIN_DELIVERY_INTENT_ENQUEUE,
			IdempotencyKey: "probe-key-1",
		})
		if err != nil || !deliv.GetOk() {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("host.session_delivery: %v %+v", err, deliv)}, nil
		}
		// 3. host.usage@v1
		usageResp, err := host.Usage().GetSummary(ctx, &pluginv1.GetUsageSummaryRequest{
			Scope: pluginv1.PluginUsageScope_PLUGIN_USAGE_SCOPE_PROJECT,
		})
		if err != nil || usageResp.GetTotalTokens() == 0 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("host.usage: %v %+v", err, usageResp)}, nil
		}
		// 4. host.catalog@v1
		catResp, err := host.Catalog().GetHostCatalog(ctx, &pluginv1.GetHostCatalogRequest{})
		if err != nil || len(catResp.GetHarnesses()) == 0 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("host.catalog: %v %+v", err, catResp)}, nil
		}
		// 5. host.workspace@v1 两阶段审批写回提案
		propResp, err := host.Workspace().ProposeEdit(ctx, &pluginv1.ProposeWorkspaceEditRequest{
			MountId:        "m-1",
			RelativePath:   "notes.md",
			NewContent:     "updated",
			ExpectedSha256: "sha-old",
			Reason:         "conformance test",
		})
		if err != nil || propResp.GetApprovalId() == "" || propResp.GetProposalId() == "" {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("workspace.propose: %v %+v", err, propResp)}, nil
		}
		// 6. host.git@v1 受控写操作审批提案（首次不传 approval_id 时经结构化 PluginErrorInfo 返回 approval_id）
		gitOp, err := host.Git().RequestOperation(ctx, &pluginv1.RequestGitOperationRequest{
			MountId:         "m-1",
			Kind:            pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_STAGE,
			RelativePaths:   []string{"notes.md"},
			ExpectedHeadSha: "951e094",
			Reason:          "stage note",
		})
		gitApprovalID := gitOp.GetApprovalId()
		if err != nil {
			pe := pluginsdk.ExtractPluginError(err)
			if pe.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED || pe.GetApprovalId() == "" {
				return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("git.op: %v %+v", err, pe)}, nil
			}
			gitApprovalID = pe.GetApprovalId()
		}
		if gitApprovalID == "" {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "git.op missing approval_id"}, nil
		}
		raw, _ := json.Marshal(map[string]string{
			"proposal_id":   propResp.GetProposalId(),
			"edit_approval": propResp.GetApprovalId(),
			"git_approval":  gitApprovalID,
			"delivery_id":   deliv.GetDeliveryId(),
		})
		return &pluginv1.CallToolResponse{Ok: true, OutputJson: string(raw)}, nil

	case "apply_approved":
		var in struct {
			ProposalID   string `json:"proposal_id"`
			EditApproval string `json:"edit_approval"`
			GitApproval  string `json:"git_approval"`
		}
		_ = json.Unmarshal([]byte(req.GetInputJson()), &in)
		applied, err := host.Workspace().ApplyApprovedEdit(ctx, &pluginv1.ApplyApprovedWorkspaceEditRequest{
			ProposalId: in.ProposalID,
			ApprovalId: in.EditApproval,
		})
		if err != nil || !applied.GetApplied() {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("apply edit: %v", err)}, nil
		}
		gitRes, err := host.Git().RequestOperation(ctx, &pluginv1.RequestGitOperationRequest{
			MountId:         "m-1",
			Kind:            pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_STAGE,
			RelativePaths:   []string{"notes.md"},
			ExpectedHeadSha: "951e094",
			ApprovalId:      in.GitApproval,
		})
		if err != nil || !gitRes.GetExecuted() {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("exec git: %v", err)}, nil
		}
		return &pluginv1.CallToolResponse{Ok: true, OutputText: "applied"}, nil

	case "cross_scope_probe":
		_, err := host.Session().GetContext(ctx, &pluginv1.GetSessionContextRequest{SessionId: "sess-other"})
		if err == nil {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "expected SCOPE_MISMATCH"}, nil
		}
		return &pluginv1.CallToolResponse{Ok: true, OutputText: pluginsdk.ExtractPluginError(err).GetCode().String()}, nil
	}
	return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "unknown"}, nil
}

func (p *conformanceProbe) RenderTui(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error) {
	return &pluginv1.RenderTuiResponse{
		FrameRev:  req.GetLastFrameRev() + 1,
		AnsiFrame: "Verdor TUI Probe Frame",
		DirtyRows: []*pluginv1.TuiDirtyRow{{Row: 0, AnsiLine: "row-0"}},
	}, nil
}

func registerConformanceProbe(t *testing.T, broker *plugin.Broker) *conformanceProbe {
	t.Helper()
	probe := &conformanceProbe{}
	m := &plugin.Manifest{
		SchemaVersion: 1,
		ID:            "verdor-conformance-probe",
		DisplayName:   "Conformance Probe",
		Version:       "0.1.0",
		Runtime:       plugin.RuntimeConfig{Kind: "builtin", MinHostProtocol: 1},
		Abilities: plugin.AbilitiesConfig{
			Provides: []string{
				pluginsdk.AbilityAITools,
				pluginsdk.AbilityUIIframe,
				pluginsdk.AbilityUITuiCanvas,
			},
			Uses: []string{
				pluginsdk.AbilityHostSession,
				pluginsdk.AbilityHostSessionRead,
				pluginsdk.AbilityHostSessionDelivery,
				pluginsdk.AbilityHostWorkspace,
				pluginsdk.AbilityHostGit,
				pluginsdk.AbilityHostUsage,
				pluginsdk.AbilityHostCatalog,
			},
		},
		Permissions: []string{
			"session:context",
			"session:deliver",
			"session:delivery_read",
			"workspace:read",
			"workspace:write",
			"git:status",
			"git:stage",
			"usage:project",
			"catalog:read",
		},
		Tools: []plugin.ToolConfig{
			{Name: "exercise_remaining", Description: "exercise"},
			{Name: "apply_approved", Description: "apply"},
			{Name: "cross_scope_probe", Description: "scope"},
		},
	}
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{
		PluginID:  m.ID,
		Version:   m.Version,
		Tools:     probe,
		TuiCanvas: probe,
	})
	assets := fstest.MapFS{"ui/index.html": {Data: []byte("<html><body>iframe-ok</body></html>")}}
	if err := broker.RegisterBuiltin(plugin.BuiltinPluginEntry{
		Manifest:    m,
		ManifestRaw: []byte(`{"schemaVersion":1,"id":"verdor-conformance-probe","runtime":{"kind":"builtin"}}`),
		AssetsFS:    assets,
		Server:      srv,
	}); err != nil {
		t.Fatalf("RegisterBuiltin probe failed: %v", err)
	}
	return probe
}

// stubConformanceDomains 为 23 项开放 Ability 端到端测试提供完整脱敏领域后端。
type stubConformanceDomains struct{}

func (s *stubConformanceDomains) ResolveInvocationScope(_ context.Context, _, sessionID string) (plugin.InvocationScope, error) {
	return plugin.InvocationScope{
		ProjectID:       "proj-1",
		BoundSessionID:  strings.TrimSpace(sessionID),
		AllowedMountIDs: []string{"m-1"},
	}, nil
}

func (s *stubConformanceDomains) GetSessionContext(_ context.Context, projectID, sessionID string) (*pluginv1.PluginSessionContext, error) {
	return &pluginv1.PluginSessionContext{SessionId: sessionID, ProjectId: projectID, Title: "Conformance Session"}, nil
}
func (s *stubConformanceDomains) GetSessionRuntimeState(_ context.Context, _, sessionID string) (*pluginv1.PluginSessionRuntimeState, error) {
	return &pluginv1.PluginSessionRuntimeState{SessionId: sessionID, Phase: "idle"}, nil
}
func (s *stubConformanceDomains) ListScopedSessions(_ context.Context, _ string, _ bool, _ uint32, _ string) ([]*pluginv1.PluginSessionSummary, string, error) {
	return nil, "", nil
}
func (s *stubConformanceDomains) GetSessionRecap(_ context.Context, _, _ string) (*pluginv1.PluginSessionRecap, bool, error) {
	return nil, false, nil
}
func (s *stubConformanceDomains) ListSessionCommands(_ context.Context, _, _ string) ([]*pluginv1.PluginVisibleCommand, error) {
	return nil, nil
}
func (s *stubConformanceDomains) ListSubSessions(_ context.Context, _, _ string, _ uint32) ([]*pluginv1.PluginSubSessionSummary, error) {
	return nil, nil
}
func (s *stubConformanceDomains) GetProjectTopology(_ context.Context, projectID string) (*pluginv1.PluginProjectTopology, error) {
	return &pluginv1.PluginProjectTopology{
		ProjectId: projectID,
		Mounts:    []*pluginv1.PluginProjectMount{{MountId: "m-1", MountAlias: "verdor", Status: "attached", ActiveBranch: "feat/42-plugins"}},
	}, nil
}
func (s *stubConformanceDomains) ListWorkspaceDirectory(_ context.Context, _, mountID, rel string, _ uint32, _ string) (*pluginv1.ListWorkspaceDirectoryResponse, error) {
	return &pluginv1.ListWorkspaceDirectoryResponse{MountId: mountID, RelativePath: rel}, nil
}
func (s *stubConformanceDomains) ReadWorkspaceFile(_ context.Context, _, mountID, rel string, _, _, _ uint32) (*pluginv1.ReadWorkspaceFileResponse, error) {
	return &pluginv1.ReadWorkspaceFileResponse{MountId: mountID, RelativePath: rel, Content: "old content", Sha256: "sha-old"}, nil
}
func (s *stubConformanceDomains) CompleteWorkspaceMention(_ context.Context, _, _, _ string, _ uint32) ([]*pluginv1.PluginWorkspaceMentionCandidate, error) {
	return nil, nil
}
func (s *stubConformanceDomains) GetGitSummary(_ context.Context, _, mountID string) (*pluginv1.PluginGitSummary, error) {
	return &pluginv1.PluginGitSummary{
		MountId:    mountID,
		MountAlias: "verdor",
		IsGitRepo:  true,
		Branch:     "feat/42-plugins",
		HeadSha:    "951e094",
		RemoteHost: "github.com",
		RemoteSlug: "VerdorAI/VerdorDaemon",
		ChangedFiles: []*pluginv1.PluginGitChangedFile{
			{RelativePath: "plugins/registry.go", Status: "M"},
		},
	}, nil
}
func (s *stubConformanceDomains) GetWorkspaceFileDiff(_ context.Context, _, mountID, rel string, _ bool, _, _ uint32) (*pluginv1.GetWorkspaceFileDiffResponse, error) {
	return &pluginv1.GetWorkspaceFileDiffResponse{MountId: mountID, RelativePath: rel, UnifiedDiff: "+hello", Additions: 1}, nil
}
func (s *stubConformanceDomains) ListWorktreeTopology(_ context.Context, _, _ string) ([]*pluginv1.PluginWorktreeEntry, error) {
	return []*pluginv1.PluginWorktreeEntry{{WorktreeAlias: "main", Branch: "feat/42-plugins", IsMain: true, IsCurrent: true}}, nil
}
func (s *stubConformanceDomains) GetUsageSummary(_ context.Context, _ pluginv1.PluginUsageScope, _ string, _ int64) (*pluginv1.GetUsageSummaryResponse, error) {
	return &pluginv1.GetUsageSummaryResponse{TotalTokens: 1234, TotalRequests: 3}, nil
}
func (s *stubConformanceDomains) GetProviderQuota(_ context.Context, _ string) ([]*pluginv1.PluginProviderQuota, error) {
	return nil, nil
}
func (s *stubConformanceDomains) RequestQuotaRefresh(_ context.Context, _ string) error { return nil }
func (s *stubConformanceDomains) GetHostCatalog(_ context.Context) (*pluginv1.GetHostCatalogResponse, error) {
	return &pluginv1.GetHostCatalogResponse{Harnesses: []*pluginv1.PluginHarnessInfo{{HarnessId: "bamboo", DisplayName: "Bamboo", Available: true}}}, nil
}
func (s *stubConformanceDomains) ResolveModelMetadata(_ context.Context, _, _ string) (*pluginv1.PluginModelMetadata, bool, error) {
	return nil, false, nil
}
func (s *stubConformanceDomains) ListAvailableSkills(_ context.Context, _, _, _ string, _ uint32) ([]*pluginv1.PluginSkillSummary, error) {
	return nil, nil
}
func (s *stubConformanceDomains) ReadSkillResource(_ context.Context, _, _, _ string, _ uint32) (*pluginv1.ReadSkillResourceResponse, error) {
	return &pluginv1.ReadSkillResourceResponse{}, nil
}
func (s *stubConformanceDomains) ListMcpCatalog(_ context.Context) ([]*pluginv1.PluginMcpServerSummary, error) {
	return nil, nil
}
func (s *stubConformanceDomains) ListBackgroundTaskStatus(_ context.Context, _, _ string, _ bool) ([]*pluginv1.PluginBackgroundTaskStatus, error) {
	return nil, nil
}
func (s *stubConformanceDomains) DeliverSessionTurn(_ context.Context, _, _, _, _ string, _ []string, _ pluginv1.PluginDeliveryIntent, _ string) (*pluginv1.DeliverSessionTurnResponse, error) {
	return &pluginv1.DeliverSessionTurnResponse{Ok: true, DeliveryId: "deliv-1"}, nil
}
func (s *stubConformanceDomains) GetDeliveryResult(_ context.Context, _, _, _, id, _ string) (*pluginv1.GetDeliveryResultResponse, error) {
	return &pluginv1.GetDeliveryResultResponse{DeliveryId: id, Status: "queued"}, nil
}
func (s *stubConformanceDomains) GetDeliveryQueue(_ context.Context, _, _, _ string) (*pluginv1.GetDeliveryQueueResponse, error) {
	return &pluginv1.GetDeliveryQueueResponse{TotalQueued: 1}, nil
}
func (s *stubConformanceDomains) ApplyWorkspaceEdit(_ context.Context, _, _, _, _, _ string, _ bool) (string, int64, error) {
	return "sha-new", 7, nil
}
func (s *stubConformanceDomains) ExecuteGitOperation(_ context.Context, _, _ string, _ *pluginv1.RequestGitOperationRequest) (*pluginv1.RequestGitOperationResponse, error) {
	return &pluginv1.RequestGitOperationResponse{Executed: true, Summary: "staged"}, nil
}
func (s *stubConformanceDomains) RegisterPluginWorkspaceWatch(_ context.Context, _, _ string, _ []string) error {
	return nil
}
func (s *stubConformanceDomains) UnregisterPluginWorkspaceWatch(_ context.Context, _ string) error {
	return nil
}

type stubPromptSink struct{}

func (s *stubPromptSink) SendPluginSessionPrompt(_ context.Context, _, _, _ string, _ []string, _ bool) (string, error) {
	return "turn-1", nil
}

type spyNoticePublisher struct {
	uiEffects []*corev1.PluginUiEffectNotice
}

func (s *spyNoticePublisher) PublishPluginStateChanged(*corev1.PluginStateChangedNotice) {}
func (s *spyNoticePublisher) PublishPluginUiEffect(n *corev1.PluginUiEffectNotice) {
	s.uiEffects = append(s.uiEffects, n)
}
func (s *spyNoticePublisher) PublishPluginViewPatched(*corev1.PluginViewPatchedNotice) {}
