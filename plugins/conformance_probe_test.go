package plugins_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// conformanceProbe 仅用于测试期注册，补齐 verdor-github 未索取的 8 项开放 Ability（含 artifact.type@v1 与 host.artifact@v1）
// 与两阶段写回审批测试，使本套件完整端到端覆盖 spec/0005 登记的全部 25 项开放插件 API 与 49 个全 Unary 宿主回调 RPC。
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

		// 7. host.artifact@v1 全部 10 个全 Unary 作用域回调
		listedArts, err := host.Artifact().ListScopedArtifacts(ctx, &pluginv1.ListScopedArtifactsRequest{})
		if err != nil || len(listedArts.GetArtifacts()) == 0 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("artifact.list: %v %+v", err, listedArts)}, nil
		}
		createdArt, err := host.Artifact().CreateArtifact(ctx, &pluginv1.CreatePluginArtifactRequest{
			Title:    "Probe Created Diagram",
			TypeName: "probe-diagram",
			Note:     "v1",
			Files: []*pluginv1.PluginArtifactFileInput{{
				Path:          "diagram.mmd",
				InlineContent: []byte("graph TD\nA-->B\n"),
				MimeType:      "text/plain",
			}},
		})
		if err != nil || createdArt.GetArtifact().GetArtifactId() == "" {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("artifact.create: %v %+v", err, createdArt)}, nil
		}
		newArtID := createdArt.GetArtifact().GetArtifactId()

		blobPayload := []byte("graph TD\nA-->B-->C\n")
		upResp, err := host.Artifact().UploadBlobChunk(ctx, &pluginv1.UploadPluginArtifactBlobChunkRequest{
			Offset:     0,
			Chunk:      blobPayload,
			TotalBytes: uint64(len(blobPayload)),
			IsFinal:    true,
		})
		if err != nil || !upResp.GetFinalized() || upResp.GetBlobSha256() == "" {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("artifact.upload: %v %+v", err, upResp)}, nil
		}
		updResp, err := host.Artifact().UpdateArtifact(ctx, &pluginv1.UpdatePluginArtifactRequest{
			ArtifactId:  newArtID,
			BaseVersion: 1,
			Note:        "v2",
			Files: []*pluginv1.PluginArtifactFileInput{{
				Path:       "diagram.mmd",
				BlobSha256: upResp.GetBlobSha256(),
				MimeType:   "text/plain",
			}},
		})
		if err != nil || updResp.GetConflict() || updResp.GetVersionMeta().GetVersion() != 2 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("artifact.update: %v %+v", err, updResp)}, nil
		}
		gotArt, err := host.Artifact().GetScopedArtifact(ctx, &pluginv1.GetScopedArtifactRequest{ArtifactId: newArtID})
		if err != nil || len(gotArt.GetHeadFiles()) != 1 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("artifact.get: %v %+v", err, gotArt)}, nil
		}
		gotVer, err := host.Artifact().GetScopedArtifactVersion(ctx, &pluginv1.GetScopedArtifactVersionRequest{ArtifactId: newArtID, Version: 1})
		if err != nil || len(gotVer.GetFiles()) != 1 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("artifact.get_version: %v %+v", err, gotVer)}, nil
		}
		readChunk, err := host.Artifact().ReadBlobChunk(ctx, &pluginv1.ReadArtifactBlobChunkRequest{
			ArtifactId: newArtID,
			BlobSha256: upResp.GetBlobSha256(),
			Offset:     0,
			MaxBytes:   4096,
		})
		if err != nil || string(readChunk.GetChunk()) != string(blobPayload) {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("artifact.read_chunk: %v %+v", err, readChunk)}, nil
		}
		comments, err := host.Artifact().ListScopedComments(ctx, &pluginv1.ListScopedCommentsRequest{ArtifactId: "art-seeded-1", IncludeResolved: true})
		if err != nil || len(comments.GetThreads()) == 0 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("artifact.list_comments: %v %+v", err, comments)}, nil
		}
		if _, err := host.Artifact().ReplyScopedComment(ctx, &pluginv1.ReplyScopedCommentRequest{ThreadId: "thr-seeded-1", Body: "addressed by probe"}); err != nil {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "artifact.reply_comment: " + err.Error()}, nil
		}
		if resResp, err := host.Artifact().ResolveScopedComment(ctx, &pluginv1.ResolveScopedCommentRequest{ThreadId: "thr-seeded-1", Resolved: true}); err != nil || resResp.GetThread().GetStatus() != "resolved" {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("artifact.resolve_comment: %v %+v", err, resResp)}, nil
		}

		raw, _ := json.Marshal(map[string]string{
			"proposal_id":   propResp.GetProposalId(),
			"edit_approval": propResp.GetApprovalId(),
			"git_approval":  gitApprovalID,
			"delivery_id":   deliv.GetDeliveryId(),
			"artifact_id":   newArtID,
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
		_, sessErr := host.Session().GetContext(ctx, &pluginv1.GetSessionContextRequest{SessionId: "sess-other"})
		if sessErr == nil {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "expected session SCOPE_MISMATCH"}, nil
		}
		_, artErr := host.Artifact().GetScopedArtifact(ctx, &pluginv1.GetScopedArtifactRequest{ArtifactId: "art-other-proj"})
		if artErr == nil {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "expected artifact SCOPE_MISMATCH"}, nil
		}
		_, blobErr := host.Artifact().ReadBlobChunk(ctx, &pluginv1.ReadArtifactBlobChunkRequest{
			ArtifactId: "art-seeded-1",
			BlobSha256: "sha-other-proj-secret",
			MaxBytes:   1024,
		})
		if blobErr == nil {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "expected cross-artifact blob hash SCOPE_MISMATCH"}, nil
		}
		return &pluginv1.CallToolResponse{
			Ok: true,
			OutputText: fmt.Sprintf("session=%s|artifact=%s|blob=%s",
				pluginsdk.ExtractPluginError(sessErr).GetCode().String(),
				pluginsdk.ExtractPluginError(artErr).GetCode().String(),
				pluginsdk.ExtractPluginError(blobErr).GetCode().String(),
			),
		}, nil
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

// artifact.type@v1 实现。

func (p *conformanceProbe) GetArtifactTypeGuidance(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.GetArtifactTypeGuidanceRequest) (*pluginv1.GetArtifactTypeGuidanceResponse, error) {
	refMd := ""
	if req.GetReferenceName() == "syntax" {
		refMd = "## Probe Diagram Syntax\nUse `graph TD`."
	}
	return &pluginv1.GetArtifactTypeGuidanceResponse{
		TypeName:          req.GetTypeName(),
		FormatVersion:     1,
		GuidanceMarkdown:  "# Probe Diagram Dynamic Guidance",
		ReferenceName:     req.GetReferenceName(),
		ReferenceMarkdown: refMd,
	}, nil
}

func (p *conformanceProbe) ValidateArtifact(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.ValidateArtifactRequest) (*pluginv1.ValidateArtifactResponse, error) {
	for _, f := range req.GetFiles() {
		if f.GetPath() == "diagram.mmd" {
			return &pluginv1.ValidateArtifactResponse{Valid: true}, nil
		}
	}
	return &pluginv1.ValidateArtifactResponse{Valid: false, Issues: []string{"missing diagram.mmd"}}, nil
}

func (p *conformanceProbe) DiffArtifact(_ context.Context, _ *pluginsdk.HostClient, _ *pluginv1.DiffArtifactRequest) (*pluginv1.DiffArtifactResponse, error) {
	return &pluginv1.DiffArtifactResponse{
		Entries: []*pluginv1.PluginArtifactDiffEntry{{
			Path:          "diagram.mmd",
			ChangeKind:    "modified",
			SectionLabel:  "nodes",
			BeforeExcerpt: "A-->B",
			AfterExcerpt:  "A-->B-->C",
		}},
	}, nil
}

func (p *conformanceProbe) MigrateArtifact(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.MigrateArtifactRequest) (*pluginv1.MigrateArtifactResponse, error) {
	return &pluginv1.MigrateArtifactResponse{
		Migrated:         true,
		NewFormatVersion: req.GetToFormatVersion(),
		Files: []*pluginv1.PluginArtifactFileInput{{
			Path:          "diagram.mmd",
			InlineContent: []byte("flowchart TD\nA-->B\n"),
			MimeType:      "text/plain",
		}},
	}, nil
}

func (p *conformanceProbe) ExportArtifact(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.ExportArtifactRequest) (*pluginv1.ExportArtifactResponse, error) {
	svg := []byte("<svg><text>" + req.GetArtifactId() + "</text></svg>")
	up, err := host.Artifact().UploadBlobChunk(ctx, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Offset:     0,
		Chunk:      svg,
		TotalBytes: uint64(len(svg)),
		IsFinal:    true,
	})
	if err != nil {
		return nil, err
	}
	return &pluginv1.ExportArtifactResponse{
		BlobSha256:        up.GetBlobSha256(),
		MimeType:          "image/svg+xml",
		SuggestedFilename: "diagram.svg",
		SizeBytes:         up.GetSizeBytes(),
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
				pluginsdk.AbilityArtifactType,
			},
			Uses: []string{
				pluginsdk.AbilityHostSession,
				pluginsdk.AbilityHostSessionRead,
				pluginsdk.AbilityHostSessionDelivery,
				pluginsdk.AbilityHostWorkspace,
				pluginsdk.AbilityHostGit,
				pluginsdk.AbilityHostUsage,
				pluginsdk.AbilityHostCatalog,
				pluginsdk.AbilityHostArtifact,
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
			"artifact:read",
			"artifact:write",
			"artifact:comment",
		},
		Tools: []plugin.ToolConfig{
			{Name: "exercise_remaining", Description: "exercise"},
			{Name: "apply_approved", Description: "apply"},
			{Name: "cross_scope_probe", Description: "scope"},
		},
		ArtifactTypes: []plugin.ArtifactTypeManifest{{
			TypeName:      "probe-diagram",
			DisplayName:   "Probe Diagram",
			Description:   "Conformance test custom diagram artifact type",
			FormatVersion: 1,
			EntryFile:     "diagram.mmd",
			Guidance:      "# Probe Diagram Static Guidance",
			References: []plugin.ArtifactTypeReference{{
				Name:    "syntax",
				Title:   "Syntax Reference",
				Content: "graph TD",
			}},
			Viewer: &plugin.ArtifactTypeViewerConfig{Kind: "sdui"},
		}},
	}
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{
		PluginID:      m.ID,
		Version:       m.Version,
		Tools:         probe,
		TuiCanvas:     probe,
		ArtifactTypes: probe,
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

// stubConformanceDomains 为 25 项开放 Ability 端到端测试提供完整脱敏领域后端。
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

// stubConformanceArtifactFacade 为 25 项合规测试提供带内存状态与跨项目夹具的 contracts.ArtifactServiceFacade。
type stubConformanceArtifactFacade struct {
	mu        sync.Mutex
	seq       int
	artifacts map[string]*corev1.ArtifactSummary
	versions  map[string]map[uint64][]*corev1.ArtifactVersionFile
	blobs     map[string][]byte
	threads   map[string]*corev1.CommentThread
}

var _ contracts.ArtifactServiceFacade = (*stubConformanceArtifactFacade)(nil)

func newStubConformanceArtifactFacade() *stubConformanceArtifactFacade {
	f := &stubConformanceArtifactFacade{
		artifacts: make(map[string]*corev1.ArtifactSummary),
		versions:  make(map[string]map[uint64][]*corev1.ArtifactVersionFile),
		blobs:     make(map[string][]byte),
		threads:   make(map[string]*corev1.CommentThread),
	}
	f.blobs["sha-seeded-1"] = []byte("graph TD\nSeed-->End\n")
	f.blobs["sha-other-proj-secret"] = []byte("TOP SECRET OTHER PROJECT")

	f.artifacts["art-seeded-1"] = &corev1.ArtifactSummary{
		ArtifactId:       "art-seeded-1",
		ProjectId:        "proj-1",
		CreatorSessionId: "sess-1",
		LatestSessionId:  "sess-1",
		Title:            "Seeded Diagram",
		TypeName:         "probe-diagram",
		ProviderPluginId: "verdor-conformance-probe",
		HeadVersion:      1,
	}
	f.versions["art-seeded-1"] = map[uint64][]*corev1.ArtifactVersionFile{
		1: {{Path: "diagram.mmd", BlobSha256: "sha-seeded-1", SizeBytes: uint64(len(f.blobs["sha-seeded-1"])), MimeType: "text/plain"}},
	}
	f.artifacts["art-other-proj"] = &corev1.ArtifactSummary{
		ArtifactId:       "art-other-proj",
		ProjectId:        "proj-other",
		CreatorSessionId: "sess-other",
		LatestSessionId:  "sess-other",
		Title:            "Other Project Secret",
		TypeName:         "document",
		HeadVersion:      1,
	}
	f.versions["art-other-proj"] = map[uint64][]*corev1.ArtifactVersionFile{
		1: {{Path: "document.md", BlobSha256: "sha-other-proj-secret", SizeBytes: uint64(len(f.blobs["sha-other-proj-secret"])), MimeType: "text/markdown"}},
	}
	f.threads["thr-seeded-1"] = &corev1.CommentThread{
		ThreadId:   "thr-seeded-1",
		TargetKind: corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:   "art-seeded-1",
		Status:     corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN,
		Entries: []*corev1.CommentEntry{{
			CommentId:  "cmt-1",
			ThreadId:   "thr-seeded-1",
			Seq:        1,
			AuthorKind: corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER,
			Body:       "Please clarify node B",
		}},
	}
	return f
}

func (f *stubConformanceArtifactFacade) ReleaseTurnLocks(string, string, string) {}
func (f *stubConformanceArtifactFacade) ListArtifacts(_ context.Context, req *corev1.ListArtifactsRequest) (*corev1.ListArtifactsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*corev1.ArtifactSummary
	for _, a := range f.artifacts {
		if req.GetProjectId() != "" && a.GetProjectId() != req.GetProjectId() {
			continue
		}
		if req.GetSessionId() != "" && a.GetCreatorSessionId() != req.GetSessionId() && a.GetLatestSessionId() != req.GetSessionId() {
			continue
		}
		out = append(out, a)
	}
	return &corev1.ListArtifactsResponse{Artifacts: out}, nil
}
func (f *stubConformanceArtifactFacade) GetArtifact(_ context.Context, req *corev1.GetArtifactRequest) (*corev1.GetArtifactResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.artifacts[req.GetArtifactId()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonArtifactNotFound, "not found", nil)
	}
	files := f.versions[a.ArtifactId][a.HeadVersion]
	return &corev1.GetArtifactResponse{
		Artifact: a,
		HeadVersionMeta: &corev1.ArtifactVersionSummary{
			ArtifactId:    a.ArtifactId,
			Version:       a.HeadVersion,
			TypeName:      a.TypeName,
			FormatVersion: 1,
			FileCount:     uint32(len(files)),
		},
		HeadFiles: files,
	}, nil
}
func (f *stubConformanceArtifactFacade) ListArtifactVersions(_ context.Context, req *corev1.ListArtifactVersionsRequest) (*corev1.ListArtifactVersionsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	vers := f.versions[req.GetArtifactId()]
	var out []*corev1.ArtifactVersionSummary
	for v, files := range vers {
		out = append(out, &corev1.ArtifactVersionSummary{
			ArtifactId: req.GetArtifactId(),
			Version:    v,
			FileCount:  uint32(len(files)),
		})
	}
	return &corev1.ListArtifactVersionsResponse{Versions: out}, nil
}
func (f *stubConformanceArtifactFacade) GetArtifactVersion(_ context.Context, req *corev1.GetArtifactVersionRequest) (*corev1.GetArtifactVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	files, ok := f.versions[req.GetArtifactId()][req.GetVersion()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonArtifactNotFound, "version not found", nil)
	}
	return &corev1.GetArtifactVersionResponse{
		VersionMeta: &corev1.ArtifactVersionSummary{
			ArtifactId:    req.GetArtifactId(),
			Version:       req.GetVersion(),
			FormatVersion: 1,
			FileCount:     uint32(len(files)),
		},
		Files: files,
	}, nil
}
func (f *stubConformanceArtifactFacade) GetArtifactDiff(context.Context, *corev1.GetArtifactDiffRequest) (*corev1.GetArtifactDiffResponse, error) {
	return &corev1.GetArtifactDiffResponse{}, nil
}
func (f *stubConformanceArtifactFacade) UploadArtifactBlobChunk(_ context.Context, req *corev1.UploadArtifactBlobChunkRequest) (*corev1.UploadArtifactBlobChunkResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := sha256.Sum256(req.GetChunk())
	sha := hex.EncodeToString(sum[:])
	f.blobs[sha] = append([]byte(nil), req.GetChunk()...)
	uid := req.GetUploadId()
	if uid == "" {
		f.seq++
		uid = fmt.Sprintf("upl-%d", f.seq)
	}
	return &corev1.UploadArtifactBlobChunkResponse{
		UploadId:      uid,
		ReceivedBytes: uint64(len(req.GetChunk())),
		Finalized:     req.GetIsFinal(),
		BlobSha256:    sha,
		SizeBytes:     uint64(len(req.GetChunk())),
	}, nil
}
func (f *stubConformanceArtifactFacade) AbortArtifactBlobUpload(context.Context, *corev1.AbortArtifactBlobUploadRequest) (*corev1.AbortArtifactBlobUploadResponse, error) {
	return &corev1.AbortArtifactBlobUploadResponse{Aborted: true}, nil
}
func (f *stubConformanceArtifactFacade) ReadArtifactBlobSlice(_ context.Context, sha string, offset uint64, maxBytes int) ([]byte, uint64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.blobs[sha]
	if !ok {
		return nil, 0, false, contracts.ErrNotFound
	}
	total := uint64(len(data))
	if offset >= total {
		return nil, total, true, nil
	}
	end := int(offset) + maxBytes
	if end > len(data) {
		end = len(data)
	}
	return append([]byte(nil), data[offset:end]...), total, uint64(end) >= total, nil
}
func (f *stubConformanceArtifactFacade) CreateArtifact(_ context.Context, req *corev1.CreateArtifactRequest) (*corev1.CreateArtifactResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	id := fmt.Sprintf("art-probe-%d", f.seq)
	var files []*corev1.ArtifactVersionFile
	for _, in := range req.GetFiles() {
		sha := in.GetBlobSha256()
		var sz uint64
		if len(in.GetInlineContent()) > 0 {
			sum := sha256.Sum256(in.GetInlineContent())
			sha = hex.EncodeToString(sum[:])
			f.blobs[sha] = append([]byte(nil), in.GetInlineContent()...)
			sz = uint64(len(in.GetInlineContent()))
		} else if b, ok := f.blobs[sha]; ok {
			sz = uint64(len(b))
		}
		files = append(files, &corev1.ArtifactVersionFile{
			Path:       in.GetPath(),
			BlobSha256: sha,
			SizeBytes:  sz,
			MimeType:   in.GetMimeType(),
		})
	}
	a := &corev1.ArtifactSummary{
		ArtifactId:       id,
		ProjectId:        req.GetProjectId(),
		CreatorSessionId: req.GetSessionId(),
		LatestSessionId:  req.GetSessionId(),
		Title:            req.GetTitle(),
		TypeName:         req.GetTypeName(),
		HeadVersion:      1,
	}
	f.artifacts[id] = a
	f.versions[id] = map[uint64][]*corev1.ArtifactVersionFile{1: files}
	vm := &corev1.ArtifactVersionSummary{ArtifactId: id, Version: 1, TypeName: req.GetTypeName(), FormatVersion: 1, FileCount: uint32(len(files))}
	return &corev1.CreateArtifactResponse{Artifact: a, VersionMeta: vm, Files: files}, nil
}
func (f *stubConformanceArtifactFacade) UpdateArtifact(_ context.Context, req *corev1.UpdateArtifactRequest) (*corev1.UpdateArtifactResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.artifacts[req.GetArtifactId()]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	if req.GetBaseVersion() != a.HeadVersion {
		return &corev1.UpdateArtifactResponse{Conflict: true, LatestVersion: a.HeadVersion, ChangedPaths: []string{"diagram.mmd"}}, nil
	}
	var files []*corev1.ArtifactVersionFile
	for _, in := range req.GetFiles() {
		sha := in.GetBlobSha256()
		var sz uint64
		if len(in.GetInlineContent()) > 0 {
			sum := sha256.Sum256(in.GetInlineContent())
			sha = hex.EncodeToString(sum[:])
			f.blobs[sha] = append([]byte(nil), in.GetInlineContent()...)
			sz = uint64(len(in.GetInlineContent()))
		} else if b, ok := f.blobs[sha]; ok {
			sz = uint64(len(b))
		}
		files = append(files, &corev1.ArtifactVersionFile{
			Path:       in.GetPath(),
			BlobSha256: sha,
			SizeBytes:  sz,
			MimeType:   in.GetMimeType(),
		})
	}
	a.HeadVersion++
	f.versions[a.ArtifactId][a.HeadVersion] = files
	vm := &corev1.ArtifactVersionSummary{ArtifactId: a.ArtifactId, Version: a.HeadVersion, TypeName: a.TypeName, FormatVersion: 1, FileCount: uint32(len(files))}
	return &corev1.UpdateArtifactResponse{Artifact: a, VersionMeta: vm, Files: files}, nil
}
func (f *stubConformanceArtifactFacade) RestoreArtifactVersion(context.Context, *corev1.RestoreArtifactVersionRequest) (*corev1.RestoreArtifactVersionResponse, error) {
	return &corev1.RestoreArtifactVersionResponse{}, nil
}
func (f *stubConformanceArtifactFacade) RenameArtifact(context.Context, *corev1.RenameArtifactRequest) (*corev1.RenameArtifactResponse, error) {
	return &corev1.RenameArtifactResponse{}, nil
}
func (f *stubConformanceArtifactFacade) DeleteArtifact(context.Context, *corev1.DeleteArtifactRequest) (*corev1.DeleteArtifactResponse, error) {
	return &corev1.DeleteArtifactResponse{}, nil
}
func (f *stubConformanceArtifactFacade) RestoreDeletedArtifact(context.Context, *corev1.RestoreDeletedArtifactRequest) (*corev1.RestoreDeletedArtifactResponse, error) {
	return &corev1.RestoreDeletedArtifactResponse{}, nil
}
func (f *stubConformanceArtifactFacade) EraseArtifact(context.Context, *corev1.EraseArtifactRequest) (*corev1.EraseArtifactResponse, error) {
	return &corev1.EraseArtifactResponse{}, nil
}
func (f *stubConformanceArtifactFacade) PurgeExpiredArtifacts(context.Context, *corev1.PurgeExpiredArtifactsRequest) (*corev1.PurgeExpiredArtifactsResponse, error) {
	return &corev1.PurgeExpiredArtifactsResponse{}, nil
}
func (f *stubConformanceArtifactFacade) MarkArtifactSeen(context.Context, *corev1.MarkArtifactSeenRequest) (*corev1.MarkArtifactSeenResponse, error) {
	return &corev1.MarkArtifactSeenResponse{}, nil
}
func (f *stubConformanceArtifactFacade) SubscribeArtifactEvents(*corev1.WatchArtifactEventsRequest) (<-chan *corev1.WatchArtifactEventsResponse, func()) {
	ch := make(chan *corev1.WatchArtifactEventsResponse)
	return ch, func() { close(ch) }
}
func (f *stubConformanceArtifactFacade) EmitWritingProgress(*corev1.ArtifactWritingEvent) {}
func (f *stubConformanceArtifactFacade) AcquireTurnLock(string, string, string, []string) {}
func (f *stubConformanceArtifactFacade) ListCommentThreads(_ context.Context, req *corev1.ListCommentThreadsRequest) (*corev1.ListCommentThreadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*corev1.CommentThread
	for _, t := range f.threads {
		if req.GetTargetKind() != corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED && t.GetTargetKind() != req.GetTargetKind() {
			continue
		}
		if req.GetTargetId() != "" && t.GetTargetId() != req.GetTargetId() {
			continue
		}
		if !req.GetIncludeResolved() && t.GetStatus() == corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_RESOLVED {
			continue
		}
		out = append(out, t)
	}
	return &corev1.ListCommentThreadsResponse{Threads: out}, nil
}
func (f *stubConformanceArtifactFacade) CreateCommentThread(context.Context, *corev1.CreateCommentThreadRequest) (*corev1.CreateCommentThreadResponse, error) {
	return &corev1.CreateCommentThreadResponse{}, nil
}
func (f *stubConformanceArtifactFacade) ReplyCommentThread(_ context.Context, req *corev1.ReplyCommentThreadRequest) (*corev1.ReplyCommentThreadResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.threads[req.GetThreadId()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonCommentThreadNotFound, "thread not found", nil)
	}
	ent := &corev1.CommentEntry{
		CommentId:       fmt.Sprintf("cmt-%d", len(t.Entries)+1),
		ThreadId:        t.ThreadId,
		Seq:             uint32(len(t.Entries) + 1),
		AuthorKind:      req.GetAuthorKind(),
		AuthorSessionId: req.GetAuthorSessionId(),
		Body:            req.GetBody(),
	}
	t.Entries = append(t.Entries, ent)
	return &corev1.ReplyCommentThreadResponse{Thread: t, Entry: ent}, nil
}
func (f *stubConformanceArtifactFacade) SetCommentThreadResolved(_ context.Context, req *corev1.SetCommentThreadResolvedRequest) (*corev1.SetCommentThreadResolvedResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.threads[req.GetThreadId()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonCommentThreadNotFound, "thread not found", nil)
	}
	if req.GetResolved() {
		t.Status = corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_RESOLVED
	} else {
		t.Status = corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN
	}
	return &corev1.SetCommentThreadResolvedResponse{Thread: t}, nil
}
func (f *stubConformanceArtifactFacade) DeleteCommentThread(context.Context, *corev1.DeleteCommentThreadRequest) (*corev1.DeleteCommentThreadResponse, error) {
	return &corev1.DeleteCommentThreadResponse{}, nil
}
func (f *stubConformanceArtifactFacade) DeleteUnsentComment(context.Context, *corev1.DeleteUnsentCommentRequest) (*corev1.DeleteUnsentCommentResponse, error) {
	return &corev1.DeleteUnsentCommentResponse{}, nil
}
func (f *stubConformanceArtifactFacade) MarkCommentsSent(context.Context, *corev1.MarkCommentsSentRequest) (*corev1.MarkCommentsSentResponse, error) {
	return &corev1.MarkCommentsSentResponse{}, nil
}
func (f *stubConformanceArtifactFacade) ListArtifactTypes(context.Context, *corev1.ListArtifactTypesRequest) (*corev1.ListArtifactTypesResponse, error) {
	return &corev1.ListArtifactTypesResponse{}, nil
}
func (f *stubConformanceArtifactFacade) GetArtifactTypeGuidance(context.Context, *corev1.GetArtifactTypeGuidanceRequest) (*corev1.GetArtifactTypeGuidanceResponse, error) {
	return &corev1.GetArtifactTypeGuidanceResponse{}, nil
}
func (f *stubConformanceArtifactFacade) GetArtifactFileText(context.Context, string, uint64, string) ([]byte, error) {
	return nil, nil
}
func (f *stubConformanceArtifactFacade) ImportWorkspaceSource(context.Context, string, string, string) (string, uint64, string, error) {
	return "", 0, "", nil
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
