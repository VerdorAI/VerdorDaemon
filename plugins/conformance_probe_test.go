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
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// conformanceProbe 补齐 verdor-github 未索取的 8 项开放 Ability（含 artifact.type@v1 与 host.artifact@v1）、
// 两阶段写回审批与跨作用域/内部快照命名空间安全探针。
type conformanceProbe struct{}

func (p *conformanceProbe) Tools() []*pluginv1.ToolDefinition {
	return []*pluginv1.ToolDefinition{
		{Name: "exercise_remaining", Description: "exercise remaining open abilities"},
		{Name: "apply_approved", Description: "apply approved proposals"},
		{Name: "cross_scope_probe", Description: "verify scope and git ref isolation"},
	}
}

func (p *conformanceProbe) CallTool(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if host == nil {
		return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "nil host"}, nil
	}
	switch req.GetToolName() {
	case "exercise_remaining":
		if _, err := host.SendSessionPrompt(ctx, &pluginv1.SendSessionPromptRequest{
			SessionId: "sess-1", Prompt: "quoted context", QuoteOnly: true,
		}); err != nil {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "host.session: " + err.Error()}, nil
		}
		deliv, err := host.Delivery().DeliverTurn(ctx, &pluginv1.DeliverSessionTurnRequest{
			SessionId: "sess-1", Prompt: "enqueue turn",
			Intent: pluginv1.PluginDeliveryIntent_PLUGIN_DELIVERY_INTENT_ENQUEUE, IdempotencyKey: "probe-key-1",
		})
		if err != nil || !deliv.GetOk() {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("host.session_delivery: %v %+v", err, deliv)}, nil
		}
		usageResp, err := host.Usage().GetSummary(ctx, &pluginv1.GetUsageSummaryRequest{
			Scope: pluginv1.PluginUsageScope_PLUGIN_USAGE_SCOPE_PROJECT,
		})
		if err != nil || usageResp.GetTotalTokens() == 0 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("host.usage: %v %+v", err, usageResp)}, nil
		}
		catResp, err := host.Catalog().GetHostCatalog(ctx, &pluginv1.GetHostCatalogRequest{})
		if err != nil || len(catResp.GetHarnesses()) == 0 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("host.catalog: %v %+v", err, catResp)}, nil
		}
		propResp, err := host.Workspace().ProposeEdit(ctx, &pluginv1.ProposeWorkspaceEditRequest{
			MountId: "m-1", RelativePath: "notes.md", NewContent: "updated", ExpectedSha256: "sha-old", Reason: "conformance test",
		})
		if err != nil || propResp.GetApprovalId() == "" || propResp.GetProposalId() == "" {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("workspace.propose: %v %+v", err, propResp)}, nil
		}
		gitOp, err := host.Git().RequestOperation(ctx, &pluginv1.RequestGitOperationRequest{
			MountId: "m-1", Kind: pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_STAGE,
			RelativePaths: []string{"notes.md"}, ExpectedHeadSha: "951e094", Reason: "stage note",
		})
		gitApprovalID := gitOp.GetApprovalId()
		if err != nil {
			pe := pluginsdk.ExtractPluginError(err)
			if pe.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED || pe.GetApprovalId() == "" {
				return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("git.op: %v %+v", err, pe)}, nil
			}
			gitApprovalID = pe.GetApprovalId()
		}

		// 验证 host.git@v1 新增 4 个历史/对比 RPC。
		if commitsResp, cErr := host.Git().ListCommits(ctx, &pluginv1.ListGitCommitsRequest{MountId: "m-1", Limit: 5}); cErr != nil || len(commitsResp.GetCommits()) == 0 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("git.list_commits: %v", cErr)}, nil
		}
		if diffResp, dErr := host.Git().GetCommitFileDiff(ctx, &pluginv1.GetGitCommitFileDiffRequest{MountId: "m-1", CommitSha: "951e094", RelativePath: "plugins/registry.go"}); dErr != nil || diffResp.GetUnifiedDiff() == "" {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("git.commit_diff: %v", dErr)}, nil
		}
		if cmpResp, cmpErr := host.Git().CompareRefs(ctx, &pluginv1.CompareGitRefsRequest{MountId: "m-1", BaseRef: "main", HeadRef: "HEAD"}); cmpErr != nil || cmpResp.GetAheadCount() == 0 {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("git.compare_refs: %v", cmpErr)}, nil
		}

		// 验证 host.artifact@v1 全部 10 个全 Unary 作用域回调。
		newArtID, err := exerciseProbeArtifacts(ctx, host)
		if err != nil {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}

		raw, _ := json.Marshal(map[string]string{
			"proposal_id":   propResp.GetProposalId(),
			"edit_approval": propResp.GetApprovalId(),
			"git_approval":  gitApprovalID,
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
			ProposalId: in.ProposalID, ApprovalId: in.EditApproval,
		})
		if err != nil || !applied.GetApplied() {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("apply edit: %v", err)}, nil
		}
		gitRes, err := host.Git().RequestOperation(ctx, &pluginv1.RequestGitOperationRequest{
			MountId: "m-1", Kind: pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_STAGE,
			RelativePaths: []string{"notes.md"}, ExpectedHeadSha: "951e094", ApprovalId: in.GitApproval,
		})
		if err != nil || !gitRes.GetExecuted() {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: fmt.Sprintf("exec git: %v", err)}, nil
		}
		return &pluginv1.CallToolResponse{Ok: true, OutputText: "applied"}, nil

	case "cross_scope_probe":
		_, sessErr := host.Session().GetContext(ctx, &pluginv1.GetSessionContextRequest{SessionId: "sess-other"})
		_, artErr := host.Artifact().GetScopedArtifact(ctx, &pluginv1.GetScopedArtifactRequest{ArtifactId: "art-other-proj"})
		_, blobErr := host.Artifact().ReadBlobChunk(ctx, &pluginv1.ReadArtifactBlobChunkRequest{
			ArtifactId: "art-seeded-1", BlobSha256: "sha-other-proj-secret", MaxBytes: 1024,
		})
		_, mountErr := host.Git().ListCommits(ctx, &pluginv1.ListGitCommitsRequest{MountId: "m-other"})
		_, refErr := host.Git().CompareRefs(ctx, &pluginv1.CompareGitRefsRequest{MountId: "m-1", BaseRef: "refs/verdor/snap-1", HeadRef: "HEAD"})
		if sessErr == nil || artErr == nil || blobErr == nil || mountErr == nil || refErr == nil {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "expected isolation errors on all cross-scope probes"}, nil
		}
		return &pluginv1.CallToolResponse{
			Ok: true,
			OutputText: fmt.Sprintf("session=%s|artifact=%s|blob=%s|mount=%s|ref=%s",
				pluginsdk.ExtractPluginError(sessErr).GetCode().String(),
				pluginsdk.ExtractPluginError(artErr).GetCode().String(),
				pluginsdk.ExtractPluginError(blobErr).GetCode().String(),
				pluginsdk.ExtractPluginError(mountErr).GetCode().String(),
				pluginsdk.ExtractPluginError(refErr).GetCode().String(),
			),
		}, nil
	}
	return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "unknown"}, nil
}

func exerciseProbeArtifacts(ctx context.Context, host *pluginsdk.HostClient) (string, error) {
	if listed, err := host.Artifact().ListScopedArtifacts(ctx, &pluginv1.ListScopedArtifactsRequest{}); err != nil || len(listed.GetArtifacts()) == 0 {
		return "", fmt.Errorf("artifact.list: %v", err)
	}
	created, err := host.Artifact().CreateArtifact(ctx, &pluginv1.CreatePluginArtifactRequest{
		Title: "Probe Created Diagram", TypeName: "probe-diagram", Note: "v1",
		Files: []*pluginv1.PluginArtifactFileInput{{Path: "diagram.mmd", InlineContent: []byte("graph TD\nA-->B\n"), MimeType: "text/plain"}},
	})
	if err != nil || created.GetArtifact().GetArtifactId() == "" {
		return "", fmt.Errorf("artifact.create: %v", err)
	}
	artID := created.GetArtifact().GetArtifactId()
	blobPayload := []byte("graph TD\nA-->B-->C\n")
	upResp, err := host.Artifact().UploadBlobChunk(ctx, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Offset: 0, Chunk: blobPayload, TotalBytes: uint64(len(blobPayload)), IsFinal: true,
	})
	if err != nil || !upResp.GetFinalized() {
		return "", fmt.Errorf("artifact.upload: %v", err)
	}
	if upd, err := host.Artifact().UpdateArtifact(ctx, &pluginv1.UpdatePluginArtifactRequest{
		ArtifactId: artID, BaseVersion: 1, Note: "v2",
		Files: []*pluginv1.PluginArtifactFileInput{{Path: "diagram.mmd", BlobSha256: upResp.GetBlobSha256(), MimeType: "text/plain"}},
	}); err != nil || upd.GetVersionMeta().GetVersion() != 2 {
		return "", fmt.Errorf("artifact.update: %v", err)
	}
	if _, err := host.Artifact().GetScopedArtifact(ctx, &pluginv1.GetScopedArtifactRequest{ArtifactId: artID}); err != nil {
		return "", fmt.Errorf("artifact.get: %v", err)
	}
	if _, err := host.Artifact().GetScopedArtifactVersion(ctx, &pluginv1.GetScopedArtifactVersionRequest{ArtifactId: artID, Version: 1}); err != nil {
		return "", fmt.Errorf("artifact.get_version: %v", err)
	}
	if rc, err := host.Artifact().ReadBlobChunk(ctx, &pluginv1.ReadArtifactBlobChunkRequest{
		ArtifactId: artID, BlobSha256: upResp.GetBlobSha256(), MaxBytes: 4096,
	}); err != nil || string(rc.GetChunk()) != string(blobPayload) {
		return "", fmt.Errorf("artifact.read_chunk: %v", err)
	}
	if _, err := host.Artifact().ListScopedComments(ctx, &pluginv1.ListScopedCommentsRequest{ArtifactId: "art-seeded-1", IncludeResolved: true}); err != nil {
		return "", fmt.Errorf("artifact.list_comments: %v", err)
	}
	if _, err := host.Artifact().ReplyScopedComment(ctx, &pluginv1.ReplyScopedCommentRequest{ThreadId: "thr-seeded-1", Body: "addressed"}); err != nil {
		return "", fmt.Errorf("artifact.reply_comment: %v", err)
	}
	if _, err := host.Artifact().ResolveScopedComment(ctx, &pluginv1.ResolveScopedCommentRequest{ThreadId: "thr-seeded-1", Resolved: true}); err != nil {
		return "", fmt.Errorf("artifact.resolve_comment: %v", err)
	}
	return artID, nil
}

func (p *conformanceProbe) RenderTui(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error) {
	return &pluginv1.RenderTuiResponse{
		FrameRev: req.GetLastFrameRev() + 1, AnsiFrame: "Verdor TUI Probe Frame",
		DirtyRows: []*pluginv1.TuiDirtyRow{{Row: 0, AnsiLine: "row-0"}},
	}, nil
}

func (p *conformanceProbe) GetArtifactTypeGuidance(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.GetArtifactTypeGuidanceRequest) (*pluginv1.GetArtifactTypeGuidanceResponse, error) {
	refMd := ""
	if req.GetReferenceName() == "syntax" {
		refMd = "## Probe Diagram Syntax\nUse `graph TD`."
	}
	return &pluginv1.GetArtifactTypeGuidanceResponse{
		TypeName: req.GetTypeName(), FormatVersion: 1, GuidanceMarkdown: "# Probe Diagram Dynamic Guidance",
		ReferenceName: req.GetReferenceName(), ReferenceMarkdown: refMd,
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
		Entries: []*pluginv1.PluginArtifactDiffEntry{{Path: "diagram.mmd", ChangeKind: "modified", SectionLabel: "nodes", BeforeExcerpt: "A-->B", AfterExcerpt: "A-->B-->C"}},
	}, nil
}

func (p *conformanceProbe) MigrateArtifact(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.MigrateArtifactRequest) (*pluginv1.MigrateArtifactResponse, error) {
	return &pluginv1.MigrateArtifactResponse{
		Migrated: true, NewFormatVersion: req.GetToFormatVersion(),
		Files: []*pluginv1.PluginArtifactFileInput{{Path: "diagram.mmd", InlineContent: []byte("flowchart TD\nA-->B\n"), MimeType: "text/plain"}},
	}, nil
}

func (p *conformanceProbe) ExportArtifact(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.ExportArtifactRequest) (*pluginv1.ExportArtifactResponse, error) {
	svg := []byte("<svg><text>" + req.GetArtifactId() + "</text></svg>")
	up, err := host.Artifact().UploadBlobChunk(ctx, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Offset: 0, Chunk: svg, TotalBytes: uint64(len(svg)), IsFinal: true,
	})
	if err != nil {
		return nil, err
	}
	return &pluginv1.ExportArtifactResponse{BlobSha256: up.GetBlobSha256(), MimeType: "image/svg+xml", SuggestedFilename: "diagram.svg", SizeBytes: up.GetSizeBytes()}, nil
}

func registerConformanceProbe(t *testing.T, broker *plugin.Broker) *conformanceProbe {
	t.Helper()
	probe := &conformanceProbe{}
	defaultOn := true
	m := &plugin.Manifest{
		SchemaVersion: 1, ID: "verdor-conformance-probe", DisplayName: "Conformance Probe", Version: "0.2.0",
		Runtime: plugin.RuntimeConfig{Kind: "builtin", MinHostProtocol: 1},
		Builtin: &plugin.BuiltinManifestConfig{Stage: plugin.BuiltinStageStable, DefaultEnabled: &defaultOn},
		Abilities: plugin.AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityAITools, pluginsdk.AbilityUIIframe, pluginsdk.AbilityUITuiCanvas, pluginsdk.AbilityArtifactType},
			Uses: []string{
				pluginsdk.AbilityHostSession, pluginsdk.AbilityHostSessionRead, pluginsdk.AbilityHostSessionDelivery,
				pluginsdk.AbilityHostWorkspace, pluginsdk.AbilityHostGit, pluginsdk.AbilityHostUsage,
				pluginsdk.AbilityHostCatalog, pluginsdk.AbilityHostArtifact,
			},
		},
		Permissions: []string{
			"session:context", "session:deliver", "session:delivery_read", "workspace:read", "workspace:write",
			"git:status", "git:diff", "git:history", "git:stage", "usage:project", "catalog:read",
			"artifact:read", "artifact:write", "artifact:comment",
		},
		Tools: []plugin.ToolConfig{
			{Name: "exercise_remaining", Description: "exercise"},
			{Name: "apply_approved", Description: "apply"},
			{Name: "cross_scope_probe", Description: "scope"},
		},
		ArtifactTypes: []plugin.ArtifactTypeManifest{{
			TypeName: "probe-diagram", DisplayName: "Probe Diagram", FormatVersion: 1, EntryFile: "diagram.mmd",
			Guidance: "# Probe Diagram Static Guidance", References: []plugin.ArtifactTypeReference{{Name: "syntax", Content: "graph TD"}},
			Viewer: &plugin.ArtifactTypeViewerConfig{Kind: "sdui"},
		}},
	}
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: m.ID, Version: m.Version, Tools: probe, TuiCanvas: probe, ArtifactTypes: probe})
	assets := fstest.MapFS{"ui/index.html": {Data: []byte("<html><body>iframe-ok</body></html>")}}
	if err := broker.RegisterBuiltin(plugin.BuiltinPluginEntry{
		Manifest: m, ManifestRaw: []byte(`{"schemaVersion":1,"id":"verdor-conformance-probe","runtime":{"kind":"builtin"}}`),
		AssetsFS: assets, Server: srv,
	}); err != nil {
		t.Fatalf("RegisterBuiltin probe failed: %v", err)
	}
	return probe
}

func runConformanceProbeAssertions(t *testing.T, ctx context.Context, broker *plugin.Broker, ghInfo *corev1.PluginInfo) {
	t.Helper()
	assetResp, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{PluginId: "verdor-conformance-probe", AssetPath: "index.html"})
	if err != nil || !strings.Contains(string(assetResp.GetContent()), "iframe-ok") {
		t.Fatalf("ui.iframe@v1 read failed: %+v err=%v", assetResp, err)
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

	if types := broker.ListPluginArtifactTypes(ctx, ""); len(types) != 1 || types[0].GetTypeName() != "probe-diagram" {
		t.Fatalf("expected 1 probe-diagram artifact type, got %+v", types)
	}
	if g, err := broker.GetPluginArtifactTypeGuidance(ctx, "probe-diagram", "syntax", "", "zh-CN"); err != nil || !strings.Contains(g.GetGuidanceMarkdown(), "Dynamic Guidance") {
		t.Fatalf("GetPluginArtifactTypeGuidance failed: %+v err=%v", g, err)
	}
	if vr, err := broker.ValidatePluginArtifact(ctx, "verdor-conformance-probe", "probe-diagram", 1, []contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd"}}, "zh-CN"); err != nil || !vr.Valid {
		t.Fatalf("ValidatePluginArtifact failed: %+v err=%v", vr, err)
	}
	if de, err := broker.DiffPluginArtifact(ctx, "verdor-conformance-probe", "probe-diagram", 1, 1, []contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd"}}, []contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd"}}, "zh-CN"); err != nil || len(de) != 1 {
		t.Fatalf("DiffPluginArtifact failed: %+v err=%v", de, err)
	}
	if mig, fmtVer, _, err := broker.MigratePluginArtifact(ctx, "verdor-conformance-probe", "probe-diagram", 1, 2, []contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd"}}, "zh-CN"); err != nil || !mig || fmtVer != 2 {
		t.Fatalf("MigratePluginArtifact failed: mig=%v fmt=%d err=%v", mig, fmtVer, err)
	}
	if exp, err := broker.ExportPluginArtifact(ctx, "verdor-conformance-probe", approvals.ArtifactID, 2, "probe-diagram", 1, "svg", []contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd"}}, "zh-CN"); err != nil || exp.BlobSHA256 == "" {
		t.Fatalf("ExportPluginArtifact failed: %+v err=%v", exp, err)
	}

	scopeOut, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__verdor-conformance-probe__cross_scope_probe", `{}`)
	if err != nil ||
		!strings.Contains(scopeOut, "session=PLUGIN_ERROR_CODE_SCOPE_MISMATCH") ||
		!strings.Contains(scopeOut, "artifact=PLUGIN_ERROR_CODE_SCOPE_MISMATCH") ||
		!strings.Contains(scopeOut, "blob=PLUGIN_ERROR_CODE_SCOPE_MISMATCH") ||
		!strings.Contains(scopeOut, "mount=PLUGIN_ERROR_CODE_SCOPE_MISMATCH") ||
		!strings.Contains(scopeOut, "ref=PLUGIN_ERROR_CODE_PERMISSION_DENIED") {
		t.Fatalf("expected SCOPE_MISMATCH & refs/verdor/* PERMISSION_DENIED, got out=%q err=%v", scopeOut, err)
	}

	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId: "verdor-github", ManifestHash: ghInfo.GetManifestHash(),
		Trusted: true, Enabled: false, GrantedPermissions: ghInfo.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("disable verdor-github failed: %v", err)
	}
	if _, err := broker.ExecuteAITool(ctx, "", "sess-1", "plugin__verdor-github__get_pull_request", `{"number":251}`); err == nil {
		t.Fatal("expected disabled verdor-github tool call rejected")
	}
}
