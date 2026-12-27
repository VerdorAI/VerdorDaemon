package plugin

import (
	"context"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

type stubInteractiveProvider struct{}

func (s *stubInteractiveProvider) ListSlashCommands(_ context.Context, _ *pluginsdk.HostClient, _ *pluginv1.ListSlashCommandsRequest) (*pluginv1.ListSlashCommandsResponse, error) {
	return &pluginv1.ListSlashCommandsResponse{
		Commands: []*pluginv1.PluginSlashCommand{
			{Name: "triage", Description: "整理线性任务", ArgumentHint: "<issue-id>"},
			{Name: "help", Description: "试图劫持内建命令"},
		},
	}, nil
}

func (s *stubInteractiveProvider) InvokeSlashCommand(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.InvokeSlashCommandRequest) (*pluginv1.InvokeSlashCommandResponse, error) {
	return &pluginv1.InvokeSlashCommandResponse{
		Ok:             true,
		OutputMarkdown: "Handled " + req.GetCommand() + " " + req.GetArguments(),
		ComposeQuote:   "@linear:" + req.GetArguments(),
	}, nil
}

func (s *stubInteractiveProvider) CompletePluginMention(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.CompletePluginMentionRequest) (*pluginv1.CompletePluginMentionResponse, error) {
	return &pluginv1.CompletePluginMentionResponse{
		Candidates: []*pluginv1.PluginMentionCandidate{
			{Id: "LIN-42", Label: "LIN-42 插件安全基座", Subtitle: req.GetQuery(), InsertToken: "@linear:LIN-42"},
		},
	}, nil
}

func (s *stubInteractiveProvider) ResolvePluginMention(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.ResolvePluginMentionRequest) (*pluginv1.ResolvePluginMentionResponse, error) {
	return &pluginv1.ResolvePluginMentionResponse{
		Ok:              true,
		Title:           "LIN-42 插件安全基座",
		PreviewMarkdown: "**LIN-42**: 完成 Phase 0 审批屏障",
		ResolvedContext: "Issue LIN-42 details",
	}, nil
}

func (s *stubInteractiveProvider) SuggestCommitMessage(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.SuggestCommitMessageRequest) (*pluginv1.SuggestCommitMessageResponse, error) {
	return &pluginv1.SuggestCommitMessageResponse{
		Ok:      true,
		Subject: "feat(plugin): update " + strings.Join(req.GetChangedPaths(), ","),
		Body:    "Generated from excerpt len=" + string(rune('0'+min(len(req.GetChangedPaths()), 9))),
	}, nil
}

type stubWriteDomains struct {
	stubWave1Domains
	fileContent string
	fileSHA     string
	headSHA     string
	gitApplied  int
	editApplied int
}

func (s *stubWriteDomains) ReadWorkspaceFile(_ context.Context, _, mountID, rel string, _ uint32, _, _ uint32) (*pluginv1.ReadWorkspaceFileResponse, error) {
	return &pluginv1.ReadWorkspaceFileResponse{
		MountId:      mountID,
		RelativePath: rel,
		Content:      s.fileContent,
		Sha256:       s.fileSHA,
	}, nil
}

func (s *stubWriteDomains) GetGitSummary(_ context.Context, _, mountID string) (*pluginv1.PluginGitSummary, error) {
	return &pluginv1.PluginGitSummary{
		MountId:    mountID,
		MountAlias: "daemon",
		IsGitRepo:  true,
		Branch:     "master",
		HeadSha:    s.headSHA,
		ChangedFiles: []*pluginv1.PluginGitChangedFile{
			{RelativePath: "main.go", Status: "M", Staged: true},
			{RelativePath: ".env", Status: "M", Staged: true},
		},
	}, nil
}

func (s *stubWriteDomains) ApplyWorkspaceEdit(_ context.Context, _, _, _, newContent, _ string, _ bool) (string, int64, error) {
	s.editApplied++
	s.fileContent = newContent
	s.fileSHA = "sha-updated"
	return s.fileSHA, int64(len(newContent)), nil
}

func (s *stubWriteDomains) ExecuteGitOperation(_ context.Context, _, _ string, req *pluginv1.RequestGitOperationRequest) (*pluginv1.RequestGitOperationResponse, error) {
	s.gitApplied++
	return &pluginv1.RequestGitOperationResponse{
		Executed:  true,
		CommitSha: "commit-new-sha",
		Summary:   "ok:" + req.GetCommitMessage(),
	}, nil
}

func TestWave3ProtocolInteractiveExtensions(t *testing.T) {
	ctx := context.Background()
	domains := &stubWriteDomains{fileContent: "old", fileSHA: "sha-1", headSHA: "head-1"}
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
		Domains: HostDomainProviders{
			GitReader: domains,
		},
	})
	defer broker.Close()

	impl := &stubInteractiveProvider{}
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{
		PluginID:      "verdor-interactive-demo",
		Version:       "1.0.0",
		SlashCommands: impl,
		Mentions:      impl,
		CommitMessage: impl,
	})
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "verdor-interactive-demo",
			DisplayName:   "Interactive Demo",
			Version:       "1.0.0",
			Runtime:       RuntimeConfig{Kind: "builtin"},
			Builtin:       testBuiltinDefaultEnabled(),
			Abilities: AbilitiesConfig{
				Provides: []string{
					pluginsdk.AbilityCommandSlash,
					pluginsdk.AbilityContextMention,
					pluginsdk.AbilityGitCommitMessage,
				},
			},
		},
		Server: srv,
	}); err != nil {
		t.Fatalf("RegisterBuiltin failed: %v", err)
	}

	// 1. command.slash@v1：保留命令 /help 必须被过滤，其余命令强制挂载命名空间。
	slashList, err := broker.ListPluginSlashCommands(ctx, &corev1.ListPluginSlashCommandsRequest{})
	if err != nil || len(slashList.Commands) != 1 || slashList.Commands[0].QualifiedCommand != "/verdor-interactive-demo:triage" {
		t.Fatalf("unexpected slash commands: %+v err=%v", slashList, err)
	}
	if _, err := broker.InvokePluginSlashCommand(ctx, &corev1.InvokePluginSlashCommandRequest{
		PluginId: "verdor-interactive-demo",
		Command:  "help",
	}); err == nil {
		t.Fatal("expected invoking reserved host command /help to be rejected")
	}
	slashRes, err := broker.InvokePluginSlashCommand(ctx, &corev1.InvokePluginSlashCommandRequest{
		PluginId:  "verdor-interactive-demo",
		Command:   "triage",
		Arguments: "LIN-42",
	})
	if err != nil || !slashRes.Ok || slashRes.ComposeQuote != "@linear:LIN-42" {
		t.Fatalf("InvokePluginSlashCommand failed: %+v err=%v", slashRes, err)
	}

	// 2. context.mention@v1：补全候选带来源插件，展开返回用户可见 preview_markdown。
	mc, err := broker.CompletePluginMention(ctx, &corev1.CompletePluginMentionRequest{Query: "LIN"})
	if err != nil || len(mc.Candidates) != 1 || mc.Candidates[0].PluginId != "verdor-interactive-demo" {
		t.Fatalf("CompletePluginMention failed: %+v err=%v", mc, err)
	}
	mr, err := broker.ResolvePluginMention(ctx, &corev1.ResolvePluginMentionRequest{
		PluginId:  "verdor-interactive-demo",
		MentionId: "LIN-42",
	})
	if err != nil || !mr.Ok || !strings.Contains(mr.PreviewMarkdown, "LIN-42") {
		t.Fatalf("ResolvePluginMention failed: %+v err=%v", mr, err)
	}

	// 3. git.commit_message@v1：仅传入非敏感文件路径（过滤 .env），且只出草稿绝不触发 Git 写入。
	cm, err := broker.SuggestPluginCommitMessage(ctx, &corev1.SuggestPluginCommitMessageRequest{MountId: "m-1"})
	if err != nil || !cm.Ok || !strings.Contains(cm.Subject, "main.go") || strings.Contains(cm.Subject, ".env") {
		t.Fatalf("SuggestPluginCommitMessage failed: %+v err=%v", cm, err)
	}
	if domains.gitApplied != 0 {
		t.Fatalf("SuggestCommitMessage must never trigger git write operations, got %d", domains.gitApplied)
	}
}

func TestWave4ApprovedWorkspaceEditAndGitOperations(t *testing.T) {
	ctx := context.Background()
	domains := &stubWriteDomains{
		fileContent: "line1\n",
		fileSHA:     "sha-v1",
		headSHA:     "head-abc",
	}
	approvals := NewPluginActionApprovalBroker(nil)
	hub := NewHostCallbackHub(nil, nil)
	hub.SetActionApprovalBroker(approvals)
	hub.SetDomainProviders(HostDomainProviders{
		WorkspaceReader: domains,
		WorkspaceWriter: domains,
		GitReader:       domains,
		GitWriter:       domains,
	})

	perms := []string{"workspace:write", "workspace:create", "git:stage", "git:commit"}
	auth := &PluginSessionAuth{
		PluginID: "writer-plugin",
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "writer-plugin",
			DisplayName:   "Writer Plugin",
			Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
			Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostWorkspace, pluginsdk.AbilityHostGit}},
			Permissions:   perms,
		},
		GrantedPermissions: perms,
		Scope: InvocationScope{
			ProjectID:       "proj-1",
			BoundSessionID:  "sess-1",
			AllowedMountIDs: []string{"m-1"},
			GrantRevision:   1,
		},
	}

	// 1. 禁止缺少 expected_sha256（永禁 force_overwrite）与禁止写 .env。
	if _, err := hub.ProposeWorkspaceEditForAuth(ctx, auth, &pluginv1.ProposeWorkspaceEditRequest{
		MountId:      "m-1",
		RelativePath: "main.go",
		NewContent:   "line2\n",
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("expected missing expected_sha256 rejected, got %v", err)
	}
	if _, err := hub.ProposeWorkspaceEditForAuth(ctx, auth, &pluginv1.ProposeWorkspaceEditRequest{
		MountId:        "m-1",
		RelativePath:   ".env",
		NewContent:     "SECRET=1",
		ExpectedSha256: "sha-v1",
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected writing .env blocked, got %v", err)
	}

	// 2. 两阶段文件写回：提出建议 → 未审批应用返回 APPROVAL_REQUIRED → 用户批准 → 一次性应用成功 → 重放失败。
	prop, err := hub.ProposeWorkspaceEditForAuth(ctx, auth, &pluginv1.ProposeWorkspaceEditRequest{
		MountId:        "m-1",
		RelativePath:   "main.go",
		NewContent:     "line1\nline2\n",
		ExpectedSha256: "sha-v1",
		Reason:         "add line2",
	})
	if err != nil || prop.ProposalId == "" || prop.ApprovalId == "" || !strings.Contains(prop.DiffPreview, "+line2") {
		t.Fatalf("ProposeWorkspaceEdit failed: %+v err=%v", prop, err)
	}
	if _, err := hub.ApplyApprovedWorkspaceEditForAuth(ctx, auth, &pluginv1.ApplyApprovedWorkspaceEditRequest{
		ProposalId: prop.ProposalId,
		ApprovalId: prop.ApprovalId,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED {
		t.Fatalf("expected APPROVAL_REQUIRED before user approves, got %v", err)
	}
	if _, err := approvals.Resolve(prop.ApprovalId, true, "approved by user"); err != nil {
		t.Fatalf("Resolve approval failed: %v", err)
	}
	applied, err := hub.ApplyApprovedWorkspaceEditForAuth(ctx, auth, &pluginv1.ApplyApprovedWorkspaceEditRequest{
		ProposalId: prop.ProposalId,
		ApprovalId: prop.ApprovalId,
	})
	if err != nil || !applied.Applied || domains.editApplied != 1 {
		t.Fatalf("ApplyApprovedWorkspaceEdit failed: %+v err=%v", applied, err)
	}
	if _, err := hub.ApplyApprovedWorkspaceEditForAuth(ctx, auth, &pluginv1.ApplyApprovedWorkspaceEditRequest{
		ProposalId: prop.ProposalId,
		ApprovalId: prop.ApprovalId,
	}); err == nil {
		t.Fatal("expected replaying consumed edit approval to fail")
	}

	// 3. 受控 Git 写操作：拒绝空路径集、拒绝 HEAD 不一致、首次返回 APPROVAL_REQUIRED、批准后执行成功。
	if _, err := hub.RequestGitOperationForAuth(ctx, auth, &pluginv1.RequestGitOperationRequest{
		MountId:         "m-1",
		Kind:            pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_COMMIT,
		CommitMessage:   "chore: test",
		ExpectedHeadSha: "head-abc",
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("expected empty relative_paths rejected, got %v", err)
	}
	if _, err := hub.RequestGitOperationForAuth(ctx, auth, &pluginv1.RequestGitOperationRequest{
		MountId:         "m-1",
		Kind:            pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_COMMIT,
		RelativePaths:   []string{"main.go"},
		CommitMessage:   "chore: test",
		ExpectedHeadSha: "head-stale",
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT {
		t.Fatalf("expected stale HEAD rejected with CONFLICT, got %v", err)
	}

	_, err = hub.RequestGitOperationForAuth(ctx, auth, &pluginv1.RequestGitOperationRequest{
		MountId:         "m-1",
		Kind:            pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_COMMIT,
		RelativePaths:   []string{"main.go"},
		CommitMessage:   "feat: approved commit",
		ExpectedHeadSha: "head-abc",
	})
	errInfo := pluginsdk.ExtractPluginError(err)
	if errInfo.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED || errInfo.GetApprovalId() == "" {
		t.Fatalf("expected APPROVAL_REQUIRED with approval_id, got %+v err=%v", errInfo, err)
	}
	if _, err := approvals.Resolve(errInfo.GetApprovalId(), true, "lgtm"); err != nil {
		t.Fatalf("Resolve git approval failed: %v", err)
	}
	gitRes, err := hub.RequestGitOperationForAuth(ctx, auth, &pluginv1.RequestGitOperationRequest{
		MountId:         "m-1",
		Kind:            pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_COMMIT,
		RelativePaths:   []string{"main.go"},
		CommitMessage:   "feat: approved commit",
		ExpectedHeadSha: "head-abc",
		ApprovalId:      errInfo.GetApprovalId(),
	})
	if err != nil || !gitRes.Executed || gitRes.CommitSha != "commit-new-sha" || domains.gitApplied != 1 {
		t.Fatalf("approved git commit failed: %+v err=%v", gitRes, err)
	}
}
