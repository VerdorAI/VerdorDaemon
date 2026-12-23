package plugin

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出协议级零新 UI 骨架交互扩展 RPC（Wave 3）
// ==============================

const (
	slashListTimeout       = 5 * time.Second
	slashInvokeTimeout     = 15 * time.Second
	mentionCompleteTimeout = 2 * time.Second
	mentionResolveTimeout  = 5 * time.Second
	commitSuggestTimeout   = 10 * time.Second
	maxCommitDiffExcerpt   = 32 * 1024
)

// reservedHostSlashCommands 列举严禁插件覆盖或劫持的宿主内建安全斜杠命令。
var reservedHostSlashCommands = map[string]struct{}{
	"help":        {},
	"clear":       {},
	"clear-draft": {},
	"reset":       {},
	"compact":     {},
	"undo":        {},
	"rollback":    {},
	"redo":        {},
	"approve":     {},
	"deny":        {},
	"exit":        {},
	"quit":        {},
	"settings":    {},
	"trust":       {},
	"new":         {},
	"fork":        {},
	"recap":       {},
}

// ListPluginSlashCommands 聚合所有已信任启用且声明 `command.slash@v1` 插件注册的命名空间斜杠命令。
func (b *Broker) ListPluginSlashCommands(ctx context.Context, req *corev1.ListPluginSlashCommandsRequest) (*corev1.ListPluginSlashCommandsResponse, error) {
	wsRoot := ""
	projectID := ""
	sessionID := ""
	if req != nil {
		wsRoot = req.GetWorkspaceRoot()
		projectID = req.GetProjectId()
		sessionID = req.GetSessionId()
	}
	pluginsEnabled, all := b.discover(ctx, wsRoot)
	resp := &corev1.ListPluginSlashCommandsResponse{}
	if !pluginsEnabled {
		return resp, nil
	}
	for _, dp := range all {
		if b.requireExecutable(dp) != nil || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityCommandSlash) {
			continue
		}
		if err := b.precompileWasmPlugin(ctx, dp); err != nil {
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, slashListTimeout)
		auth := b.resolveAuthWithHint(callCtx, dp, wsRoot, projectID, sessionID)
		pResp, err := b.dispatchListSlashCommands(callCtx, dp, auth, &pluginv1.ListSlashCommandsRequest{
			SessionId: sessionID,
			ProjectId: auth.Scope.ProjectID,
			Locale:    resolvePluginLocale(ctx, ""),
		})
		cancel()
		if err != nil || pResp == nil {
			continue
		}
		for _, cmd := range pResp.GetCommands() {
			if cmd == nil {
				continue
			}
			qualified, ok := qualifyPluginSlashCommand(dp.manifest.ID, cmd.GetName())
			if !ok {
				continue
			}
			resp.Commands = append(resp.Commands, &corev1.PluginSlashCommandDescriptor{
				PluginId:          dp.manifest.ID,
				PluginDisplayName: dp.manifest.DisplayName,
				Name:              strings.TrimPrefix(strings.TrimSpace(cmd.GetName()), "/"),
				QualifiedCommand:  qualified,
				Description:       cmd.GetDescription(),
				ArgumentHint:      cmd.GetArgumentHint(),
			})
		}
	}
	return resp, nil
}

// InvokePluginSlashCommand 在绑定的调用作用域内执行指定插件注册的命名空间斜杠命令。
func (b *Broker) InvokePluginSlashCommand(ctx context.Context, req *corev1.InvokePluginSlashCommandRequest) (*corev1.InvokePluginSlashCommandResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" || strings.TrimSpace(req.GetCommand()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id and command are required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutableCtx(ctx, dp); err != nil {
		return nil, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityCommandSlash) {
		return nil, status.Errorf(codes.Unimplemented, "plugin %q does not provide command.slash@v1", dp.manifest.ID)
	}
	if _, ok := qualifyPluginSlashCommand(dp.manifest.ID, req.GetCommand()); !ok {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPluginPermissionDenied,
			fmt.Sprintf("command %q conflicts with reserved host command", req.GetCommand()),
			map[string]string{
				"plugin_name": pluginDisplayName(dp, dp.manifest.ID),
				"plugin_id":   dp.manifest.ID,
				"permission":  pluginsdk.AbilityCommandSlash,
			},
		))
	}

	if err := b.precompileWasmPlugin(ctx, dp); err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q precompile wasm failed: %v", dp.manifest.ID, err)
	}

	callCtx, cancel := context.WithTimeout(ctx, slashInvokeTimeout)
	defer cancel()
	auth := b.resolveAuthWithHint(callCtx, dp, req.GetWorkspaceRoot(), req.GetProjectId(), req.GetSessionId())
	pResp, err := b.dispatchInvokeSlashCommand(callCtx, dp, auth, &pluginv1.InvokeSlashCommandRequest{
		Command:   strings.TrimPrefix(strings.TrimSpace(req.GetCommand()), "/"),
		Arguments: req.GetArguments(),
		SessionId: auth.Scope.BoundSessionID,
		ProjectId: auth.Scope.ProjectID,
		Locale:    resolvePluginLocale(ctx, ""),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q InvokeSlashCommand failed: %v", dp.manifest.ID, err)
	}
	out := &corev1.InvokePluginSlashCommandResponse{
		Ok:             pResp.GetOk(),
		OutputMarkdown: pResp.GetOutputMarkdown(),
		ComposeQuote:   pResp.GetComposeQuote(),
		ErrorMessage:   pResp.GetErrorMessage(),
	}
	if !out.Ok {
		if reason, meta := classifyPluginResponseFailure(dp, dp.manifest.ID, out.ErrorMessage); reason != "" {
			out.ErrorReason = reason
			out.ErrorMetadata = meta
		}
	}
	return out, nil
}

// CompletePluginMention 聚合所有已启用 `context.mention@v1` 插件贡献的外部资源 @-Mention 候选项（单插件超时 2s）。
func (b *Broker) CompletePluginMention(ctx context.Context, req *corev1.CompletePluginMentionRequest) (*corev1.CompletePluginMentionResponse, error) {
	wsRoot := ""
	projectID := ""
	sessionID := ""
	query := ""
	limit := uint32(15)
	if req != nil {
		wsRoot = req.GetWorkspaceRoot()
		projectID = req.GetProjectId()
		sessionID = req.GetSessionId()
		query = strings.TrimSpace(req.GetQuery())
		limit = clampLimit(req.GetLimit(), 15, 50)
	}
	pluginsEnabled, all := b.discover(ctx, wsRoot)
	resp := &corev1.CompletePluginMentionResponse{}
	if !pluginsEnabled {
		return resp, nil
	}
	for _, dp := range all {
		if b.requireExecutable(dp) != nil || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityContextMention) {
			continue
		}
		if err := b.precompileWasmPlugin(ctx, dp); err != nil {
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, mentionCompleteTimeout)
		auth := b.resolveAuthWithHint(callCtx, dp, wsRoot, projectID, sessionID)
		pResp, err := b.dispatchCompleteMention(callCtx, dp, auth, &pluginv1.CompletePluginMentionRequest{
			Query:     query,
			SessionId: auth.Scope.BoundSessionID,
			ProjectId: auth.Scope.ProjectID,
			Limit:     limit,
			Locale:    resolvePluginLocale(ctx, ""),
		})
		cancel()
		if err != nil || pResp == nil {
			continue
		}
		for _, c := range pResp.GetCandidates() {
			if c == nil || strings.TrimSpace(c.GetId()) == "" {
				continue
			}
			resp.Candidates = append(resp.Candidates, &corev1.PluginMentionCandidateItem{
				PluginId:          dp.manifest.ID,
				PluginDisplayName: dp.manifest.DisplayName,
				Id:                c.GetId(),
				Label:             c.GetLabel(),
				Subtitle:          c.GetSubtitle(),
				InsertToken:       c.GetInsertToken(),
				Icon:              c.GetIcon(),
			})
			if uint32(len(resp.Candidates)) >= limit {
				return resp, nil
			}
		}
	}
	return resp, nil
}

// ResolvePluginMention 展开用户选中的插件 @-Mention 候选，返回插入正文前可见预览摘要与展开上下文。
func (b *Broker) ResolvePluginMention(ctx context.Context, req *corev1.ResolvePluginMentionRequest) (*corev1.ResolvePluginMentionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" || strings.TrimSpace(req.GetMentionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id and mention_id are required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutableCtx(ctx, dp); err != nil {
		return nil, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityContextMention) {
		return nil, status.Errorf(codes.Unimplemented, "plugin %q does not provide context.mention@v1", dp.manifest.ID)
	}

	if err := b.precompileWasmPlugin(ctx, dp); err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q precompile wasm failed: %v", dp.manifest.ID, err)
	}

	callCtx, cancel := context.WithTimeout(ctx, mentionResolveTimeout)
	defer cancel()
	auth := b.resolveAuthWithHint(callCtx, dp, req.GetWorkspaceRoot(), req.GetProjectId(), req.GetSessionId())
	pResp, err := b.dispatchResolveMention(callCtx, dp, auth, &pluginv1.ResolvePluginMentionRequest{
		MentionId:   strings.TrimSpace(req.GetMentionId()),
		InsertToken: req.GetInsertToken(),
		SessionId:   auth.Scope.BoundSessionID,
		ProjectId:   auth.Scope.ProjectID,
		Locale:      resolvePluginLocale(ctx, ""),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q ResolvePluginMention failed: %v", dp.manifest.ID, err)
	}
	return &corev1.ResolvePluginMentionResponse{
		Ok:              pResp.GetOk(),
		Title:           pResp.GetTitle(),
		PreviewMarkdown: pResp.GetPreviewMarkdown(),
		ResolvedContext: pResp.GetResolvedContext(),
		ErrorMessage:    pResp.GetErrorMessage(),
	}, nil
}

// SuggestPluginCommitMessage 从已启用 `git.commit_message@v1` 插件生成提交说明草稿；
// 宿主仅传入限长脱敏后的 Git Diff 摘要，绝不直接触发提交操作。
func (b *Broker) SuggestPluginCommitMessage(ctx context.Context, req *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	wsRoot := req.GetWorkspaceRoot()
	var target *discoveredPlugin
	if pid := strings.TrimSpace(req.GetPluginId()); pid != "" {
		var err error
		target, err = b.findPlugin(ctx, wsRoot, pid)
		if err != nil {
			return nil, err
		}
		if err := b.requireExecutableCtx(ctx, target); err != nil {
			return nil, err
		}
		if !target.manifest.HasProvidedAbility(pluginsdk.AbilityGitCommitMessage) {
			return nil, status.Errorf(codes.Unimplemented, "plugin %q does not provide git.commit_message@v1", target.manifest.ID)
		}
	} else {
		pluginsEnabled, all := b.discover(ctx, wsRoot)
		if !pluginsEnabled {
			return nil, status.Error(codes.FailedPrecondition, "plugins are disabled")
		}
		for _, dp := range all {
			if b.requireExecutable(dp) == nil && dp.manifest.HasProvidedAbility(pluginsdk.AbilityGitCommitMessage) {
				target = dp
				break
			}
		}
		if target == nil {
			return nil, status.Error(codes.NotFound, "no enabled git.commit_message@v1 plugin available")
		}
	}

	if err := b.precompileWasmPlugin(ctx, target); err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q precompile wasm failed: %v", target.manifest.ID, err)
	}

	callCtx, cancel := context.WithTimeout(ctx, commitSuggestTimeout)
	defer cancel()
	auth := b.resolveAuthWithHint(callCtx, target, wsRoot, req.GetProjectId(), "")

	mountID := strings.TrimSpace(req.GetMountId())
	if mountID == "" && len(auth.Scope.AllowedMountIDs) > 0 {
		mountID = auth.Scope.AllowedMountIDs[0]
	}

	pReq := &pluginv1.SuggestCommitMessageRequest{
		MountId: mountID,
		Locale:  resolvePluginLocale(ctx, req.GetLocale()),
	}
	// 由宿主侧安全采集非敏感文件的限长 Diff 摘要喂给插件。
	if gitReader := b.callback.domainProviders().GitReader; gitReader != nil && mountID != "" {
		if sum, sErr := gitReader.GetGitSummary(callCtx, auth.Scope.ProjectID, mountID); sErr == nil && sum != nil {
			pReq.MountAlias = sum.GetMountAlias()
			pReq.Branch = sum.GetBranch()
			var diffBuf strings.Builder
			for _, f := range sum.GetChangedFiles() {
				if f == nil || isBlockedSensitivePath(f.GetRelativePath()) {
					continue
				}
				pReq.ChangedPaths = append(pReq.ChangedPaths, f.GetRelativePath())
				if diffBuf.Len() >= maxCommitDiffExcerpt {
					continue
				}
				rem := uint32(maxCommitDiffExcerpt - diffBuf.Len())
				if dResp, dErr := gitReader.GetWorkspaceFileDiff(callCtx, auth.Scope.ProjectID, mountID, f.GetRelativePath(), f.GetStaged(), 2, rem); dErr == nil && dResp != nil && !dResp.GetIsBinary() {
					diffBuf.WriteString(dResp.GetUnifiedDiff())
					diffBuf.WriteString("\n")
				}
			}
			excerpt := diffBuf.String()
			if len(excerpt) > maxCommitDiffExcerpt {
				excerpt = excerpt[:maxCommitDiffExcerpt]
			}
			pReq.DiffExcerpt = excerpt
		}
	}

	pResp, err := b.dispatchSuggestCommitMessage(callCtx, target, auth, pReq)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q SuggestCommitMessage failed: %v", target.manifest.ID, err)
	}
	return &corev1.SuggestPluginCommitMessageResponse{
		Ok:           pResp.GetOk(),
		PluginId:     target.manifest.ID,
		Subject:      pResp.GetSubject(),
		Body:         pResp.GetBody(),
		ErrorMessage: pResp.GetErrorMessage(),
	}, nil
}

// ==============================
// 私有命名空间保护与多运行时交互分发辅助
// ==============================

// qualifyPluginSlashCommand 强制将插件命令挂载在插件命名空间下，禁止覆盖宿主内建安全命令。
func qualifyPluginSlashCommand(pluginID, rawCmd string) (string, bool) {
	name := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(rawCmd), "/"))
	if name == "" {
		return "", false
	}
	if _, reserved := reservedHostSlashCommands[name]; reserved {
		return "", false
	}
	pid := strings.ToLower(strings.TrimSpace(pluginID))
	if name == pid || strings.HasPrefix(name, pid+":") || strings.HasPrefix(name, pid+"-") {
		return "/" + name, true
	}
	return fmt.Sprintf("/%s:%s", pid, name), true
}

func (b *Broker) resolveAuthWithHint(ctx context.Context, dp *discoveredPlugin, workspaceRoot, projectID, sessionID string) *PluginSessionAuth {
	auth := b.resolveAuthForCall(ctx, dp, workspaceRoot, sessionID)
	if strings.TrimSpace(projectID) != "" && auth.Scope.ProjectID == "" {
		auth.Scope.ProjectID = strings.TrimSpace(projectID)
	}
	// 当调用方仅传入 projectID（无 sessionID / workspaceRoot，如 events:project 或无会话态补全）时，
	// 经既有 ProjectReader 补齐当前项目全部非 detached 挂载 ID，避免后续目录监听与 Git/Workspace 查询作用域断链。
	if auth.Scope.ProjectID != "" && len(auth.Scope.AllowedMountIDs) == 0 {
		if projReader := b.callback.domainProviders().ProjectReader; projReader != nil {
			if top, err := projReader.GetProjectTopology(ctx, auth.Scope.ProjectID); err == nil && top != nil {
				for _, mt := range top.GetMounts() {
					if mt == nil || strings.EqualFold(mt.GetStatus(), "detached") {
						continue
					}
					if mid := strings.TrimSpace(mt.GetMountId()); mid != "" {
						auth.Scope.AllowedMountIDs = append(auth.Scope.AllowedMountIDs, mid)
					}
				}
			}
		}
	}
	return auth
}

func (b *Broker) dispatchListSlashCommands(ctx context.Context, dp *discoveredPlugin, auth *PluginSessionAuth, req *pluginv1.ListSlashCommandsRequest) (*pluginv1.ListSlashCommandsResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	if dp.builtinServer != nil {
		return dp.builtinServer.ListSlashCommands(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.ListSlashCommands(ctx, req)
	case "wasm":
		var resp pluginv1.ListSlashCommandsResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnListSlashCommands, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return &pluginv1.ListSlashCommandsResponse{}, nil
	}
}

func (b *Broker) dispatchInvokeSlashCommand(ctx context.Context, dp *discoveredPlugin, auth *PluginSessionAuth, req *pluginv1.InvokeSlashCommandRequest) (*pluginv1.InvokeSlashCommandResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	if dp.builtinServer != nil {
		return dp.builtinServer.InvokeSlashCommand(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.InvokeSlashCommand(ctx, req)
	case "wasm":
		var resp pluginv1.InvokeSlashCommandResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnInvokeSlashCommand, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support InvokeSlashCommand", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchCompleteMention(ctx context.Context, dp *discoveredPlugin, auth *PluginSessionAuth, req *pluginv1.CompletePluginMentionRequest) (*pluginv1.CompletePluginMentionResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	if dp.builtinServer != nil {
		return dp.builtinServer.CompletePluginMention(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.CompletePluginMention(ctx, req)
	case "wasm":
		var resp pluginv1.CompletePluginMentionResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnCompleteMention, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return &pluginv1.CompletePluginMentionResponse{}, nil
	}
}

func (b *Broker) dispatchResolveMention(ctx context.Context, dp *discoveredPlugin, auth *PluginSessionAuth, req *pluginv1.ResolvePluginMentionRequest) (*pluginv1.ResolvePluginMentionResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	if dp.builtinServer != nil {
		return dp.builtinServer.ResolvePluginMention(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.ResolvePluginMention(ctx, req)
	case "wasm":
		var resp pluginv1.ResolvePluginMentionResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnResolveMention, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support ResolvePluginMention", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchSuggestCommitMessage(ctx context.Context, dp *discoveredPlugin, auth *PluginSessionAuth, req *pluginv1.SuggestCommitMessageRequest) (*pluginv1.SuggestCommitMessageResponse, error) {
	loc := resolvePluginLocale(ctx, req.GetLocale())
	req.Locale = loc
	ctx = withOutgoingPluginLocale(i18n.WithLocale(ctx, loc), loc)
	if dp.builtinServer != nil {
		return dp.builtinServer.SuggestCommitMessage(b.withBuiltinHost(ctx, auth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.SuggestCommitMessage(ctx, req)
	case "wasm":
		var resp pluginv1.SuggestCommitMessageResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnSuggestCommitMessage, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support SuggestCommitMessage", dp.manifest.Runtime.Kind)
	}
}
