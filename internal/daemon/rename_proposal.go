package daemon

import (
	"context"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/google/uuid"
)

// ==============================
// 导出跨引擎项目改名提案配置与处理器（design/0067 §3.6）
// ==============================

// WithRepoRenameProposals 向顶层主会话授予项目改名提案能力，仅签发一次性人工确认卡，
// 绝不向任何智能体开放直接修改项目名称或磁盘目录的写权限（依据 design/0053 与 design/0067 §3.6）。
func WithRepoRenameProposals(r *platformai.Runner) PoolOption {
	return func(p *DaemonCorePool) {
		p.renames.runner = r
		p.renames.pending = make(map[string]renameProposal)
	}
}

// CanProposeRepoRename 判断已鉴权 sessionID 当前是否满足提交项目改名提案的全部前置条件：
// `project_rename` 高阶能力已开启且模型就绪、属于未归档的顶层主会话且项目存在至少一个活跃挂载仓库。
//
// 本方法供 `verdor-core` 内建 MCP 工具 `verdor_propose_project_rename` 在 `ListTools` 与 `ResolveTool` 阶段做动态可见性裁剪（design/0067 §3.6）。
func (p *DaemonCorePool) CanProposeRepoRename(ctx context.Context, sessionID string) bool {
	if p == nil || p.store == nil || p.renames.runner == nil {
		return false
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !p.renames.runner.IsFeatureEnabled(ctx, platformai.FeatureProjectRename) {
		return false
	}
	session, err := p.store.GetSession(ctx, sid)
	if err != nil || session == nil || session.ParentSessionID != "" || session.SubSessionDepth != 0 ||
		session.ProjectID == "" || session.ArchivedUnixMs != 0 {
		return false
	}
	mounts, err := p.store.ListProjectMounts(ctx, session.ProjectID, false)
	if err != nil {
		return false
	}
	for _, m := range mounts {
		if m != nil && m.RepoID != "" && m.Status == contracts.MountStatusActive && m.MountID != "" {
			return true
		}
	}
	return false
}

// ProposeRepoRename 在已鉴权顶层主会话 sessionID 作用域内为活跃挂载仓库 repoID 签发一次性项目改名确认卡，
// 由 Bamboo 私有工具 `propose_project_rename` 与跨引擎 MCP 工具 `verdor_propose_project_rename` 共用，
// 保证所有引擎共享同一套 5 分钟过期、一次性消费与乐观锁版本核验安全底线（design/0067 §3.6）。
//
// 当 candidate 为空时，自动通过当前授权的平台高阶模型根据仓库元数据生成候选名称；
// 本方法仅通过全局通知总线投递 [corev1.RepoRenameProposalNotice]，绝不直接修改仓库名称。
func (p *DaemonCorePool) ProposeRepoRename(ctx context.Context, sessionID, repoID, candidate string) error {
	if p == nil || p.store == nil || p.renames.runner == nil {
		return contracts.ErrPreconditionFailed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sessionID = strings.TrimSpace(sessionID)
	repoID = strings.TrimSpace(repoID)
	candidate = strings.TrimSpace(candidate)
	if sessionID == "" || repoID == "" {
		return contracts.ErrPreconditionFailed
	}

	grant, err := p.renames.runner.PrepareProjectRename(ctx)
	if err != nil {
		return err
	}
	mountID, err := p.activeRenameMount(ctx, sessionID, repoID)
	if err != nil {
		return err
	}
	repo, err := p.store.GetRegisteredRepo(ctx, repoID)
	if err != nil || repo == nil || repo.Revision == 0 {
		return contracts.ErrPreconditionFailed
	}
	if candidate == "" {
		candidate, err = grant.SuggestProjectName(ctx, repo.DisplayName, repo.Tags, repo.Description)
		if err != nil {
			return err
		}
		candidate = strings.TrimSpace(candidate)
	}
	if candidate == "" || utf8.RuneCountInString(candidate) > 48 || strings.ContainsAny(candidate, "/\\") || strings.ContainsFunc(candidate, unicode.IsControl) {
		return contracts.ErrInvalidArgument
	}
	if current, err := p.activeRenameMount(ctx, sessionID, repoID); err != nil || current != mountID || !grant.Valid(ctx) {
		return contracts.ErrPreconditionFailed
	}

	now := time.Now()
	id := uuid.NewString()
	expires := now.Add(5 * time.Minute)
	p.renames.mu.Lock()
	if p.renames.pending == nil {
		p.renames.pending = make(map[string]renameProposal)
	}
	// 同一会话只保留最新提案；历史通知不能使旧提案重新生效。
	for key, old := range p.renames.pending {
		if old.sessionID == sessionID || !old.expires.After(now) {
			delete(p.renames.pending, key)
		}
	}
	p.renames.pending[id] = renameProposal{
		sessionID: sessionID,
		repoID:    repoID,
		mountID:   mountID,
		revision:  repo.Revision,
		expires:   expires,
		grant:     grant,
	}
	p.renames.mu.Unlock()

	if p.noticeBus == nil || p.noticeBus.Publish(&corev1.RepoRenameProposalNotice{
		SessionId:     sessionID,
		RepoId:        repoID,
		ProposalId:    id,
		Revision:      repo.Revision,
		CurrentName:   repo.DisplayName,
		SuggestedName: candidate,
		ExpiresUnixMs: expires.UnixMilli(),
	}) == nil {
		p.renames.mu.Lock()
		delete(p.renames.pending, id)
		p.renames.mu.Unlock()
		return contracts.ErrPreconditionFailed
	}
	return nil
}

// ==============================
// 私有改名提案状态管理与一次性凭证核销
// ==============================

type repoRenameProposals struct {
	runner  *platformai.Runner
	mu      sync.Mutex
	pending map[string]renameProposal
}

type renameProposal struct {
	sessionID, repoID, mountID string
	revision                   uint64
	expires                    time.Time
	grant                      *platformai.Assistance
}

// activeRenameMount 校验 sessionID 为未归档的顶层主会话（不限引擎类型）且 repoID 为其项目当前活跃挂载。
func (p *DaemonCorePool) activeRenameMount(ctx context.Context, sessionID, repoID string) (string, error) {
	if p == nil || p.store == nil {
		return "", contracts.ErrPreconditionFailed
	}
	session, err := p.store.GetSession(ctx, sessionID)
	if err != nil || session == nil ||
		session.ParentSessionID != "" || session.SubSessionDepth != 0 ||
		session.ProjectID == "" || session.ArchivedUnixMs != 0 {
		return "", contracts.ErrPreconditionFailed
	}
	mounts, err := p.store.ListProjectMounts(ctx, session.ProjectID, false)
	if err != nil {
		return "", err
	}
	for _, m := range mounts {
		if m != nil && m.RepoID == repoID && m.Status == contracts.MountStatusActive && m.MountID != "" {
			return m.MountID, nil
		}
	}
	return "", contracts.ErrPreconditionFailed
}

// repoRenameTool 为进程内 Bamboo 顶层主会话构造私有工具回调，内部统一复用 [DaemonCorePool.ProposeRepoRename]
// 并通过无锁旁路 [DaemonCorePool.DispatchNativeToolEvent] 上报强类型 SessionMetaToolDetail 投影（design/0093）。
// 外部引擎统一经 `verdor-core` MCP 工具 `verdor_propose_project_rename` 调用同一处理器。
func (p *DaemonCorePool) repoRenameTool(sessionID, parentID string, kind corev1.HarnessKind) func(context.Context, string, string) error {
	if kind != corev1.HarnessKind_HARNESS_KIND_BAMBOO || parentID != "" || p.renames.runner == nil || p.store == nil {
		return nil
	}
	return func(ctx context.Context, repoID, candidate string) error {
		execID := "nt_" + uuid.NewString()
		rawArgs := marshalCompactJSON(map[string]string{
			"repo_id":      repoID,
			"display_name": candidate,
		})
		start := time.Now()
		p.DispatchNativeToolEvent(contracts.NativeToolEvent{
			Kind:          contracts.NativeToolEventStarted,
			SessionID:     sessionID,
			ExecutionID:   execID,
			CanonicalName: "verdor_propose_project_rename",
			RawArgsJSON:   rawArgs,
			Meta: &corev1.ToolInvocationMeta{
				Origin:            corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
				CanonicalName:     "verdor_propose_project_rename",
				ServerId:          "verdor",
				NativeDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META,
				NativeAction:      "propose_rename",
				NativeExecutionId: execID,
				Phase:             corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING,
				Detail: &corev1.ToolInvocationMeta_SessionMeta{
					SessionMeta: &corev1.SessionMetaToolDetail{
						Action:       "propose_rename",
						ProposedName: candidate,
					},
				},
			},
			TimestampMs: start.UnixMilli(),
		})
		err := p.ProposeRepoRename(ctx, sessionID, repoID, candidate)
		phase := corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED
		if err != nil {
			phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED
		}
		p.DispatchNativeToolEvent(contracts.NativeToolEvent{
			Kind:          contracts.NativeToolEventCompleted,
			SessionID:     sessionID,
			ExecutionID:   execID,
			CanonicalName: "verdor_propose_project_rename",
			RawArgsJSON:   rawArgs,
			Meta: &corev1.ToolInvocationMeta{
				Origin:            corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
				CanonicalName:     "verdor_propose_project_rename",
				ServerId:          "verdor",
				NativeDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META,
				NativeAction:      "propose_rename",
				NativeExecutionId: execID,
				Phase:             phase,
				Detail: &corev1.ToolInvocationMeta_SessionMeta{
					SessionMeta: &corev1.SessionMetaToolDetail{
						Action:       "propose_rename",
						ProposedName: candidate,
					},
				},
			},
			DurationMs:  time.Since(start).Milliseconds(),
			IsError:     err != nil,
			TimestampMs: time.Now().UnixMilli(),
		})
		return err
	}
}

// consumeRenameProposal 仅由用户侧 ApplyRepoName 调用。原子取走凭证后重查授权、会话和挂载。
func (p *DaemonCorePool) consumeRenameProposal(ctx context.Context, req *corev1.ApplyRepoNameRequest) error {
	if p == nil || p.store == nil {
		return contracts.ErrPreconditionFailed
	}
	p.renames.mu.Lock()
	proposal, ok := p.renames.pending[req.GetProposalId()]
	delete(p.renames.pending, req.GetProposalId())
	p.renames.mu.Unlock()
	if !ok || proposal.repoID != req.GetRepoId() || proposal.revision != req.GetExpectedRevision() || !proposal.expires.After(time.Now()) || !proposal.grant.Valid(ctx) {
		return contracts.ErrPreconditionFailed
	}
	mountID, err := p.activeRenameMount(ctx, proposal.sessionID, proposal.repoID)
	if err != nil || mountID != proposal.mountID {
		return contracts.ErrPreconditionFailed
	}
	return nil
}
