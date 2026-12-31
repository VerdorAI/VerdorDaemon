package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出 AI 受控归档内置 MCP 工具常量与规格（design/0042 §6）
// ==============================

// MCPToolRequestSessionArchive 是面向顶层主会话暴露的内建受控归档工具名称（design/0042 §6.1）。
//
// 安全边界：
//   - 仅顶层主会话（ParentSessionID == "" 且 SubSessionDepth == 0）可见与可调用；
//   - 严格绑定网关鉴权 sessionID，完全忽略入参中任何伪造 session_id；
//   - 强制人工审批且永不豁免 YOLO 自动放行，绝不提供「总是允许」；
//   - 严禁 AI 触发无快照强制删除工作树（FORCE_REMOVE_WITHOUT_SNAPSHOT）。
const MCPToolRequestSessionArchive = "request_session_archive"

// SessionArchiveToolRequest 描述 AI 调用 request_session_archive 时的结构化入参（design/0042 §6.1）。
// 入参故意不声明 session_id，目标会话严格绑定 MCP 网关鉴权上下文。
type SessionArchiveToolRequest struct {
	Reason                  string `json:"reason"`                               // 向用户说明为何建议在本轮结束后归档当前对话（必填）
	WorktreeAction          string `json:"worktree_action,omitempty"`            // 可选："snapshot_and_remove"（默认）| "keep_worktree"
	TempCloneAction         string `json:"temp_clone_action,omitempty"`          // 安全拦截字段：严禁 AI 请求 force_discard_and_cleanup
	ConfirmDiscardTempClone bool   `json:"confirm_discard_temp_clone,omitempty"` // 安全拦截字段：严禁 AI 伪造临时克隆强删确认
}

// BuiltinSessionArchiveToolSpec 返回内置受控工具 request_session_archive 的插件兼容规格（强制 RequiresApproval=true）。
func BuiltinSessionArchiveToolSpec() contracts.PluginToolSpec {
	return contracts.PluginToolSpec{
		PluginID:         "verdor_builtin",
		ToolName:         MCPToolRequestSessionArchive,
		QualifiedName:    MCPToolRequestSessionArchive,
		Description:      "Request explicit user approval to automatically archive the current top-level conversation once this turn completes cleanly. Defaults to taking a 30-day Git snapshot and removing exclusive managed worktrees (snapshot_and_remove), or keeping worktrees (keep_worktree). Force-removing worktrees without a snapshot is forbidden.",
		RequiresApproval: true,
		InputSchemaJSON:  requestSessionArchiveSchemaJSON,
	}
}

// BuiltinSessionArchiveMCPToolDef 返回经 verdor-mcp-bridge 暴露的 request_session_archive 工具定义。
func BuiltinSessionArchiveMCPToolDef() contracts.MCPToolDefinition {
	spec := BuiltinSessionArchiveToolSpec()
	return contracts.MCPToolDefinition{
		Name:             spec.ToolName,
		Description:      spec.Description,
		InputSchemaJSON:  spec.InputSchemaJSON,
		RequiresApproval: true,
		Source:           "builtin",
	}
}

// ExecuteSessionArchiveTool 在已鉴权顶层主会话上下文中执行 request_session_archive 审批闭环（design/0042 §6.1–§6.2）。
//
// 行为契约：
//   - 仅允许顶层主会话调用，SubSession 直接返回 codes.PermissionDenied；
//   - 拒绝包含 force 或非法取值的 worktree_action（含 force 返回 ARCHIVE_AI_FORCE_FORBIDDEN）；
//   - 同轮若已存在获批预约，直接幂等返回 already_scheduled 不重复弹审批卡；
//   - 调用 PreviewArchiveSession 构造脱敏四阶段预检审批载荷，走 allowYOLOAutoApprove=false 强制人工审批；
//   - 拒绝返回 {"approved":false,"status":"denied"}；同意后在 SessionActor 登记单轮内存态预约并立即返回
//     {"approved":true,"status":"scheduled_after_turn","worktree_action":"..."} 让 AI 完成最终收尾。
func (p *DaemonCorePool) ExecuteSessionArchiveTool(
	ctx context.Context,
	sessionID string,
	toolCallID string,
	inputJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if p == nil || p.approvals == nil || p.externalApprovals == nil {
		return "", status.Error(codes.FailedPrecondition, "approval broker unavailable")
	}

	// 严格使用经 MCP 网关鉴权解析的 sessionID，完全忽略入参中任何伪造 session_id。
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return "", status.Error(codes.InvalidArgument, "authenticated session_id is required")
	}

	// 服务端二次查询会话，确保仅顶层主会话可调用且尚未归档。
	sessionRec, err := p.getSessionRecord(ctx, sessionID)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(sessionRec.ParentSessionID) != "" || sessionRec.SubSessionDepth > 0 {
		return "", errorWithReason(
			codes.PermissionDenied,
			string(contracts.ReasonArchiveParentRequired),
			"subsessions are not allowed to invoke request_session_archive",
		)
	}
	if sessionRec.ArchivedUnixMs != 0 {
		return "", errorWithReason(
			codes.FailedPrecondition,
			string(contracts.ReasonSessionArchivedReadOnly),
			"session is already archived",
		)
	}

	var req SessionArchiveToolRequest
	trimmedInput := strings.TrimSpace(inputJSON)
	if trimmedInput == "" {
		return "", errorWithReason(codes.InvalidArgument, string(contracts.ReasonInvalidArgument), "reason is required")
	}
	if err := json.Unmarshal([]byte(trimmedInput), &req); err != nil {
		return "", errorWithReason(codes.InvalidArgument, string(contracts.ReasonInvalidArgument), fmt.Sprintf("invalid %s JSON: %v", MCPToolRequestSessionArchive, err))
	}

	if req.ConfirmDiscardTempClone || strings.Contains(strings.ToLower(strings.TrimSpace(req.TempCloneAction)), "force") {
		return "", errorWithReason(
			codes.PermissionDenied,
			string(contracts.ReasonArchiveAIForceForbidden),
			"AI agents cannot force-discard temporary clone directories",
		)
	}

	action, actionStr, err := parseArchiveWorktreeActionArg(req.WorktreeAction)
	if err != nil {
		return "", err
	}

	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor == nil {
		return "", errorWithReason(codes.FailedPrecondition, string(contracts.ReasonPreconditionFailed), "session is not active")
	}

	projectionDir := actor.currentProjectionDir()
	sanitizedReason := sanitizeArchiveApprovalText(req.Reason, projectionDir)
	if sanitizedReason == "" {
		return "", errorWithReason(codes.InvalidArgument, string(contracts.ReasonInvalidArgument), "reason is required")
	}

	requestTurnID := actor.ActiveTurnID()

	// 单轮幂等：当前回合已登记获批预约时直接返回 already_scheduled，绝不重复弹审批卡。
	if existingTurnID, existingAction, _, ok := actor.PendingTurnEndArchive(); ok && existingTurnID == requestTurnID {
		outBytes, _ := json.Marshal(map[string]any{
			"approved":        true,
			"status":          "already_scheduled",
			"worktree_action": archiveWorktreeActionToString(existingAction),
		})
		return string(outBytes), nil
	}

	approvalPayloadJSON, approvalSummary := p.buildSessionArchiveApprovalPayload(
		ctx,
		sessionID,
		sanitizedReason,
		actionStr,
		actor,
		projectionDir,
	)

	if strings.TrimSpace(toolCallID) == "" {
		// 使用 tc_ext_ 前缀以便 SessionActor.reconcileExternalApprovalToolCallID 回溯真实上游 ToolCallID。
		toolCallID = "tc_ext_arch_" + uuid.NewString()
	}
	approvalID := "apr_" + uuid.NewString()
	nowMs := time.Now().UnixMilli()

	rec := &contracts.ApprovalRecord{
		ApprovalID:      approvalID,
		SessionID:       sessionID,
		TurnID:          requestTurnID,
		ToolCallID:      toolCallID,
		ToolName:        MCPToolRequestSessionArchive,
		InputJSON:       approvalPayloadJSON,
		Reason:          approvalSummary,
		SupportsRewrite: false,
		Status:          "pending",
		CreatedUnixMs:   nowMs,
	}
	execHandle := attachNativeExecutionToApproval(ctx, rec)

	pending := &pendingSessionArchiveApproval{
		approvalID:     approvalID,
		sessionID:      sessionID,
		turnID:         requestTurnID,
		worktreeAction: action,
		actionStr:      actionStr,
		reason:         sanitizedReason,
		actor:          actor,
		resultCh:       make(chan sessionArchiveToolResult, 1),
	}

	// 强制人工审批，autoApproveOnYOLO = false：即便当前处于或后续切入 YOLO 也绝不自动放行。
	p.externalApprovals.RegisterWithYOLOPolicy(
		approvalID,
		sessionID,
		false,
		func(resolveCtx context.Context, decision contracts.ApprovalDecision) error {
			return p.resolveSessionArchiveApprovalEntry(resolveCtx, pending, decision)
		},
		func(cancelErr error) {
			select {
			case pending.resultCh <- sessionArchiveToolResult{
				approved: false,
				err:      cancelErr,
			}:
			default:
			}
		},
	)

	if regErr := actor.RegisterExternalApproval(ctx, rec); regErr != nil {
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		p.externalApprovals.Remove(approvalID)
		return "", mapDomainError(regErr)
	}

	select {
	case res := <-pending.resultCh:
		notifyNativeExecutionApprovalOutcome(execHandle, res.approved)
		if res.err != nil {
			return res.output, res.err
		}
		return res.output, nil
	case <-ctx.Done():
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		if p.externalApprovals.Remove(approvalID) {
			p.abortPendingExternalApproval(sessionID, approvalID, "request_session_archive canceled")
		}
		return "", mapDomainError(ctx.Err())
	}
}

// ==============================
// 私有审批载荷构造、脱敏与异步归档执行钩子
// ==============================

const requestSessionArchiveSchemaJSON = `{
  "type": "object",
  "properties": {
    "reason": {
      "type": "string",
      "description": "向用户说明为何建议在本轮结束后归档当前对话（必填，简洁自然语言）"
    },
    "worktree_action": {
      "type": "string",
      "enum": ["snapshot_and_remove", "keep_worktree"],
      "description": "可选：受管工作树建议处置方式，默认 snapshot_and_remove（拍 30 天快照并移除独占工作树）"
    }
  },
  "required": ["reason"]
}`

const defaultArchiveSnapshotRetentionDays uint32 = 30

type pendingSessionArchiveApproval struct {
	approvalID     string
	sessionID      string
	turnID         string
	worktreeAction corev1.ArchiveWorktreeAction
	actionStr      string
	reason         string
	actor          *SessionActor
	resultCh       chan sessionArchiveToolResult
}

type sessionArchiveToolResult struct {
	approved bool
	output   string
	err      error
}

type archiveApprovalPayload struct {
	Reason         string                       `json:"reason"`
	WorktreeAction string                       `json:"worktree_action"`
	Preview        archiveApprovalPreviewDetail `json:"preview"`
}

type archiveApprovalPreviewDetail struct {
	Available                  bool                             `json:"available"`
	SnapshotRetentionDays      uint32                           `json:"snapshot_retention_days"`
	HighestRisk                string                           `json:"highest_risk"`
	IsRunning                  bool                             `json:"is_running"`
	ActiveSubsessionCount      uint32                           `json:"active_subsession_count"`
	PendingApprovalCount       uint32                           `json:"pending_approval_count"`
	PendingDeliveryCount       uint32                           `json:"pending_delivery_count"`
	SessionBackgroundTaskCount uint32                           `json:"session_background_task_count"`
	TotalSubsessionCount       uint32                           `json:"total_subsession_count"`
	HasBrowserSession          bool                             `json:"has_browser_session"`
	MainRepos                  []archiveApprovalMainRepoSummary  `json:"main_repos"`
	Worktrees                  []archiveApprovalWorktreeSummary  `json:"worktrees"`
	TempCloneMounts            []archiveApprovalTempCloneSummary `json:"temp_clone_mounts,omitempty"`
}

type archiveApprovalTempCloneSummary struct {
	MountID             string `json:"mount_id"`
	MountAlias          string `json:"mount_alias"`
	RemoteURL           string `json:"remote_url,omitempty"`
	ActiveBranch        string `json:"active_branch,omitempty"`
	DirtyFileCount      uint32 `json:"dirty_file_count"`
	UnpushedCommitCount uint32 `json:"unpushed_commit_count"`
	StashCount          uint32 `json:"stash_count"`
	InspectFailed       bool   `json:"inspect_failed,omitempty"`
	HasUnsavedChanges   bool   `json:"has_unsaved_changes"`
	RiskLevel           string `json:"risk_level"`
	RecommendedAction   string `json:"recommended_action,omitempty"`
}

type archiveApprovalMainRepoSummary struct {
	MountKey           string `json:"mount_key,omitempty"`
	MountAlias         string `json:"mount_alias"`
	CurrentBranch      string `json:"current_branch,omitempty"`
	IsDirty            bool   `json:"is_dirty"`
	ChangedFileCount   uint32 `json:"changed_file_count"`
	UntrackedFileCount uint32 `json:"untracked_file_count"`
	StatusUnavailable  bool   `json:"status_unavailable,omitempty"`
}

type archiveApprovalWorktreeSummary struct {
	MountKey           string `json:"mount_key,omitempty"`
	MountAlias         string `json:"mount_alias"`
	WorktreeBranch     string `json:"worktree_branch,omitempty"`
	MainBranch         string `json:"main_branch,omitempty"`
	AheadCount         int32  `json:"ahead_count"`
	BehindCount        int32  `json:"behind_count"`
	IsDirty            bool   `json:"is_dirty"`
	ChangedFileCount   uint32 `json:"changed_file_count"`
	UntrackedFileCount uint32 `json:"untracked_file_count"`
	IsShared           bool   `json:"is_shared,omitempty"`
	DirMissing         bool   `json:"dir_missing,omitempty"`
	CanSnapshot        bool   `json:"can_snapshot"`
	RiskLevel          string `json:"risk_level"`
	RiskReasonCode     string `json:"risk_reason_code,omitempty"`
	RiskDetail         string `json:"risk_detail,omitempty"`
	RecommendedAction  string `json:"recommended_action,omitempty"`
}

var (
	reArchiveProjectionPath = regexp.MustCompile(`[^\s"'` + "`" + `]*[/\\]\.verdor[/\\]daemon[/\\]p[/\\][0-9a-fA-F]+(?:[/\\][^\s"'` + "`" + `]*)?`)
	reArchiveShortProjPath  = regexp.MustCompile(`(?i)\bp/[0-9a-fA-F]{6,}(?:/[^\s"'` + "`" + `]*)?`)

	archiveToolHooksMu    sync.RWMutex
	turnEndArchiveHooks   = make(map[*DaemonCorePool]func(context.Context, *corev1.ArchiveSessionRequest) (*corev1.ArchiveSessionResponse, error))
	previewArchiveHooks   = make(map[*DaemonCorePool]func(context.Context, *corev1.PreviewArchiveSessionRequest) (*corev1.PreviewArchiveSessionResponse, error))
)

func isSessionArchiveTool(name string) bool {
	return strings.TrimSpace(name) == MCPToolRequestSessionArchive
}

func parseArchiveWorktreeActionArg(raw string) (corev1.ArchiveWorktreeAction, string, error) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	switch norm {
	case "", "snapshot_and_remove":
		return corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE, "snapshot_and_remove", nil
	case "keep_worktree":
		return corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE, "keep_worktree", nil
	default:
		if strings.Contains(norm, "force") {
			return corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED, "", errorWithReason(
				codes.PermissionDenied,
				string(contracts.ReasonArchiveAIForceForbidden),
				"AI agents cannot force-remove a worktree without a snapshot",
			)
		}
		return corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED, "", errorWithReason(
			codes.InvalidArgument,
			string(contracts.ReasonInvalidArgument),
			fmt.Sprintf("unsupported worktree_action %q; allowed values: snapshot_and_remove, keep_worktree", raw),
		)
	}
}

func archiveWorktreeActionToString(action corev1.ArchiveWorktreeAction) string {
	switch action {
	case corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE:
		return "keep_worktree"
	case corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT:
		return "force_remove_without_snapshot"
	default:
		return "snapshot_and_remove"
	}
}

func archiveTempCloneActionToString(action corev1.ArchiveTempCloneAction) string {
	switch action {
	case corev1.ArchiveTempCloneAction_ARCHIVE_TEMP_CLONE_ACTION_KEEP_DIRECTORY:
		return "keep_directory"
	case corev1.ArchiveTempCloneAction_ARCHIVE_TEMP_CLONE_ACTION_FORCE_DISCARD_AND_CLEANUP:
		return "force_discard_and_cleanup"
	default:
		return "cleanup_if_clean"
	}
}

func archiveRiskLevelToString(level corev1.ArchiveRiskLevel) string {
	switch level {
	case corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_SAFE:
		return "safe"
	case corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_NOTICE:
		return "notice"
	case corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_WARNING:
		return "warning"
	case corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_DANGER:
		return "danger"
	default:
		return "safe"
	}
}

func sanitizeArchiveApprovalText(raw string, projectionDir string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if pd := strings.TrimSpace(projectionDir); pd != "" {
		s = strings.ReplaceAll(s, pd, "")
		if cleaned := filepath.Clean(pd); cleaned != pd && cleaned != "" && cleaned != "." {
			s = strings.ReplaceAll(s, cleaned, "")
		}
		if slashed := filepath.ToSlash(pd); slashed != pd && slashed != "" {
			s = strings.ReplaceAll(s, slashed, "")
		}
	}
	s = reArchiveProjectionPath.ReplaceAllString(s, "")
	s = reArchiveShortProjPath.ReplaceAllString(s, "")
	s = sanitizeBootstrapText(s)
	s = redact.SanitizeText(s)
	return strings.TrimSpace(s)
}

func sanitizeTurnEndArchiveNoticeParams(code string, params map[string]string, projectionDir string) map[string]string {
	safe := redact.SanitizeErrorMetadata(params)
	if code == "turn_end_archive_aborted_worktree" {
		if rawReason := strings.TrimSpace(params["reason"]); rawReason != "" {
			cleaned := sanitizeArchiveApprovalText(redact.SanitizeFallbackDetail(rawReason), projectionDir)
			if len(cleaned) > 256 {
				cleaned = strings.TrimSpace(cleaned[:256])
			}
			if cleaned != "" {
				if safe == nil {
					safe = make(map[string]string, 1)
				}
				safe["reason"] = cleaned
			}
		}
	}
	return safe
}

func extractTurnEndArchiveFailureParams(err error) map[string]string {
	if err == nil {
		return nil
	}
	params := make(map[string]string, 3)
	if st, ok := status.FromError(err); ok {
		for _, detail := range st.Details() {
			if info, ok := detail.(*errdetails.ErrorInfo); ok && info != nil {
				if r := strings.TrimSpace(info.GetReason()); r != "" {
					params["reason"] = r
				}
				for k, v := range info.GetMetadata() {
					if k != "reason" && strings.TrimSpace(v) != "" {
						params[k] = v
					}
				}
				break
			}
		}
		if params["reason"] == "" {
			if msg := strings.TrimSpace(st.Message()); msg != "" {
				params["reason"] = msg
			}
		}
	}
	if params["reason"] == "" {
		params["reason"] = strings.TrimSpace(err.Error())
	}
	return params
}

func (p *DaemonCorePool) resolveArchiveRetentionDaysFallback(ctx context.Context) uint32 {
	if p != nil && p.config != nil {
		if settings, err := p.config.Settings(ctx); err == nil && settings != nil {
			if settings.ArchiveSnapshotRetentionDays != nil {
				return *settings.ArchiveSnapshotRetentionDays
			}
		}
	}
	return defaultArchiveSnapshotRetentionDays
}

func (p *DaemonCorePool) buildSessionArchiveApprovalPayload(
	ctx context.Context,
	sessionID string,
	sanitizedReason string,
	actionStr string,
	actor *SessionActor,
	projectionDir string,
) (string, string) {
	previewDetail := archiveApprovalPreviewDetail{
		Available:             false,
		SnapshotRetentionDays: p.resolveArchiveRetentionDaysFallback(ctx),
		HighestRisk:           "safe",
		IsRunning:             actor != nil && actor.ActiveTurnID() != "",
		MainRepos:             make([]archiveApprovalMainRepoSummary, 0),
		Worktrees:             make([]archiveApprovalWorktreeSummary, 0),
	}

	previewCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var (
		previewResp *corev1.PreviewArchiveSessionResponse
		previewErr  error
	)
	if hook := p.getPreviewArchiveHook(); hook != nil {
		previewResp, previewErr = hook(previewCtx, &corev1.PreviewArchiveSessionRequest{SessionIds: []string{sessionID}})
	} else {
		previewResp, previewErr = p.PreviewArchiveSession(previewCtx, &corev1.PreviewArchiveSessionRequest{SessionIds: []string{sessionID}})
	}

	if previewErr == nil && previewResp != nil && len(previewResp.GetItems()) > 0 {
		item := previewResp.GetItems()[0]
		previewDetail.Available = true
		previewDetail.SnapshotRetentionDays = previewResp.GetSnapshotRetentionDays()
		previewDetail.HighestRisk = archiveRiskLevelToString(item.GetHighestRisk())
		previewDetail.IsRunning = item.GetIsRunning()
		previewDetail.ActiveSubsessionCount = item.GetActiveSubsessionCount()
		previewDetail.PendingApprovalCount = item.GetPendingApprovalCount()
		previewDetail.PendingDeliveryCount = item.GetPendingDeliveryCount()
		previewDetail.SessionBackgroundTaskCount = item.GetSessionBackgroundTaskCount()
		previewDetail.TotalSubsessionCount = item.GetTotalSubsessionCount()
		previewDetail.HasBrowserSession = item.GetHasBrowserSession()

		for _, mr := range item.GetMainRepos() {
			if mr == nil {
				continue
			}
			alias := sanitizeArchiveApprovalText(mr.GetMountAlias(), projectionDir)
			if alias == "" {
				alias = sanitizeArchiveApprovalText(filepath.Base(mr.GetOriginRootPath()), projectionDir)
			}
			previewDetail.MainRepos = append(previewDetail.MainRepos, archiveApprovalMainRepoSummary{
				MountKey:           strings.TrimSpace(mr.GetMountKey()),
				MountAlias:         alias,
				CurrentBranch:      strings.TrimSpace(mr.GetCurrentBranch()),
				IsDirty:            mr.GetIsDirty(),
				ChangedFileCount:   mr.GetChangedFileCount(),
				UntrackedFileCount: mr.GetUntrackedFileCount(),
				StatusUnavailable:  mr.GetStatusUnavailable(),
			})
		}
		for _, wt := range item.GetWorktrees() {
			if wt == nil {
				continue
			}
			alias := sanitizeArchiveApprovalText(wt.GetMountAlias(), projectionDir)
			if alias == "" {
				alias = sanitizeArchiveApprovalText(filepath.Base(wt.GetOriginRootPath()), projectionDir)
			}
			recAction := ""
			if wt.GetRecommendedAction() != corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED {
				recAction = archiveWorktreeActionToString(wt.GetRecommendedAction())
			}
			previewDetail.Worktrees = append(previewDetail.Worktrees, archiveApprovalWorktreeSummary{
				MountKey:           strings.TrimSpace(wt.GetMountKey()),
				MountAlias:         alias,
				WorktreeBranch:     strings.TrimSpace(wt.GetWorktreeBranch()),
				MainBranch:         strings.TrimSpace(wt.GetMainBranch()),
				AheadCount:         wt.GetAheadCount(),
				BehindCount:        wt.GetBehindCount(),
				IsDirty:            wt.GetIsDirty(),
				ChangedFileCount:   wt.GetChangedFileCount(),
				UntrackedFileCount: wt.GetUntrackedFileCount(),
				IsShared:           wt.GetIsShared(),
				DirMissing:         wt.GetDirMissing(),
				CanSnapshot:        wt.GetCanSnapshot(),
				RiskLevel:          archiveRiskLevelToString(wt.GetRiskLevel()),
				RiskReasonCode:     strings.TrimSpace(wt.GetRiskReasonCode()),
				RiskDetail:         sanitizeArchiveApprovalText(wt.GetRiskDetail(), projectionDir),
				RecommendedAction:  recAction,
			})
		}
		for _, tc := range item.GetTempCloneMounts() {
			if tc == nil {
				continue
			}
			alias := sanitizeArchiveApprovalText(tc.GetMountAlias(), projectionDir)
			previewDetail.TempCloneMounts = append(previewDetail.TempCloneMounts, archiveApprovalTempCloneSummary{
				MountID:             strings.TrimSpace(tc.GetMountId()),
				MountAlias:          alias,
				RemoteURL:           strings.TrimSpace(tc.GetRemoteUrl()),
				ActiveBranch:        strings.TrimSpace(tc.GetActiveBranch()),
				DirtyFileCount:      tc.GetDirtyFileCount(),
				UnpushedCommitCount: tc.GetUnpushedCommitCount(),
				StashCount:          tc.GetStashCount(),
				InspectFailed:       tc.GetInspectFailed(),
				HasUnsavedChanges:   tc.GetHasUnsavedChanges(),
				RiskLevel:           archiveRiskLevelToString(tc.GetRiskLevel()),
				RecommendedAction:   archiveTempCloneActionToString(tc.GetRecommendedAction()),
			})
		}
	} else {
		// 预检不可用（例如 Stage 2A 尚未接入或轻量存储替身）时安全降级回基础运行时信息，绝不 panic。
		if previewErr != nil && status.Code(previewErr) != codes.Unimplemented {
			slog.Warn("archive preview unavailable during request_session_archive; falling back to basic summary",
				"session_id", sessionID,
				"error", sanitizeLogError(previewErr),
			)
		}
		if p.store != nil {
			if activeSubs, err := p.store.CountActiveChildSessions(previewCtx, sessionID); err == nil {
				previewDetail.ActiveSubsessionCount = activeSubs
				previewDetail.TotalSubsessionCount = activeSubs
			}
		}
		if p.approvals != nil {
			if pendingList, err := p.approvals.PendingForSession(previewCtx, sessionID); err == nil {
				previewDetail.PendingApprovalCount = uint32(len(pendingList))
			}
		}
		if previewDetail.ActiveSubsessionCount > 0 || previewDetail.PendingApprovalCount > 0 {
			previewDetail.HighestRisk = "warning"
		}
	}

	payload := archiveApprovalPayload{
		Reason:         sanitizedReason,
		WorktreeAction: actionStr,
		Preview:        previewDetail,
	}
	rawBytes, err := json.Marshal(payload)
	if err != nil {
		rawBytes = []byte(`{"reason":"","worktree_action":"snapshot_and_remove","preview":{"available":false}}`)
	}
	return string(rawBytes), sanitizedReason
}

func (p *DaemonCorePool) resolveSessionArchiveApprovalEntry(
	ctx context.Context,
	pending *pendingSessionArchiveApproval,
	decision contracts.ApprovalDecision,
) error {
	if decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW &&
		decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
		resp := map[string]any{
			"approved":        false,
			"status":          "denied",
			"worktree_action": pending.actionStr,
		}
		if r := strings.TrimSpace(decision.Reason); r != "" {
			resp["reason"] = r
		}
		outBytes, _ := json.Marshal(resp)
		pending.resultCh <- sessionArchiveToolResult{
			approved: false,
			output:   string(outBytes),
		}
		return nil
	}

	schedErr := pending.actor.ScheduleTurnEndArchive(
		ctx,
		pending.turnID,
		pending.worktreeAction,
		pending.reason,
		func(bgCtx context.Context, act corev1.ArchiveWorktreeAction) error {
			return p.executeTurnEndArchive(bgCtx, pending.sessionID, act)
		},
	)
	if schedErr != nil {
		pending.resultCh <- sessionArchiveToolResult{
			approved: false,
			err:      schedErr,
		}
		return schedErr
	}

	outBytes, _ := json.Marshal(map[string]any{
		"approved":        true,
		"status":          "scheduled_after_turn",
		"worktree_action": pending.actionStr,
	})
	pending.resultCh <- sessionArchiveToolResult{
		approved: true,
		output:   string(outBytes),
	}
	return nil
}

func (p *DaemonCorePool) executeTurnEndArchive(
	ctx context.Context,
	sessionID string,
	action corev1.ArchiveWorktreeAction,
) error {
	if action == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT {
		return errorWithReason(
			codes.PermissionDenied,
			string(contracts.ReasonArchiveAIForceForbidden),
			"AI agents cannot force-remove a worktree without a snapshot",
		)
	}
	if action == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED {
		action = corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE
	}
	req := &corev1.ArchiveSessionRequest{
		SessionId:                               sessionID,
		Force:                                   false,
		WorktreeAction:                          action,
		ConfirmDiscardUntrackedOrUnsnapshotable: false,
		ConfirmDiscardTempClone:                 false,
	}
	archiveCtx := withArchiveReason(ctx, "ai_requested")
	if hook := p.getTurnEndArchiveHook(); hook != nil {
		_, err := hook(archiveCtx, req)
		return err
	}
	_, err := p.ArchiveSession(archiveCtx, req)
	return err
}

func (p *DaemonCorePool) setTurnEndArchiveHookForTest(
	fn func(context.Context, *corev1.ArchiveSessionRequest) (*corev1.ArchiveSessionResponse, error),
) func() {
	archiveToolHooksMu.Lock()
	if fn == nil {
		delete(turnEndArchiveHooks, p)
	} else {
		turnEndArchiveHooks[p] = fn
	}
	archiveToolHooksMu.Unlock()
	return func() {
		archiveToolHooksMu.Lock()
		delete(turnEndArchiveHooks, p)
		archiveToolHooksMu.Unlock()
	}
}

func (p *DaemonCorePool) getTurnEndArchiveHook() func(context.Context, *corev1.ArchiveSessionRequest) (*corev1.ArchiveSessionResponse, error) {
	archiveToolHooksMu.RLock()
	fn := turnEndArchiveHooks[p]
	archiveToolHooksMu.RUnlock()
	return fn
}

func (p *DaemonCorePool) setPreviewArchiveHookForTest(
	fn func(context.Context, *corev1.PreviewArchiveSessionRequest) (*corev1.PreviewArchiveSessionResponse, error),
) func() {
	archiveToolHooksMu.Lock()
	if fn == nil {
		delete(previewArchiveHooks, p)
	} else {
		previewArchiveHooks[p] = fn
	}
	archiveToolHooksMu.Unlock()
	return func() {
		archiveToolHooksMu.Lock()
		delete(previewArchiveHooks, p)
		archiveToolHooksMu.Unlock()
	}
}

func (p *DaemonCorePool) getPreviewArchiveHook() func(context.Context, *corev1.PreviewArchiveSessionRequest) (*corev1.PreviewArchiveSessionResponse, error) {
	archiveToolHooksMu.RLock()
	fn := previewArchiveHooks[p]
	archiveToolHooksMu.RUnlock()
	return fn
}

// resolveNoticeLocale 依次从调用上下文与 Actor 最近客户端语言记录中解析系统通知语言。
func (a *SessionActor) resolveNoticeLocale(ctx context.Context) string {
	if ctx != nil {
		if loc, ok := cachedOrHeaderLocale(ctx); ok && loc != "" {
			return loc
		}
	}
	if a != nil {
		if loc := a.lastRecordedClientLocale(); loc != "" {
			return loc
		}
	}
	return i18n.LocaleFromContext(ctx)
}
