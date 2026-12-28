package mcpbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出自动化聊天管理 MCP 工具提供者（7 工具 + 审批门禁 + 防自触发循环）
// ==============================

// 自动化内建 MCP 工具名常量。
const (
	ToolNameListAutomations    = "list_automations"
	ToolNameGetAutomation      = "get_automation"
	ToolNameCreateAutomation   = "create_automation"
	ToolNameUpdateAutomation   = "update_automation"
	ToolNameDeleteAutomation   = "delete_automation"
	ToolNameRunAutomation      = "run_automation"
	ToolNameListAutomationRuns = "list_automation_runs"
)

// AutomationToolProviderOptions 配置 [AutomationToolProvider] 的业务服务与安全守卫回调。
type AutomationToolProviderOptions struct {
	Service      contracts.AutomationService
	CanMutate    func(ctx context.Context, sessionID string) (bool, string)
	ResolveScope func(ctx context.Context, sessionID string) (projectID, workspaceRoot string, ok bool)
	Authorizer   func(ctx context.Context, sessionID, toolName, summary, argsJSON string) (bool, string, error)
}

// AutomationToolProvider 将 [contracts.AutomationService] 暴露为 7 个聊天受控 MCP 工具：
//   - 只读查询：`list_automations`、`get_automation`、`list_automation_runs`（按会话项目范围隔离，严禁泄露 Webhook 明文密钥）；
//   - 写与执行：`create_automation`、`update_automation`、`delete_automation`、`run_automation`（在子会话与自动化起源会话中硬拦截，
//     在顶层用户会话中全部经 ApprovalBroker 人工强确认且携带目标项目、会话模式、模型路由与入参指纹）。
type AutomationToolProvider struct {
	svc          contracts.AutomationService
	canMutate    func(ctx context.Context, sessionID string) (bool, string)
	resolveScope func(ctx context.Context, sessionID string) (projectID, workspaceRoot string, ok bool)
	authorizer   func(ctx context.Context, sessionID, toolName, summary, argsJSON string) (bool, string, error)
}

var (
	_ contracts.MCPToolProvider       = (*AutomationToolProvider)(nil)
	_ contracts.MCPToolExecutor       = (*AutomationToolProvider)(nil)
	_ contracts.MCPToolRouter         = (*AutomationToolProvider)(nil)
	_ contracts.BuiltinToolEnumerator = (*AutomationToolProvider)(nil)
)

// NewAutomationToolProvider 构造自动化聊天管理工具提供者。
func NewAutomationToolProvider(opts AutomationToolProviderOptions) (*AutomationToolProvider, error) {
	if opts.Service == nil {
		return nil, fmt.Errorf("%w: automation service is required", contracts.ErrInvalidArgument)
	}
	return &AutomationToolProvider{
		svc:          opts.Service,
		canMutate:    opts.CanMutate,
		resolveScope: opts.ResolveScope,
		authorizer:   opts.Authorizer,
	}, nil
}

// AllBuiltinToolDefinitions 返回全部 7 项第一方自动化管理内置工具静态全集（无视子会话/自动化起源裁剪）。
func (p *AutomationToolProvider) AllBuiltinToolDefinitions() []contracts.MCPToolDefinition {
	readDefs := automationReadToolDefs()
	writeDefs := automationWriteToolDefs()
	out := make([]contracts.MCPToolDefinition, 0, len(readDefs)+len(writeDefs))
	out = append(out, readDefs...)
	out = append(out, writeDefs...)
	return out
}

// ListTools 按调用会话的层级与起源动态返回允许的自动化工具集合；
// 子会话与自动化起源会话仅可见只读查询工具，彻底隐藏全部写/运行工具以防自触发循环。
func (p *AutomationToolProvider) ListTools(ctx context.Context, sessionID string) ([]contracts.MCPToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	defs := automationReadToolDefs()
	if p.allowMutation(ctx, sessionID) {
		defs = append(defs, automationWriteToolDefs()...)
	}
	return defs, nil
}

// ResolveTool 支持按工具名 O(1) 精确查找，并在子会话/自动化会话内拒绝解析写/运行工具。
func (p *AutomationToolProvider) ResolveTool(ctx context.Context, sessionID, toolName string) (contracts.MCPToolDefinition, bool, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MCPToolDefinition{}, false, err
	}
	name := strings.TrimSpace(toolName)
	for _, d := range automationReadToolDefs() {
		if d.Name == name {
			return d, true, nil
		}
	}
	if p.allowMutation(ctx, sessionID) {
		for _, d := range automationWriteToolDefs() {
			if d.Name == name {
				return d, true, nil
			}
		}
	}
	return contracts.MCPToolDefinition{}, false, nil
}

// CallTool 执行单个自动化 MCP 工具调用；所有写与立即执行操作在落库前必须通过人工强确认。
func (p *AutomationToolProvider) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MCPToolCallResult{}, err
	}
	sid := strings.TrimSpace(req.SessionID)
	name := strings.TrimSpace(req.ToolName)

	switch name {
	case ToolNameListAutomations:
		return p.handleListAutomations(ctx, sid, req.ArgumentsJSON)
	case ToolNameGetAutomation:
		return p.handleGetAutomation(ctx, sid, req.ArgumentsJSON)
	case ToolNameListAutomationRuns:
		return p.handleListAutomationRuns(ctx, sid, req.ArgumentsJSON)
	case ToolNameCreateAutomation:
		return p.handleCreateAutomation(ctx, sid, req.ArgumentsJSON)
	case ToolNameUpdateAutomation:
		return p.handleUpdateAutomation(ctx, sid, req.ArgumentsJSON)
	case ToolNameDeleteAutomation:
		return p.handleDeleteAutomation(ctx, sid, req.ArgumentsJSON)
	case ToolNameRunAutomation:
		return p.handleRunAutomation(ctx, sid, req.ArgumentsJSON)
	default:
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: unknown automation tool %q", contracts.ErrNotFound, name)
	}
}

// ==============================
// 私有工具处理器、范围校验与审批门禁
// ==============================

func (p *AutomationToolProvider) allowMutation(ctx context.Context, sessionID string) bool {
	if p == nil || p.canMutate == nil {
		return false
	}
	ok, _ := p.canMutate(ctx, strings.TrimSpace(sessionID))
	return ok
}

func (p *AutomationToolProvider) ensureMutationAllowedAndApproved(
	ctx context.Context,
	sessionID string,
	toolName string,
	summary string,
	argsJSON string,
	expectedRevision uint64,
) (bool, contracts.MCPToolCallResult, error) {
	if p.canMutate == nil {
		return false, toolErrorResult("当前会话不允许修改或触发自动化计划"), nil
	}
	allowed, denyReason := p.canMutate(ctx, sessionID)
	if !allowed {
		if denyReason == "" {
			denyReason = "当前会话不允许修改或触发自动化计划"
		}
		return false, toolErrorResult(denyReason), nil
	}
	if p.authorizer == nil {
		return false, toolErrorResult("自动化审批服务不可用，已安全拒绝"), nil
	}

	digest := sha256.Sum256([]byte(strings.TrimSpace(argsJSON)))
	payloadDigest := hex.EncodeToString(digest[:8])
	enrichedSummary := fmt.Sprintf("%s（版本基线：%d，载荷指纹：%s）", summary, expectedRevision, payloadDigest)

	approved, reason, err := p.authorizer(ctx, sessionID, toolName, enrichedSummary, argsJSON)
	if err != nil {
		return false, contracts.MCPToolCallResult{}, err
	}
	if !approved {
		if strings.TrimSpace(reason) == "" {
			reason = "用户未批准该自动化操作"
		}
		denied := toolErrorResult(reason)
		denied.NativeProjection = &corev1.ToolInvocationMeta{
			Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName: toolName,
			ServerId:      "verdor",
			NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION,
			Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED,
		}
		return false, denied, nil
	}
	return true, contracts.MCPToolCallResult{}, nil
}

func (p *AutomationToolProvider) sessionProjectScope(ctx context.Context, sessionID string) (string, string) {
	if p == nil || p.resolveScope == nil {
		return "", ""
	}
	projID, wsRoot, ok := p.resolveScope(ctx, sessionID)
	if !ok {
		return "", ""
	}
	return strings.TrimSpace(projID), strings.TrimSpace(wsRoot)
}

func (p *AutomationToolProvider) checkScheduleInScope(ctx context.Context, sessionID string, sc *corev1.AutomationSchedule) error {
	if sc == nil {
		return nil
	}
	sessProj, _ := p.sessionProjectScope(ctx, sessionID)
	if sessProj != "" && sc.GetProjectId() != "" && sc.GetProjectId() != sessProj {
		return fmt.Errorf("无权访问其他项目的自动化计划")
	}
	return nil
}

func (p *AutomationToolProvider) handleListAutomations(ctx context.Context, sessionID, argsJSON string) (contracts.MCPToolCallResult, error) {
	var args struct {
		ProjectID   string `json:"project_id"`
		TriggerKind string `json:"trigger_kind"`
	}
	_ = unmarshalOptionalJSON(argsJSON, &args)

	sessProj, _ := p.sessionProjectScope(ctx, sessionID)
	projFilter := strings.TrimSpace(args.ProjectID)
	if sessProj != "" {
		if projFilter != "" && projFilter != sessProj {
			return toolErrorResult("只能查看当前项目范围内的自动化计划"), nil
		}
		projFilter = sessProj
	}

	resp, err := p.svc.ListAutomations(ctx, &corev1.ListAutomationsRequest{
		ProjectId:   projFilter,
		TriggerKind: parseTriggerKindString(args.TriggerKind),
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := protoJSONResult(resp)
	res.NativeProjection = buildAutomationProjection(ToolNameListAutomations, "list", &corev1.AutomationToolDetail{
		Action:      "list",
		TriggerKind: strings.ToLower(strings.TrimSpace(args.TriggerKind)),
	})
	return res, mErr
}

func (p *AutomationToolProvider) handleGetAutomation(ctx context.Context, sessionID, argsJSON string) (contracts.MCPToolCallResult, error) {
	var args struct {
		ScheduleID string `json:"schedule_id"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("参数解析失败: " + err.Error()), nil
	}
	resp, err := p.svc.GetAutomation(ctx, &corev1.GetAutomationRequest{ScheduleId: strings.TrimSpace(args.ScheduleID)})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	if scopeErr := p.checkScheduleInScope(ctx, sessionID, resp.GetSchedule()); scopeErr != nil {
		return toolErrorResult(scopeErr.Error()), nil
	}
	res, mErr := protoJSONResult(resp)
	sc := resp.GetSchedule()
	res.NativeProjection = buildAutomationProjection(ToolNameGetAutomation, "get", &corev1.AutomationToolDetail{
		Action:      "get",
		ScheduleId:  sc.GetScheduleId(),
		Title:       sc.GetTitle(),
		TriggerKind: formatTriggerKindShort(sc.GetTriggerKind()),
		Status:      automationScheduleStatus(sc),
	})
	return res, mErr
}

func (p *AutomationToolProvider) handleListAutomationRuns(ctx context.Context, sessionID, argsJSON string) (contracts.MCPToolCallResult, error) {
	var args struct {
		ScheduleID string `json:"schedule_id"`
		Limit      uint32 `json:"limit"`
		Cursor     string `json:"cursor"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("参数解析失败: " + err.Error()), nil
	}
	var schedTitle, trigKind string
	if sid := strings.TrimSpace(args.ScheduleID); sid != "" {
		if g, gErr := p.svc.GetAutomation(ctx, &corev1.GetAutomationRequest{ScheduleId: sid}); gErr == nil {
			if scopeErr := p.checkScheduleInScope(ctx, sessionID, g.GetSchedule()); scopeErr != nil {
				return toolErrorResult(scopeErr.Error()), nil
			}
			schedTitle = g.GetSchedule().GetTitle()
			trigKind = formatTriggerKindShort(g.GetSchedule().GetTriggerKind())
		}
	}
	resp, err := p.svc.ListAutomationRuns(ctx, &corev1.ListAutomationRunsRequest{
		ScheduleId: strings.TrimSpace(args.ScheduleID),
		Limit:      args.Limit,
		Cursor:     strings.TrimSpace(args.Cursor),
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := protoJSONResult(resp)
	res.NativeProjection = buildAutomationProjection(ToolNameListAutomationRuns, "list_runs", &corev1.AutomationToolDetail{
		Action:      "list_runs",
		ScheduleId:  strings.TrimSpace(args.ScheduleID),
		Title:       schedTitle,
		TriggerKind: trigKind,
	})
	return res, mErr
}

func (p *AutomationToolProvider) handleCreateAutomation(ctx context.Context, sessionID, argsJSON string) (contracts.MCPToolCallResult, error) {
	input, err := decodeScheduleInputArgs(argsJSON)
	if err != nil {
		return toolErrorResult("参数校验失败: " + err.Error()), nil
	}
	sessProj, sessWS := p.sessionProjectScope(ctx, sessionID)
	if sessProj != "" {
		if input.ProjectId == "" {
			input.ProjectId = sessProj
		} else if input.ProjectId != sessProj {
			return toolErrorResult("仅允许在当前会话所属项目内创建自动化计划"), nil
		}
	}
	if input.WorkspaceRoot == "" && sessWS != "" {
		input.WorkspaceRoot = sessWS
	}

	summary := fmt.Sprintf("创建自动化计划「%s」｜触发=%s｜会话模式=%s｜模型=%s｜项目=%s（定时与外部触发将在后台自动消耗模型额度）",
		input.GetTitle(),
		input.GetTriggerKind().String(),
		input.GetSessionMode().String(),
		fallbackLabel(input.GetModelId(), "默认模型"),
		fallbackLabel(input.GetProjectId(), "当前工作区"),
	)
	ok, denied, authErr := p.ensureMutationAllowedAndApproved(ctx, sessionID, ToolNameCreateAutomation, summary, argsJSON, 0)
	if authErr != nil || !ok {
		return denied, authErr
	}

	resp, err := p.svc.CreateAutomation(
		contracts.WithAutomationCreatorSessionID(ctx, sessionID),
		&corev1.CreateAutomationRequest{Input: input},
	)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	// 严禁将 Webhook 明文密钥返回给聊天大模型；剥离明文后返回脱敏计划详情。
	sanitized := &corev1.CreateAutomationResponse{
		Schedule: resp.GetSchedule(),
	}
	res, mErr := protoJSONResult(sanitized)
	sc := resp.GetSchedule()
	res.NativeProjection = buildAutomationProjection(ToolNameCreateAutomation, "create", &corev1.AutomationToolDetail{
		Action:      "create",
		ScheduleId:  sc.GetScheduleId(),
		Title:       sc.GetTitle(),
		TriggerKind: formatTriggerKindShort(sc.GetTriggerKind()),
		Status:      automationScheduleStatus(sc),
	})
	return res, mErr
}

func (p *AutomationToolProvider) handleUpdateAutomation(ctx context.Context, sessionID, argsJSON string) (contracts.MCPToolCallResult, error) {
	var envelope struct {
		ScheduleID       string `json:"schedule_id"`
		ExpectedRevision uint64 `json:"expected_revision"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &envelope); err != nil {
		return toolErrorResult("参数解析失败: " + err.Error()), nil
	}
	input, err := decodeScheduleInputArgs(argsJSON)
	if err != nil {
		return toolErrorResult("参数校验失败: " + err.Error()), nil
	}
	if g, gErr := p.svc.GetAutomation(ctx, &corev1.GetAutomationRequest{ScheduleId: strings.TrimSpace(envelope.ScheduleID)}); gErr == nil {
		if scopeErr := p.checkScheduleInScope(ctx, sessionID, g.GetSchedule()); scopeErr != nil {
			return toolErrorResult(scopeErr.Error()), nil
		}
	}

	summary := fmt.Sprintf("更新自动化计划「%s」(%s)｜启停=%t｜会话模式=%s｜模型=%s",
		input.GetTitle(),
		strings.TrimSpace(envelope.ScheduleID),
		input.GetEnabled(),
		input.GetSessionMode().String(),
		fallbackLabel(input.GetModelId(), "默认模型"),
	)
	ok, denied, authErr := p.ensureMutationAllowedAndApproved(ctx, sessionID, ToolNameUpdateAutomation, summary, argsJSON, envelope.ExpectedRevision)
	if authErr != nil || !ok {
		return denied, authErr
	}

	resp, err := p.svc.UpdateAutomation(ctx, &corev1.UpdateAutomationRequest{
		ScheduleId:       strings.TrimSpace(envelope.ScheduleID),
		ExpectedRevision: envelope.ExpectedRevision,
		Input:            input,
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := protoJSONResult(resp)
	sc := resp.GetSchedule()
	res.NativeProjection = buildAutomationProjection(ToolNameUpdateAutomation, "update", &corev1.AutomationToolDetail{
		Action:      "update",
		ScheduleId:  sc.GetScheduleId(),
		Title:       sc.GetTitle(),
		TriggerKind: formatTriggerKindShort(sc.GetTriggerKind()),
		Status:      automationScheduleStatus(sc),
	})
	return res, mErr
}

func (p *AutomationToolProvider) handleDeleteAutomation(ctx context.Context, sessionID, argsJSON string) (contracts.MCPToolCallResult, error) {
	var args struct {
		ScheduleID       string `json:"schedule_id"`
		ExpectedRevision uint64 `json:"expected_revision"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("参数解析失败: " + err.Error()), nil
	}
	schedID := strings.TrimSpace(args.ScheduleID)
	title := schedID
	trigKind := ""
	if g, gErr := p.svc.GetAutomation(ctx, &corev1.GetAutomationRequest{ScheduleId: schedID}); gErr == nil {
		if scopeErr := p.checkScheduleInScope(ctx, sessionID, g.GetSchedule()); scopeErr != nil {
			return toolErrorResult(scopeErr.Error()), nil
		}
		if g.GetSchedule().GetTitle() != "" {
			title = g.GetSchedule().GetTitle()
		}
		trigKind = formatTriggerKindShort(g.GetSchedule().GetTriggerKind())
	}

	summary := fmt.Sprintf("删除自动化计划「%s」(%s)", title, schedID)
	ok, denied, authErr := p.ensureMutationAllowedAndApproved(ctx, sessionID, ToolNameDeleteAutomation, summary, argsJSON, args.ExpectedRevision)
	if authErr != nil || !ok {
		return denied, authErr
	}

	resp, err := p.svc.DeleteAutomation(ctx, &corev1.DeleteAutomationRequest{
		ScheduleId:       schedID,
		ExpectedRevision: args.ExpectedRevision,
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := protoJSONResult(resp)
	res.NativeProjection = buildAutomationProjection(ToolNameDeleteAutomation, "delete", &corev1.AutomationToolDetail{
		Action:      "delete",
		ScheduleId:  schedID,
		Title:       title,
		TriggerKind: trigKind,
		Status:      "deleted",
	})
	return res, mErr
}

func (p *AutomationToolProvider) handleRunAutomation(ctx context.Context, sessionID, argsJSON string) (contracts.MCPToolCallResult, error) {
	var args struct {
		ScheduleID       string `json:"schedule_id"`
		RequestID        string `json:"request_id"`
		ExpectedRevision uint64 `json:"expected_revision"`
	}
	if err := unmarshalOptionalJSON(argsJSON, &args); err != nil {
		return toolErrorResult("参数解析失败: " + err.Error()), nil
	}
	schedID := strings.TrimSpace(args.ScheduleID)
	title := schedID
	trigKind := ""
	if g, gErr := p.svc.GetAutomation(ctx, &corev1.GetAutomationRequest{ScheduleId: schedID}); gErr == nil {
		if scopeErr := p.checkScheduleInScope(ctx, sessionID, g.GetSchedule()); scopeErr != nil {
			return toolErrorResult(scopeErr.Error()), nil
		}
		if g.GetSchedule().GetTitle() != "" {
			title = g.GetSchedule().GetTitle()
		}
		trigKind = formatTriggerKindShort(g.GetSchedule().GetTriggerKind())
	}

	summary := fmt.Sprintf("立即测试运行自动化计划「%s」(%s)（将发起一次真实模型回合调用）", title, schedID)
	ok, denied, authErr := p.ensureMutationAllowedAndApproved(ctx, sessionID, ToolNameRunAutomation, summary, argsJSON, args.ExpectedRevision)
	if authErr != nil || !ok {
		return denied, authErr
	}

	resp, err := p.svc.RunAutomation(ctx, &corev1.RunAutomationRequest{
		ScheduleId:       schedID,
		RequestId:        strings.TrimSpace(args.RequestID),
		ExpectedRevision: args.ExpectedRevision,
	})
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	res, mErr := protoJSONResult(resp)
	runStatus := ""
	runID := ""
	if run := resp.GetRun(); run != nil {
		runID = run.GetRunId()
		runStatus = strings.ToLower(strings.TrimPrefix(run.GetState().String(), "AUTOMATION_RUN_STATE_"))
	}
	res.NativeProjection = buildAutomationProjection(ToolNameRunAutomation, "run", &corev1.AutomationToolDetail{
		Action:      "run",
		ScheduleId:  schedID,
		Title:       title,
		RunId:       runID,
		Status:      runStatus,
		TriggerKind: trigKind,
	})
	return res, mErr
}

// ==============================
// 私有入参解码与工具 Schema 定义
// ==============================

type scheduleInputJSON struct {
	Title           string `json:"title"`
	Enabled         *bool  `json:"enabled"`
	TriggerKind     string `json:"trigger_kind"`
	TimeRuleKind    string `json:"time_rule_kind"`
	AtUnixMs        int64  `json:"at_unix_ms"`
	EverySeconds    uint64 `json:"every_seconds"`
	CronExpr        string `json:"cron_expr"`
	Timezone        string `json:"timezone"`
	GitRepoID       string `json:"git_repo_id"`
	GitBranch       string `json:"git_branch"`
	SessionMode     string `json:"session_mode"`
	TargetSessionID string `json:"target_session_id"`
	ProjectID       string `json:"project_id"`
	WorkspaceRoot   string `json:"workspace_root"`
	ProviderID      string `json:"provider_id"`
	AccountID       string `json:"account_id"`
	ModelProvider   string `json:"model_provider"`
	ModelID         string `json:"model_id"`
	InstructionText string `json:"instruction_text"`
	MaxRetries      uint32 `json:"max_retries"`
}

func decodeScheduleInputArgs(argsJSON string) (*corev1.AutomationScheduleInput, error) {
	var raw scheduleInputJSON
	if err := unmarshalOptionalJSON(argsJSON, &raw); err != nil {
		return nil, err
	}
	enabled := true
	if raw.Enabled != nil {
		enabled = *raw.Enabled
	}
	tk := parseTriggerKindString(raw.TriggerKind)
	if tk == corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_UNSPECIFIED {
		return nil, fmt.Errorf("trigger_kind must be time|manual|git|webhook")
	}
	sm := corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_NEW_SESSION
	if strings.EqualFold(strings.TrimSpace(raw.SessionMode), "existing_session") {
		sm = corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_EXISTING_SESSION
	}

	in := &corev1.AutomationScheduleInput{
		Title:           strings.TrimSpace(raw.Title),
		Enabled:         enabled,
		TriggerKind:     tk,
		SessionMode:     sm,
		TargetSessionId: strings.TrimSpace(raw.TargetSessionID),
		ProjectId:       strings.TrimSpace(raw.ProjectID),
		WorkspaceRoot:   strings.TrimSpace(raw.WorkspaceRoot),
		ProviderId:      strings.TrimSpace(raw.ProviderID),
		AccountId:       strings.TrimSpace(raw.AccountID),
		ModelProvider:   strings.TrimSpace(raw.ModelProvider),
		ModelId:         strings.TrimSpace(raw.ModelID),
		InstructionText: strings.TrimSpace(raw.InstructionText),
		MaxRetries:      raw.MaxRetries,
		BusyPolicy:      contracts.AutomationBusyPolicySkip,
	}
	if tk == corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_TIME {
		in.TimeRule = &corev1.AutomationTimeRuleConfig{
			Kind:         parseTimeRuleKindString(raw.TimeRuleKind),
			AtUnixMs:     raw.AtUnixMs,
			EverySeconds: raw.EverySeconds,
			CronExpr:     strings.TrimSpace(raw.CronExpr),
			Timezone:     strings.TrimSpace(raw.Timezone),
		}
	}
	if tk == corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_GIT {
		in.GitTrigger = &corev1.AutomationGitTriggerConfig{
			RepoId: strings.TrimSpace(raw.GitRepoID),
			Branch: strings.TrimSpace(raw.GitBranch),
		}
	}
	return in, nil
}

func parseTriggerKindString(raw string) corev1.AutomationTriggerKind {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "time":
		return corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_TIME
	case "manual":
		return corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_MANUAL
	case "git":
		return corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_GIT
	case "webhook":
		return corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_WEBHOOK
	default:
		return corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_UNSPECIFIED
	}
}

func parseTimeRuleKindString(raw string) corev1.AutomationTimeRuleKind {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "at":
		return corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_AT
	case "every":
		return corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_EVERY
	case "cron":
		return corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_CRON
	default:
		return corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_UNSPECIFIED
	}
}

func unmarshalOptionalJSON(raw string, dst any) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" {
		return nil
	}
	return json.Unmarshal([]byte(trimmed), dst)
}

var automationProtoJSONOpts = protojson.MarshalOptions{
	UseProtoNames:   false,
	EmitUnpopulated: false,
}

func protoJSONResult(msg proto.Message) (contracts.MCPToolCallResult, error) {
	raw, err := automationProtoJSONOpts.Marshal(msg)
	if err != nil {
		return toolErrorResult(err.Error()), nil
	}
	return contracts.MCPToolCallResult{
		Content: string(raw),
	}, nil
}

func toolErrorResult(msg string) contracts.MCPToolCallResult {
	return contracts.MCPToolCallResult{
		Content: msg,
		IsError: true,
	}
}

func fallbackLabel(val, fallback string) string {
	if strings.TrimSpace(val) != "" {
		return strings.TrimSpace(val)
	}
	return fallback
}

func buildAutomationProjection(canonicalName, action string, detail *corev1.AutomationToolDetail) *corev1.ToolInvocationMeta {
	return &corev1.ToolInvocationMeta{
		Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName: canonicalName,
		ServerId:      "verdor",
		NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION,
		NativeAction:  action,
		Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		Detail:        &corev1.ToolInvocationMeta_Automation{Automation: detail},
	}
}

func formatTriggerKindShort(k corev1.AutomationTriggerKind) string {
	switch k {
	case corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_TIME:
		return "time"
	case corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_MANUAL:
		return "manual"
	case corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_GIT:
		return "git"
	case corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_WEBHOOK:
		return "webhook"
	default:
		return ""
	}
}

func automationScheduleStatus(sc *corev1.AutomationSchedule) string {
	if sc == nil {
		return ""
	}
	if sc.GetEnabled() {
		return "enabled"
	}
	return "paused"
}

func automationReadToolDefs() []contracts.MCPToolDefinition {
	return []contracts.MCPToolDefinition{
		{
			Name:            ToolNameListAutomations,
			Description:     "列出当前项目或节点下的持久化自动化计划摘要与下次触发时间（绝不包含密钥明文）。",
			InputSchemaJSON: `{"type":"object","properties":{"project_id":{"type":"string"},"trigger_kind":{"type":"string","enum":["time","manual","git","webhook"]}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameGetAutomation,
			Description:     "查看单条自动化计划的规则配置、未来触发预览与最近运行结果（不含密钥明文）。",
			InputSchemaJSON: `{"type":"object","required":["schedule_id"],"properties":{"schedule_id":{"type":"string"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameListAutomationRuns,
			Description:     "分页查询自动化计划的历史运行记录、耗时、重试与跳过原因。",
			InputSchemaJSON: `{"type":"object","properties":{"schedule_id":{"type":"string"},"limit":{"type":"integer"},"cursor":{"type":"string"}}}`,
			Source:          "builtin",
		},
	}
}

func automationWriteToolDefs() []contracts.MCPToolDefinition {
	return []contracts.MCPToolDefinition{
		{
			Name:            ToolNameCreateAutomation,
			Description:     "创建新的持久化自动化计划（定时、手动、Git 分支推进或 Webhook 触发）。须经用户审批确认后生效。",
			InputSchemaJSON: `{"type":"object","required":["title","trigger_kind","instruction_text"],"properties":{"title":{"type":"string"},"enabled":{"type":"boolean"},"trigger_kind":{"type":"string","enum":["time","manual","git","webhook"]},"time_rule_kind":{"type":"string","enum":["at","every","cron"]},"at_unix_ms":{"type":"integer"},"every_seconds":{"type":"integer"},"cron_expr":{"type":"string"},"timezone":{"type":"string"},"git_repo_id":{"type":"string"},"git_branch":{"type":"string"},"session_mode":{"type":"string","enum":["new_session","existing_session"]},"target_session_id":{"type":"string"},"project_id":{"type":"string"},"workspace_root":{"type":"string"},"provider_id":{"type":"string"},"account_id":{"type":"string"},"model_provider":{"type":"string"},"model_id":{"type":"string"},"instruction_text":{"type":"string"},"max_retries":{"type":"integer"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameUpdateAutomation,
			Description:     "按 expected_revision 乐观锁更新已有自动化计划配置或启停状态。须经用户审批确认后生效。",
			InputSchemaJSON: `{"type":"object","required":["schedule_id","expected_revision","title","trigger_kind","instruction_text"],"properties":{"schedule_id":{"type":"string"},"expected_revision":{"type":"integer"},"title":{"type":"string"},"enabled":{"type":"boolean"},"trigger_kind":{"type":"string","enum":["time","manual","git","webhook"]},"time_rule_kind":{"type":"string","enum":["at","every","cron"]},"at_unix_ms":{"type":"integer"},"every_seconds":{"type":"integer"},"cron_expr":{"type":"string"},"timezone":{"type":"string"},"git_repo_id":{"type":"string"},"git_branch":{"type":"string"},"session_mode":{"type":"string","enum":["new_session","existing_session"]},"target_session_id":{"type":"string"},"project_id":{"type":"string"},"workspace_root":{"type":"string"},"provider_id":{"type":"string"},"account_id":{"type":"string"},"model_provider":{"type":"string"},"model_id":{"type":"string"},"instruction_text":{"type":"string"},"max_retries":{"type":"integer"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameDeleteAutomation,
			Description:     "按 expected_revision 逻辑删除自动化计划（保留历史运行记录）。须经用户审批确认后生效。",
			InputSchemaJSON: `{"type":"object","required":["schedule_id","expected_revision"],"properties":{"schedule_id":{"type":"string"},"expected_revision":{"type":"integer"}}}`,
			Source:          "builtin",
		},
		{
			Name:            ToolNameRunAutomation,
			Description:     "立即测试运行一条自动化计划（支持暂停态测试且不自动恢复定时；按 request_id 去重）。须经用户审批确认后生效。",
			InputSchemaJSON: `{"type":"object","required":["schedule_id"],"properties":{"schedule_id":{"type":"string"},"request_id":{"type":"string"},"expected_revision":{"type":"integer"}}}`,
			Source:          "builtin",
		},
	}
}
