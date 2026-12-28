package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 新增顶层会话双模编排工具常量与 Schema
// ==============================

// 顶层会话双模编排内建工具名称与内部配额边界常量（design/0044）。
const (
	ToolNameListAvailableProviders = "list_available_providers" // 查询可用逻辑助手、账号与模型清单的内建只读工具名
	ToolNameReadSubSession         = "read_subsession"          // 读取直属子会话近期消息与未提交变更摘要的内建只读工具名
	ToolNameWaitSubSessions        = "wait_subsessions"         // 阻塞等待指定直属子会话进入终态或超时的内建工具名
	ToolNameCreateNewSession       = "create_new_session"       // 派生独立顶层会话并可选自动移交用户的内建工具名

	maxCreateNewSessionsPerTurn = 3
	defaultReadRecentMsgLimit   = 4
	maxReadRecentMsgLimit       = 12
	maxToolOutputExcerptBytes   = 2048
	defaultWaitTimeoutMs        = 120000
	maxWaitTimeoutMs            = 300000
)

const listAvailableProvidersSchemaJSON = `{
  "type": "object",
  "properties": {
    "refresh_warmup": { "type": "boolean", "description": "When true, force-refresh runtime model discovery caches before listing providers." }
  },
  "additionalProperties": false
}`

const readSubSessionSchemaJSON = `{
  "type": "object",
  "required": ["subsession_id"],
  "properties": {
    "subsession_id": { "type": "string", "description": "Target direct SubSession ID to inspect." },
    "recent_message_limit": { "type": "integer", "minimum": 1, "maximum": 12, "description": "Number of recent messages to include (default 4, max 12)." },
    "include_changed_files": { "type": "boolean", "description": "Include uncommitted changed file summary across mounted repositories (default true)." }
  },
  "additionalProperties": false
}`

const waitSubSessionsSchemaJSON = `{
  "type": "object",
  "required": ["subsession_ids"],
  "properties": {
    "subsession_ids": { "type": "array", "items": { "type": "string" }, "minItems": 1, "description": "Direct SubSession IDs to wait for." },
    "wait_mode": { "type": "string", "enum": ["any", "all"], "description": "Wait until any or all targets reach terminal, waiting_approval, or user_taken_over state (default all)." },
    "timeout_ms": { "type": "integer", "minimum": 1000, "maximum": 300000, "description": "Maximum wait duration in milliseconds (default 120000, max 300000)." }
  },
  "additionalProperties": false
}`

const createNewSessionSchemaJSON = `{
  "type": "object",
  "required": ["title"],
  "properties": {
    "title": { "type": "string", "description": "Concise title for the new independent top-level session." },
    "prompt": { "type": "string", "description": "Optional initial task prompt to execute in the background." },
    "repo_ids": { "type": "array", "items": { "type": "string" }, "description": "Optional registered repo IDs to mount into the new session's independent virtual project." },
    "isolated_worktree": { "type": "boolean", "description": "When true, create isolated Git worktrees for mounted repos." },
    "harness_kind": { "type": "string", "description": "Optional target harness kind or curated provider_id (e.g. bamboo, claude_code, codex, pi, antigravity)." },
    "provider_id": { "type": "string", "description": "Optional explicit provider_id override." },
    "model_provider": { "type": "string", "description": "Optional Bamboo model provider override." },
    "model_id": { "type": "string", "description": "Optional target model ID override." },
    "harness_options": { "type": "object", "additionalProperties": { "type": "string" }, "description": "Optional harness-specific launch options." },
    "handover_to_user": { "type": "boolean", "description": "When true (default), automatically hand control to the user after the first turn settles." }
  },
  "additionalProperties": false
}`

// ==============================
// 池级等待通道与注意力宿主列表
// ==============================

type attentionManagedLister interface {
	ListAttentionManagedSessions(ctx context.Context, hostSessionID string) ([]*contracts.SessionRecord, error)
}

func (p *DaemonCorePool) subscribeSubSessionWake() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	p.subWaitMu.Lock()
	if p.subWaiters == nil {
		p.subWaiters = make(map[uint64]chan struct{})
	}
	p.subWaitSeq++
	id := p.subWaitSeq
	p.subWaiters[id] = ch
	p.subWaitMu.Unlock()

	return ch, func() {
		p.subWaitMu.Lock()
		delete(p.subWaiters, id)
		p.subWaitMu.Unlock()
	}
}

func (p *DaemonCorePool) notifySubSessionWake() {
	p.subWaitMu.Lock()
	if len(p.subWaiters) == 0 {
		p.subWaitMu.Unlock()
		return
	}
	waiters := make([]chan struct{}, 0, len(p.subWaiters))
	for _, ch := range p.subWaiters {
		waiters = append(waiters, ch)
	}
	p.subWaitMu.Unlock()

	for _, ch := range waiters {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (p *DaemonCorePool) handleControlModeChanged(
	sessionID string,
	_ string,
	_ corev1.SessionControlMode,
	handbackSummary string,
) {
	if strings.TrimSpace(handbackSummary) != "" {
		state := ""
		if liveState, ok := p.liveActorSubSessionState(sessionID); ok {
			state = liveState
		}
		p.recordSubSessionSummary(sessionID, state, handbackSummary)
	}
	p.notifySubSessionWake()
}

func (p *DaemonCorePool) listAttentionManagedSessions(ctx context.Context, hostSessionID string) []*contracts.SessionRecord {
	hostSessionID = strings.TrimSpace(hostSessionID)
	if hostSessionID == "" {
		return nil
	}
	byID := make(map[string]*contracts.SessionRecord)
	if p.store != nil {
		if lister, ok := p.store.(attentionManagedLister); ok {
			if list, err := lister.ListAttentionManagedSessions(ctx, hostSessionID); err == nil {
				for _, r := range list {
					if r != nil && r.SessionID != "" {
						cp := *r
						byID[r.SessionID] = &cp
					}
				}
			}
		} else if list, err := p.store.ListChildSessions(ctx, hostSessionID); err == nil {
			for _, r := range list {
				if r != nil && r.SessionID != "" {
					cp := *r
					byID[r.SessionID] = &cp
				}
			}
		}
	}
	p.mu.RLock()
	for sid, a := range p.actors {
		if a == nil {
			continue
		}
		if a.ParentSessionID() == hostSessionID {
			if _, ok := byID[sid]; !ok {
				byID[sid] = &contracts.SessionRecord{
					SessionID:       sid,
					ProjectID:       a.ProjectID(),
					ParentSessionID: hostSessionID,
					SubSessionDepth: a.SubSessionDepth(),
					SubSessionState: a.SubSessionState(),
					ControlMode:     a.ControlMode(),
					Title:           a.Title(),
					WorkspaceRoot:   a.WorkspaceRoot(),
					EffectiveCWD:    a.currentProjectionDir(),
				}
			}
		}
	}
	p.mu.RUnlock()

	out := make([]*contracts.SessionRecord, 0, len(byID))
	for _, r := range byID {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedUnixMs > out[j].CreatedUnixMs
	})
	return out
}

func (p *DaemonCorePool) liveActorControlMode(ctx context.Context, sessionID string, fallback *contracts.SessionRecord) corev1.SessionControlMode {
	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		return actor.ControlMode()
	}
	if fallback != nil {
		return contracts.NormalizeSessionControlMode(fallback.ControlMode, fallback.SubSessionDepth, fallback.ParentSessionID)
	}
	if p.store != nil {
		if rec, err := p.store.GetSession(ctx, sessionID); err == nil && rec != nil {
			return contracts.NormalizeSessionControlMode(rec.ControlMode, rec.SubSessionDepth, rec.ParentSessionID)
		}
	}
	return corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD
}

// ==============================
// 跨 Provider 参数净化与零静默降级校验
// ==============================

type resolvedSpawnEngine struct {
	HarnessKind    corev1.HarnessKind
	ProviderID     string
	ModelProvider  string
	ModelID        string
	HarnessOptions map[string]string
}

func (p *DaemonCorePool) resolveSpawnTargetEngine(
	ctx context.Context,
	parentRec *contracts.SessionRecord,
	rawHarnessKind string,
	rawProviderID string,
	rawModelProvider string,
	rawModelID string,
	rawHarnessOpts map[string]string,
) (resolvedSpawnEngine, error) {
	harnessKind, providerID := resolveSubSessionHarnessTarget(rawHarnessKind, rawProviderID, parentRec)
	parentKind := corev1.HarnessKind_HARNESS_KIND_BAMBOO
	parentProviderID := "bamboo"
	if parentRec != nil {
		parentKind = parentRec.HarnessKind
		parentProviderID = contracts.ResolveEffectiveProviderID(parentRec.ProviderID, parentRec.HarnessKind)
	}
	isCrossEngine := harnessKind != parentKind || (providerID != "" && parentProviderID != "" && providerID != parentProviderID)

	modelProvider := strings.TrimSpace(rawModelProvider)
	modelID := strings.TrimSpace(rawModelID)

	if !isCrossEngine {
		if modelProvider == "" && parentRec != nil {
			modelProvider = parentRec.ModelProvider
		}
		if modelID == "" && parentRec != nil {
			modelID = parentRec.ModelID
		}
	} else {
		if harnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
			if (modelProvider == "" || modelID == "") && p.config != nil {
				if settings, sErr := p.config.Settings(ctx); sErr == nil && settings != nil {
					if modelProvider == "" {
						modelProvider = strings.TrimSpace(settings.DefaultProvider)
					}
					if modelID == "" {
						modelID = strings.TrimSpace(settings.DefaultModel)
					}
				}
			}
		} else {
			// 异构外部引擎绝不继承父会话的 ModelProvider / ModelID。
			if strings.TrimSpace(rawModelProvider) == "" {
				modelProvider = ""
			}
			if strings.TrimSpace(rawModelID) == "" {
				modelID = ""
			}
		}
	}

	// 若调用方显式指定异构外部引擎且系统注册了 HarnessProvider，则严格核验安装与鉴权就绪态（零静默降级）。
	explicitTarget := strings.TrimSpace(rawHarnessKind) != "" || strings.TrimSpace(rawProviderID) != ""
	if p.harnesses != nil && explicitTarget {
		if list, err := p.harnesses.ListHarnesses(ctx, false); err == nil && len(list) > 0 {
			var matched *corev1.HarnessInfo
			for _, h := range list {
				if h == nil {
					continue
				}
				if providerID != "" && strings.EqualFold(strings.TrimSpace(h.GetId()), providerID) {
					matched = h
					break
				}
				if h.GetKind() == harnessKind && harnessKind != corev1.HarnessKind_HARNESS_KIND_ACP {
					matched = h
				}
			}
			if matched == nil && harnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO {
				return resolvedSpawnEngine{}, status.Errorf(
					codes.InvalidArgument,
					"target provider %q (%s) is not available on this daemon; call list_available_providers first",
					providerID,
					harnessKind.String(),
				)
			}
			if matched != nil && (!matched.GetAvailable() || matched.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED) {
				reason := strings.TrimSpace(matched.GetUnavailableReason())
				if matched.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED {
					if reason == "" {
						reason = "authentication required"
					}
					if parentRec != nil {
						p.notifyParentProviderAuthRequired(parentRec.SessionID, matched)
					}
					return resolvedSpawnEngine{}, status.Errorf(
						codes.FailedPrecondition,
						"provider %q requires authentication before spawning (%s); user has been notified in main session",
						matched.GetDisplayName(),
						reason,
					)
				}
				if reason == "" {
					reason = "provider is not installed or disabled"
				}
				return resolvedSpawnEngine{}, status.Errorf(
					codes.FailedPrecondition,
					"provider %q is unavailable (%s); zero silent fallback",
					matched.GetDisplayName(),
					reason,
				)
			}
		}

		// 若显式传入了外部引擎 model_id，且本地已持有非空 Warmup 模型列表而未命中，立即返回候选清单。
		if modelID != "" && harnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO {
			if candidates := p.cachedWarmupModelIDs(ctx, providerID, harnessKind); len(candidates) > 0 {
				found := false
				for _, cid := range candidates {
					if cid == modelID {
						found = true
						break
					}
				}
				if !found {
					return resolvedSpawnEngine{}, status.Errorf(
						codes.InvalidArgument,
						"model_id %q is not supported by provider %q; available models: [%s]",
						modelID,
						providerID,
						strings.Join(candidates, ", "),
					)
				}
			}
		}
	}

	mergedOpts := make(map[string]string)
	if parentRec != nil {
		inheritedMode := resolveInheritedSubSessionPermissionMode(
			parentRec,
			p.loadSessionLaunchOpts(parentRec.SessionID),
			harnessKind,
			providerID,
		)
		for k, v := range contracts.HarnessOptionsForPermissionMode(inheritedMode) {
			mergedOpts[k] = v
		}
	}
	for k, v := range rawHarnessOpts {
		if strings.TrimSpace(k) != "" {
			mergedOpts[strings.TrimSpace(k)] = v
		}
	}
	if len(mergedOpts) == 0 {
		mergedOpts = nil
	}

	return resolvedSpawnEngine{
		HarnessKind:    harnessKind,
		ProviderID:     providerID,
		ModelProvider:  modelProvider,
		ModelID:        modelID,
		HarnessOptions: mergedOpts,
	}, nil
}

func (p *DaemonCorePool) notifyParentProviderAuthRequired(parentSessionID string, info *corev1.HarnessInfo) {
	if parentSessionID == "" || info == nil {
		return
	}
	msg := fmt.Sprintf("协作引擎「%s」需要完成登录授权后才能启动，请在主对话或设置中完成登录。", strings.TrimSpace(info.GetDisplayName()))
	go func() {
		p.mu.RLock()
		parentActor := p.actors[parentSessionID]
		p.mu.RUnlock()
		if parentActor == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = parentActor.DeliverSystemNotice(ctx, "warn", "subsession_auth_required:"+info.GetId(), msg)
	}()
}

func (p *DaemonCorePool) cachedWarmupModelIDs(ctx context.Context, providerID string, kind corev1.HarnessKind) []string {
	var res *contracts.WarmupResult
	var err error
	if byID, ok := p.harnesses.(contracts.HarnessProviderByID); ok {
		res, err = byID.WarmupHarnessByProvider(ctx, providerID, kind, nil, false)
	} else if wp, ok := p.harnesses.(contracts.HarnessWarmupProvider); ok {
		res, err = wp.WarmupHarness(ctx, kind, nil, false)
	}
	if err != nil || res == nil {
		return nil
	}
	var out []string
	for _, opt := range res.ConfigOptions {
		if opt == nil || (opt.GetCategory() != "model" && opt.GetId() != "model") {
			continue
		}
		for _, ch := range opt.GetChoices() {
			if ch != nil && strings.TrimSpace(ch.GetValue()) != "" {
				out = append(out, strings.TrimSpace(ch.GetValue()))
			}
		}
	}
	return out
}

// ==============================
// 1. list_available_providers
// ==============================

type listAvailableProvidersArgs struct {
	RefreshWarmup bool `json:"refresh_warmup,omitempty"`
}

// ExecuteListAvailableProvidersTool 脱敏汇总当前节点已启用且就绪的具名 Provider 与可选模型列表（零密钥泄露）。
func (p *DaemonCorePool) ExecuteListAvailableProvidersTool(
	ctx context.Context,
	callerSessionID string,
	argsJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := p.requireTopLevelCaller(ctx, callerSessionID); err != nil {
		return "", err
	}
	var args listAvailableProvidersArgs
	if strings.TrimSpace(argsJSON) != "" {
		if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
			return "", status.Errorf(codes.InvalidArgument, "invalid list_available_providers JSON: %v", err)
		}
	}

	type modelEntry struct {
		ID               string   `json:"id"`
		Name             string   `json:"name,omitempty"`
		ContextWindow    int      `json:"context_window,omitempty"`
		ReasoningEfforts []string `json:"reasoning_efforts,omitempty"`
	}
	type providerEntry struct {
		HarnessKind      string         `json:"harness_kind"`
		ProviderID       string         `json:"provider_id"`
		DisplayName      string         `json:"display_name"`
		ModelProvider    string         `json:"model_provider,omitempty"`
		DefaultModelID   string         `json:"default_model_id,omitempty"`
		ModelsFromWarmup bool           `json:"models_from_warmup"`
		AvailableModels  []modelEntry   `json:"available_models"`
		Capabilities     map[string]any `json:"capabilities"`
	}

	providers := make([]providerEntry, 0, 8)

	// 1. 展开内生 Bamboo 已就绪模型服务商（严格只读取脱敏配置摘要，绝不读取明文密钥）。
	if p.config != nil {
		if summary, err := p.config.ConfigSummary(ctx); err == nil && summary != nil {
			defaultProvider := strings.TrimSpace(summary.GetDefaultProvider())
			defaultModel := strings.TrimSpace(summary.GetDefaultModel())
			for _, mp := range summary.GetProviders() {
				if mp == nil || (!mp.GetAuthConfigured() && !mp.GetAuthOptional()) {
					continue
				}
				models := make([]modelEntry, 0, len(mp.GetModels()))
				for _, m := range mp.GetModels() {
					if m == nil || strings.TrimSpace(m.GetId()) == "" {
						continue
					}
					models = append(models, modelEntry{
						ID:            m.GetId(),
						Name:          m.GetName(),
						ContextWindow: int(m.GetContextWindow()),
					})
				}
				defModel := ""
				if strings.EqualFold(mp.GetProviderId(), defaultProvider) {
					defModel = defaultModel
				} else if len(models) > 0 {
					defModel = models[0].ID
				}
				display := strings.TrimSpace(mp.GetDisplayName())
				if display == "" {
					display = mp.GetProviderId()
				}
				providers = append(providers, providerEntry{
					HarnessKind:      "bamboo",
					ProviderID:       "bamboo",
					DisplayName:      "Bamboo (" + display + ")",
					ModelProvider:    mp.GetProviderId(),
					DefaultModelID:   defModel,
					ModelsFromWarmup: true,
					AvailableModels:  models,
					Capabilities: map[string]any{
						"supports_follow_up":         true,
						"supports_isolated_worktree": true,
					},
				})
			}
		}
	}

	// 2. 展开已就绪具名外部引擎（自动过滤裸 acp 基类与未鉴权引擎）。
	if p.harnesses != nil {
		if harnesses, err := p.harnesses.ListHarnesses(ctx, args.RefreshWarmup); err == nil {
			for _, h := range harnesses {
				if h == nil || !h.GetAvailable() {
					continue
				}
				if h.GetKind() == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
					continue
				}
				if h.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED {
					continue
				}
				pid := strings.TrimSpace(h.GetId())
				if h.GetKind() == corev1.HarnessKind_HARNESS_KIND_ACP &&
					(pid == "" || strings.EqualFold(pid, "acp") || strings.EqualFold(pid, "custom:legacy-acp")) {
					continue
				}
				if pid == "" {
					pid = contracts.ResolveEffectiveProviderID("", h.GetKind())
				}

				var (
					models           []modelEntry
					defaultModelID   string
					modelsFromWarmup bool
					efforts          []string
				)
				var warmRes *contracts.WarmupResult
				var warmErr error
				if byID, ok := p.harnesses.(contracts.HarnessProviderByID); ok {
					warmRes, warmErr = byID.WarmupHarnessByProvider(ctx, pid, h.GetKind(), nil, args.RefreshWarmup)
				} else if wp, ok := p.harnesses.(contracts.HarnessWarmupProvider); ok {
					warmRes, warmErr = wp.WarmupHarness(ctx, h.GetKind(), nil, args.RefreshWarmup)
				}
				if warmErr == nil && warmRes != nil && len(warmRes.ConfigOptions) > 0 {
					for _, opt := range warmRes.ConfigOptions {
						if opt == nil {
							continue
						}
						cat := strings.ToLower(strings.TrimSpace(opt.GetCategory()))
						oid := strings.ToLower(strings.TrimSpace(opt.GetId()))
						if cat == "thought_level" || oid == "thought_level" || oid == "reasoning_effort" || oid == "effort" {
							for _, ch := range opt.GetChoices() {
								if ch != nil && strings.TrimSpace(ch.GetValue()) != "" {
									efforts = append(efforts, strings.TrimSpace(ch.GetValue()))
								}
							}
						}
					}
					for _, opt := range warmRes.ConfigOptions {
						if opt == nil {
							continue
						}
						cat := strings.ToLower(strings.TrimSpace(opt.GetCategory()))
						oid := strings.ToLower(strings.TrimSpace(opt.GetId()))
						if cat != "model" && oid != "model" {
							continue
						}
						defaultModelID = strings.TrimSpace(opt.GetCurrentValue())
						for _, ch := range opt.GetChoices() {
							if ch == nil || strings.TrimSpace(ch.GetValue()) == "" {
								continue
							}
							models = append(models, modelEntry{
								ID:               strings.TrimSpace(ch.GetValue()),
								Name:             strings.TrimSpace(ch.GetLabel()),
								ReasoningEfforts: append([]string(nil), efforts...),
							})
						}
						if len(models) > 0 {
							modelsFromWarmup = true
						}
					}
				}
				if models == nil {
					models = []modelEntry{}
				}
				caps := h.GetCapabilities()
				providers = append(providers, providerEntry{
					HarnessKind:      harnessKindToShortName(h.GetKind()),
					ProviderID:       pid,
					DisplayName:      h.GetDisplayName(),
					DefaultModelID:   defaultModelID,
					ModelsFromWarmup: modelsFromWarmup,
					AvailableModels:  models,
					Capabilities: map[string]any{
						"supports_follow_up":         caps != nil && (caps.GetSupportsFollowUp() || caps.GetDaemonFollowUp()),
						"supports_isolated_worktree": true,
					},
				})
			}
		}
	}

	outBytes, err := json.Marshal(map[string]any{
		"providers": providers,
		"total":     len(providers),
	})
	if err != nil {
		return "", err
	}
	return string(outBytes), nil
}

// ==============================
// 2. read_subsession
// ==============================

type readSubSessionArgs struct {
	SubSessionID        string `json:"subsession_id"`
	RecentMessageLimit  int    `json:"recent_message_limit,omitempty"`
	IncludeChangedFiles *bool  `json:"include_changed_files,omitempty"`
}

// ExecuteReadSubSessionTool 按需读取目标直属子会话的完整最新助手结论、裁剪版近期消息与挂载仓未提交变更摘要。
func (p *DaemonCorePool) ExecuteReadSubSessionTool(
	ctx context.Context,
	callerSessionID string,
	argsJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callerRec, err := p.requireTopLevelCaller(ctx, callerSessionID)
	if err != nil {
		return "", err
	}
	var args readSubSessionArgs
	if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
		return "", status.Errorf(codes.InvalidArgument, "invalid read_subsession JSON: %v", err)
	}
	args.SubSessionID = strings.TrimSpace(args.SubSessionID)
	if args.SubSessionID == "" {
		return "", status.Error(codes.InvalidArgument, "subsession_id is required")
	}
	childRec, err := p.requireOwnedSubSession(ctx, callerRec.SessionID, args.SubSessionID)
	if err != nil {
		return "", err
	}

	limit := args.RecentMessageLimit
	if limit <= 0 {
		limit = defaultReadRecentMsgLimit
	}
	if limit > maxReadRecentMsgLimit {
		limit = maxReadRecentMsgLimit
	}
	includeFiles := true
	if args.IncludeChangedFiles != nil {
		includeFiles = *args.IncludeChangedFiles
	}

	state := childRec.SubSessionState
	if liveState, ok := p.liveActorSubSessionState(childRec.SessionID); ok && liveState != "" {
		state = liveState
	}
	controlMode := p.liveActorControlMode(ctx, childRec.SessionID, childRec)
	summary := p.getSubSessionSummary(childRec.SessionID)

	type recentMessageView struct {
		Seq       uint64   `json:"seq"`
		Role      string   `json:"role"`
		Text      string   `json:"text,omitempty"`
		ToolCalls []string `json:"tool_calls,omitempty"`
	}

	var (
		latestConclusion string
		recentMsgs       []recentMessageView
	)
	if p.store != nil {
		if page, mErr := p.store.ListSessionMessages(ctx, childRec.SessionID, 0, uint32(limit)); mErr == nil && page != nil {
			recentMsgs = make([]recentMessageView, 0, len(page.Messages))
			for _, m := range page.Messages {
				if m == nil {
					continue
				}
				text := extractPlainTextFromBlocks(m.Blocks)
				var tools []string
				for _, blk := range m.Blocks {
					if tr := blk.GetToolResult(); tr != nil {
						out := strings.TrimSpace(tr.GetOutput())
						if len(out) > maxToolOutputExcerptBytes {
							out = out[:maxToolOutputExcerptBytes] + "... [truncated]"
						}
						tools = append(tools, fmt.Sprintf("%s: %s", tr.GetToolName(), out))
					}
				}
				if m.Role == corev1.MessageRole_MESSAGE_ROLE_ASSISTANT && text != "" {
					latestConclusion = text
				}
				recentMsgs = append(recentMsgs, recentMessageView{
					Seq:       m.Seq,
					Role:      strings.ToLower(strings.TrimPrefix(m.Role.String(), "MESSAGE_ROLE_")),
					Text:      text,
					ToolCalls: tools,
				})
			}
		}
	}
	if latestConclusion == "" {
		latestConclusion = summary.Summary
	}

	type changedFileSummary struct {
		RepoAlias    string   `json:"repo_alias"`
		Branch       string   `json:"branch,omitempty"`
		ChangedFiles []string `json:"changed_files"`
	}
	var changedRepos []changedFileSummary
	if includeFiles && p.workspace != nil {
		pm := p.projectManager()
		if pm != nil && childRec.ProjectID != "" {
			if details, derr := pm.GetProject(ctx, childRec.ProjectID); derr == nil && details != nil {
				for _, m := range details.Mounts {
					if m == nil || m.Status == contracts.MountStatusDetached || m.ActiveTargetPath == "" {
						continue
					}
					if gs, gErr := p.workspace.GitStatus(ctx, m.ActiveTargetPath); gErr == nil && gs != nil {
						var files []string
						for _, f := range gs.GetChanges() {
							if f != nil && f.GetPath() != "" {
								files = append(files, fmt.Sprintf("%s %s", f.GetStatus(), f.GetPath()))
							}
						}
						if len(files) > 0 {
							changedRepos = append(changedRepos, changedFileSummary{
								RepoAlias:    m.MountAlias,
								Branch:       gs.GetBranch(),
								ChangedFiles: files,
							})
						}
					}
				}
			}
		}
	}

	outBytes, err := json.Marshal(map[string]any{
		"subsession_id":     childRec.SessionID,
		"title":             childRec.Title,
		"harness_kind":      harnessKindToShortName(childRec.HarnessKind),
		"provider_id":       contracts.ResolveEffectiveProviderID(childRec.ProviderID, childRec.HarnessKind),
		"model_provider":    childRec.ModelProvider,
		"model_id":          childRec.ModelID,
		"state":             state,
		"control_mode":      contracts.SessionControlModeString(controlMode),
		"latest_conclusion": latestConclusion,
		"result_summary":    summary.Summary,
		"recent_messages":   recentMsgs,
		"changed_files":     changedRepos,
	})
	if err != nil {
		return "", err
	}
	return string(outBytes), nil
}

// ==============================
// 3. wait_subsessions
// ==============================

type waitSubSessionsArgs struct {
	SubSessionIDs []string `json:"subsession_ids"`
	WaitMode      string   `json:"wait_mode,omitempty"`
	TimeoutMs     int      `json:"timeout_ms,omitempty"`
}

// ExecuteWaitSubSessionsTool 在不持有任何池锁或写锁的条件下订阅内存唤醒通道，
// 零轮询等待目标子会话集合到达终态、waiting_approval 或 user_taken_over。
func (p *DaemonCorePool) ExecuteWaitSubSessionsTool(
	ctx context.Context,
	callerSessionID string,
	argsJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callerRec, err := p.requireTopLevelCaller(ctx, callerSessionID)
	if err != nil {
		return "", err
	}
	var args waitSubSessionsArgs
	if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
		return "", status.Errorf(codes.InvalidArgument, "invalid wait_subsessions JSON: %v", err)
	}
	ids := utility.UniqueTrimmed(args.SubSessionIDs...)
	if len(ids) == 0 {
		return "", status.Error(codes.InvalidArgument, "subsession_ids must contain at least one subsession_id")
	}
	waitMode := strings.ToLower(strings.TrimSpace(args.WaitMode))
	if waitMode == "" {
		waitMode = "all"
	}
	if waitMode != "any" && waitMode != "all" {
		return "", status.Errorf(codes.InvalidArgument, "unsupported wait_mode %q (expected any or all)", waitMode)
	}
	timeoutMs := args.TimeoutMs
	if timeoutMs <= 0 {
		timeoutMs = defaultWaitTimeoutMs
	}
	if timeoutMs > maxWaitTimeoutMs {
		timeoutMs = maxWaitTimeoutMs
	}

	// 预先校验所有目标均归属于当前父会话。
	for _, sid := range ids {
		if _, ownErr := p.requireOwnedSubSession(ctx, callerRec.SessionID, sid); ownErr != nil {
			return "", ownErr
		}
	}

	type waitSnapshotItem struct {
		SubSessionID  string `json:"subsession_id"`
		Title         string `json:"title"`
		HarnessKind   string `json:"harness_kind"`
		ModelID       string `json:"model_id,omitempty"`
		State         string `json:"state"`
		ControlMode   string `json:"control_mode"`
		ResultSummary string `json:"result_summary,omitempty"`
		Ready         bool   `json:"ready"`
	}

	isReady := func(state string, mode corev1.SessionControlMode) bool {
		if mode == corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_TAKEN_OVER {
			return true
		}
		switch state {
		case contracts.SubSessionStateCompleted,
			contracts.SubSessionStateFailed,
			contracts.SubSessionStateCancelled,
			contracts.SubSessionStateWaitingApproval:
			return true
		default:
			return false
		}
	}

	collect := func() ([]waitSnapshotItem, bool) {
		items := make([]waitSnapshotItem, 0, len(ids))
		readyCount := 0
		for _, sid := range ids {
			rec, _ := p.getSessionRecord(ctx, sid)
			state := ""
			title := ""
			var hk corev1.HarnessKind
			modelID := ""
			if rec != nil {
				state = rec.SubSessionState
				title = rec.Title
				hk = rec.HarnessKind
				modelID = rec.ModelID
			}
			if liveState, ok := p.liveActorSubSessionState(sid); ok && liveState != "" {
				state = liveState
			}
			mode := p.liveActorControlMode(ctx, sid, rec)
			ready := isReady(state, mode)
			if ready {
				readyCount++
			}
			items = append(items, waitSnapshotItem{
				SubSessionID:  sid,
				Title:         title,
				HarnessKind:   harnessKindToShortName(hk),
				ModelID:       modelID,
				State:         state,
				ControlMode:   contracts.SessionControlModeString(mode),
				ResultSummary: p.getSubSessionSummary(sid).Summary,
				Ready:         ready,
			})
		}
		if waitMode == "any" {
			return items, readyCount > 0
		}
		return items, readyCount == len(ids)
	}

	// 先订阅再首次评估，彻底消除「评估与订阅之间状态变更丢唤醒」竞态。
	wakeCh, unsubscribe := p.subscribeSubSessionWake()
	defer unsubscribe()

	timer := time.NewTimer(time.Duration(timeoutMs) * time.Millisecond)
	defer timer.Stop()

	timedOut := false
	for {
		items, satisfied := collect()
		if satisfied || timedOut {
			outBytes, err := json.Marshal(map[string]any{
				"wait_mode":   waitMode,
				"satisfied":   satisfied,
				"timed_out":   timedOut && !satisfied,
				"subsessions": items,
			})
			if err != nil {
				return "", err
			}
			return string(outBytes), nil
		}

		select {
		case <-wakeCh:
		case <-timer.C:
			timedOut = true
		case <-ctx.Done():
			return "", mapDomainError(ctx.Err())
		}
	}
}

// ==============================
// 4. create_new_session
// ==============================

type createNewSessionToolArgs struct {
	Title            string            `json:"title"`
	Prompt           string            `json:"prompt,omitempty"`
	RepoIDs          []string          `json:"repo_ids,omitempty"`
	IsolatedWorktree bool              `json:"isolated_worktree,omitempty"`
	HarnessKind      string            `json:"harness_kind,omitempty"`
	ProviderID       string            `json:"provider_id,omitempty"`
	ModelProvider    string            `json:"model_provider,omitempty"`
	ModelID          string            `json:"model_id,omitempty"`
	HarnessOptions   map[string]string `json:"harness_options,omitempty"`
	HandoverToUser   *bool             `json:"handover_to_user,omitempty"`
}

type pendingCreateNewSessionApproval struct {
	approvalID      string
	callerSessionID string
	args            createNewSessionToolArgs
	resolvedEngine  resolvedSpawnEngine
	handoverToUser  bool
	allRepos        []string
	resultCh        chan spawnSubSessionApprovalResult
}

func (p *DaemonCorePool) reserveNewSessionTurnQuota(callerSessionID, activeTurnID string) (func(), error) {
	key := callerSessionID + "\x00" + activeTurnID
	p.newSessQuotaMu.Lock()
	defer p.newSessQuotaMu.Unlock()
	if p.newSessTurnQuota == nil {
		p.newSessTurnQuota = make(map[string]int)
	}
	if p.newSessTurnQuota[key] >= maxCreateNewSessionsPerTurn {
		return nil, status.Errorf(
			codes.ResourceExhausted,
			"create_new_session limit reached (%d per turn) for session %q",
			maxCreateNewSessionsPerTurn,
			callerSessionID,
		)
	}
	p.newSessTurnQuota[key]++
	released := false
	return func() {
		p.newSessQuotaMu.Lock()
		if !released && p.newSessTurnQuota[key] > 0 {
			p.newSessTurnQuota[key]--
			released = true
		}
		p.newSessQuotaMu.Unlock()
	}, nil
}

// ExecuteCreateNewSessionTool 在已鉴权的顶层会话中创建独立的顶层 NewSession（depth = 0、进入左侧 Sidebar、不抢前端焦点）。
func (p *DaemonCorePool) ExecuteCreateNewSessionTool(
	ctx context.Context,
	callerSessionID string,
	argsJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callerRec, err := p.requireTopLevelCaller(ctx, callerSessionID)
	if err != nil {
		return "", err
	}

	var args createNewSessionToolArgs
	if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
		return "", status.Errorf(codes.InvalidArgument, "invalid create_new_session JSON: %v", err)
	}
	args.Title = strings.TrimSpace(args.Title)
	args.Prompt = strings.TrimSpace(args.Prompt)
	if args.Title == "" {
		return "", status.Error(codes.InvalidArgument, "title is required for create_new_session")
	}
	handover := true
	if args.HandoverToUser != nil {
		handover = *args.HandoverToUser
	}

	activeTurnID := callerRec.ActiveTurnID
	p.mu.RLock()
	if callerActor := p.actors[callerRec.SessionID]; callerActor != nil && callerActor.ActiveTurnID() != "" {
		activeTurnID = callerActor.ActiveTurnID()
	}
	p.mu.RUnlock()

	rollbackQuota, quotaErr := p.reserveNewSessionTurnQuota(callerRec.SessionID, activeTurnID)
	if quotaErr != nil {
		return "", quotaErr
	}

	resolvedEngine, engErr := p.resolveSpawnTargetEngine(
		ctx,
		callerRec,
		args.HarnessKind,
		args.ProviderID,
		args.ModelProvider,
		args.ModelID,
		args.HarnessOptions,
	)
	if engErr != nil {
		rollbackQuota()
		return "", engErr
	}

	repoIDs := utility.UniqueTrimmed(args.RepoIDs...)
	pm := p.projectManager()
	if len(repoIDs) == 0 || pm == nil {
		out, fErr := p.finalizeCreateNewSession(ctx, callerRec, args, resolvedEngine, handover, nil)
		if fErr != nil {
			rollbackQuota()
		}
		return out, fErr
	}

	var (
		inScopeRepos    []string
		outOfScopeRepos []string
	)
	for _, repoID := range repoIDs {
		decision, evalErr := p.evaluateRepoAgainstParent(ctx, pm, callerRec, "", "", repoID, "", "")
		if evalErr != nil {
			rollbackQuota()
			return "", evalErr
		}
		switch decision.Kind {
		case contracts.ScopeDecisionDenied:
			rollbackQuota()
			reason := strings.TrimSpace(decision.Reason)
			if reason == "" {
				reason = fmt.Sprintf("repo_id %q is not registered in registered_repos", repoID)
			}
			return "", status.Errorf(codes.PermissionDenied, "%v: %s", os.ErrPermission, reason)
		case contracts.ScopeDecisionAutoAllow:
			inScopeRepos = append(inScopeRepos, repoID)
		case contracts.ScopeDecisionNeedsApproval:
			outOfScopeRepos = append(outOfScopeRepos, repoID)
		default:
			rollbackQuota()
			return "", status.Errorf(codes.PermissionDenied, "%v: unsupported scope decision %q", os.ErrPermission, decision.Kind)
		}
	}

	if len(outOfScopeRepos) == 0 {
		out, fErr := p.finalizeCreateNewSession(ctx, callerRec, args, resolvedEngine, handover, inScopeRepos)
		if fErr != nil {
			rollbackQuota()
		}
		return out, fErr
	}

	// 越界仓库：挂起仅挂载至新会话的审批卡（expands_parent_scope = false，绝不污染源主会话作用域）。
	if p.approvals == nil {
		rollbackQuota()
		return "", status.Error(codes.FailedPrecondition, "approval broker unavailable")
	}
	approvalID := "apr_" + uuid.NewString()
	toolCallID := "tc_newsess_" + uuid.NewString()
	nowMs := time.Now().UnixMilli()
	payload, _ := json.Marshal(map[string]any{
		"tool":                  ToolNameCreateNewSession,
		"title":                 args.Title,
		"in_scope_repo_ids":     inScopeRepos,
		"out_of_scope_repo_ids": outOfScopeRepos,
		"expands_parent_scope":  false,
	})
	reason := fmt.Sprintf("Create independent new session %q with repos [%s]", args.Title, strings.Join(outOfScopeRepos, ", "))
	rec := &contracts.ApprovalRecord{
		ApprovalID:         approvalID,
		SessionID:          callerRec.SessionID,
		OriginSessionID:    callerRec.SessionID,
		ExpandsParentScope: false,
		TurnID:             activeTurnID,
		ToolCallID:         toolCallID,
		ToolName:           ToolNameCreateNewSession,
		InputJSON:          string(payload),
		Reason:             reason,
		SupportsRewrite:    false,
		Status:             "pending",
		CreatedUnixMs:      nowMs,
	}
	execHandle := attachNativeExecutionToApproval(ctx, rec)

	pending := &pendingCreateNewSessionApproval{
		approvalID:      approvalID,
		callerSessionID: callerRec.SessionID,
		args:            args,
		resolvedEngine:  resolvedEngine,
		handoverToUser:  handover,
		allRepos:        append(append([]string(nil), inScopeRepos...), outOfScopeRepos...),
		resultCh:        make(chan spawnSubSessionApprovalResult, 1),
	}

	p.externalApprovals.Register(
		approvalID,
		callerRec.SessionID,
		func(resolveCtx context.Context, decision contracts.ApprovalDecision) error {
			if decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW &&
				decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
				rollbackQuota()
				msg := "create_new_session denied by user"
				if strings.TrimSpace(decision.Reason) != "" {
					msg += ": " + strings.TrimSpace(decision.Reason)
				}
				pending.resultCh <- spawnSubSessionApprovalResult{err: status.Error(codes.PermissionDenied, msg)}
				return nil
			}
			out, fErr := p.finalizeCreateNewSession(resolveCtx, callerRec, pending.args, pending.resolvedEngine, pending.handoverToUser, pending.allRepos)
			if fErr != nil {
				rollbackQuota()
			}
			pending.resultCh <- spawnSubSessionApprovalResult{output: out, err: fErr}
			return fErr
		},
		func(cErr error) {
			rollbackQuota()
			select {
			case pending.resultCh <- spawnSubSessionApprovalResult{err: cErr}:
			default:
			}
		},
	)

	p.mu.RLock()
	callerActor := p.actors[callerRec.SessionID]
	p.mu.RUnlock()

	if regErr := p.registerAndPublishExternalApproval(ctx, callerActor, rec, &corev1.ApprovalPendingNotice{
		SessionId:       callerRec.SessionID,
		ApprovalId:      approvalID,
		ToolCallId:      toolCallID,
		ToolName:        ToolNameCreateNewSession,
		Summary:         reason,
		OriginSessionId: callerRec.SessionID,
		ParentSessionId: callerRec.SessionID,
	}); regErr != nil {
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		p.externalApprovals.Remove(approvalID)
		rollbackQuota()
		return "", mapDomainError(regErr)
	}

	select {
	case res := <-pending.resultCh:
		notifyNativeExecutionApprovalOutcome(execHandle, res.err == nil)
		return res.output, res.err
	case <-ctx.Done():
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		if p.externalApprovals.Remove(approvalID) {
			p.abortPendingExternalApproval(callerRec.SessionID, approvalID, "create_new_session approval canceled")
		}
		rollbackQuota()
		return "", mapDomainError(ctx.Err())
	}
}

func (p *DaemonCorePool) finalizeCreateNewSession(
	ctx context.Context,
	callerRec *contracts.SessionRecord,
	args createNewSessionToolArgs,
	eng resolvedSpawnEngine,
	handoverToUser bool,
	repoIDs []string,
) (string, error) {
	initialMode := corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD
	effectiveHandover := false
	if strings.TrimSpace(args.Prompt) != "" {
		initialMode = corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED
		effectiveHandover = handoverToUser
	}

	wsRoot := ""
	if len(repoIDs) == 0 {
		wsRoot = callerRec.WorkspaceRoot
	}
	wtMode := corev1.WorktreeMode_WORKTREE_MODE_NONE
	if args.IsolatedWorktree && len(repoIDs) == 0 && wsRoot != "" {
		wtMode = corev1.WorktreeMode_WORKTREE_MODE_AUTO
	}

	createResp, err := p.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:                wsRoot,
		Title:                        args.Title,
		HarnessKind:                  eng.HarnessKind,
		ProviderId:                   eng.ProviderID,
		ModelProvider:                eng.ModelProvider,
		ModelId:                      eng.ModelID,
		HarnessOptions:               maps.Clone(eng.HarnessOptions),
		WorktreeMode:                 wtMode,
		RepoIds:                      repoIDs,
		InitialControlMode:           initialMode,
		SpawnedBySessionId:           callerRec.SessionID,
		HandoverToUserAfterFirstTurn: effectiveHandover,
	})
	if err != nil {
		return "", err
	}
	sess := createResp.GetSession()
	newID := sess.GetSessionId()

	turnID := ""
	if strings.TrimSpace(args.Prompt) != "" {
		tid, turnErr := p.startSubSessionInitialTurnForParent(ctx, callerRec.SessionID, newID, args.Prompt)
		if turnErr != nil {
			if status.Code(turnErr) != codes.FailedPrecondition || !strings.Contains(turnErr.Error(), "harness session is not initialized") {
				_, _ = p.DeleteSession(context.Background(), &corev1.DeleteSessionRequest{SessionId: newID})
				return "", turnErr
			}
		} else {
			turnID = tid
		}
	}

	outBytes, err := json.Marshal(map[string]any{
		"session_id":            newID,
		"title":                 sess.GetTitle(),
		"spawned_by_session_id": callerRec.SessionID,
		"harness_kind":          harnessKindToShortName(sess.GetHarnessKind()),
		"provider_id":           sess.GetProviderId(),
		"model_provider":        sess.GetModelProvider(),
		"model_id":              sess.GetModelId(),
		"control_mode":          contracts.SessionControlModeString(sess.GetControlMode()),
		"handover_to_user":      effectiveHandover,
		"turn_id":               turnID,
	})
	if err != nil {
		return "", err
	}
	return string(outBytes), nil
}

func harnessKindToShortName(k corev1.HarnessKind) string {
	switch k {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		return "bamboo"
	case corev1.HarnessKind_HARNESS_KIND_ACP:
		return "acp"
	case corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
		return "antigravity"
	case corev1.HarnessKind_HARNESS_KIND_PI:
		return "pi"
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		return "claude_code"
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		return "codex"
	default:
		return "unspecified"
	}
}
