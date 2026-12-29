package mcpbridge

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// 编译期接口一致性断言。
var (
	_ contracts.MCPToolRouter         = (*Router)(nil)
	_ contracts.BuiltinToolEnumerator = (*Router)(nil)
)

// ==============================
// 路由器处理器与审批钩子类型
// ==============================

// ToolHandlerFunc 处理单个静态注册工具的调用请求。
type ToolHandlerFunc func(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error)

// ToolApprovalHook 在执行标记为 RequiresApproval 或需人工仲裁的工具前进行统一审批拦截。
// 返回 allowed=false 时拒绝执行并将 reason 作为错误文本回传给调用模型。
type ToolApprovalHook func(ctx context.Context, req contracts.MCPToolCallRequest, def contracts.MCPToolDefinition) (allowed bool, reason string, err error)

// ToolProviderEntry 描述注册到 [Router] 的一组动态工具提供者与执行器。
type ToolProviderEntry struct {
	Name     string                    // 提供者唯一注册名称（如 "skills"、"plugins"、"external_mcp"）
	Prefix   string                    // 可选路由前缀（如 "plugin__"、"mcp__"）；非空时仅匹配该前缀工具
	Provider contracts.MCPToolProvider // 工具发现提供者
	Executor contracts.MCPToolExecutor // 工具执行器
}

// ==============================
// 统一工具路由器实现
// ==============================

// Router 实现 [contracts.MCPToolRouter]，负责聚合内置工具、插件工具与托管外部 MCP 工具，
// 并提供命名防碰撞、按精确名/前缀路由、统一审批钩子与第一方内建工具无锁旁路观测（design/0093）。
type Router struct {
	mu             sync.RWMutex
	staticTools    map[string]staticToolEntry
	providers      []ToolProviderEntry
	approvalHook   ToolApprovalHook
	nativeObserver contracts.NativeToolObserver
}

type staticToolEntry struct {
	def     contracts.MCPToolDefinition
	handler ToolHandlerFunc
}

// NewRouter 创建一个空的并发安全统一 MCP 工具路由器。
func NewRouter() *Router {
	return &Router{
		staticTools: make(map[string]staticToolEntry),
	}
}

// SetApprovalHook 注册或替换全局工具审批钩子（nil 表示不启用路由器级审批）。
func (r *Router) SetApprovalHook(hook ToolApprovalHook) {
	r.mu.Lock()
	r.approvalHook = hook
	r.mu.Unlock()
}

// SetNativeToolObserver 线程安全地注册或替换第一方/托管工具执行现场的单向异步观测器（nil 表示禁用旁路观测）。
// 观测回调必须在无锁上下文中调用且遵循 Fire-and-Forget 契约（design/0093 §工作方式.1.1）。
func (r *Router) SetNativeToolObserver(obs contracts.NativeToolObserver) {
	r.mu.Lock()
	r.nativeObserver = obs
	r.mu.Unlock()
}

// AllBuiltinToolDefinitions 静态汇总路由器中所有静态内置工具及实现 [contracts.BuiltinToolEnumerator] 的
// 提供者暴露的全部第一方内置工具定义（无视动态开关与会话裁剪，供 CI 63 工具全量覆盖门禁校验）。
func (r *Router) AllBuiltinToolDefinitions() []contracts.MCPToolDefinition {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	staticCopy := make([]contracts.MCPToolDefinition, 0, len(r.staticTools))
	for _, entry := range r.staticTools {
		if strings.TrimSpace(entry.def.Source) == "" || entry.def.Source == "builtin" {
			staticCopy = append(staticCopy, entry.def)
		}
	}
	providersCopy := append([]ToolProviderEntry(nil), r.providers...)
	r.mu.RUnlock()

	seen := make(map[string]struct{}, len(staticCopy)+64)
	out := make([]contracts.MCPToolDefinition, 0, len(staticCopy)+64)
	for _, def := range staticCopy {
		if _, dup := seen[def.Name]; dup {
			continue
		}
		seen[def.Name] = struct{}{}
		out = append(out, def)
	}
	for _, p := range providersCopy {
		enum, ok := p.Provider.(contracts.BuiltinToolEnumerator)
		if !ok {
			continue
		}
		for _, def := range enum.AllBuiltinToolDefinitions() {
			if _, dup := seen[def.Name]; dup {
				continue
			}
			seen[def.Name] = struct{}{}
			out = append(out, def)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

// RegisterTool 按精确工具名注册一个静态工具，若名称非法或已存在同名工具则返回错误。
func (r *Router) RegisterTool(def contracts.MCPToolDefinition, handler ToolHandlerFunc) error {
	if err := ValidateToolName(def.Name); err != nil {
		return err
	}
	if handler == nil {
		return fmt.Errorf("%w: tool %q handler cannot be nil", contracts.ErrInvalidArgument, def.Name)
	}
	if strings.TrimSpace(def.InputSchemaJSON) == "" {
		def.InputSchemaJSON = defaultEmptyObjectSchema
	}
	if strings.TrimSpace(def.Source) == "" {
		def.Source = "builtin"
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.staticTools[def.Name]; exists {
		return fmt.Errorf("%w: tool %q already registered", contracts.ErrAlreadyExists, def.Name)
	}
	r.staticTools[def.Name] = staticToolEntry{
		def:     def,
		handler: handler,
	}
	return nil
}

// UnregisterTool 按精确工具名注销一个静态工具。
func (r *Router) UnregisterTool(name string) {
	r.mu.Lock()
	delete(r.staticTools, name)
	r.mu.Unlock()
}

// RegisterProvider 注册一组动态工具提供者与执行器（如内置 Skill 工具、插件或外部 MCP 池）。
// 同名提供者不允许重复注册；多提供者若暴露同名工具，按「静态注册 > 先注册提供者」防碰撞保留。
func (r *Router) RegisterProvider(entry ToolProviderEntry) error {
	entry.Name = strings.TrimSpace(entry.Name)
	if entry.Name == "" {
		return fmt.Errorf("%w: provider name is required", contracts.ErrInvalidArgument)
	}
	if entry.Provider == nil || entry.Executor == nil {
		return fmt.Errorf("%w: provider %q requires both Provider and Executor", contracts.ErrInvalidArgument, entry.Name)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	for _, existing := range r.providers {
		if existing.Name == entry.Name {
			return fmt.Errorf("%w: tool provider %q already registered", contracts.ErrAlreadyExists, entry.Name)
		}
	}
	r.providers = append(r.providers, entry)
	return nil
}

// UnregisterProvider 按注册名称移除动态工具提供者。
func (r *Router) UnregisterProvider(name string) {
	name = strings.TrimSpace(name)
	r.mu.Lock()
	defer r.mu.Unlock()

	for i, existing := range r.providers {
		if existing.Name == name {
			r.providers = append(r.providers[:i], r.providers[i+1:]...)
			return
		}
	}
}

// RegisterTagTools 在路由器中注册 `verdor-core` 内建会话标签工具提供者（`verdor_manage_session_tags`）。
func (r *Router) RegisterTagTools(
	store contracts.Store,
	modelResolver SessionTagModelResolver,
	onChanged SessionTagsChangedHook,
) error {
	prov, err := NewTagToolProvider(store, modelResolver, onChanged)
	if err != nil {
		return err
	}
	return r.RegisterProvider(ToolProviderEntry{
		Name:     "tags",
		Provider: prov,
		Executor: prov,
	})
}

// RegisterRepoRenameTools 在路由器中注册 `verdor-core` 内建跨引擎项目改名提案工具提供者（`verdor_propose_project_rename`，依据 design/0067 §3.6）。
func (r *Router) RegisterRepoRenameTools(
	isAvailable RepoRenameAvailabilityFunc,
	propose RepoRenameProposeFunc,
) error {
	prov, err := NewRepoRenameToolProvider(isAvailable, propose)
	if err != nil {
		return err
	}
	return r.RegisterProvider(ToolProviderEntry{
		Name:     "repo_rename",
		Provider: prov,
		Executor: prov,
	})
}

// ListTools 汇总所有静态工具与动态提供者暴露的工具，按优先级防碰撞去重并按名称排序返回。
func (r *Router) ListTools(ctx context.Context, sessionID string) ([]contracts.MCPToolDefinition, error) {
	return r.listToolsInternal(ctx, sessionID, false)
}

// ListToolsCached 以零外部 I/O 阻塞方式汇总所有静态工具与动态提供者暴露的工具（design/0095）：
// 对实现 CachedToolsSnapshot() 的提供者（如 ExternalMCPPool）直接读取内存缓存副本，其余纯内存提供者走 ListTools。
func (r *Router) ListToolsCached(ctx context.Context, sessionID string) ([]contracts.MCPToolDefinition, error) {
	return r.listToolsInternal(ctx, sessionID, true)
}

func (r *Router) listToolsInternal(ctx context.Context, sessionID string, cachedOnly bool) ([]contracts.MCPToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	r.mu.RLock()
	staticCopy := make([]contracts.MCPToolDefinition, 0, len(r.staticTools))
	for _, entry := range r.staticTools {
		staticCopy = append(staticCopy, entry.def)
	}
	providersCopy := append([]ToolProviderEntry(nil), r.providers...)
	r.mu.RUnlock()

	seen := make(map[string]struct{}, len(staticCopy)+8)
	out := make([]contracts.MCPToolDefinition, 0, len(staticCopy)+8)

	for _, def := range staticCopy {
		seen[def.Name] = struct{}{}
		out = append(out, def)
	}

	type cachedToolsSnapshotter interface {
		CachedToolsSnapshot() []contracts.MCPToolDefinition
	}

	for _, p := range providersCopy {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var (
			defs []contracts.MCPToolDefinition
			err  error
		)
		if cachedOnly {
			if snap, ok := p.Provider.(cachedToolsSnapshotter); ok {
				defs = snap.CachedToolsSnapshot()
			} else {
				defs, err = p.Provider.ListTools(ctx, sessionID)
			}
		} else {
			defs, err = p.Provider.ListTools(ctx, sessionID)
		}
		if err != nil {
			return nil, fmt.Errorf("list tools from provider %q: %w", p.Name, err)
		}
		for _, def := range defs {
			if err := ValidateToolName(def.Name); err != nil {
				continue
			}
			if p.Prefix != "" && !strings.HasPrefix(def.Name, p.Prefix) {
				continue
			}
			// 防碰撞保护：禁止低优先级动态提供者劫持静态注册或高优先级同名工具。
			if _, exists := seen[def.Name]; exists {
				continue
			}
			if strings.TrimSpace(def.InputSchemaJSON) == "" {
				def.InputSchemaJSON = defaultEmptyObjectSchema
			}
			seen[def.Name] = struct{}{}
			out = append(out, def)
		}
	}

	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// ListToolsForProvider 仅枚举指定已注册动态提供者的工具定义，避免作用域受限视图触发外部 MCP 连接或无关提供者扫描。
func (r *Router) ListToolsForProvider(ctx context.Context, sessionID, providerName string) ([]contracts.MCPToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	target := strings.TrimSpace(providerName)
	if target == "" {
		return r.ListTools(ctx, sessionID)
	}

	r.mu.RLock()
	var matched *ToolProviderEntry
	for i := range r.providers {
		if r.providers[i].Name == target {
			cp := r.providers[i]
			matched = &cp
			break
		}
	}
	r.mu.RUnlock()

	if matched == nil {
		return nil, nil
	}
	defs, err := matched.Provider.ListTools(ctx, sessionID)
	if err != nil {
		return nil, fmt.Errorf("list tools from provider %q: %w", matched.Name, err)
	}
	seen := make(map[string]struct{}, len(defs))
	out := make([]contracts.MCPToolDefinition, 0, len(defs))
	for _, def := range defs {
		if err := ValidateToolName(def.Name); err != nil {
			continue
		}
		if matched.Prefix != "" && !strings.HasPrefix(def.Name, matched.Prefix) {
			continue
		}
		if _, exists := seen[def.Name]; exists {
			continue
		}
		if strings.TrimSpace(def.InputSchemaJSON) == "" {
			def.InputSchemaJSON = defaultEmptyObjectSchema
		}
		seen[def.Name] = struct{}{}
		out = append(out, def)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out, nil
}

// ResolveTool 按精确名与前缀优先级仅查找单个目标工具的定义，不触发无关动态提供者的全量 ListTools 扫描。
func (r *Router) ResolveTool(ctx context.Context, sessionID, toolName string) (contracts.MCPToolDefinition, bool, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MCPToolDefinition{}, false, err
	}
	if err := ValidateToolName(toolName); err != nil {
		return contracts.MCPToolDefinition{}, false, nil
	}

	r.mu.RLock()
	staticEntry, isStatic := r.staticTools[toolName]
	providersCopy := append([]ToolProviderEntry(nil), r.providers...)
	r.mu.RUnlock()

	if isStatic {
		return staticEntry.def, true, nil
	}

	type providerToolResolver interface {
		ResolveTool(ctx context.Context, sessionID, toolName string) (contracts.MCPToolDefinition, bool, error)
	}

	for _, p := range providersCopy {
		if p.Prefix != "" && !strings.HasPrefix(toolName, p.Prefix) {
			continue
		}
		if res, ok := p.Provider.(providerToolResolver); ok {
			def, found, err := res.ResolveTool(ctx, sessionID, toolName)
			if err != nil {
				return contracts.MCPToolDefinition{}, false, fmt.Errorf("resolve tool %q in provider %q: %w", toolName, p.Name, err)
			}
			if found {
				if strings.TrimSpace(def.InputSchemaJSON) == "" {
					def.InputSchemaJSON = defaultEmptyObjectSchema
				}
				return def, true, nil
			}
			continue
		}
		defs, err := p.Provider.ListTools(ctx, sessionID)
		if err != nil {
			return contracts.MCPToolDefinition{}, false, fmt.Errorf("resolve tool %q in provider %q: %w", toolName, p.Name, err)
		}
		for _, def := range defs {
			if def.Name == toolName {
				if strings.TrimSpace(def.InputSchemaJSON) == "" {
					def.InputSchemaJSON = defaultEmptyObjectSchema
				}
				return def, true, nil
			}
		}
	}
	return contracts.MCPToolDefinition{}, false, nil
}

// CallTool 按精确名与前缀优先级路由工具调用，并在工具声明 RequiresApproval 时经审批钩子放行。
// 对所有第一方内置工具、开放插件工具与托管外部 MCP 工具，本方法统一分配执行现场 ID、
// 注入 [contracts.NativeToolExecutionHandle]、并在调用前后通过无锁 [contracts.NativeToolObserver]
// 推送经 [nativetool.SanitizeAndBoundMeta] 清洗限长的强类型生命周期事件（design/0093）。
func (r *Router) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MCPToolCallResult{}, err
	}
	if strings.TrimSpace(req.SessionID) == "" {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: authenticated session_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateToolName(req.ToolName); err != nil {
		return contracts.MCPToolCallResult{}, err
	}
	if req.Auth != nil {
		ctx = contracts.WithMCPCallAuth(ctx, *req.Auth)
	}

	r.mu.RLock()
	staticEntry, isStatic := r.staticTools[req.ToolName]
	providersCopy := append([]ToolProviderEntry(nil), r.providers...)
	hook := r.approvalHook
	obs := r.nativeObserver
	r.mu.RUnlock()

	var (
		def      contracts.MCPToolDefinition
		executor func(context.Context, contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error)
		found    bool
	)

	if isStatic {
		def = staticEntry.def
		executor = staticEntry.handler
		found = true
	} else {
		type providerToolResolver interface {
			ResolveTool(ctx context.Context, sessionID, toolName string) (contracts.MCPToolDefinition, bool, error)
		}

		// 按注册顺序查找声明了该工具的动态提供者（如配置了 Prefix 则优先剪枝不匹配前缀的提供者）。
		for _, p := range providersCopy {
			if p.Prefix != "" && !strings.HasPrefix(req.ToolName, p.Prefix) {
				continue
			}
			if res, ok := p.Provider.(providerToolResolver); ok {
				resolvedDef, okFound, err := res.ResolveTool(ctx, req.SessionID, req.ToolName)
				if err != nil {
					return contracts.MCPToolCallResult{}, fmt.Errorf("resolve tool %q in provider %q: %w", req.ToolName, p.Name, err)
				}
				if okFound {
					def = resolvedDef
					executor = p.Executor.CallTool
					found = true
					break
				}
				continue
			}
			defs, err := p.Provider.ListTools(ctx, req.SessionID)
			if err != nil {
				return contracts.MCPToolCallResult{}, fmt.Errorf("resolve tool %q in provider %q: %w", req.ToolName, p.Name, err)
			}
			for _, candidate := range defs {
				if candidate.Name == req.ToolName {
					def = candidate
					executor = p.Executor.CallTool
					found = true
					break
				}
			}
			if found {
				break
			}
		}
	}

	if !found {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: tool %q not found", contracts.ErrNotFound, req.ToolName)
	}

	return r.executeWithObservation(ctx, req, def, hook, obs, executor)
}

func (r *Router) executeWithObservation(
	ctx context.Context,
	req contracts.MCPToolCallRequest,
	def contracts.MCPToolDefinition,
	hook ToolApprovalHook,
	obs contracts.NativeToolObserver,
	executor func(context.Context, contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error),
) (contracts.MCPToolCallResult, error) {
	unwrapped := nativetool.Unwrap(req.ToolName, req.ArgumentsJSON)
	observable := unwrapped.Origin != corev1.ToolOrigin_TOOL_ORIGIN_UNSPECIFIED &&
		unwrapped.Origin != corev1.ToolOrigin_TOOL_ORIGIN_HARNESS_BUILTIN

	var (
		executionID string
		handle      *routerExecutionHandle
		turnID      string
	)
	if req.Auth != nil {
		turnID = strings.TrimSpace(req.Auth.TurnID)
	}
	if observable {
		executionID = "nt_" + uuid.NewString()
		preMeta := nativetool.BuildPreProjection(unwrapped, corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING, executionID)
		if preMeta != nil && preMeta.GetPlugin() != nil {
			applyPluginToolDefPreProjection(preMeta.GetPlugin(), def)
		}
		handle = newRouterExecutionHandle(
			executionID,
			strings.TrimSpace(req.SessionID),
			turnID,
			strings.TrimSpace(req.ToolCallID),
			unwrapped,
			req.ArgumentsJSON,
			def,
			preMeta,
			obs,
		)
		ctx = contracts.WithNativeToolExecutionHandle(ctx, handle)
		if obs != nil && preMeta != nil {
			obs.OnNativeToolEvent(contracts.NativeToolEvent{
				Kind:          contracts.NativeToolEventStarted,
				SessionID:     strings.TrimSpace(req.SessionID),
				TurnID:        turnID,
				ExecutionID:   executionID,
				ToolCallID:    strings.TrimSpace(req.ToolCallID),
				CanonicalName: unwrapped.CanonicalName,
				RawArgsJSON:   req.ArgumentsJSON,
				Meta:          cloneToolMeta(preMeta),
				TimestampMs:   time.Now().UnixMilli(),
			})
		}
	}

	start := time.Now()
	if def.RequiresApproval && hook != nil && handle != nil {
		handle.UpdatePhase(corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_APPROVAL, nil)
	}
	denied, res, err := checkToolApproval(ctx, hook, req, def)
	if !denied && err == nil {
		if def.RequiresApproval && hook != nil && handle != nil {
			handle.UpdatePhase(corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING, nil)
		}
		res, err = executor(ctx, req)
	}

	if observable && handle != nil {
		finalMeta := finalizeNativeProjection(
			res.NativeProjection,
			handle.snapshotMeta(),
			unwrapped,
			executionID,
			def,
			denied,
			res.IsError,
			err,
			ctx.Err(),
		)
		res.NativeProjection = finalMeta
		if obs != nil {
			obs.OnNativeToolEvent(contracts.NativeToolEvent{
				Kind:          contracts.NativeToolEventCompleted,
				SessionID:     strings.TrimSpace(req.SessionID),
				TurnID:        turnID,
				ExecutionID:   executionID,
				ToolCallID:    strings.TrimSpace(req.ToolCallID),
				CanonicalName: unwrapped.CanonicalName,
				RawArgsJSON:   req.ArgumentsJSON,
				Meta:          cloneToolMeta(finalMeta),
				DurationMs:    time.Since(start).Milliseconds(),
				IsError:       err != nil || res.IsError || denied,
				TimestampMs:   time.Now().UnixMilli(),
			})
		}
	}

	return res, err
}

// routerExecutionHandle 为单次受观测工具执行提供并发安全的阶段跃迁上报句柄。
type routerExecutionHandle struct {
	executionID string
	sessionID   string
	turnID      string
	toolCallID  string
	unwrapped   nativetool.UnwrappedTool
	rawArgsJSON string
	def         contracts.MCPToolDefinition
	obs         contracts.NativeToolObserver

	mu        sync.Mutex
	lastMeta  *corev1.ToolInvocationMeta
	lastPhase corev1.NativeToolPhase
}

func newRouterExecutionHandle(
	executionID string,
	sessionID string,
	turnID string,
	toolCallID string,
	unwrapped nativetool.UnwrappedTool,
	rawArgsJSON string,
	def contracts.MCPToolDefinition,
	initial *corev1.ToolInvocationMeta,
	obs contracts.NativeToolObserver,
) *routerExecutionHandle {
	phase := corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING
	if initial != nil && initial.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_UNSPECIFIED {
		phase = initial.GetPhase()
	}
	return &routerExecutionHandle{
		executionID: executionID,
		sessionID:   sessionID,
		turnID:      turnID,
		toolCallID:  toolCallID,
		unwrapped:   unwrapped,
		rawArgsJSON: rawArgsJSON,
		def:         def,
		obs:         obs,
		lastMeta:    cloneToolMeta(initial),
		lastPhase:   phase,
	}
}

// ExecutionID 实现 [contracts.NativeToolExecutionHandle]，返回本次第一方内置工具执行的唯一关联标识。
func (h *routerExecutionHandle) ExecutionID() string {
	if h == nil {
		return ""
	}
	return h.executionID
}

// UpdatePhase 实现 [contracts.NativeToolExecutionHandle]，更新执行阶段与强类型元信息并锁外通知观察者。
func (h *routerExecutionHandle) UpdatePhase(phase corev1.NativeToolPhase, meta *corev1.ToolInvocationMeta) {
	if h == nil {
		return
	}
	h.mu.Lock()
	if meta == nil && phase == h.lastPhase && h.lastMeta != nil {
		h.mu.Unlock()
		return
	}
	var next *corev1.ToolInvocationMeta
	if meta != nil {
		next = cloneToolMeta(meta)
	} else if h.lastMeta != nil {
		next = cloneToolMeta(h.lastMeta)
	} else {
		next = nativetool.BuildPreProjection(h.unwrapped, phase, h.executionID)
	}
	if next != nil {
		fillMetaEnvelope(next, h.unwrapped, h.executionID, h.def)
		if phase != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_UNSPECIFIED {
			next.Phase = phase
		}
		next = nativetool.SanitizeAndBoundMeta(next)
		h.lastMeta = cloneToolMeta(next)
		h.lastPhase = next.GetPhase()
	}
	obs := h.obs
	h.mu.Unlock()

	if obs != nil && next != nil {
		obs.OnNativeToolEvent(contracts.NativeToolEvent{
			Kind:          contracts.NativeToolEventUpdated,
			SessionID:     h.sessionID,
			TurnID:        h.turnID,
			ExecutionID:   h.executionID,
			ToolCallID:    h.toolCallID,
			CanonicalName: h.unwrapped.CanonicalName,
			RawArgsJSON:   h.rawArgsJSON,
			Meta:          next,
			TimestampMs:   time.Now().UnixMilli(),
		})
	}
}

func (h *routerExecutionHandle) snapshotMeta() *corev1.ToolInvocationMeta {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return cloneToolMeta(h.lastMeta)
}

func finalizeNativeProjection(
	providerMeta *corev1.ToolInvocationMeta,
	fallbackMeta *corev1.ToolInvocationMeta,
	unwrapped nativetool.UnwrappedTool,
	executionID string,
	def contracts.MCPToolDefinition,
	denied bool,
	isError bool,
	execErr error,
	ctxErr error,
) *corev1.ToolInvocationMeta {
	var meta *corev1.ToolInvocationMeta
	switch {
	case providerMeta != nil:
		meta = cloneToolMeta(providerMeta)
	case fallbackMeta != nil:
		meta = cloneToolMeta(fallbackMeta)
	default:
		meta = nativetool.BuildPreProjection(unwrapped, corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING, executionID)
	}
	if meta == nil {
		meta = &corev1.ToolInvocationMeta{}
	}
	fillMetaEnvelope(meta, unwrapped, executionID, def)

	// 终态阶段判定：若提供者已显式设置不可逆终态（如 DENIED/CANCELLED）则尊重，否则按执行结果归一化。
	if !nativetool.IsTerminalPhase(meta.GetPhase()) {
		switch {
		case denied || errors.Is(execErr, contracts.ErrPermissionDenied) || errors.Is(execErr, contracts.ErrComputerDenied):
			meta.Phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED
		case ctxErr != nil ||
			errors.Is(execErr, context.Canceled) ||
			errors.Is(execErr, context.DeadlineExceeded) ||
			status.Code(execErr) == codes.Canceled ||
			status.Code(execErr) == codes.DeadlineExceeded:
			meta.Phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_CANCELLED
		case execErr != nil || isError:
			meta.Phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED
		default:
			meta.Phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED
		}
	}
	return nativetool.SanitizeAndBoundMeta(meta)
}

func fillMetaEnvelope(
	meta *corev1.ToolInvocationMeta,
	unwrapped nativetool.UnwrappedTool,
	executionID string,
	def contracts.MCPToolDefinition,
) {
	if meta == nil {
		return
	}
	if meta.Origin == corev1.ToolOrigin_TOOL_ORIGIN_UNSPECIFIED {
		meta.Origin = unwrapped.Origin
	}
	if strings.TrimSpace(meta.CanonicalName) == "" {
		meta.CanonicalName = unwrapped.CanonicalName
	}
	if strings.TrimSpace(meta.ServerId) == "" {
		meta.ServerId = unwrapped.ServerID
	}
	if meta.NativeDomain == corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_UNSPECIFIED {
		meta.NativeDomain = unwrapped.Domain
	}
	if strings.TrimSpace(meta.NativeAction) == "" {
		meta.NativeAction = unwrapped.Action
	}
	meta.NativeExecutionId = executionID
	if p := meta.GetPlugin(); p != nil {
		applyPluginToolDefPreProjection(p, def)
	}
}

func applyPluginToolDefPreProjection(p *corev1.PluginToolDetail, def contracts.MCPToolDefinition) {
	if p == nil {
		return
	}
	if def.RequiresApproval {
		p.RequiresApproval = true
	}
	if strings.TrimSpace(p.PluginDisplayName) == "" && strings.TrimSpace(def.DisplayName) != "" {
		p.PluginDisplayName = strings.TrimSpace(def.DisplayName)
	}
	if strings.TrimSpace(p.Title) == "" && strings.TrimSpace(def.TimelineDefaultTitle) != "" {
		p.Title = strings.TrimSpace(def.TimelineDefaultTitle)
	}
	if strings.TrimSpace(p.Icon) == "" && strings.TrimSpace(def.TimelineIcon) != "" {
		p.Icon = strings.TrimSpace(def.TimelineIcon)
	}
}

func cloneToolMeta(meta *corev1.ToolInvocationMeta) *corev1.ToolInvocationMeta {
	if meta == nil {
		return nil
	}
	cp, _ := proto.Clone(meta).(*corev1.ToolInvocationMeta)
	return cp
}

// ==============================
// 导出工具名校验与私有审批助手
// ==============================

const (
	defaultEmptyObjectSchema = `{"type":"object","properties":{}}`
	maxToolNameLength        = 128
)

// ValidateToolName 校验 MCP 工具名称是否合法（仅允许非空、无空白与控制字符的可打印标识）。
func ValidateToolName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: tool name cannot be empty", contracts.ErrInvalidArgument)
	}
	if len(name) > maxToolNameLength {
		return fmt.Errorf("%w: tool name %q exceeds max length %d", contracts.ErrInvalidArgument, name, maxToolNameLength)
	}
	for _, r := range name {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == '/' || r == '\\' {
			return fmt.Errorf("%w: tool name %q contains invalid character", contracts.ErrInvalidArgument, name)
		}
	}
	return nil
}

func checkToolApproval(
	ctx context.Context,
	hook ToolApprovalHook,
	req contracts.MCPToolCallRequest,
	def contracts.MCPToolDefinition,
) (denied bool, res contracts.MCPToolCallResult, err error) {
	if !def.RequiresApproval || hook == nil {
		return false, contracts.MCPToolCallResult{}, nil
	}
	allowed, reason, hookErr := hook(ctx, req, def)
	if hookErr != nil {
		return true, contracts.MCPToolCallResult{}, hookErr
	}
	if !allowed {
		msg := strings.TrimSpace(reason)
		if msg == "" {
			msg = fmt.Sprintf("tool %q execution was denied by approval policy", def.Name)
		}
		return true, contracts.MCPToolCallResult{
			Content: msg,
			IsError: true,
		}, nil
	}
	return false, contracts.MCPToolCallResult{}, nil
}
