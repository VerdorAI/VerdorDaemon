package mcpbridge

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"unicode"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// 编译期接口一致性断言。
var _ contracts.MCPToolRouter = (*Router)(nil)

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
// 并提供命名防碰撞、按精确名/前缀路由与统一审批钩子。
type Router struct {
	mu           sync.RWMutex
	staticTools  map[string]staticToolEntry
	providers    []ToolProviderEntry
	approvalHook ToolApprovalHook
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

	for _, p := range providersCopy {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		defs, err := p.Provider.ListTools(ctx, sessionID)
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

	r.mu.RLock()
	staticEntry, isStatic := r.staticTools[req.ToolName]
	providersCopy := append([]ToolProviderEntry(nil), r.providers...)
	hook := r.approvalHook
	r.mu.RUnlock()

	if isStatic {
		if denied, res, err := checkToolApproval(ctx, hook, req, staticEntry.def); err != nil || denied {
			return res, err
		}
		return staticEntry.handler(ctx, req)
	}

	type providerToolResolver interface {
		ResolveTool(ctx context.Context, sessionID, toolName string) (contracts.MCPToolDefinition, bool, error)
	}

	// 按注册顺序查找声明了该工具的动态提供者（如配置了 Prefix 则优先剪枝不匹配前缀的提供者）。
	for _, p := range providersCopy {
		if p.Prefix != "" && !strings.HasPrefix(req.ToolName, p.Prefix) {
			continue
		}
		if res, ok := p.Provider.(providerToolResolver); ok {
			def, found, err := res.ResolveTool(ctx, req.SessionID, req.ToolName)
			if err != nil {
				return contracts.MCPToolCallResult{}, fmt.Errorf("resolve tool %q in provider %q: %w", req.ToolName, p.Name, err)
			}
			if found {
				if denied, callRes, err := checkToolApproval(ctx, hook, req, def); err != nil || denied {
					return callRes, err
				}
				return p.Executor.CallTool(ctx, req)
			}
			continue
		}
		defs, err := p.Provider.ListTools(ctx, req.SessionID)
		if err != nil {
			return contracts.MCPToolCallResult{}, fmt.Errorf("resolve tool %q in provider %q: %w", req.ToolName, p.Name, err)
		}
		for _, def := range defs {
			if def.Name == req.ToolName {
				if denied, res, err := checkToolApproval(ctx, hook, req, def); err != nil || denied {
					return res, err
				}
				return p.Executor.CallTool(ctx, req)
			}
		}
	}

	return contracts.MCPToolCallResult{}, fmt.Errorf("%w: tool %q not found", contracts.ErrNotFound, req.ToolName)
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
