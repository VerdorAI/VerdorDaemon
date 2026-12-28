package mcpbridge

import (
	"context"
	"fmt"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出作用域受限路由器（确保内生 Bamboo 100% 走统一 Router 观测拦截器，design/0093 §工作方式.7）
// ==============================

// ScopedNativeRouterOptions 配置 [ScopedNativeRouter] 的底层路由器、工具白名单及会话可见性过滤。
type ScopedNativeRouterOptions struct {
	Router          contracts.MCPToolRouter                          // 必填：底层统一业务路由器（通常为 *Router）
	ProviderName    string                                           // 可选：底层为 *Router 时仅扫描指定提供者，避免触发无关外部 MCP 池
	AllowedNames    []string                                         // 可选：允许暴露与调用的精确工具名集合
	AllowedPrefixes []string                                         // 可选：允许暴露与调用的工具名前缀集合（如 "verdor_browser_"）
	SessionAllow    func(ctx context.Context, sessionID string) bool // 可选：会话级动态可见性守卫（返回 false 时隐藏并拒绝调用）
}

// ScopedNativeRouter 实现 [contracts.MCPToolRouter]，按精确工具名或前缀白名单对底层统一 [Router]
// 提供受限视图，使内生 Bamboo 直通调用 Artifact / Browser / Computer 工具时 100% 经过
// [Router.CallTool] 的强类型观测旁路与体量/脱敏守卫，绝不绕过观测拦截器。
type ScopedNativeRouter struct {
	router          contracts.MCPToolRouter
	providerName    string
	allowedNames    map[string]struct{}
	allowedPrefixes []string
	sessionAllow    func(ctx context.Context, sessionID string) bool
}

// 编译期接口一致性断言。
var _ contracts.MCPToolRouter = (*ScopedNativeRouter)(nil)

// NewScopedNativeRouter 构造基于底层统一路由器的作用域受限视图。
// 当 opts.Router 为 nil 或 AllowedNames 与 AllowedPrefixes 同时为空时返回包裹 [contracts.ErrInvalidArgument] 的错误。
func NewScopedNativeRouter(opts ScopedNativeRouterOptions) (*ScopedNativeRouter, error) {
	if opts.Router == nil {
		return nil, fmt.Errorf("%w: scoped native router requires non-nil underlying router", contracts.ErrInvalidArgument)
	}
	names := make(map[string]struct{}, len(opts.AllowedNames))
	for _, n := range opts.AllowedNames {
		if trimmed := strings.TrimSpace(n); trimmed != "" {
			names[trimmed] = struct{}{}
		}
	}
	prefixes := make([]string, 0, len(opts.AllowedPrefixes))
	for _, p := range opts.AllowedPrefixes {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			prefixes = append(prefixes, trimmed)
		}
	}
	if len(names) == 0 && len(prefixes) == 0 {
		return nil, fmt.Errorf("%w: scoped native router requires at least one allowed name or prefix", contracts.ErrInvalidArgument)
	}
	return &ScopedNativeRouter{
		router:          opts.Router,
		providerName:    strings.TrimSpace(opts.ProviderName),
		allowedNames:    names,
		allowedPrefixes: prefixes,
		sessionAllow:    opts.SessionAllow,
	}, nil
}

// ListTools 仅返回底层路由器中位于允许白名单/前缀范围内的工具定义。
func (s *ScopedNativeRouter) ListTools(ctx context.Context, sessionID string) ([]contracts.MCPToolDefinition, error) {
	if s == nil || s.router == nil {
		return nil, nil
	}
	if s.sessionAllow != nil && !s.sessionAllow(ctx, strings.TrimSpace(sessionID)) {
		return nil, nil
	}
	type providerScopedLister interface {
		ListToolsForProvider(ctx context.Context, sessionID, providerName string) ([]contracts.MCPToolDefinition, error)
	}
	var (
		all []contracts.MCPToolDefinition
		err error
	)
	if s.providerName != "" {
		if lister, ok := s.router.(providerScopedLister); ok {
			all, err = lister.ListToolsForProvider(ctx, sessionID, s.providerName)
		} else {
			all, err = s.router.ListTools(ctx, sessionID)
		}
	} else {
		all, err = s.router.ListTools(ctx, sessionID)
	}
	if err != nil {
		return nil, err
	}
	out := make([]contracts.MCPToolDefinition, 0, len(all))
	for _, def := range all {
		if s.allows(def.Name) {
			out = append(out, def)
		}
	}
	return out, nil
}

// ResolveTool 按工具名在允许范围内单点查找目标工具定义。
func (s *ScopedNativeRouter) ResolveTool(ctx context.Context, sessionID, toolName string) (contracts.MCPToolDefinition, bool, error) {
	if s == nil || s.router == nil || !s.allows(toolName) {
		return contracts.MCPToolDefinition{}, false, nil
	}
	if s.sessionAllow != nil && !s.sessionAllow(ctx, strings.TrimSpace(sessionID)) {
		return contracts.MCPToolDefinition{}, false, nil
	}
	type singleResolver interface {
		ResolveTool(ctx context.Context, sessionID, toolName string) (contracts.MCPToolDefinition, bool, error)
	}
	if r, ok := s.router.(singleResolver); ok {
		return r.ResolveTool(ctx, sessionID, toolName)
	}
	defs, err := s.ListTools(ctx, sessionID)
	if err != nil {
		return contracts.MCPToolDefinition{}, false, err
	}
	for _, d := range defs {
		if d.Name == toolName {
			return d, true, nil
		}
	}
	return contracts.MCPToolDefinition{}, false, nil
}

// CallTool 校验工具名与会话作用域后直接委托底层 [Router.CallTool] 执行，确保全量进入观测旁路。
func (s *ScopedNativeRouter) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	if s == nil || s.router == nil {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: scoped native router unavailable", contracts.ErrPreconditionFailed)
	}
	if !s.allows(req.ToolName) {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: tool %q is outside scoped native router", contracts.ErrNotFound, req.ToolName)
	}
	if s.sessionAllow != nil && !s.sessionAllow(ctx, strings.TrimSpace(req.SessionID)) {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: scoped native router disabled for session %q", contracts.ErrPermissionDenied, req.SessionID)
	}
	return s.router.CallTool(ctx, req)
}

// ==============================
// 私有工具范围匹配辅助
// ==============================

func (s *ScopedNativeRouter) allows(toolName string) bool {
	name := strings.TrimSpace(toolName)
	if name == "" {
		return false
	}
	if _, ok := s.allowedNames[name]; ok {
		return true
	}
	for _, prefix := range s.allowedPrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}
