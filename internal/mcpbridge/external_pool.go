package mcpbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// 编译期接口一致性断言。
var (
	_ contracts.MCPToolProvider                 = (*ExternalMCPPool)(nil)
	_ contracts.MCPToolExecutor                 = (*ExternalMCPPool)(nil)
	_ contracts.ExternalProcessSnapshotProvider = (*ExternalMCPPool)(nil)
	_ contracts.SubsystemGoroutineCounter       = (*ExternalMCPPool)(nil)
)

// ==============================
// 外部 MCP 工具命名与配置选项
// ==============================

// ExternalMCPToolPrefix 是所有托管外部 MCP 工具在聚合路由器中统一冠以的名称前缀。
const ExternalMCPToolPrefix = "mcp__"

const (
	defaultExternalIdleTTL     = 10 * time.Minute
	defaultExternalListTimeout = 5 * time.Second
)

// ExternalMCPConfigProvider 动态拉取 settings.json 中当前配置的外部 MCP 服务器列表。
type ExternalMCPConfigProvider func(ctx context.Context) ([]contracts.McpServerConfig, error)

// ExternalPoolOptions 配置 [NewExternalMCPPool] 所需的配置源、客户端工厂、审批钩子与闲置超时。
type ExternalPoolOptions struct {
	Configs          []contracts.McpServerConfig // 可选：静态外部 MCP 配置列表
	ConfigProvider   ExternalMCPConfigProvider   // 可选：动态配置拉取函数（优先于静态配置）
	ClientFactory    ExternalClientFactory       // 可选：外部客户端构造工厂（默认 DefaultExternalClientFactory）
	NetworkProxy     *netproxy.Manager           // 可选：统一网络代理管理器（未设 ClientFactory 时按 ScopeApp/ProfileApp 生效）
	ApprovalHook     ToolApprovalHook            // 可选：池级别调用外部 MCP 工具前的审批拦截钩子（直接拦截 CallTool，不触发 Router 二次拦截）
	RequiresApproval bool                        // 可选：向 Router 声明全部外部 MCP 工具需走 Router 级统一审批（建议与 ApprovalHook 二选一）
	IdleTTL          time.Duration               // 可选：闲置回收阈值（<=0 时使用默认 10 分钟）
	ListTimeout      time.Duration               // 可选：单个外部服务枚举工具的独立超时（<=0 时默认 5 秒）
	NowFunc          func() time.Time            // 可选：时钟函数（便于单测确定性验证闲置回收）
}

// ExternalToolName 生成托管外部 MCP 工具的标准聚合名称 `mcp__<serverID>__<toolName>`。
func ExternalToolName(serverID, toolName string) string {
	return ExternalMCPToolPrefix + serverID + "__" + toolName
}

// ParseExternalToolName 将聚合名称 `mcp__<serverID>__<toolName>` 拆解为 serverID 与原始 toolName。
func ParseExternalToolName(fullName string) (serverID, toolName string, ok bool) {
	if !strings.HasPrefix(fullName, ExternalMCPToolPrefix) {
		return "", "", false
	}
	rest := strings.TrimPrefix(fullName, ExternalMCPToolPrefix)
	parts := strings.SplitN(rest, "__", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

// ValidateServerID 校验外部 MCP 配置中的 serverID 名称，阻断双下划线分隔符碰撞与非法字符。
func ValidateServerID(serverID string) error {
	if err := ValidateToolName(serverID); err != nil {
		return fmt.Errorf("%w: invalid external mcp server id %q", contracts.ErrInvalidArgument, serverID)
	}
	if strings.Contains(serverID, "__") {
		return fmt.Errorf("%w: external mcp server id %q cannot contain '__'", contracts.ErrInvalidArgument, serverID)
	}
	return nil
}

// ==============================
// 守护进程级外部 MCP 客户端复用池
// ==============================

type pooledExternalClient struct {
	serverID     string
	fingerprint  string
	transport    string
	client       ExternalMCPClient
	lastUsed     time.Time
	inFlight     int
	retireOnIdle bool
}

type serverRuntimeState struct {
	fingerprint string
	status      string // "connected" | "connecting" | "disconnected" | "error" | "disabled"
	connected   bool
	lastError   string
	tools       []contracts.McpToolInfo
	cachedDefs  []contracts.MCPToolDefinition // 零阻塞只读缓存副本，供 SessionToolInventoryInspector 使用（design/0095）
}

type initCall struct {
	done   chan struct{}
	client ExternalMCPClient
	err    error
}

// ExternalMCPPool 管理守护进程级的外部 MCP 客户端常驻池，
// 按 serverID 懒加载并跨多会话共享单实例，自动以 mcp__<serverID>__<toolName> 暴露给 [Router]。
type ExternalMCPPool struct {
	configProvider   ExternalMCPConfigProvider
	factory          ExternalClientFactory
	customFactory    bool
	idleTTL          time.Duration
	listTimeout      time.Duration
	nowFunc          func() time.Time
	requiresApproval bool

	mu             sync.RWMutex
	proxyMgr       *netproxy.Manager
	proxyTransport http.RoundTripper
	proxyEpoch     uint64
	configs        map[string]contracts.McpServerConfig
	clients        map[string]*pooledExternalClient
	states         map[string]serverRuntimeState
	inflight       map[string]*initCall
	approvalHook   ToolApprovalHook
	closed         bool
}

// NewExternalMCPPool 创建守护进程级外部 MCP 客户端复用池。
func NewExternalMCPPool(opts ExternalPoolOptions) *ExternalMCPPool {
	customFactory := opts.ClientFactory != nil
	factory := opts.ClientFactory
	if factory == nil {
		factory = DefaultExternalClientFactory
	}
	idleTTL := opts.IdleTTL
	if idleTTL <= 0 {
		idleTTL = defaultExternalIdleTTL
	}
	listTimeout := opts.ListTimeout
	if listTimeout <= 0 {
		listTimeout = defaultExternalListTimeout
	}
	nowFunc := opts.NowFunc
	if nowFunc == nil {
		nowFunc = time.Now
	}

	cfgMap := make(map[string]contracts.McpServerConfig, len(opts.Configs))
	for _, cfg := range opts.Configs {
		name := strings.TrimSpace(cfg.Name)
		if name == "" || ValidateServerID(name) != nil {
			continue
		}
		cfg.Name = name
		cfgMap[name] = cloneMcpServerConfig(cfg)
	}

	var proxyTr http.RoundTripper
	if opts.NetworkProxy != nil {
		proxyTr = opts.NetworkProxy.Transport(netproxy.ProfileApp, 0)
	}

	return &ExternalMCPPool{
		configProvider:   opts.ConfigProvider,
		factory:          factory,
		customFactory:    customFactory,
		idleTTL:          idleTTL,
		listTimeout:      listTimeout,
		nowFunc:          nowFunc,
		requiresApproval: opts.RequiresApproval,
		proxyMgr:         opts.NetworkProxy,
		proxyTransport:   proxyTr,
		configs:          cfgMap,
		clients:          make(map[string]*pooledExternalClient),
		states:           make(map[string]serverRuntimeState),
		inflight:         make(map[string]*initCall),
		approvalHook:     opts.ApprovalHook,
	}
}

// SetNetworkProxy 动态注入或替换守护进程统一网络代理管理器（nil-safe）。
// 后续新建的外部 stdio/HTTP MCP 客户端将自动按 ScopeApp / ProfileApp 代理策略运行。
func (p *ExternalMCPPool) SetNetworkProxy(mgr *netproxy.Manager) {
	if p == nil {
		return
	}
	var tr http.RoundTripper
	if mgr != nil {
		tr = mgr.Transport(netproxy.ProfileApp, 0)
	}
	p.mu.Lock()
	p.proxyMgr = mgr
	p.proxyTransport = tr
	p.mu.Unlock()
}

// OnNetworkProxyChanged 在全局网络代理配置变更时淘汰并优雅关闭池中已缓存的外部 MCP 客户端（尤其是 stdio 子进程），
// 刷新动态 HTTP 传输层空闲连接；对正在执行工具调用的客户端从活跃池摘除并标记 retireOnIdle，
// 待在途调用结束后立即关闭回收，既不中断进行中调用也避免残留旧代理环境变量子进程。
func (p *ExternalMCPPool) OnNetworkProxyChanged(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var (
		toClose    []ExternalMCPClient
		idleCloser interface{ CloseIdleConnections() }
	)

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.proxyEpoch++
	if c, ok := p.proxyTransport.(interface{ CloseIdleConnections() }); ok {
		idleCloser = c
	}
	for serverID, entry := range p.clients {
		delete(p.clients, serverID)
		if entry.inFlight == 0 {
			toClose = append(toClose, entry.client)
		} else {
			entry.retireOnIdle = true
		}
		if st, exists := p.states[serverID]; exists && st.connected {
			st.connected = false
			st.status = "disconnected"
			st.tools = nil
			st.cachedDefs = nil
			p.states[serverID] = st
		}
	}
	p.mu.Unlock()

	if idleCloser != nil {
		idleCloser.CloseIdleConnections()
	}
	return closeExternalClients(ctx, toClose)
}

// SetApprovalHook 动态注册或替换外部 MCP 工具调用前的统一审批钩子。
func (p *ExternalMCPPool) SetApprovalHook(hook ToolApprovalHook) {
	p.mu.Lock()
	p.approvalHook = hook
	p.mu.Unlock()
}

// ActiveClientCount 返回当前池内处于活跃复用状态的外部 MCP 客户端实例数量。
func (p *ExternalMCPPool) ActiveClientCount() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.clients)
}

// SnapshotExternalProcesses 实现 [contracts.ExternalProcessSnapshotProvider]，
// 导出当前池内所有存活的外部 stdio MCP 子进程只读快照（design/0101）。
func (p *ExternalMCPPool) SnapshotExternalProcesses() []contracts.ExternalManagedProcessInfo {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	out := make([]contracts.ExternalManagedProcessInfo, 0, len(p.clients))
	for _, entry := range p.clients {
		if entry == nil || entry.client == nil {
			continue
		}
		stdioCli, ok := entry.client.(*stdioMCPClient)
		if !ok {
			continue
		}
		pid, startedMs, live := stdioCli.processInfo()
		if !live {
			continue
		}
		out = append(out, contracts.ExternalManagedProcessInfo{
			PID:           pid,
			PGID:          0,
			Category:      corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_EXTERNAL_MCP,
			Label:         entry.serverID,
			ProviderID:    entry.serverID,
			StartedUnixMs: startedMs,
			StateLabel:    "运行中",
		})
	}
	p.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		if out[i].ProviderID != out[j].ProviderID {
			return out[i].ProviderID < out[j].ProviderID
		}
		return out[i].PID < out[j].PID
	})
	return out
}

// EstimatedGoroutineCount 实现 [contracts.SubsystemGoroutineCounter]，
// 按每个存活 stdio MCP 子进程 2 协程（readLoop + cmd.Wait）返回估算活跃协程数（design/0101）。
func (p *ExternalMCPPool) EstimatedGoroutineCount() uint32 {
	if p == nil {
		return 0
	}
	p.mu.RLock()
	var count uint32
	for _, entry := range p.clients {
		if entry == nil || entry.client == nil {
			continue
		}
		if stdioCli, ok := entry.client.(*stdioMCPClient); ok {
			if _, _, live := stdioCli.processInfo(); live {
				count += 2
			}
		}
	}
	p.mu.RUnlock()
	return count
}

// RefreshConfigs 按最新外部 MCP 配置列表增量更新池状态：
// 已删除、已禁用或配置发生变更的 serverID 会立即关闭旧客户端；未变更的活跃客户端继续复用不断线。
func (p *ExternalMCPPool) RefreshConfigs(ctx context.Context, configs []contracts.McpServerConfig) error {
	nextConfigs := make(map[string]contracts.McpServerConfig, len(configs))
	for _, cfg := range configs {
		name := strings.TrimSpace(cfg.Name)
		if name == "" || ValidateServerID(name) != nil {
			continue
		}
		cfg.Name = name
		nextConfigs[name] = cloneMcpServerConfig(cfg)
	}

	var toClose []ExternalMCPClient

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return fmt.Errorf("%w: external mcp pool is closed", contracts.ErrPreconditionFailed)
	}
	p.configs = nextConfigs
	for serverID, entry := range p.clients {
		cfg, exists := nextConfigs[serverID]
		if !exists || !cfg.Enabled || configFingerprint(cfg) != entry.fingerprint {
			toClose = append(toClose, entry.client)
			delete(p.clients, serverID)
		}
	}
	for serverID := range p.states {
		if _, exists := nextConfigs[serverID]; !exists {
			delete(p.states, serverID)
		}
	}
	for serverID, cfg := range nextConfigs {
		fp := configFingerprint(cfg)
		if !cfg.Enabled {
			p.states[serverID] = serverRuntimeState{
				fingerprint: fp,
				status:      "disabled",
				connected:   false,
			}
			continue
		}
		if st, exists := p.states[serverID]; exists && st.fingerprint != fp {
			delete(p.states, serverID)
		}
	}
	p.mu.Unlock()

	return closeExternalClients(ctx, toClose)
}

// ReapIdle 关闭并清理超过 IdleTTL 未被访问且无在途调用（inFlight == 0）的闲置外部 MCP 客户端，返回本次清理的实例数。
func (p *ExternalMCPPool) ReapIdle(ctx context.Context) int {
	now := p.nowFunc()
	var toClose []ExternalMCPClient

	p.mu.Lock()
	for serverID, entry := range p.clients {
		if entry.inFlight > 0 {
			continue
		}
		if now.Sub(entry.lastUsed) >= p.idleTTL {
			toClose = append(toClose, entry.client)
			delete(p.clients, serverID)
			if st, exists := p.states[serverID]; exists && st.connected {
				st.connected = false
				st.status = "disconnected"
				st.tools = nil
				st.cachedDefs = nil
				p.states[serverID] = st
			}
		}
	}
	p.mu.Unlock()

	_ = closeExternalClients(ctx, toClose)
	return len(toClose)
}

// Close 标记池已关闭并优雅关闭所有常驻外部 MCP 客户端进程与连接。
func (p *ExternalMCPPool) Close(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	toClose := make([]ExternalMCPClient, 0, len(p.clients))
	for serverID, entry := range p.clients {
		toClose = append(toClose, entry.client)
		delete(p.clients, serverID)
	}
	clear(p.states)
	p.mu.Unlock()

	return closeExternalClients(ctx, toClose)
}

// RuntimeSnapshots 返回池内所有已配置外部 MCP 服务器的实时运行态快照（按名称升序排列）。
// 若配置了 ConfigProvider，会先在无锁状态下同步最新配置，绝不持锁执行外部 I/O（incidents/0006）。
func (p *ExternalMCPPool) RuntimeSnapshots(ctx context.Context) []contracts.McpServerRuntimeSnapshot {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.configProvider != nil && ctx.Err() == nil {
		_ = p.syncFromConfigProvider(ctx)
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	names := make([]string, 0, len(p.configs))
	for name := range p.configs {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]contracts.McpServerRuntimeSnapshot, 0, len(names))
	for _, name := range names {
		out = append(out, p.snapshotForServerLocked(p.configs[name]))
	}
	return out
}

// ReconnectServer 关闭指定外部 MCP 服务器的既有缓存客户端，重新连接并刷新其工具清单后返回最新运行态快照。
// 若目标服务已禁用，仅关闭旧连接并返回 status="disabled"；所有外部 I/O 均在释放池锁后执行（incidents/0006）。
func (p *ExternalMCPPool) ReconnectServer(ctx context.Context, name string) (contracts.McpServerRuntimeSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return contracts.McpServerRuntimeSnapshot{}, err
	}
	serverID := strings.TrimSpace(name)
	if serverID == "" {
		return contracts.McpServerRuntimeSnapshot{}, fmt.Errorf("%w: mcp server name is required", contracts.ErrInvalidArgument)
	}
	if err := p.syncFromConfigProvider(ctx); err != nil {
		return contracts.McpServerRuntimeSnapshot{}, err
	}

	var (
		cfg       contracts.McpServerConfig
		oldClient ExternalMCPClient
	)
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return contracts.McpServerRuntimeSnapshot{}, fmt.Errorf("%w: external mcp pool is closed", contracts.ErrPreconditionFailed)
		}
		if call, loading := p.inflight[serverID]; loading {
			p.mu.Unlock()
			select {
			case <-ctx.Done():
				return contracts.McpServerRuntimeSnapshot{}, ctx.Err()
			case <-call.done:
				continue
			}
		}
		foundCfg, exists := p.configs[serverID]
		if !exists {
			p.mu.Unlock()
			return contracts.McpServerRuntimeSnapshot{}, fmt.Errorf("%w: external mcp server %q not found", contracts.ErrNotFound, serverID)
		}
		cfg = cloneMcpServerConfig(foundCfg)
		if entry, hasClient := p.clients[serverID]; hasClient {
			oldClient = entry.client
			delete(p.clients, serverID)
		}
		if !cfg.Enabled {
			p.states[serverID] = serverRuntimeState{
				fingerprint: configFingerprint(cfg),
				status:      "disabled",
				connected:   false,
			}
			p.mu.Unlock()
			if oldClient != nil {
				_ = oldClient.Close(ctx)
			}
			return contracts.McpServerRuntimeSnapshot{
				Name:      serverID,
				Status:    "disabled",
				Connected: false,
			}, nil
		}
		delete(p.states, serverID)
		p.mu.Unlock()
		break
	}

	if oldClient != nil {
		_ = oldClient.Close(ctx)
	}

	_, listErr := p.listServerToolsWithTimeout(ctx, cfg)
	if listErr != nil && ctx.Err() != nil {
		return contracts.McpServerRuntimeSnapshot{}, ctx.Err()
	}

	p.mu.RLock()
	latestCfg, exists := p.configs[serverID]
	var snap contracts.McpServerRuntimeSnapshot
	if exists {
		snap = p.snapshotForServerLocked(latestCfg)
	} else {
		snap = contracts.McpServerRuntimeSnapshot{
			Name:      serverID,
			Status:    "disconnected",
			Connected: false,
		}
	}
	p.mu.RUnlock()

	if listErr != nil && snap.Status != "error" && snap.Status != "disabled" {
		snap.Status = "error"
		snap.Connected = false
		snap.LastError = listErr.Error()
		snap.ToolCount = 0
		snap.Tools = nil
	}
	return snap, nil
}

// CachedToolsSnapshot 零 I/O 阻塞地返回当前池内所有已启用且已有缓存定义的外部 MCP 工具定义副本（design/0095）。
// 严禁拉起子进程、执行网络握手或调用 configProvider，确保 SessionActor 主循环毫秒级安全读取。
func (p *ExternalMCPPool) CachedToolsSnapshot() []contracts.MCPToolDefinition {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || len(p.configs) == 0 {
		return nil
	}
	names := make([]string, 0, len(p.configs))
	for name, cfg := range p.configs {
		if cfg.Enabled {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	var out []contracts.MCPToolDefinition
	for _, name := range names {
		cfg := p.configs[name]
		st, ok := p.states[name]
		if !ok || st.fingerprint != configFingerprint(cfg) || len(st.cachedDefs) == 0 {
			continue
		}
		out = append(out, st.cachedDefs...)
	}
	return out
}

// ListTools 枚举所有已启用外部 MCP Server 的工具并冠以 `mcp__<serverID>__<toolName>` 前缀。
// 若配置了 ConfigProvider，会在枚举前自动同步最新配置。单个不可用 Server 不会阻塞其余 Server 暴露。
func (p *ExternalMCPPool) ListTools(ctx context.Context, _ string) ([]contracts.MCPToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := p.syncFromConfigProvider(ctx); err != nil {
		return nil, err
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, nil
	}
	enabledServers := make([]contracts.McpServerConfig, 0, len(p.configs))
	for _, cfg := range p.configs {
		if cfg.Enabled {
			enabledServers = append(enabledServers, cloneMcpServerConfig(cfg))
		}
	}
	p.mu.RUnlock()

	sort.Slice(enabledServers, func(i, j int) bool {
		return enabledServers[i].Name < enabledServers[j].Name
	})

	defs := make([]contracts.MCPToolDefinition, 0, len(enabledServers)*4)
	for _, cfg := range enabledServers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		srvDefs, err := p.listServerToolsWithTimeout(ctx, cfg)
		if err != nil {
			continue
		}
		defs = append(defs, srvDefs...)
	}
	return defs, nil
}

// ResolveTool 仅向目标 `mcp__<serverID>__<toolName>` 对应的单个外部 MCP 服务查询工具定义，
// 避免其他不响应的外部服务拖垮当前工具调用。
func (p *ExternalMCPPool) ResolveTool(ctx context.Context, _ string, fullName string) (contracts.MCPToolDefinition, bool, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MCPToolDefinition{}, false, err
	}
	serverID, _, ok := ParseExternalToolName(fullName)
	if !ok {
		return contracts.MCPToolDefinition{}, false, nil
	}
	if err := p.syncFromConfigProvider(ctx); err != nil {
		return contracts.MCPToolDefinition{}, false, err
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return contracts.MCPToolDefinition{}, false, nil
	}
	cfg, exists := p.configs[serverID]
	p.mu.RUnlock()
	if !exists || !cfg.Enabled {
		return contracts.MCPToolDefinition{}, false, nil
	}

	defs, err := p.listServerToolsWithTimeout(ctx, cloneMcpServerConfig(cfg))
	if err != nil {
		return contracts.MCPToolDefinition{}, false, nil
	}
	for _, d := range defs {
		if d.Name == fullName {
			return d, true, nil
		}
	}
	return contracts.MCPToolDefinition{}, false, nil
}

func (p *ExternalMCPPool) listServerToolsWithTimeout(ctx context.Context, cfg contracts.McpServerConfig) ([]contracts.MCPToolDefinition, error) {
	timeout := p.listTimeout
	if cfg.StartupTimeoutSec > 0 && time.Duration(cfg.StartupTimeoutSec)*time.Second > timeout {
		timeout = time.Duration(cfg.StartupTimeoutSec) * time.Second
	}
	srvCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	fp := configFingerprint(cfg)
	client, release, err := p.acquireClient(srvCtx, cfg)
	if err != nil {
		if ctx.Err() == nil {
			p.recordServerError(cfg.Name, fp, err)
		}
		return nil, err
	}
	schemas, err := client.ListTools(srvCtx)
	release()
	if err != nil {
		// 非调用方主 ctx 主动取消导致的失败（含子进程退出、断连或单服务超时）按实例身份淘汰坏客户端并记录错误态。
		if ctx.Err() == nil {
			if errors.Is(err, context.DeadlineExceeded) || isTerminalExternalClientError(err) {
				p.evictIfSame(cfg.Name, client)
			}
			p.recordServerError(cfg.Name, fp, err)
		}
		return nil, err
	}

	defs := make([]contracts.MCPToolDefinition, 0, len(schemas))
	toolInfos := make([]contracts.McpToolInfo, 0, len(schemas))
	for _, schema := range schemas {
		if err := ValidateToolName(schema.Name); err != nil {
			continue
		}
		fullName := ExternalToolName(cfg.Name, schema.Name)
		schemaJSON := strings.TrimSpace(schema.InputSchemaJSON)
		if schemaJSON == "" {
			schemaJSON = defaultEmptyObjectSchema
		}
		reqApproval := resolveToolRequiresApproval(p.requiresApproval, cfg, schema.Name)
		defs = append(defs, contracts.MCPToolDefinition{
			Name:             fullName,
			Description:      schema.Description,
			InputSchemaJSON:  schemaJSON,
			RequiresApproval: reqApproval,
			Source:           "external_mcp",
			SourceID:         cfg.Name,
			DisplayName:      cfg.Name,
			OriginEcosystem:  cfg.OriginEcosystem,
			OriginScope:      cfg.OriginScope,
			ReadonlyExternal: cfg.ReadonlyExternal,
		})
		toolInfos = append(toolInfos, contracts.McpToolInfo{
			Name:        schema.Name,
			Description: schema.Description,
		})
	}
	sort.Slice(toolInfos, func(i, j int) bool {
		return toolInfos[i].Name < toolInfos[j].Name
	})

	cachedCopy := append([]contracts.MCPToolDefinition(nil), defs...)
	p.mu.Lock()
	if !p.closed {
		if latestCfg, ok := p.configs[cfg.Name]; ok && latestCfg.Enabled && configFingerprint(latestCfg) == fp {
			p.states[cfg.Name] = serverRuntimeState{
				fingerprint: fp,
				status:      "connected",
				connected:   true,
				lastError:   "",
				tools:       toolInfos,
				cachedDefs:  cachedCopy,
			}
		}
	}
	p.mu.Unlock()
	return defs, nil
}

// CallTool 将 `mcp__<serverID>__<toolName>` 调用转发至池中复用的常驻外部客户端；
// 若已配置 ApprovalHook，则在转发前先执行审批裁决。
func (p *ExternalMCPPool) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MCPToolCallResult{}, err
	}
	if err := p.syncFromConfigProvider(ctx); err != nil {
		return contracts.MCPToolCallResult{}, err
	}

	serverID, toolName, ok := ParseExternalToolName(req.ToolName)
	if !ok {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: tool %q is not an external mcp tool", contracts.ErrNotFound, req.ToolName)
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: external mcp pool is closed", contracts.ErrPreconditionFailed)
	}
	cfg, exists := p.configs[serverID]
	hook := p.approvalHook
	p.mu.RUnlock()

	if !exists || !cfg.Enabled {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: external mcp server %q is not configured or disabled", contracts.ErrNotFound, serverID)
	}

	if hook != nil {
		def := contracts.MCPToolDefinition{
			Name:             req.ToolName,
			RequiresApproval: resolveToolRequiresApproval(true, cfg, toolName),
			Source:           "external_mcp",
			OriginEcosystem:  cfg.OriginEcosystem,
			OriginScope:      cfg.OriginScope,
			ReadonlyExternal: cfg.ReadonlyExternal,
		}
		allowed, reason, hookErr := hook(ctx, req, def)
		if hookErr != nil {
			return contracts.MCPToolCallResult{}, hookErr
		}
		if !allowed {
			msg := strings.TrimSpace(reason)
			if msg == "" {
				msg = fmt.Sprintf("external mcp tool %q denied by approval policy", req.ToolName)
			}
			return contracts.MCPToolCallResult{
				Content: msg,
				IsError: true,
			}, nil
		}
	}

	callCtx := ctx
	var callCancel context.CancelFunc
	if cfg.ToolTimeoutSec > 0 {
		callCtx, callCancel = context.WithTimeout(ctx, time.Duration(cfg.ToolTimeoutSec)*time.Second)
		defer callCancel()
	}

	fp := configFingerprint(cfg)
	client, release, err := p.acquireClient(callCtx, cfg)
	if err != nil {
		if ctx.Err() == nil {
			p.recordServerError(serverID, fp, err)
		}
		return contracts.MCPToolCallResult{}, fmt.Errorf("connect external mcp server %q: %w", serverID, err)
	}
	res, callErr := client.CallTool(callCtx, toolName, req.ArgumentsJSON)
	release()
	if callErr != nil && ctx.Err() == nil && isTerminalExternalClientError(callErr) {
		p.evictIfSame(serverID, client)
		p.recordServerError(serverID, fp, callErr)
	}
	return res, callErr
}

// ==============================
// 私有按 serverID 单实例懒加载与指纹辅助
// ==============================

func (p *ExternalMCPPool) syncFromConfigProvider(ctx context.Context) error {
	if p.configProvider == nil {
		return nil
	}
	configs, err := p.configProvider(ctx)
	if err != nil {
		return fmt.Errorf("load external mcp configs: %w", err)
	}
	return p.RefreshConfigs(ctx, configs)
}

func (p *ExternalMCPPool) acquireClient(ctx context.Context, cfg contracts.McpServerConfig) (ExternalMCPClient, func(), error) {
	fp := configFingerprint(cfg)

	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, nil, fmt.Errorf("%w: external mcp pool is closed", contracts.ErrPreconditionFailed)
		}
		if entry, exists := p.clients[cfg.Name]; exists && entry.fingerprint == fp {
			entry.lastUsed = p.nowFunc()
			entry.inFlight++
			client := entry.client
			p.mu.Unlock()
			return client, p.makeReleaseFunc(entry), nil
		}
		if call, loading := p.inflight[cfg.Name]; loading {
			p.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-call.done:
				if call.err != nil {
					return nil, nil, call.err
				}
				// 再次循环确认最新指纹与关闭状态，防止并发刷新后拿到已淘汰客户端。
				continue
			}
		}

		call := &initCall{done: make(chan struct{})}
		p.inflight[cfg.Name] = call
		startEpoch := p.proxyEpoch
		proxyMgr := p.proxyMgr
		proxyTransport := p.proxyTransport
		p.mu.Unlock()

		var (
			client ExternalMCPClient
			err    error
		)
		if p.customFactory {
			client, err = p.factory(ctx, cloneMcpServerConfig(cfg))
		} else {
			client, err = newDefaultExternalClientWithProxy(ctx, cloneMcpServerConfig(cfg), proxyMgr, proxyTransport)
		}

		p.mu.Lock()
		delete(p.inflight, cfg.Name)
		if err == nil {
			latestCfg, stillExists := p.configs[cfg.Name]
			if p.closed || !stillExists || !latestCfg.Enabled || configFingerprint(latestCfg) != fp {
				// 初始化期间池已关闭或配置变更，立即释放新建客户端。
				p.mu.Unlock()
				_ = client.Close(context.Background())
				call.err = fmt.Errorf("%w: external mcp server %q configuration changed during startup", contracts.ErrPreconditionFailed, cfg.Name)
				close(call.done)
				return nil, nil, call.err
			}
			if p.proxyEpoch != startEpoch {
				// 初始化期间全局网络代理发生切换，丢弃旧代理环境客户端并立即按最新代理重试。
				p.mu.Unlock()
				_ = client.Close(context.Background())
				close(call.done)
				if ctx.Err() != nil {
					return nil, nil, ctx.Err()
				}
				continue
			}
			entry := &pooledExternalClient{
				serverID:    cfg.Name,
				fingerprint: fp,
				transport:   strings.ToLower(strings.TrimSpace(cfg.Transport)),
				client:      client,
				lastUsed:    p.nowFunc(),
				inFlight:    1,
			}
			p.clients[cfg.Name] = entry
			var (
				preservedTools []contracts.McpToolInfo
				preservedDefs  []contracts.MCPToolDefinition
			)
			if prev, ok := p.states[cfg.Name]; ok && prev.fingerprint == fp {
				if len(prev.tools) > 0 {
					preservedTools = prev.tools
				}
				if len(prev.cachedDefs) > 0 {
					preservedDefs = prev.cachedDefs
				}
			}
			p.states[cfg.Name] = serverRuntimeState{
				fingerprint: fp,
				status:      "connected",
				connected:   true,
				lastError:   "",
				tools:       preservedTools,
				cachedDefs:  preservedDefs,
			}
			call.client = client
			p.mu.Unlock()
			close(call.done)
			return client, p.makeReleaseFunc(entry), nil
		}
		if !p.closed {
			if latestCfg, stillExists := p.configs[cfg.Name]; stillExists && latestCfg.Enabled && configFingerprint(latestCfg) == fp {
				if !errors.Is(err, context.Canceled) {
					p.states[cfg.Name] = serverRuntimeState{
						fingerprint: fp,
						status:      "error",
						connected:   false,
						lastError:   err.Error(),
					}
				}
			}
		}
		call.err = err
		p.mu.Unlock()
		close(call.done)
		return nil, nil, err
	}
}

func (p *ExternalMCPPool) makeReleaseFunc(entry *pooledExternalClient) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			var toClose ExternalMCPClient
			p.mu.Lock()
			if entry.inFlight > 0 {
				entry.inFlight--
			}
			entry.lastUsed = p.nowFunc()
			if entry.inFlight == 0 && entry.retireOnIdle {
				entry.retireOnIdle = false
				toClose = entry.client
			}
			p.mu.Unlock()
			if toClose != nil {
				_ = toClose.Close(context.Background())
			}
		})
	}
}

func (p *ExternalMCPPool) evictIfSame(serverID string, target ExternalMCPClient) {
	if target == nil {
		return
	}
	var toClose ExternalMCPClient
	p.mu.Lock()
	if entry, exists := p.clients[serverID]; exists && entry.client == target {
		delete(p.clients, serverID)
		toClose = entry.client
		if st, ok := p.states[serverID]; ok && st.connected {
			st.connected = false
			st.status = "disconnected"
			st.tools = nil
			st.cachedDefs = nil
			p.states[serverID] = st
		}
	}
	p.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close(context.Background())
	}
}

func (p *ExternalMCPPool) recordServerError(serverID, fp string, err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	p.mu.Lock()
	if !p.closed {
		if latestCfg, ok := p.configs[serverID]; ok && latestCfg.Enabled && configFingerprint(latestCfg) == fp {
			p.states[serverID] = serverRuntimeState{
				fingerprint: fp,
				status:      "error",
				connected:   false,
				lastError:   err.Error(),
			}
		}
	}
	p.mu.Unlock()
}

func (p *ExternalMCPPool) snapshotForServerLocked(cfg contracts.McpServerConfig) contracts.McpServerRuntimeSnapshot {
	if !cfg.Enabled {
		return contracts.McpServerRuntimeSnapshot{
			Name:      cfg.Name,
			Status:    "disabled",
			Connected: false,
		}
	}
	if p.closed {
		return contracts.McpServerRuntimeSnapshot{
			Name:      cfg.Name,
			Status:    "disconnected",
			Connected: false,
		}
	}
	if _, connecting := p.inflight[cfg.Name]; connecting {
		return contracts.McpServerRuntimeSnapshot{
			Name:      cfg.Name,
			Status:    "connecting",
			Connected: false,
		}
	}
	fp := configFingerprint(cfg)
	entry, hasClient := p.clients[cfg.Name]
	st, hasState := p.states[cfg.Name]
	if hasClient && entry.fingerprint == fp {
		if hasState && st.fingerprint == fp && st.status == "error" && st.lastError != "" {
			return contracts.McpServerRuntimeSnapshot{
				Name:      cfg.Name,
				Status:    "error",
				Connected: false,
				LastError: st.lastError,
			}
		}
		var tools []contracts.McpToolInfo
		if hasState && st.fingerprint == fp && len(st.tools) > 0 {
			tools = append([]contracts.McpToolInfo(nil), st.tools...)
		}
		return contracts.McpServerRuntimeSnapshot{
			Name:      cfg.Name,
			Status:    "connected",
			Connected: true,
			ToolCount: uint32(len(tools)),
			Tools:     tools,
		}
	}
	if hasState && st.fingerprint == fp && st.status == "error" {
		return contracts.McpServerRuntimeSnapshot{
			Name:      cfg.Name,
			Status:    "error",
			Connected: false,
			LastError: st.lastError,
		}
	}
	return contracts.McpServerRuntimeSnapshot{
		Name:      cfg.Name,
		Status:    "disconnected",
		Connected: false,
	}
}

func isTerminalExternalClientError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	msg := strings.ToLower(err.Error())
	// 排除远端正常返回的 JSON-RPC 业务错误（如参数校验失败）。
	if strings.Contains(msg, "external mcp rpc error") && !strings.Contains(msg, "closed") {
		return false
	}
	for _, kw := range []string{
		"closed",
		"eof",
		"broken pipe",
		"connection reset",
		"connection refused",
		"file already closed",
		"pipe is being closed",
	} {
		if strings.Contains(msg, kw) {
			return true
		}
	}
	return false
}

func closeExternalClients(ctx context.Context, clients []ExternalMCPClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error
	for _, c := range clients {
		if c == nil {
			continue
		}
		if err := c.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func resolveToolRequiresApproval(defaultVal bool, cfg contracts.McpServerConfig, toolName string) bool {
	if len(cfg.ToolApprovalOverrides) == 0 {
		return defaultVal
	}
	mode := strings.ToLower(strings.TrimSpace(cfg.ToolApprovalOverrides[toolName]))
	switch mode {
	case "prompt":
		return true
	case "approve":
		return false
	default:
		return defaultVal
	}
}

func cloneMcpServerConfig(cfg contracts.McpServerConfig) contracts.McpServerConfig {
	cloned := cfg
	if len(cfg.Args) > 0 {
		cloned.Args = append([]string(nil), cfg.Args...)
	}
	cloned.Headers = maps.Clone(cfg.Headers)
	cloned.Env = maps.Clone(cfg.Env)
	cloned.ToolApprovalOverrides = maps.Clone(cfg.ToolApprovalOverrides)
	if len(cfg.ShadowedEcosystems) > 0 {
		cloned.ShadowedEcosystems = append([]string(nil), cfg.ShadowedEcosystems...)
	}
	if len(cfg.SensitiveEnvKeys) > 0 {
		cloned.SensitiveEnvKeys = append([]string(nil), cfg.SensitiveEnvKeys...)
	}
	return cloned
}

func configFingerprint(cfg contracts.McpServerConfig) string {
	raw, _ := json.Marshal(struct {
		Name                  string            `json:"name"`
		Transport             string            `json:"transport"`
		Command               string            `json:"command"`
		Args                  []string          `json:"args"`
		Cwd                   string            `json:"cwd"`
		URL                   string            `json:"url"`
		Headers               map[string]string `json:"headers"`
		Env                   map[string]string `json:"env"`
		StartupTimeoutSec     int               `json:"startup_timeout_sec"`
		ToolTimeoutSec        int               `json:"tool_timeout_sec"`
		ToolApprovalOverrides map[string]string `json:"tool_approval_overrides"`
		Enabled               bool              `json:"enabled"`
	}{
		Name:                  cfg.Name,
		Transport:             strings.ToLower(strings.TrimSpace(cfg.Transport)),
		Command:               cfg.Command,
		Args:                  cfg.Args,
		Cwd:                   cfg.Cwd,
		URL:                   cfg.URL,
		Headers:               cfg.Headers,
		Env:                   cfg.Env,
		StartupTimeoutSec:     cfg.StartupTimeoutSec,
		ToolTimeoutSec:        cfg.ToolTimeoutSec,
		ToolApprovalOverrides: cfg.ToolApprovalOverrides,
		Enabled:               cfg.Enabled,
	})
	return utility.SHA256Hex(raw)
}
