package github

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出常量、插件实例与启停生命周期
// ==============================

const (
	// PluginID 为官方内置 GitHub 插件的全局唯一保留标识符。
	PluginID = "verdor-github"
	// PluginVersion 为当前内置 GitHub 插件的语义版本号。
	PluginVersion = "0.1.0"
)

// Plugin 实现官方内置 GitHub 插件的全部公开 Provider 接口，
// 所有外部网络、密钥、存储、Git、项目与事件交互均通过按次注入的 [pluginsdk.HostClient] 完成。
type Plugin struct {
	server  *pluginsdk.Server
	dataRev atomic.Uint64

	mu                   sync.Mutex
	httpCache            map[string]cachedHTTPResponse // 按 URL 缓存最近响应与 ETag，减少 GitHub API 配额消耗
	watchedProjectScopes map[string]bool               // 记录已动态挂载 events:workspace 监听的项目作用域键
	lastRefreshAt        time.Time                     // 工作区事件触发刷新视图的防抖时间戳
}

type cachedHTTPResponse struct {
	etag      string
	body      []byte
	fetchedAt time.Time
}

// NewPlugin 构造就绪的官方内置 GitHub [Plugin] 实例并装配公开 [pluginsdk.Server]。
func NewPlugin() *Plugin {
	p := &Plugin{
		httpCache:            make(map[string]cachedHTTPResponse),
		watchedProjectScopes: make(map[string]bool),
	}
	p.dataRev.Store(1)
	p.server = pluginsdk.NewServer(pluginsdk.ServeConfig{
		PluginID: PluginID,
		Version:  PluginVersion,
		ProvidedAbilities: []string{
			pluginsdk.AbilityAITools,
			pluginsdk.AbilityUIRightSide,
			pluginsdk.AbilityUISDUI,
			pluginsdk.AbilityLinkCard,
			pluginsdk.AbilityBoardStatus,
			pluginsdk.AbilityCommandSlash,
			pluginsdk.AbilityContextMention,
			pluginsdk.AbilityGitCommitMessage,
		},
		UsedAbilities: []string{
			pluginsdk.AbilityHostHTTP,
			pluginsdk.AbilityHostSecret,
			pluginsdk.AbilityHostStorage,
			pluginsdk.AbilityHostGit,
			pluginsdk.AbilityHostProject,
			pluginsdk.AbilityHostWorkspace,
			pluginsdk.AbilityHostSessionRead,
			pluginsdk.AbilityHostUiEffect,
			pluginsdk.AbilityHostEvents,
		},
		Tools:         p,
		Views:         p,
		LinkCards:     p,
		BoardStatus:   p,
		Events:        p,
		SlashCommands: p,
		Mentions:      p,
		CommitMessage: p,
	})
	return p
}

// Server 返回封装了全部 Provider 契约的 [pluginsdk.Server]。
func (p *Plugin) Server() *pluginsdk.Server {
	return p.server
}

// OnActivate 在内置插件启用或权限变更时重置内存态并执行阶段一事件订阅（仅订阅全局 events:project；
// 依赖具体挂载的 events:workspace 将在进入活跃项目作用域后由 ensureWorkspaceEventSubscription 按项目动态挂载）。
func (p *Plugin) OnActivate(ctx context.Context, host *pluginsdk.HostClient) error {
	p.mu.Lock()
	p.httpCache = make(map[string]cachedHTTPResponse)
	p.watchedProjectScopes = make(map[string]bool)
	p.lastRefreshAt = time.Time{}
	p.mu.Unlock()

	if host == nil {
		return nil
	}
	_, err := host.Events().UpdateSubscription(ctx, &pluginv1.UpdateEventSubscriptionRequest{
		Domains: []string{"events:project"},
	})
	if err != nil {
		p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
			"verdor-github global events:project subscription degraded: "+err.Error(), nil)
	}
	return nil
}

// OnDeactivate 在内置插件停用、撤权或守护进程退出时清理内存缓存与订阅状态。
func (p *Plugin) OnDeactivate(_ context.Context) error {
	p.mu.Lock()
	p.httpCache = make(map[string]cachedHTTPResponse)
	p.watchedProjectScopes = make(map[string]bool)
	p.lastRefreshAt = time.Time{}
	p.mu.Unlock()
	return nil
}

// ==============================
// 私有两阶段工作区事件订阅与诊断日志辅助
// ==============================

// ensureWorkspaceEventSubscription 在首次进入含有效挂载的授权项目作用域时，
// 幂等升级订阅至 `events:project` + `events:workspace`，避免全局激活时因空 mountIDs 导致监听落空。
func (p *Plugin) ensureWorkspaceEventSubscription(ctx context.Context, host *pluginsdk.HostClient, projectID string) {
	if host == nil {
		return
	}
	scopeKey := strings.TrimSpace(projectID)
	if scopeKey == "" {
		return
	}
	p.mu.Lock()
	already := p.watchedProjectScopes[scopeKey]
	p.mu.Unlock()
	if already {
		return
	}
	resp, err := host.Events().UpdateSubscription(ctx, &pluginv1.UpdateEventSubscriptionRequest{
		Domains: []string{"events:project", "events:workspace"},
	})
	if err == nil && resp != nil && resp.GetOk() {
		p.mu.Lock()
		p.watchedProjectScopes[scopeKey] = true
		p.mu.Unlock()
	}
}

func (p *Plugin) emitDiagnosticLog(ctx context.Context, host *pluginsdk.HostClient, level pluginv1.PluginLogLevel, msg string, fields map[string]string) {
	if host == nil || strings.TrimSpace(msg) == "" {
		return
	}
	_, _ = host.Storage().EmitLog(ctx, &pluginv1.EmitPluginLogRequest{
		Level:   level,
		Message: msg,
		Fields:  fields,
	})
}

func (p *Plugin) bumpDataRev() uint64 {
	return p.dataRev.Add(1)
}
