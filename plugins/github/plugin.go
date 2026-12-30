package github

import (
	"context"
	"encoding/json"
	"net/http"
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
	// PluginID 为官方内置 GitHub 插件的全局唯一保留标识符（design/0078）。
	PluginID = "verdor-github"
)

// PluginVersion 为当前内置 GitHub 插件的语义版本号，由内嵌 manifest.json 单一真源解析（design/0088）。
var PluginVersion = loadEmbeddedPluginVersion()

func loadEmbeddedPluginVersion() string {
	var meta struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(embeddedManifestRaw, &meta); err == nil {
		if v := strings.TrimSpace(meta.Version); v != "" {
			return v
		}
	}
	return "0.2.0"
}

// Plugin 实现官方内置 GitHub 插件的全部公开 Provider 接口（含 [pluginsdk.DataQueryProvider] 与 [pluginsdk.BoardStatusTracker]），
// 所有外部网络、认证账号、密钥、存储、Git、项目与事件交互均通过按次注入的 [pluginsdk.HostClient] 完成。
type Plugin struct {
	server     *pluginsdk.Server
	dataRev    atomic.Uint64
	avatars    *avatarCache
	images     *mediaCache
	hovercards *hovercardCache

	mu                     sync.Mutex
	httpCache              map[string]cachedHTTPResponse      // 按凭据指纹 + 方法 + URL + Accept 缓存 GET 响应与 ETag
	bundleCache            map[string]cachedPRBundle          // 按凭据指纹 + repo#number 缓存 PR Bundle（覆盖 POST /graphql 与 REST 降级）
	sliceSnapshots         map[string]cachedSliceSnapshot     // 有界切片快照一致性索引（供条件探针验证 ETag 与依赖代次）
	workflowYAMLCache      map[string][]parsedYAMLWorkflowJob // 按 ghHost + commit SHA 缓存不可变 workflow YAML 解析结果（防 15s 轮询重拉）
	completedJobLogCache   map[string]cachedActionJobLog      // 有界缓存已归档不可变 Action 任务日志（防重复下载）
	nonActionJobIDs        map[string]struct{}                // 有界负缓存：已确认非 Actions Job 的外部 CheckRun ID（防 5s 404 泄漏）
	unavailableCheckRunIDs map[string]struct{}                // 有界负缓存：无权限或不存在的 CheckRun ID（防 5s 403/404 泄漏）
	completedJobSeenAt     map[string]time.Time               // 单调记录首次观测到 Job 终态的本地时间（消除本机时钟偏移误判归档窗口）
	rateLimitCooldowns     map[string]rateLimitCooldown       // 按 githubHost + tokenFP 共享的主/次级限流冷却状态
	rateLimitSnapshots     map[string]map[string]ghRateLimitBucket // 按 githubHost + tokenFP 被动/主动观测的各资源桶实时配额
	watchedProjectScopes   map[string]bool                    // 记录已动态挂载 events:workspace 监听的项目作用域键
	lastRefreshAt          time.Time                          // 工作区与 Git HEAD/分支事件触发刷新的防抖时间戳
	deviceAuth             *deviceAuthSession                 // 单实例 OAuth Device Flow 状态机与后台轮询句柄
	deviceAuthSeq          uint64                             // 单调递增的设备授权会话序号，防止旧轮询协程写脏新会话
	devicePollBaseInterval time.Duration                      // 仅供单测覆写轮询等待基准；生产环境为 0（严格按 RFC 8628 秒级退避）
}

type cachedActionJobLog struct {
	rawLog     string
	truncated  bool
	totalBytes int
}

type cachedHTTPResponse struct {
	etag        string
	contentType string
	headers     http.Header
	body        []byte
	fetchedAt   time.Time
}

type cachedPRBundle struct {
	bundle    *ghPullRequestBundle
	fetchedAt time.Time
}

// NewPlugin 构造就绪的官方内置 GitHub [Plugin] 实例并装配公开 [pluginsdk.Server]。
func NewPlugin() *Plugin {
	p := &Plugin{
		avatars:                newAvatarCache(),
		images:                 newMediaCache(),
		hovercards:             newHovercardCache(),
		httpCache:              make(map[string]cachedHTTPResponse),
		bundleCache:            make(map[string]cachedPRBundle),
		sliceSnapshots:         make(map[string]cachedSliceSnapshot),
		workflowYAMLCache:      make(map[string][]parsedYAMLWorkflowJob),
		completedJobLogCache:   make(map[string]cachedActionJobLog),
		nonActionJobIDs:        make(map[string]struct{}),
		unavailableCheckRunIDs: make(map[string]struct{}),
		completedJobSeenAt:     make(map[string]time.Time),
		rateLimitCooldowns:     make(map[string]rateLimitCooldown),
		rateLimitSnapshots:     make(map[string]map[string]ghRateLimitBucket),
		watchedProjectScopes:   make(map[string]bool),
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
			pluginsdk.AbilityHostAuth,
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
		DataQueries:   p,
		BoardTracker:  p,
	})
	return p
}

// Server 返回封装了全部 Provider 契约的 [pluginsdk.Server]。
func (p *Plugin) Server() *pluginsdk.Server {
	return p.server
}

// OnActivate 在内置插件启用或权限变更时重置内存态、终止残留轮询并执行阶段一事件订阅
// （仅订阅全局 events:project；依赖具体挂载的 events:workspace 在进入活跃项目作用域后动态升级）。
func (p *Plugin) OnActivate(ctx context.Context, host *pluginsdk.HostClient) error {
	p.resetRuntimeState()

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

// OnDeactivate 在内置插件停用、撤权或守护进程退出时立即取消后台 Device Flow 轮询并清理内存缓存。
func (p *Plugin) OnDeactivate(_ context.Context) error {
	p.resetRuntimeState()
	return nil
}

// ==============================
// 私有运行态清理、两阶段工作区事件订阅与诊断日志辅助
// ==============================

func (p *Plugin) resetRuntimeState() {
	var cancel context.CancelFunc
	p.mu.Lock()
	if p.deviceAuth != nil && p.deviceAuth.cancel != nil {
		cancel = p.deviceAuth.cancel
	}
	p.deviceAuth = nil
	p.deviceAuthSeq++
	p.httpCache = make(map[string]cachedHTTPResponse)
	p.bundleCache = make(map[string]cachedPRBundle)
	p.sliceSnapshots = make(map[string]cachedSliceSnapshot)
	p.workflowYAMLCache = make(map[string][]parsedYAMLWorkflowJob)
	p.completedJobLogCache = make(map[string]cachedActionJobLog)
	p.nonActionJobIDs = make(map[string]struct{})
	p.unavailableCheckRunIDs = make(map[string]struct{})
	p.completedJobSeenAt = make(map[string]time.Time)
	p.rateLimitCooldowns = make(map[string]rateLimitCooldown)
	p.rateLimitSnapshots = make(map[string]map[string]ghRateLimitBucket)
	p.watchedProjectScopes = make(map[string]bool)
	p.lastRefreshAt = time.Time{}
	p.mu.Unlock()
	if p.avatars != nil {
		p.avatars.reset()
	}
	if p.images != nil {
		p.images.reset()
	}
	if p.hovercards != nil {
		p.hovercards.reset()
	}
	if cancel != nil {
		cancel()
	}
}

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

func (p *Plugin) currentDataRev() uint64 {
	if v := p.dataRev.Load(); v != 0 {
		return v
	}
	return 1
}
