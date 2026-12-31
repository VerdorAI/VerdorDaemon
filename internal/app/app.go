package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/automation"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/browser"
	"github.com/VerdorAI/VerdorDaemon/internal/computer"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bamboo"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/monitor"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/internal/preview"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/skills"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
	"github.com/VerdorAI/VerdorDaemon/internal/updater"
	"github.com/VerdorAI/VerdorDaemon/internal/usage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	builtinplugins "github.com/VerdorAI/VerdorDaemon/plugins"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/google/uuid"
)

// ==============================
// 导出运行时配置、句柄与生命周期方法
// ==============================

// RuntimeOption 为 [NewRuntime] 提供可选的运行时契约注入钩子（如动态 Skill 注册表与 MCP Bridge 网关）。
type RuntimeOption func(*RuntimeDeps)

// WithSkillRegistry 向 [Runtime] 注入实现 [contracts.SkillRegistry] 的多源动态技能注册表。
func WithSkillRegistry(reg contracts.SkillRegistry) RuntimeOption {
	return func(d *RuntimeDeps) {
		d.Skills = reg
	}
}

// WithMCPBridge 向 [Runtime] 注入实现 [contracts.MCPBridge] 的会话作用域聚合网关实例。
func WithMCPBridge(bridge contracts.MCPBridge) RuntimeOption {
	return func(d *RuntimeDeps) {
		d.MCPBridge = bridge
	}
}

// WithShimBinaryPath 覆盖向外部 ACP 注入 stdio shim 时使用的 `verdor` 可执行文件路径。
func WithShimBinaryPath(path string) RuntimeOption {
	return func(d *RuntimeDeps) {
		d.ShimBinaryPath = path
	}
}

// MCPBridgeFactory 在 [Runtime.Run] 完成核心池与 [daemon.DaemonMCPToolAdapter] 装配后延迟构造 [contracts.MCPBridge]。
type MCPBridgeFactory func(
	ctx context.Context,
	cfg contracts.ConfigManager,
	skills contracts.SkillRegistry,
	daemonAdapter contracts.MCPToolRouter,
) (contracts.MCPBridge, error)

// WithMCPBridgeFactory 注册在核心池装配完毕后构造并接入 [contracts.MCPBridge] 的工厂函数。
func WithMCPBridgeFactory(fn MCPBridgeFactory) RuntimeOption {
	return func(d *RuntimeDeps) {
		d.MCPBridgeFactory = fn
	}
}

// RuntimeDeps 提供构造 [Runtime] 所需的依赖注入契约集合。
// 所有跨模块协作均通过 `internal/contracts` 接口进行类型约束。
type RuntimeDeps struct {
	Config           contracts.ConfigManager       // 必填，管理本地路径、主机身份、配置与 TLS 证书
	Store            contracts.Store               // 可选（但持久化会话依赖），SQLite 单写入队列存储实例
	Workspace        contracts.WorkspaceManager    // 可选，工作区校验、Git 与技能管理实例
	Projects         contracts.ProjectManager      // 可选，虚拟项目空间与项目库白名单管理器；为 nil 且 Store 非空时自动构造
	Skills           contracts.SkillRegistry       // 可选，多源动态 Skill 注册表与热投射引擎
	MCPBridge        contracts.MCPBridge           // 可选，Loopback verdor-mcp-bridge 聚合网关实例
	MCPBridgeFactory MCPBridgeFactory              // 可选，在 DaemonMCPToolAdapter 就绪后延迟构造 MCPBridge 的工厂
	ShimBinaryPath   string                        // 可选，覆盖 stdio shim 可执行文件路径（默认 os.Executable）
	Harnesses        contracts.HarnessProvider     // 可选，多 Harness 探测与会话开启提供者
	Supervisor       *supervisor.ProcessSupervisor // 可选，未注入时由 Runtime 按模式自行创建
	Background       *background.BackgroundManager // 可选，未注入时由 Runtime 结合 NoticeBus 创建
	DaemonEpoch      string                        // 可选启动代际标识；为空时自动生成 `epoch_<uuid>`
	DaemonVersion    string                        // 对外通告的守护进程版本号；为空时回退为 `"0.1.0-dev"`

	HeartbeatInterval time.Duration // 通知总线与后台任务心跳间隔；零值采用下游默认值
	SubscriberBufSize int           // 会话事件订阅缓冲容量；零值采用下游默认值

	Ephemeral       bool          // 启用 Electron 临时边车隔离模式：跳过锁与端点发布、禁用 Direct TLS 并监听父进程退出
	SocketPath      string        // 监听的 UDS 绝对路径；在 Ephemeral 模式下必填，否则按配置与默认路径回退
	HomeDir         string        // 可选记录 CLI 传入的 --home 覆盖目录，供锁接力重启透传给新版进程
	VerdorHome      string        // 可选记录 CLI 传入的 --verdor-home 覆盖目录，供安装自省与锁接力重启透传
	WaitLockTimeout time.Duration // 常驻模式等待旧进程释放主机锁的窗口时长（对应 --wait-lock-ms，默认 0，上限 60s）

	InstallProbe    func() daemon.InstallInfo       // 可选覆盖宿主安装形态与可更新性探测器（默认使用 ProbeInstallInfo）
	UpdateOps       daemon.DaemonUpdateOps          // 可选覆盖服务端构造期自更新运行选项（用于隔离测试）
	RestartOverride func(ctx context.Context) error // 可选覆盖 UpdateDaemon 重启回调（用于隔离测试）

	ParentWatchReader     io.Reader // 在 Ephemeral 模式下覆盖 os.Stdin 作为父进程存活管道读取端
	DisableParentPIDWatch bool      // 是否在 Ephemeral 模式下禁用父进程 PID 变化轮询（多用于测试）

	WorkspaceServer          corev1.WorkspaceServiceServer // 可选 WorkspaceService 实现覆盖；为 nil 时使用默认适配器
	ConfigServer             corev1.ConfigServiceServer    // 可选 ConfigService 实现覆盖；为 nil 时使用默认适配器
	PluginServer             corev1.PluginServiceServer    // 可选 PluginService 实现覆盖；为 nil 时自动装配 Broker 与预览服务
	ProjectServer            corev1.ProjectServiceServer   // 可选 ProjectService 实现覆盖；为 nil 时使用默认适配器
	ModelCatalog             *modelcatalog.Catalog         // 可选全局模型元数据目录（用于自动补全上下文窗与能力标签）
	DisableModelCatalogFetch bool                          // 为 true 时禁用 models.dev 后台拉取（适用于单测隔离环境）
}

// Runtime 基于 `bamboo-base/application/v2` 编排 VerdorDaemon 的完整运行态生命周期。
type Runtime struct {
	deps        RuntimeDeps // 冻结的构造依赖配置
	daemonEpoch string      // 本次启动周期的唯一代际标识
	daemonID    string      // 从 ConfigManager 加载的持久节点 ID
	hostname    string      // 节点对外展示主机名
	socketPath  string      // 实际绑定监听的 UDS 路径

	app             *application.App                   // 底层 bamboo-base 应用调度器
	supervisor      *supervisor.ProcessSupervisor      // 进程组隔离与回收监管器
	background      *background.BackgroundManager      // 后台进程与终端任务管理器
	noticeBus       *daemon.NoticeBus                  // 全局系统通知事件总线
	callbackBus     *daemon.CallbackBus                // 纯内存瞬时回调事件总线（CallbackService）
	projects        contracts.ProjectManager           // 虚拟项目空间与项目库白名单管理器
	skills          contracts.SkillRegistry            // 多源动态 Skill 注册表
	mcpBridge       contracts.MCPBridge                // 会话作用域 verdor-mcp-bridge 聚合网关
	mcpRouter       *mcpbridge.Router                  // 统一第一方与受管工具路由器（供观测接线与静态全集验收）
	externalMCPPool *mcpbridge.ExternalMCPPool         // 守护进程级外部 MCP 单例复用池
	mcpToolAdapter  *daemon.DaemonMCPToolAdapter       // 面向 MCPBridge 暴露 request_project_mount 与插件工具的适配器
	corePool        *daemon.DaemonCorePool             // 多会话 Actor 池核心调度器
	worktreeBridge  *daemon.WorktreeDiscoveryBridge    // 零启发式 Worktree 发现事件桥接器（design/0105）
	pluginBroker    *plugin.Broker                     // 内置扩展插件经纪人（未覆盖 PluginServer 时初始化）
	browserMgr      *browser.Manager                   // Daemon 统一内置浏览器与受控唯一 Cookie 管理器
	browserHub      *browser.ClientBridgeHub           // 在线桌面端 Browser Use 双向控制枢纽（design/0061）
	computerHub     *computer.BridgeHub                // 在线桌面端 Computer Use 本机控制中枢（design/0062）
	automationSvc   *automation.Service                // 常驻自动化计划管理与调度业务服务（design/0065）
	artifactSvc     *artifact.Service                  // 产物子系统 CAS、版本与统一评论领域服务（design/0071）
	artifactTools   *mcpbridge.ArtifactToolProvider    // 产物与统一评论 13 工具提供者（MCP 网关与内生 Bamboo 共用）
	gitTrigger      *automation.GitTriggerWatcher      // 常驻本地 Git 分支推进监听器（零 .git/hooks，仅非 --ephemeral 启用）
	webhookCtrl     *transport.WebhookServerController // 可选独立通用 Webhook HTTP 监听控制器（默认关闭，仅非 --ephemeral 启用）
	hubCtrl         *hubRelayController                // 可热重载的 VerdorHub 中继插件生命周期控制器
	directCtrl      *DirectTLSController               // 按需热启停 Direct TLS 监听器与 15s 网卡巡检控制器（design/0085）
	proxyMgr        *netproxy.Manager                  // 全链路网络代理中枢（design/0089）

	mu         sync.RWMutex  // 保护运行时可变状态（directAddr、socketPath、app、hostLock）
	directAddr string        // Direct TLS TCP 成功监听后的实际地址
	hostLock   *HostLock     // 常驻模式持有的排他主机锁句柄
	readyCh    chan struct{} // 监听绑定及端点发布完成后关闭的就绪通知通道
	readyOnce  sync.Once     // 确保 readyCh 只关闭一次
	stopGuard  chan struct{} // 标识已进入停机或运行结束流程，通知父进程守卫退出
	guardOnce  sync.Once     // 确保 stopGuard 只关闭一次
}

// NewRuntime 校验必填依赖并构建一个尚未执行网络监听或锁获取的 [Runtime] 实例。
// 当 deps.Config 为 nil 时返回包裹 [contracts.ErrConfigInvalid] 的错误；
// 当启用 deps.Ephemeral 但 deps.SocketPath 为空时返回包裹 [contracts.ErrInvalidArgument] 的错误。
func NewRuntime(deps RuntimeDeps, opts ...RuntimeOption) (*Runtime, error) {
	for _, opt := range opts {
		if opt != nil {
			opt(&deps)
		}
	}
	if deps.Config == nil {
		return nil, fmt.Errorf("%w: ConfigManager is required", contracts.ErrConfigInvalid)
	}
	if deps.Ephemeral && deps.SocketPath == "" {
		return nil, fmt.Errorf("%w: --socket is required in --ephemeral mode", contracts.ErrInvalidArgument)
	}

	epoch := deps.DaemonEpoch
	if epoch == "" {
		epoch = "epoch_" + uuid.NewString()
	}
	hostname, _ := os.Hostname()
	daemonVersion := deps.DaemonVersion
	if daemonVersion == "" {
		daemonVersion = "0.1.0-dev"
	}
	deps.DaemonVersion = daemonVersion

	rt := &Runtime{
		deps:        deps,
		daemonEpoch: epoch,
		hostname:    hostname,
		readyCh:     make(chan struct{}),
		stopGuard:   make(chan struct{}),
	}
	return rt, nil
}

// DaemonEpoch 返回当前运行时实例在本次启动周期的唯一代际标识。
func (r *Runtime) DaemonEpoch() string {
	return r.daemonEpoch
}

// Ready 返回一个在监听器绑定就绪后（常驻模式下还包含完成 `endpoint.json` 发布与孤儿清理）自动关闭的通道。
func (r *Runtime) Ready() <-chan struct{} {
	return r.readyCh
}

// SocketPath 返回启动后实际绑定的本地 Unix Domain Socket 路径。
func (r *Runtime) SocketPath() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.socketPath
}

// DirectAddr 返回启用的 Direct TLS TCP 监听器绑定地址；未启用或尚未监听时返回空字符串。
func (r *Runtime) DirectAddr() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.directAddr
}

// CorePool 返回初始化完成后的会话核心调度池 [daemon.DaemonCorePool]；在 [Runtime.Run] 初始化前可能为 nil。
func (r *Runtime) CorePool() *daemon.DaemonCorePool {
	return r.corePool
}

// Projects 返回初始化完成后的虚拟项目空间管理器 [contracts.ProjectManager]；在 [Runtime.Run] 初始化前或未配置 Store 时可能为 nil。
func (r *Runtime) Projects() contracts.ProjectManager {
	return r.projects
}

// Skills 返回注入的动态技能注册表 [contracts.SkillRegistry]；未配置时返回 nil。
func (r *Runtime) Skills() contracts.SkillRegistry {
	return r.skills
}

// MCPBridge 返回初始化完成后的 `verdor-mcp-bridge` 聚合网关实例；未配置时返回 nil。
func (r *Runtime) MCPBridge() contracts.MCPBridge {
	return r.mcpBridge
}

// MCPToolAdapter 返回绑定当前核心池的 [daemon.DaemonMCPToolAdapter]；在 [Runtime.Run] 初始化前可能为 nil。
func (r *Runtime) MCPToolAdapter() *daemon.DaemonMCPToolAdapter {
	return r.mcpToolAdapter
}

// Background 返回初始化完成后的后台任务管理器 [background.BackgroundManager]；在 [Runtime.Run] 初始化前可能为 nil。
func (r *Runtime) Background() *background.BackgroundManager {
	return r.background
}

// Supervisor 返回初始化完成后的进程监管器 [supervisor.ProcessSupervisor]；在 [Runtime.Run] 初始化前可能为 nil。
func (r *Runtime) Supervisor() *supervisor.ProcessSupervisor {
	return r.supervisor
}

// AutomationService 返回初始化完成后的自动化计划管理服务；未配置持久化仓储时可能为 nil。
func (r *Runtime) AutomationService() *automation.Service {
	return r.automationSvc
}

// ArtifactService 返回初始化完成后的产物子系统领域服务；未配置持久化仓储时可能为 nil。
func (r *Runtime) ArtifactService() *artifact.Service {
	return r.artifactSvc
}

// AutomationWebhookAddr 返回独立通用 Webhook 监听器当前实际绑定地址；未开启或临时边车模式返回空串。
func (r *Runtime) AutomationWebhookAddr() string {
	if r == nil || r.webhookCtrl == nil {
		return ""
	}
	return r.webhookCtrl.Addr()
}

// Shutdown 幂等触发底层应用的优雅停机并通知后台守卫协程退出。
// 若底层 `bamboo-base` 应用尚未创建则直接返回 nil。
func (r *Runtime) Shutdown() error {
	r.guardOnce.Do(func() { close(r.stopGuard) })
	r.mu.RLock()
	a := r.app
	r.mu.RUnlock()
	if a == nil {
		return nil
	}
	if err := a.Shutdown(); err != nil {
		return err
	}
	return nil
}

// Run 按序执行 VerdorDaemon 的完整生命周期：获取主机锁（非 Ephemeral 模式）、加载主机身份与配置、
// 校验 UDS 路径、构建核心子系统与插件图并阻塞运行直至 ctx 取消、调用 [Runtime.Shutdown] 或收到进程退出信号。
// 返回前自动释放持有的主机锁并确保清理自身发布的端点文件。
func (r *Runtime) Run(ctx context.Context) (runErr error) {
	paths := r.deps.Config.Paths()

	// 1. 主机排他锁获取与节点身份加载；--ephemeral 模式严格跳过 daemon.lock 与 endpoint.json。
	if !r.deps.Ephemeral {
		lock, err := AcquireHostLockWithWait(ctx, paths.LockFile, r.deps.WaitLockTimeout)
		if err != nil {
			return err
		}
		if runtime.GOOS == "windows" {
			CleanupStaleOldBinaries("")
		}
		r.mu.Lock()
		r.hostLock = lock
		r.mu.Unlock()
		defer func() {
			r.mu.Lock()
			hl := r.hostLock
			r.hostLock = nil
			r.mu.Unlock()
			if hl != nil {
				_ = hl.Release()
			}
		}()
		// 不能放在 storage.Open：检查工具、第二个启动进程和临时节点均不拥有这些在途命令。
		if recovery, ok := r.deps.Store.(interface{ RecoverInterruptedDeliveries(context.Context) error }); ok {
			if err := recovery.RecoverInterruptedDeliveries(ctx); err != nil {
				return fmt.Errorf("app: recover interrupted deliveries: %w", err)
			}
		}
		// 同样严格限制在持有常驻排他 HostLock 且非 --ephemeral 时收敛上代遗留活跃后台任务（design/0081）。
		if bgRepo, ok := r.deps.Store.(contracts.BackgroundTaskRepository); ok && bgRepo != nil {
			reconciled, recErr := bgRepo.ReconcileStaleTasksOnStartup(ctx, r.daemonEpoch)
			if recErr != nil {
				return fmt.Errorf("app: reconcile stale background tasks: %w", recErr)
			}
			if reconciled > 0 {
				slog.Info("reconciled stale background tasks on startup",
					"daemon_epoch", r.daemonEpoch,
					"reconciled_count", reconciled,
				)
			}
		}
	}

	ident, err := r.deps.Config.Identity(ctx)
	if err != nil {
		return fmt.Errorf("app: load host identity: %w", err)
	}
	if ident != nil {
		r.daemonID = ident.DaemonID
		if ident.Hostname != "" {
			r.hostname = ident.Hostname
		}
	}

	settings, err := r.deps.Config.Settings(ctx)
	if err != nil {
		return fmt.Errorf("app: load settings: %w", err)
	}
	authCfg, _ := r.deps.Config.Auth(ctx)

	// 早期初始化全链路网络代理中枢并冻结初始环境变量快照，在优雅停机时回收 LocalProxyBridge（design/0089）。
	netproxy.CaptureInitialProxyEnv()
	var initProxyCfg *contracts.NetworkProxyConfig
	var initProxyAuth *contracts.ProxyAuthConfig
	if settings != nil {
		initProxyCfg = settings.NetworkProxy
	}
	if authCfg != nil {
		initProxyAuth = authCfg.Proxy
	}
	r.proxyMgr = netproxy.NewManager(ctx, initProxyCfg, initProxyAuth)
	defer func() {
		_ = r.proxyMgr.Close()
	}()
	updater.SetNetworkProxy(r.proxyMgr)
	config.SetDefaultProviderProbeProxy(r.proxyMgr)
	if wsProxySetter, ok := r.deps.Workspace.(interface{ SetNetworkProxy(*netproxy.Manager) }); ok {
		wsProxySetter.SetNetworkProxy(r.proxyMgr)
	}

	// 解析并严格校验目标 UDS 套接字路径字节上限。
	sockPath := r.deps.SocketPath
	if !r.deps.Ephemeral {
		if sockPath == "" && settings != nil && settings.SocketPath != "" {
			sockPath = settings.SocketPath
		}
		if sockPath == "" {
			sockPath = paths.DefaultSocketPath
		}
	}
	if err := transport.ValidateLocalEndpointPath(sockPath); err != nil {
		return err
	}
	r.mu.Lock()
	r.socketPath = sockPath
	r.mu.Unlock()

	// 2. 构建核心运行时子系统。
	stateDir := paths.StateDir
	if r.deps.Ephemeral {
		// 临时边车模式将受管进程追踪严格隔离在内存中，绝不改写常驻 stateDir。
		stateDir = ""
	}
	sup := r.deps.Supervisor
	if sup == nil {
		sup, err = supervisor.NewProcessSupervisor(stateDir, r.daemonEpoch)
		if err != nil {
			return err
		}
	}
	r.supervisor = sup

	r.noticeBus = daemon.NewNoticeBus(r.daemonEpoch, r.deps.HeartbeatInterval)
	r.callbackBus = daemon.NewCallbackBus(r.daemonEpoch, r.deps.HeartbeatInterval)
	var editDiffPool atomic.Pointer[daemon.DaemonCorePool]
	if workspace, ok := r.deps.Workspace.(interface {
		SetNoticePublisher(func(*corev1.WorkspaceFsChangedNotice))
		io.Closer
	}); ok {
		workspace.SetNoticePublisher(func(notice *corev1.WorkspaceFsChangedNotice) {
			r.noticeBus.PublishWorkspaceFsChanged(notice)
			if notice == nil {
				return
			}
			pool := editDiffPool.Load()
			if pool == nil {
				return
			}
			if notice.GetGitChanged() {
				pool.ScheduleEditDiffReconcileRepo(notice.GetWorkspaceRoot(), 250*time.Millisecond)
			} else if len(notice.GetChangedDirs()) > 0 && pool.HasActiveEditDiffRepo(notice.GetWorkspaceRoot()) {
				pool.ScheduleEditDiffReconcileRepo(notice.GetWorkspaceRoot(), 180*time.Millisecond)
			}
		})
		defer func() {
			if err := workspace.Close(); err != nil {
				runErr = errors.Join(runErr, fmt.Errorf("app: close workspace watches: %w", err))
			}
		}()
	}
	if wsDiff, ok := r.deps.Workspace.(interface {
		SetDiffCallbackPublisher(func(string) bool, func(*corev1.WorkspaceDiffChangedCallback))
	}); ok {
		wsDiff.SetDiffCallbackPublisher(
			r.callbackBus.HasWorkspaceDiffSubscribers,
			func(cb *corev1.WorkspaceDiffChangedCallback) {
				if cb == nil {
					return
				}
				r.callbackBus.PublishWorkspaceDiffChanged(cb.GetWorkspaceRoot(), 0, cb)
			},
		)
	}

	bg := r.deps.Background
	if bg == nil {
		bg = background.NewBackgroundManager(background.ManagerConfig{
			Supervisor:        sup,
			Workspace:         r.deps.Workspace,
			NoticePublisher:   r.noticeBus,
			DaemonEpoch:       r.daemonEpoch,
			HomeDir:           paths.HomeDir,
			HeartbeatInterval: r.deps.HeartbeatInterval,
			NetworkProxy:      r.proxyMgr,
		})
	} else {
		bg.SetNetworkProxy(r.proxyMgr)
	}
	r.background = bg

	projectMgr := r.deps.Projects
	if projectMgr == nil && r.deps.Store != nil {
		projectMgr = project.NewManager(r.deps.Store, paths, r.deps.Workspace, project.WithNetworkProxy(r.proxyMgr))
	} else if pmSetter, ok := projectMgr.(interface{ SetNetworkProxy(*netproxy.Manager) }); ok {
		pmSetter.SetNetworkProxy(r.proxyMgr)
	}
	r.projects = projectMgr
	if projectMgr != nil {
		if ws, ok := r.deps.Workspace.(interface {
			SetProjectManager(contracts.ProjectManager)
		}); ok {
			ws.SetProjectManager(projectMgr)
		}
		if issues, checkErr := projectMgr.CheckMountsHealth(ctx, ""); checkErr == nil {
			for _, issue := range issues {
				r.noticeBus.PublishProjectTopologyChanged(
					issue.ProjectID,
					contracts.MountStatusMissing,
					issue.MountID,
					issue.MountAlias,
					issue.TargetPath,
					"",
					"",
				)
			}
		}
	}

	effectiveHome := strings.TrimSpace(paths.HomeDir)
	if effectiveHome == "" {
		effectiveHome, _ = os.UserHomeDir()
	}
	overrideStore, _ := r.deps.Store.(contracts.ExternalDiscoveryOverrideStore)
	resolveMarketplaceSettings := func(c context.Context) contracts.ResolvedMarketplaceSettings {
		if r.deps.Config == nil {
			return contracts.ResolveMarketplaceSettings(nil)
		}
		cfg, sErr := r.deps.Config.Settings(c)
		if sErr != nil || cfg == nil {
			return contracts.ResolveMarketplaceSettings(nil)
		}
		return contracts.ResolveMarketplaceSettings(cfg.Plugins)
	}

	r.skills = r.deps.Skills
	if r.skills == nil {
		skillsReg := skills.NewRegistry(skills.Options{
			DaemonDir: paths.DaemonDir,
			HomeDir:   effectiveHome,
			MountProvider: func(c context.Context, projectID string) ([]skills.MountSource, error) {
				if projectMgr == nil || projectID == "" {
					return nil, nil
				}
				details, pErr := projectMgr.GetProject(c, projectID)
				if pErr != nil {
					return nil, pErr
				}
				if details == nil {
					return nil, nil
				}
				sources := make([]skills.MountSource, 0, len(details.Mounts))
				for _, m := range details.Mounts {
					if m == nil {
						continue
					}
					// 安全防线（design/0105 §2.1）：跳过远端未授信 temp_clone 挂载，阻止自动注入 .agents/skills。
					if m.IsTempClone() {
						continue
					}
					rootPath := m.ActiveTargetPath
					if rootPath == "" {
						rootPath = m.OriginRootPath
					}
					sources = append(sources, skills.MountSource{
						RepoID:     m.RepoID,
						MountAlias: m.MountAlias,
						RootPath:   rootPath,
						Status:     m.Status,
					})
				}
				return sources, nil
			},
			PluginProvider: func(c context.Context) ([]skills.PluginSkillSource, error) {
				r.mu.RLock()
				broker := r.pluginBroker
				r.mu.RUnlock()
				if broker == nil {
					return nil, nil
				}
				dirs := broker.ListEnabledSkillDirs(c)
				out := make([]skills.PluginSkillSource, 0, len(dirs))
				for _, d := range dirs {
					out = append(out, skills.PluginSkillSource{
						PluginID:         d.PluginID,
						SkillsDir:        d.SkillsDir,
						MarketID:         d.MarketID,
						OriginEcosystem:  d.OriginEcosystem,
						OriginScope:      d.OriginScope,
						ReadonlyExternal: d.ReadonlyExternal,
						IsBuiltin:        d.IsBuiltin,
						HasAITools:       d.HasAITools,
					})
				}
				return out, nil
			},
		})
		skillsReg.SetMarketplaceSettingsProvider(resolveMarketplaceSettings)
		skillsReg.SetExternalOverrideStore(overrideStore)
		skillsReg.SetWorkspacePluginSkillProvider(func(c context.Context, workspaceRoot string) ([]skills.PluginSkillSource, error) {
			r.mu.RLock()
			broker := r.pluginBroker
			r.mu.RUnlock()
			if broker == nil {
				return nil, nil
			}
			dirs := broker.ListEnabledSkillDirsForWorkspace(c, workspaceRoot)
			out := make([]skills.PluginSkillSource, 0, len(dirs))
			for _, d := range dirs {
				out = append(out, skills.PluginSkillSource{
					PluginID:         d.PluginID,
					SkillsDir:        d.SkillsDir,
					MarketID:         d.MarketID,
					OriginEcosystem:  d.OriginEcosystem,
					OriginScope:      d.OriginScope,
					ReadonlyExternal: d.ReadonlyExternal,
					IsBuiltin:        d.IsBuiltin,
					HasAITools:       d.HasAITools,
				})
			}
			return out, nil
		})
		r.skills = skillsReg
	}
	r.mcpBridge = r.deps.MCPBridge

	var poolOpts []daemon.PoolOption
	if projectMgr != nil {
		poolOpts = append(poolOpts, daemon.WithProjectManager(projectMgr))
		if concreteMgr, ok := projectMgr.(*project.Manager); ok && r.deps.Store != nil {
			poolOpts = append(poolOpts, daemon.WithScopeArbiter(project.NewScopeArbiter(concreteMgr, r.deps.Store)))
		}
	}
	if r.skills != nil {
		poolOpts = append(poolOpts, daemon.WithSkillRegistry(r.skills))
	}
	if r.mcpBridge != nil {
		poolOpts = append(poolOpts, daemon.WithMCPBridge(r.mcpBridge))
	}
	if r.deps.ShimBinaryPath != "" {
		poolOpts = append(poolOpts, daemon.WithShimBinaryPath(r.deps.ShimBinaryPath))
	}
	platformRunner := platformai.NewRunner(r.deps.Config).WithNetworkProxy(r.proxyMgr)
	if mgr, ok := projectMgr.(*project.Manager); ok {
		mgr.SetRepoAssistance(ctx, platformRunner, r.noticeBus.PublishRepoDescription)
		mgr.SetRepoLibraryNotifier(ctx, r.noticeBus.PublishRepoLibraryChanged)
	}
	poolOpts = append(poolOpts,
		daemon.WithTitleSuggester(platformRunner),
		daemon.WithSessionRecap(platformRunner),
		daemon.WithAutoTagger(platformRunner),
		daemon.WithRepoRenameProposals(platformRunner),
		daemon.WithContinuationSummarizer(platformRunner),
	)

	// 装配实时订阅配额与本地消耗台账管理器（design/0056）：启动加载脱敏缓存并接入活跃会话旁路回写与 NoticeBus 阈值通知。
	var usageStore contracts.UsageStore
	if us, ok := r.deps.Store.(contracts.UsageStore); ok {
		usageStore = us
	}
	usageMgr := usage.NewQuotaManager(usage.ManagerDeps{
		Store: usageStore,
		ListHarnesses: func(c context.Context) []*corev1.HarnessInfo {
			if r.deps.Harnesses == nil {
				return nil
			}
			list, lErr := r.deps.Harnesses.ListHarnesses(c, false)
			if lErr != nil {
				return nil
			}
			return list
		},
		ProbeProvider: func(c context.Context, providerID string) (*corev1.ProviderQuotaSnapshot, error) {
			if prober, ok := r.deps.Harnesses.(interface {
				ProbeQuota(context.Context, string) (*corev1.ProviderQuotaSnapshot, error)
			}); ok && prober != nil {
				return prober.ProbeQuota(c, providerID)
			}
			return nil, contracts.ErrQuotaUnsupported
		},
		ProbeAccount: func(c context.Context, providerID, accountID string) (*corev1.ProviderQuotaSnapshot, error) {
			if prober, ok := r.deps.Harnesses.(interface {
				ProbeAccountQuota(context.Context, string, string) (*corev1.ProviderQuotaSnapshot, error)
			}); ok && prober != nil {
				return prober.ProbeAccountQuota(c, providerID, accountID)
			}
			return nil, contracts.ErrQuotaUnsupported
		},
		IsBambooConfigured: func(c context.Context) bool {
			if r.deps.Config == nil {
				return false
			}
			auth, aErr := r.deps.Config.Auth(c)
			return aErr == nil && auth != nil && len(auth.ModelsProvider) > 0
		},
		OnThreshold: func(ev contracts.QuotaThresholdEvent) {
			if r.noticeBus != nil {
				r.noticeBus.PublishQuotaThreshold(ev)
			}
		},
	})
	_ = usageMgr.LoadCache(ctx)
	poolOpts = append(poolOpts, daemon.WithQuotaObserver(usageMgr))
	var purgeWorker contracts.ExternalPurgeRunner
	if r.deps.Store != nil {
		if purger, ok := r.deps.Harnesses.(contracts.HarnessStoragePurger); ok && purger != nil {
			purgeWorker = harness.NewExternalPurgeWorker(r.deps.Store, purger)
		}
	}
	var mountsResolver workspace.ProjectMountsResolver
	if r.deps.Store != nil {
		mountsResolver = func(c context.Context, projectID string) ([]*contracts.ProjectMountRecord, error) {
			return r.deps.Store.ListProjectMounts(c, projectID, false)
		}
	}
	wsCheckpointer := workspace.NewCheckpointManager(workspace.CheckpointManagerOptions{
		DaemonDir:      paths.DaemonDir,
		MountsResolver: mountsResolver,
		OnRestored: func(restoredPaths []string) {
			if notifier, ok := r.deps.Workspace.(interface{ NotifyExternalGitChange(paths ...string) }); ok {
				notifier.NotifyExternalGitChange(restoredPaths...)
			}
		},
	})
	modelCatalog := r.deps.ModelCatalog
	if modelCatalog == nil {
		modelCatalog = modelcatalog.New(modelcatalog.Options{
			StateDir:         paths.StateDir,
			DisableAutoFetch: r.deps.DisableModelCatalogFetch,
			NetworkProxy:     r.proxyMgr,
		})
		defer modelCatalog.Close()
	} else {
		modelCatalog.SetNetworkProxy(r.proxyMgr)
	}
	if !r.deps.DisableModelCatalogFetch {
		modelCatalog.EnsureFreshAsync(ctx)
	}
	var (
		nativeModelCtxLookup atomic.Pointer[modelcatalog.NativeContextLookupFunc]
		unmatchedModelObs    atomic.Pointer[modelcatalog.UnmatchedQueryObserver]
	)
	r.corePool = daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:        r.deps.Store,
		Config:       r.deps.Config,
		ModelCatalog: modelCatalog,
		LookupNativeModelContext: func(scopeProviderID, accountID, modelID string) (uint64, string) {
			if fn := nativeModelCtxLookup.Load(); fn != nil && *fn != nil {
				return (*fn)(scopeProviderID, accountID, modelID)
			}
			return 0, ""
		},
		OnUnmatchedModel: func(scopeProviderID, accountID, modelID string) {
			if fn := unmatchedModelObs.Load(); fn != nil && *fn != nil {
				(*fn)(scopeProviderID, accountID, modelID)
			}
		},
		Workspace:             r.deps.Workspace,
		WorkspaceCheckpointer: wsCheckpointer,
		Harnesses:             r.deps.Harnesses,
		RollbackFactory:       harness.NewRollbackCoordinatorFactory(),
		ExternalPurgeWorker:   purgeWorker,
		Background:            bg,
		BackgroundSink:        bg,
		NoticeBus:             r.noticeBus,
		CallbackBus:           r.callbackBus,
		DaemonEpoch:           r.daemonEpoch,
		HeartbeatInterval:     r.deps.HeartbeatInterval,
		SkipStartupRecovery:   r.deps.Ephemeral,
		SubscriberBufSize:     r.deps.SubscriberBufSize,
	}, poolOpts...)
	editDiffPool.Store(r.corePool)
	if tcm, ok := projectMgr.(contracts.TempCloneAndWorktreeManager); ok && r.corePool != nil {
		// 装配临时克隆句柄释放屏障与零启发式 Worktree 动态发现桥接器，并纳入优雅停机（design/0105）。
		tcm.SetMountHandleReleaseHook(r.corePool.ReleaseProjectMountHandles)
		wtBridge, wtErr := daemon.NewWorktreeDiscoveryBridge(r.corePool)
		if wtErr != nil {
			slog.Warn("app: initialize worktree discovery bridge failed", "error", wtErr)
		} else {
			r.worktreeBridge = wtBridge
			r.corePool.SetWorktreeDiscoveryBridge(wtBridge)
			tcm.SetWorktreeInFlightSuppressor(wtBridge.SuppressGitCommonDir)
			if syncErr := wtBridge.Sync(ctx); syncErr != nil {
				slog.Warn("app: initial worktree discovery sync failed", "error", syncErr)
			}
			defer func() {
				_ = wtBridge.Close()
			}()
		}
	}
	if wsMut, ok := r.deps.Workspace.(interface {
		SetLocalMutationHook(func(string))
	}); ok {
		wsMut.SetLocalMutationHook(func(repoRoot string) {
			if pool := editDiffPool.Load(); pool != nil {
				pool.ScheduleEditDiffReconcileRepo(repoRoot, 0)
			}
		})
	}
	r.mcpToolAdapter = daemon.NewDaemonMCPToolAdapter(r.corePool)
	if reg, ok := r.deps.Harnesses.(*harness.Registry); ok && reg != nil {
		if drv, ok := reg.DriverByProviderID("bamboo"); ok {
			if bDrv, ok := drv.(*bamboo.Driver); ok && bDrv != nil {
				bDrv.WithHistoryStore(r.deps.Store).WithPlatformRunner(platformRunner).WithModelCatalog(modelCatalog).WithNetworkProxy(r.proxyMgr)
			}
		}
		external.ApplyRegistryNetworkProxy(reg, r.proxyMgr)
		reg.SetAuthTerminalRunner(bg)
		reg.SetManagedTerminalRunner(bg)
		reg.SetAuthProvider(external.NewACPAuthCoordinator(external.ACPAuthCoordinatorOptions{
			Registry:     reg,
			Config:       r.deps.Config,
			Supervisor:   r.supervisor,
			AuthTerminal: bg,
			NetworkProxy: r.proxyMgr,
		}))
		reg.SetInstallerProvider(external.NewACPManagedInstaller(external.ACPManagedInstallerOptions{
			Registry:     reg,
			Config:       r.deps.Config,
			DaemonDir:    paths.DaemonDir,
			NetworkProxy: r.proxyMgr,
			HasActiveTurnForProvider: func(providerID string) bool {
				return r.corePool != nil && r.corePool.HasActiveTurnForProvider(providerID)
			},
		}))
	}

	wsServer := r.deps.WorkspaceServer
	if wsServer == nil {
		wsServer = daemon.NewWorkspaceServer(r.deps.Workspace, r.corePool).
			WithCommitAssist(platformRunner)
	}
	if r.hubCtrl == nil {
		r.hubCtrl = newHubRelayController(r.deps.Config, r.deps.Ephemeral)
	}
	r.hubCtrl.SetNetworkProxy(r.proxyMgr)
	if r.directCtrl == nil {
		r.directCtrl = newDirectTLSController(directTLSControllerConfig{
			Config:    r.deps.Config,
			DaemonID:  r.daemonID,
			Ephemeral: r.deps.Ephemeral,
			NoticeBus: r.noticeBus,
			HubCtrl:   r.hubCtrl,
			OnListen: func(addr string) {
				r.mu.Lock()
				r.directAddr = addr
				r.mu.Unlock()
			},
		})
	}
	r.hubCtrl.SetDirectMetaProvider(r.directCtrl.SignedMetadata)
	r.hubCtrl.SetOnHubStateChanged(r.directCtrl.NotifyHubStateChanged)
	browserMgr := browser.NewManager(browser.ManagerOptions{
		ConfigManager: r.deps.Config,
	})
	browserHub := browser.NewClientBridgeHub(browser.BridgeHubOptions{
		ConfigManager: r.deps.Config,
		PublishNotice: func(payload any) {
			if r.noticeBus != nil {
				r.noticeBus.Publish(payload)
			}
		},
		OnTemporaryReleaseCompleted: func(sessionID, tabID, displayHost, title, reason string) {
			if r.corePool != nil {
				r.corePool.ResumeSessionAfterBrowserTempRelease(context.Background(), sessionID, tabID, displayHost, title, reason)
			}
		},
	})
	computerHub := computer.NewBridgeHub(computer.BridgeHubOptions{
		ConfigManager: r.deps.Config,
		PublishNotice: func(payload any) {
			if r.noticeBus != nil {
				r.noticeBus.Publish(payload)
			}
		},
		OnAllowedAppsChanged: func() {
			if r.noticeBus != nil {
				r.noticeBus.PublishConfigChanged("settings", uint64(time.Now().UnixMilli()))
			}
		},
		TurnStarter: &appComputerTurnStarter{pool: r.corePool},
	})
	r.mu.Lock()
	r.browserMgr = browserMgr
	r.browserHub = browserHub
	r.computerHub = computerHub
	r.mu.Unlock()
	if r.corePool != nil {
		r.corePool.SetBrowserBackend(browserHub)
		r.corePool.SetComputerBackend(computerHub)
	}
	if artRepo, okArt := r.deps.Store.(contracts.ArtifactRepository); okArt && artRepo != nil {
		if cmtRepo, okCmt := r.deps.Store.(contracts.CommentRepository); okCmt && cmtRepo != nil {
			var casDir string
			if r.deps.Ephemeral {
				tmpArtDir, tmpErr := os.MkdirTemp("", "verdor-ephemeral-artifacts-*")
				if tmpErr != nil {
					return fmt.Errorf("app: create ephemeral artifacts dir: %w", tmpErr)
				}
				_ = os.Chmod(tmpArtDir, 0o700)
				defer func() { _ = os.RemoveAll(tmpArtDir) }()
				casDir = tmpArtDir
			} else {
				casDir = strings.TrimSpace(paths.ArtifactsDir)
				if casDir == "" && strings.TrimSpace(paths.DaemonDir) != "" {
					casDir = filepath.Join(paths.DaemonDir, "artifacts")
				}
			}
			casStore, casErr := artifact.NewCASStore(casDir)
			if casErr != nil {
				return fmt.Errorf("app: initialize artifact cas store: %w", casErr)
			}
			artSvc, artErr := artifact.NewService(artifact.Config{
				DaemonID:        r.daemonID,
				ArtifactRepo:    artRepo,
				CommentRepo:     cmtRepo,
				BlobStore:       casStore,
				TypeRegistry:    &appArtifactTypeRegistry{rt: r},
				SessionResolver: r.corePool,
				NoticePublisher: r.noticeBus.PublishArtifactChanged,
				WorkspaceSyncer: r.syncLinkedArtifactWorkspaceFile,
			})
			if artErr != nil {
				return fmt.Errorf("app: initialize artifact service: %w", artErr)
			}
			r.artifactSvc = artSvc
			artTools, tErr := mcpbridge.NewArtifactToolProvider(mcpbridge.ArtifactToolProviderOptions{
				Service:  artSvc,
				Resolver: r.corePool,
			})
			if tErr != nil {
				return fmt.Errorf("app: initialize artifact mcp tools: %w", tErr)
			}
			r.artifactTools = artTools
			if r.corePool != nil {
				r.corePool.SetArtifactTurnLockObserver(artSvc)
				r.corePool.SetArtifactTools(artTools)
			}
		}
	}
	if autoRepo, ok := r.deps.Store.(contracts.AutomationRepository); ok && autoRepo != nil {
		autoCfgReader := func() *contracts.AutomationConfig {
			cfg, sErr := r.deps.Config.Settings(context.Background())
			if sErr != nil || cfg == nil {
				return nil
			}
			return cfg.Automation
		}
		autoSvc, autoErr := automation.NewService(automation.ServiceOptions{
			Repo:              autoRepo,
			ConfigReader:      autoCfgReader,
			SecretStore:       automation.NewSecretStore(paths.DaemonDir),
			SessionHost:       &appAutomationSessionHost{pool: r.corePool},
			ProjectAuthorizer: &appAutomationProjectAuthorizer{projects: projectMgr, workspace: r.deps.Workspace},
			Publish: func(n *corev1.AutomationChangedNotice) {
				if r.noticeBus != nil {
					r.noticeBus.PublishAutomationChanged(n)
				}
			},
		})
		if autoErr != nil {
			return fmt.Errorf("app: initialize automation service: %w", autoErr)
		}
		r.automationSvc = autoSvc
		gitWatcher, gwErr := automation.NewGitTriggerWatcher(automation.GitTriggerWatcherOptions{
			Repo:   autoRepo,
			Wakeup: autoSvc.Wakeup(),
			ResolveRepoPath: func(c context.Context, repoID string) (string, error) {
				if r.deps.Store == nil {
					return "", contracts.ErrNotFound
				}
				rec, gErr := r.deps.Store.GetRegisteredRepo(c, repoID)
				if gErr != nil {
					return "", gErr
				}
				if rec == nil || strings.TrimSpace(rec.OriginRootPath) == "" {
					return "", contracts.ErrNotFound
				}
				return rec.OriginRootPath, nil
			},
			Publish: func(n *corev1.AutomationChangedNotice) {
				if r.noticeBus != nil {
					r.noticeBus.PublishAutomationChanged(n)
				}
			},
		})
		if gwErr != nil {
			return fmt.Errorf("app: initialize automation git watcher: %w", gwErr)
		}
		autoSvc.SetGitBaselineResolver(gitWatcher.ResolveBaseline)
		r.gitTrigger = gitWatcher

		whHandler, whErr := automation.NewWebhookHandler(automation.WebhookHandlerOptions{
			Repo:         autoRepo,
			Secrets:      autoSvc.Secrets(),
			ConfigReader: autoCfgReader,
			Wakeup:       autoSvc.Wakeup(),
		})
		if whErr != nil {
			return fmt.Errorf("app: initialize automation webhook handler: %w", whErr)
		}
		r.webhookCtrl = transport.NewWebhookServerController(whHandler)
		if r.corePool != nil {
			r.corePool.SetAutomationRepo(autoRepo)
			r.corePool.SetAutomationObserver(autoSvc)
		}
	}

	// 2.5 装配 BackgroundManager 运行时持久化、滚存日志库、路径还原脱敏器、自动化投影与全局通知总线（design/0081）。
	// 统一经 SetRuntimeDeps 一次性注入，彻底补齐 cli_commands.go 预建 bg 缺失 NoticePublisher 等依赖的问题。
	var taskLogStore *background.TaskLogStore
	if r.deps.Ephemeral {
		tmpLogBase, tmpErr := os.MkdirTemp("", "verdor-ephemeral-tasklogs-*")
		if tmpErr != nil {
			slog.Warn("app: create ephemeral task log dir failed", "error", tmpErr)
		} else {
			_ = os.Chmod(tmpLogBase, 0o700)
			defer func() { _ = os.RemoveAll(tmpLogBase) }()
			if ls, lsErr := background.NewTaskLogStore(background.TaskLogStoreOptions{BaseDir: tmpLogBase}); lsErr != nil {
				slog.Warn("app: init ephemeral task log store failed", "error", lsErr)
			} else {
				taskLogStore = ls
			}
		}
	} else {
		logBaseDir := strings.TrimSpace(paths.HostDir)
		if logBaseDir == "" {
			logBaseDir = strings.TrimSpace(paths.StateDir)
		}
		if logBaseDir != "" {
			if ls, lsErr := background.NewTaskLogStore(background.TaskLogStoreOptions{BaseDir: logBaseDir}); lsErr != nil {
				slog.Warn("app: init task log store failed", "base_dir", logBaseDir, "error", lsErr)
			} else {
				taskLogStore = ls
			}
		}
	}
	var bgRepo contracts.BackgroundTaskRepository
	if repo, ok := r.deps.Store.(contracts.BackgroundTaskRepository); ok && repo != nil {
		bgRepo = repo
	}
	var autoProjector contracts.SessionAutomationProjector
	if r.automationSvc != nil {
		autoProjector = r.automationSvc.SessionProjector()
	} else if autoRepo, ok := r.deps.Store.(contracts.AutomationRepository); ok && autoRepo != nil {
		autoProjector = automation.NewSessionProjector(autoRepo)
	}
	r.background.SetRuntimeDeps(background.RuntimeDeps{
		Repo:     bgRepo,
		LogStore: taskLogStore,
		Sanitizer: func(sessionID, raw string) string {
			if r.corePool == nil || raw == "" {
				return raw
			}
			return r.corePool.SanitizeSessionLogText(sessionID, raw)
		},
		ExternalStopper: func(ctx context.Context, sessionID, sourceEngine, externalTaskID string) error {
			if r.corePool == nil {
				return contracts.NewCodedError(
					contracts.ErrPreconditionFailed,
					contracts.ReasonTaskNotDirectlyStoppable,
					"core pool is not initialized",
					nil,
				)
			}
			return r.corePool.StopExternalBackgroundTask(ctx, sessionID, sourceEngine, externalTaskID)
		},
		OnUserStopped: func(ctx context.Context, ev contracts.TaskUserStoppedEvent) {
			if r.corePool == nil {
				return
			}
			r.corePool.NotifyUserStoppedBackgroundTask(ctx, ev)
		},
		QuickShellScopeResolver: r.corePool,
		AutoProjector:           autoProjector,
		NoticePublisher:         r.noticeBus,
		DaemonEpoch:             r.daemonEpoch,
		NetworkProxy:            r.proxyMgr,
	})

	defer func() {
		computerHub.RevokeAll(context.Background(), "daemon_shutdown")
		browserHub.RevokeAll(context.Background(), "daemon_shutdown")
		_ = browserMgr.Close()
	}()

	cfgServer := r.deps.ConfigServer
	if cfgServer == nil {
		handler := config.NewConfigServiceHandler(r.deps.Config, r.deps.Store).
			WithConnectionTester(config.NewProviderConnectionTester(r.proxyMgr)).
			WithHubRelayHook(r.hubCtrl, r.deps.Ephemeral).
			WithPlatformAIHook(platformRunner).
			WithRuntimeMetadata(config.RuntimeLogMetadata{
				DaemonID:      r.daemonID,
				DaemonVersion: r.deps.DaemonVersion,
				DaemonEpoch:   r.daemonEpoch,
			}).
			WithPluginLogsProvider(func(limit int) []config.DiagnosticPluginLog {
				r.mu.RLock()
				broker := r.pluginBroker
				r.mu.RUnlock()
				if broker == nil || broker.CallbackHub() == nil {
					return nil
				}
				raw := broker.CallbackHub().RecentPluginLogs("", limit)
				out := make([]config.DiagnosticPluginLog, 0, len(raw))
				for _, item := range raw {
					out = append(out, config.DiagnosticPluginLog{
						PluginID:    item.PluginID,
						Level:       item.Level,
						Message:     item.Message,
						Fields:      item.Fields,
						TimestampMs: item.TimestampMs,
					})
				}
				return out
			})
		var configNoticeRev atomic.Uint64
		publishConfigChanged := func(scope string) {
			if r.noticeBus != nil {
				r.noticeBus.PublishConfigChanged(scope, configNoticeRev.Add(1))
			}
		}
		if invalidator, ok := r.deps.Harnesses.(interface{ InvalidateKind(corev1.HarnessKind) }); ok {
			handler.WithOnConfigMutated(func() {
				invalidator.InvalidateKind(corev1.HarnessKind_HARNESS_KIND_BAMBOO)
				if r.corePool != nil {
					r.corePool.RefreshBambooSessionsConfigOptions(context.Background())
				}
				publishConfigChanged("settings")
			})
			handler.WithOnHarnessConfigMutated(func(kind corev1.HarnessKind) {
				invalidator.InvalidateKind(kind)
				publishConfigChanged("harness")
				if r.noticeBus != nil {
					r.noticeBus.PublishHarnessCatalogChanged(kind.String(), "config_updated")
				}
			})
		} else if r.corePool != nil {
			handler.WithOnConfigMutated(func() {
				r.corePool.RefreshBambooSessionsConfigOptions(context.Background())
				publishConfigChanged("settings")
			})
		} else {
			handler.WithOnConfigMutated(func() {
				publishConfigChanged("settings")
			})
		}
		if byProvider, ok := r.deps.Harnesses.(interface{ InvalidateProvider(string) }); ok {
			handler.WithOnProviderConfigMutated(func(providerID string) {
				byProvider.InvalidateProvider(providerID)
				publishConfigChanged("provider")
				if r.noticeBus != nil {
					r.noticeBus.PublishHarnessCatalogChanged(providerID, "config_updated")
				}
			})
		}
		handler.SetOnAccountMutated(func(providerID, accountID string) {
			if byAcct, ok := r.deps.Harnesses.(interface{ InvalidateAccount(string, string) }); ok {
				byAcct.InvalidateAccount(providerID, accountID)
			} else if byProvider, ok := r.deps.Harnesses.(interface{ InvalidateProvider(string) }); ok {
				byProvider.InvalidateProvider(providerID)
			}
			usageMgr.RemoveAccount(context.Background(), providerID, accountID)
			publishConfigChanged("provider")
			if r.noticeBus != nil {
				r.noticeBus.PublishHarnessAccountCatalogChanged(providerID, accountID, "account_updated")
			}
		})
		if r.corePool != nil {
			handler.SetActiveAccountTurnChecker(func(_ context.Context, providerID, accountID string) (int, error) {
				return r.corePool.ActiveTurnCountForProviderAccount(providerID, accountID), nil
			})
		}
		if reg, ok := r.deps.Harnesses.(*harness.Registry); ok {
			handler.SetLiveAccountCatalogProvider(reg.BuildLiveAccountSummaries)
		}
		if reg, ok := r.deps.Harnesses.(*harness.Registry); ok {
			handler.WithOnCustomACPChanged(func(providerID string, spec *contracts.CustomACPProviderSpec) {
				pid := contracts.NormalizeProviderID(providerID)
				if pid == "" {
					return
				}
				if spec == nil {
					reg.Unregister(pid)
					publishConfigChanged("harness")
					if r.noticeBus != nil {
						r.noticeBus.PublishHarnessCatalogChanged(pid, "custom_acp_updated")
					}
					return
				}
				slug := strings.TrimPrefix(pid, "custom:")
				customDrv := external.NewCustomACPProfileDriver(slug, *spec, paths.DaemonDir)
				customDrv.SetNetworkProxy(r.proxyMgr)
				reg.Register(customDrv)
				reg.InvalidateProvider(pid)
				publishConfigChanged("harness")
				if r.noticeBus != nil {
					r.noticeBus.PublishHarnessCatalogChanged(pid, "custom_acp_updated")
				}
			})
		}
		cfgServer = handler
	}
	if setter, ok := cfgServer.(interface{ SetModelCatalog(*modelcatalog.Catalog) }); ok {
		setter.SetModelCatalog(modelCatalog)
	}
	if provider, ok := cfgServer.(interface {
		LookupNativeModelContext(scopeProviderID, accountID, modelID string) (uint64, string)
	}); ok {
		var fn modelcatalog.NativeContextLookupFunc = provider.LookupNativeModelContext
		nativeModelCtxLookup.Store(&fn)
	}
	if observer, ok := cfgServer.(interface {
		RecordUnmatchedModel(scopeProviderID, accountID, modelID string)
	}); ok {
		var fn modelcatalog.UnmatchedQueryObserver = observer.RecordUnmatchedModel
		unmatchedModelObs.Store(&fn)
	}
	if setter, ok := cfgServer.(interface {
		SetBrowserSettingsHook(config.BrowserSettingsHook)
	}); ok {
		setter.SetBrowserSettingsHook(browserMgr)
		setter.SetBrowserSettingsHook(browserHub)
	}
	if setter, ok := cfgServer.(interface {
		SetComputerSettingsHook(config.ComputerSettingsHook)
	}); ok {
		setter.SetComputerSettingsHook(computerHub)
	}
	if r.automationSvc != nil {
		if setter, ok := cfgServer.(interface {
			SetAutomationSettingsHook(config.AutomationSettingsHook)
		}); ok {
			setter.SetAutomationSettingsHook(&appAutomationSettingsListener{rt: r})
		}
	}
	if setter, ok := cfgServer.(interface {
		SetConfigChangedScopeHook(func(string, uint64))
	}); ok {
		setter.SetConfigChangedScopeHook(func(scope string, rev uint64) {
			if r.noticeBus != nil {
				r.noticeBus.PublishConfigChanged(scope, rev)
			}
		})
	}
	if setter, ok := cfgServer.(interface {
		SetNetworkProxyManager(*netproxy.Manager)
		AddNetworkProxyHook(func(context.Context))
	}); ok {
		setter.SetNetworkProxyManager(r.proxyMgr)
		setter.AddNetworkProxyHook(func(c context.Context) {
			if r.hubCtrl != nil {
				r.hubCtrl.OnNetworkProxyChanged(c)
			}
			r.mu.RLock()
			extPool := r.externalMCPPool
			r.mu.RUnlock()
			if extPool != nil {
				go func() {
					_ = extPool.OnNetworkProxyChanged(context.Background())
				}()
			}
			if r.corePool != nil {
				r.corePool.OnNetworkProxyChanged(c)
			}
		})
	}
	if r.directCtrl != nil {
		if setter, ok := cfgServer.(interface {
			SetDirectSettingsHook(func(context.Context))
			SetDirectEffectiveListenAddrProvider(func() string)
		}); ok {
			setter.SetDirectSettingsHook(func(c context.Context) {
				if err := r.directCtrl.Reload(c); err != nil {
					slog.Warn("app: hot reload direct TLS controller failed", "error", err)
				}
			})
			setter.SetDirectEffectiveListenAddrProvider(r.directCtrl.EffectiveListenAddr)
		}
	}
	projServer := r.deps.ProjectServer
	if projServer == nil {
		projServer = daemon.NewProjectServer(projectMgr, r.noticeBus, r.corePool)
	}
	pluginServer := r.deps.PluginServer
	if pluginServer == nil {
		pluginSocketDir, sockDirErr := config.EnsurePluginSocketDir(paths)
		if sockDirErr != nil {
			return fmt.Errorf("app: prepare plugin socket dir: %w", sockDirErr)
		}
		marketSources, _ := r.deps.Config.(contracts.MarketSourceManager)
		var toolSlotResolver contracts.ToolCallSlotResolver
		if r.corePool != nil {
			toolSlotResolver = r.corePool.ResolveToolCallIDForExecution
		}
		broker := plugin.NewBroker(plugin.BrokerConfig{
			ConfigManager:         r.deps.Config,
			MarketSources:         marketSources,
			Store:                 r.deps.Store,
			Notices:               r.noticeBus,
			PromptSink:            r.corePool,
			SocketDir:             pluginSocketDir,
			HomeDir:               paths.HomeDir,
			StagingDir:            filepath.Join(paths.StateDir, "plugin-import-staging"),
			HostVersion:           r.deps.DaemonVersion,
			NetworkProxy:          r.proxyMgr,
			GHCLIAuth:             plugin.NewSystemGHCLIAuthProvider(effectiveHome),
			Domains:               r.buildPluginDomainProviders(projectMgr, usageMgr, modelCatalog),
			ToolProgressPublisher: r.callbackBus,
			ToolCallSlotResolver:  toolSlotResolver,
			OnPluginsChanged: func() {
				r.mu.RLock()
				skillsReg := r.skills
				extPool := r.externalMCPPool
				r.mu.RUnlock()
				if skillsReg != nil {
					skillsReg.InvalidateProject("")
				}
				if extPool != nil {
					if cfgs, cErr := r.aggregateExternalMCPConfigs(context.Background()); cErr == nil {
						_ = extPool.RefreshConfigs(context.Background(), cfgs)
					}
				}
			},
		})
		broker.SetMarketplaceSettingsProvider(resolveMarketplaceSettings)
		broker.SetExternalOverrideStore(overrideStore)
		broker.SetHomeDir(effectiveHome)
		for _, spec := range builtinplugins.BuiltinSpecs() {
			var parsedManifest plugin.Manifest
			if err := json.Unmarshal(spec.ManifestRaw, &parsedManifest); err != nil {
				return fmt.Errorf("app: parse builtin plugin %q manifest: %w", spec.ID, err)
			}
			if err := broker.RegisterBuiltin(plugin.BuiltinPluginEntry{
				Manifest:     &parsedManifest,
				ManifestRaw:  spec.ManifestRaw,
				AssetsFS:     spec.AssetsFS,
				Server:       spec.Server,
				OnActivate:   spec.OnActivate,
				OnDeactivate: spec.OnDeactivate,
			}); err != nil {
				return fmt.Errorf("app: register builtin plugin %q: %w", spec.ID, err)
			}
		}
		broker.ActivateEnabledBuiltins(ctx)
		broker.SetExternalHashVerifier(func(c context.Context, workspaceRoot, capabilityKind, originKey string) (string, bool, error) {
			switch strings.ToLower(strings.TrimSpace(capabilityKind)) {
			case contracts.ExternalCapabilityKindMCP:
				extServers, _ := mcpbridge.DiscoverExternalMCPServers(c, mcpbridge.ExternalMCPDiscoveryOptions{
					HomeDir:       effectiveHome,
					WorkspaceRoot: workspaceRoot,
					Settings:      resolveMarketplaceSettings(c),
					OverrideStore: overrideStore,
				})
				for _, srv := range extServers {
					if strings.TrimSpace(srv.OriginKey) == originKey {
						return strings.TrimSpace(srv.SourceSHA256), true, nil
					}
				}
				return "", false, nil
			case contracts.ExternalCapabilityKindSkill:
				if r.skills != nil {
					if recs, dErr := r.skills.Discover(c, workspaceRoot, ""); dErr == nil {
						for _, rec := range recs {
							if strings.TrimSpace(rec.OriginKey) == originKey {
								return strings.TrimSpace(rec.SourceSHA256), true, nil
							}
						}
					}
				}
				return "", false, nil
			default:
				return "", false, nil
			}
		})
		computeLiveMetrics := func(c context.Context, workspaceRoot string, refreshRemote bool) (*corev1.MarketplaceLiveMetrics, []string) {
			resolved := resolveMarketplaceSettings(c)
			metrics := &corev1.MarketplaceLiveMetrics{
				LastScannedUnixMs: time.Now().UnixMilli(),
			}
			if !resolved.PluginsEnabled {
				return metrics, nil
			}
			activePlugins, pendingPlugins, supPlugins := broker.ListExternalPluginSummaryStats(c, workspaceRoot)
			metrics.ActivePlugins = activePlugins
			metrics.PendingApprovals += pendingPlugins
			metrics.SuppressedDuplicates += supPlugins

			var warnings []string
			if srcResp, sErr := broker.ListMarketSources(c, &corev1.ListMarketSourcesRequest{Refresh: refreshRemote}); sErr == nil && srcResp != nil {
				for _, s := range srcResp.GetSources() {
					if s.GetEnabled() {
						metrics.ActiveMarkets++
					}
				}
			}

			if r.skills != nil {
				if recs, dErr := r.skills.Discover(c, workspaceRoot, ""); dErr == nil {
					for _, rec := range recs {
						if rec.Enabled {
							metrics.ActiveSkills++
						} else if rec.DiscoveryApprovalState == contracts.DiscoveryApprovalNeedsApproval {
							metrics.PendingApprovals++
						}
						metrics.SuppressedDuplicates += uint32(len(rec.ShadowedEcosystems))
					}
				}
			}

			seenMcp := make(map[string]struct{})
			if r.deps.Config != nil {
				if baseMcp, mErr := r.deps.Config.ListMcpServers(c); mErr == nil {
					for _, s := range baseMcp {
						name := strings.TrimSpace(s.Name)
						if name == "" {
							continue
						}
						seenMcp[name] = struct{}{}
						if s.Enabled {
							metrics.ActiveMcps++
						}
					}
				}
			}
			for _, pMcp := range broker.ListEnabledMcpServersForWorkspace(c, workspaceRoot) {
				name := strings.TrimSpace(pMcp.Name)
				if name == "" {
					continue
				}
				if _, dup := seenMcp[name]; dup {
					metrics.SuppressedDuplicates++
					continue
				}
				seenMcp[name] = struct{}{}
				if pMcp.Enabled {
					metrics.ActiveMcps++
				}
			}
			extMcp, mcpWarns := mcpbridge.DiscoverExternalMCPServers(c, mcpbridge.ExternalMCPDiscoveryOptions{
				HomeDir:       effectiveHome,
				WorkspaceRoot: workspaceRoot,
				Settings:      resolved,
				OverrideStore: overrideStore,
			})
			warnings = append(warnings, mcpWarns...)
			for _, srv := range extMcp {
				name := strings.TrimSpace(srv.Name)
				if name == "" {
					continue
				}
				metrics.SuppressedDuplicates += uint32(len(srv.ShadowedEcosystems))
				if _, dup := seenMcp[name]; dup {
					metrics.SuppressedDuplicates++
					continue
				}
				seenMcp[name] = struct{}{}
				if srv.Enabled && srv.ApprovalState == contracts.DiscoveryApprovalActive {
					metrics.ActiveMcps++
				} else if srv.ApprovalState == contracts.DiscoveryApprovalNeedsApproval {
					metrics.PendingApprovals++
				}
			}
			return metrics, warnings
		}
		var marketplaceNoticeRev atomic.Uint64
		refreshMarketplaceRuntime := func(c context.Context) {
			broker.SyncBuiltinLifecycles(c)
			r.mu.RLock()
			skillsReg := r.skills
			extPool := r.externalMCPPool
			r.mu.RUnlock()
			if skillsReg != nil {
				skillsReg.InvalidateProject("")
			}
			if extPool != nil {
				if cfgs, cErr := r.aggregateExternalMCPConfigs(c); cErr == nil {
					_ = extPool.RefreshConfigs(c, cfgs)
				}
			}
		}
		broker.SetRescanAggregator(func(c context.Context, workspaceRoot string, refreshRemote bool) (*corev1.MarketplaceLiveMetrics, []string) {
			refreshMarketplaceRuntime(c)
			metrics, warns := computeLiveMetrics(c, workspaceRoot, refreshRemote)
			if r.noticeBus != nil {
				r.noticeBus.PublishConfigChanged("marketplace", marketplaceNoticeRev.Add(1))
			}
			return metrics, warns
		})
		broker.SetOnExternalDecisionChanged(func(c context.Context) {
			refreshMarketplaceRuntime(c)
			if r.noticeBus != nil {
				r.noticeBus.PublishConfigChanged("marketplace", marketplaceNoticeRev.Add(1))
			}
		})
		if mpSetter, ok := cfgServer.(interface {
			AddMarketplaceSettingsHook(func(context.Context))
			SetMarketplaceMetricsProvider(func(context.Context) *corev1.MarketplaceLiveMetrics)
			SetConfigChangedScopeHook(func(string, uint64))
			SetExternalMCPProvider(func(context.Context) []contracts.McpServerConfig)
		}); ok {
			mpSetter.AddMarketplaceSettingsHook(func(c context.Context) {
				refreshMarketplaceRuntime(c)
			})
			mpSetter.SetMarketplaceMetricsProvider(func(c context.Context) *corev1.MarketplaceLiveMetrics {
				m, _ := computeLiveMetrics(c, "", false)
				return m
			})
			mpSetter.SetConfigChangedScopeHook(func(scope string, rev uint64) {
				if r.noticeBus != nil {
					r.noticeBus.PublishConfigChanged(scope, rev)
				}
			})
			mpSetter.SetExternalMCPProvider(func(c context.Context) []contracts.McpServerConfig {
				extMcp, _ := mcpbridge.DiscoverExternalMCPServers(c, mcpbridge.ExternalMCPDiscoveryOptions{
					HomeDir:       effectiveHome,
					Settings:      resolveMarketplaceSettings(c),
					OverrideStore: overrideStore,
				})
				return extMcp
			})
		}
		r.mu.Lock()
		r.pluginBroker = broker
		r.mu.Unlock()
		if r.noticeBus != nil && broker.EventRouter() != nil {
			gitDebouncer := newPluginGitEventDebouncer(broker.EventRouter(), projectMgr, r.deps.Workspace)
			defer gitDebouncer.Close()
			r.noticeBus.SetPublishHook(func(frame *corev1.NoticeFrame) {
				bridgeNoticeFrameToPluginEvents(broker.EventRouter(), frame)
				gitDebouncer.ObserveNoticeFrame(frame)
			})
		}
		r.corePool.SetPluginRuntime(broker)
		if wsImpl, ok := wsServer.(*daemon.WorkspaceServer); ok && wsImpl != nil {
			wsImpl.WithPluginCommitSuggester(broker.SuggestPluginCommitMessage)
		}
		previewSvc := preview.NewService(
			preview.WithPluginResolver(broker),
			preview.WithCookieProvider(browserMgr),
			preview.WithNetworkProxy(r.proxyMgr),
		)
		browserMgr.SetOnCookiesMutated(previewSvc.InvalidateAuthCache)
		pluginServer = daemon.NewPluginServerFull(previewSvc, broker, browserMgr)
	}

	if r.mcpBridge == nil {
		if r.deps.MCPBridgeFactory != nil {
			bridge, bErr := r.deps.MCPBridgeFactory(ctx, r.deps.Config, r.skills, r.mcpToolAdapter)
			if bErr != nil {
				return fmt.Errorf("app: initialize mcp bridge: %w", bErr)
			}
			r.mcpBridge = bridge
		} else {
			bridge, extPool, bErr := r.buildDefaultMCPBridge()
			if bErr != nil {
				return fmt.Errorf("app: build default mcp bridge: %w", bErr)
			}
			r.externalMCPPool = extPool
			r.mcpBridge = bridge
		}
		if r.mcpBridge != nil {
			r.corePool.SetMCPBridge(r.mcpBridge)
		}
	}
	if r.mcpBridge != nil && r.corePool != nil {
		r.mcpBridge.SetToolFilter(r.corePool.MCPToolFilter())
	}
	if r.corePool != nil {
		if suppressorSetter, ok := r.skills.(interface {
			SetSessionSuppressedEcosystemProvider(func(context.Context, string) string)
		}); ok {
			suppressorSetter.SetSessionSuppressedEcosystemProvider(r.corePool.SuppressedEcosystemForSession)
		}
	}
	if issuer, ok := r.mcpBridge.(contracts.MCPTurnTokenIssuer); ok && issuer != nil && computerHub != nil {
		computerHub.SetTokenIssuer(issuer)
	}
	if tokenAuth, ok := r.mcpBridge.(contracts.MCPTokenAuthenticator); ok && tokenAuth != nil && r.corePool != nil {
		r.corePool.SetComputerTokenAuth(tokenAuth)
	}

	// 将实时 MCP 连接池、插件托管 MCP 来源及热重载钩子统一注入 ConfigServiceHandler。
	if mcpSetter, ok := cfgServer.(interface {
		SetMCPRuntimeProvider(func(context.Context) []contracts.McpServerRuntimeSnapshot)
		SetMCPReconnectHandler(func(context.Context, string) (contracts.McpServerRuntimeSnapshot, error))
		SetPluginMCPProvider(func(context.Context) []config.PluginMcpEntry)
		SetMCPRefreshCallback(func(context.Context))
	}); ok {
		mcpSetter.SetMCPRuntimeProvider(func(c context.Context) []contracts.McpServerRuntimeSnapshot {
			r.mu.RLock()
			extPool := r.externalMCPPool
			r.mu.RUnlock()
			if extPool == nil {
				return nil
			}
			return extPool.RuntimeSnapshots(c)
		})
		mcpSetter.SetMCPReconnectHandler(func(c context.Context, name string) (contracts.McpServerRuntimeSnapshot, error) {
			r.mu.RLock()
			extPool := r.externalMCPPool
			r.mu.RUnlock()
			if extPool == nil {
				return contracts.McpServerRuntimeSnapshot{}, contracts.ErrNotFound
			}
			return extPool.ReconnectServer(c, name)
		})
		mcpSetter.SetPluginMCPProvider(func(c context.Context) []config.PluginMcpEntry {
			r.mu.RLock()
			broker := r.pluginBroker
			r.mu.RUnlock()
			if broker == nil {
				return nil
			}
			entries := broker.ListEnabledMcpServerEntries(c)
			out := make([]config.PluginMcpEntry, 0, len(entries))
			for _, e := range entries {
				out = append(out, config.PluginMcpEntry{
					Config:   e.Config,
					PluginID: e.PluginID,
				})
			}
			return out
		})
		mcpSetter.SetMCPRefreshCallback(func(c context.Context) {
			r.mu.RLock()
			extPool := r.externalMCPPool
			r.mu.RUnlock()
			if extPool == nil {
				return
			}
			if cfgs, cErr := r.aggregateExternalMCPConfigs(c); cErr == nil {
				_ = extPool.RefreshConfigs(c, cfgs)
			}
		})
	}

	var artifactFacade contracts.ArtifactServiceFacade
	if r.artifactSvc != nil {
		artifactFacade = r.artifactSvc
	}
	var automationFacade contracts.AutomationService
	if r.automationSvc != nil {
		automationFacade = r.automationSvc
	}

	var harnessSnapProvider contracts.HarnessRuntimeSnapshotProvider
	if prov, ok := r.deps.Harnesses.(contracts.HarnessRuntimeSnapshotProvider); ok {
		harnessSnapProvider = prov
	}
	var extProcProviders []contracts.ExternalProcessSnapshotProvider
	var pluginMCPCounters []contracts.SubsystemGoroutineCounter
	if r.pluginBroker != nil {
		extProcProviders = append(extProcProviders, r.pluginBroker)
		pluginMCPCounters = append(pluginMCPCounters, r.pluginBroker)
	}
	if r.externalMCPPool != nil {
		extProcProviders = append(extProcProviders, r.externalMCPPool)
		pluginMCPCounters = append(pluginMCPCounters, r.externalMCPPool)
	}
	if mcpCounter, ok := r.mcpBridge.(contracts.SubsystemGoroutineCounter); ok && mcpCounter != nil {
		pluginMCPCounters = append(pluginMCPCounters, mcpCounter)
	}
	var watcherCounters []contracts.SubsystemGoroutineCounter
	if r.automationSvc != nil {
		watcherCounters = append(watcherCounters, r.automationSvc)
	}
	if r.gitTrigger != nil {
		watcherCounters = append(watcherCounters, r.gitTrigger)
	}
	if r.worktreeBridge != nil {
		watcherCounters = append(watcherCounters, r.worktreeBridge)
	}
	if wsCounter, ok := r.deps.Workspace.(contracts.SubsystemGoroutineCounter); ok && wsCounter != nil {
		watcherCounters = append(watcherCounters, wsCounter)
	}
	runtimeMonitor := monitor.NewSampler(monitor.SamplerConfig{
		DaemonVersion:        r.deps.DaemonVersion,
		DaemonEpoch:          r.daemonEpoch,
		StartedAt:            time.Now(),
		Supervisor:           r.supervisor,
		Harnesses:            harnessSnapProvider,
		SessionPool:          r.corePool,
		Background:           r.background,
		RunningTaskCounter:   r.background.RunningTaskCount,
		ExternalProcesses:    extProcProviders,
		PluginAndMCPCounters: pluginMCPCounters,
		WatcherCounters:      watcherCounters,
	})

	svcs := transport.Services{
		Node: daemon.NewNodeServer(daemon.NodeServerConfig{
			Config:               r.deps.Config,
			Harnesses:            r.deps.Harnesses,
			NoticeBus:            r.noticeBus,
			OnAuthChanged:        usageMgr.InvalidateProvider,
			OnAccountAuthChanged: usageMgr.InvalidateAccount,
			DaemonID:             r.daemonID,
			DaemonEpoch:          r.daemonEpoch,
			Hostname:             r.hostname,
			HomeDir:              paths.HomeDir,
			DaemonVersion:        r.deps.DaemonVersion,
			Ephemeral:            r.deps.Ephemeral,
			InstallProbe:         r.probeInstallInfo,
			ActiveTurnCounter:    r.corePool.ActiveTurnCount,
			RunningTaskCounter:   r.background.RunningTaskCount,
			RestartFunc:          r.restartSelf,
			UpdateOps:            r.deps.UpdateOps,
			DirectController:     r.directCtrl,
			RuntimeMonitor:       runtimeMonitor,
		}),
		Notice:     daemon.NewNoticeServer(r.noticeBus),
		Callback:   daemon.NewCallbackServer(r.callbackBus),
		Session:    daemon.NewSessionServer(r.corePool),
		Background: r.background,
		Workspace:  wsServer,
		Config:     cfgServer,
		Plugin:     pluginServer,
		Project:    projServer,
		Usage:      daemon.NewUsageServer(usageMgr),
		Browser:    daemon.NewBrowserServer(browserHub),
		Automation: daemon.NewAutomationServer(automationFacade),
		Artifact:   daemon.NewArtifactServer(artifactFacade),
	}
	r.hubCtrl.SetServices(svcs)
	if r.directCtrl != nil {
		r.directCtrl.SetServices(svcs)
	}

	// 3. 装配 bamboo-base/application/v2 生命周期插件图。
	baseApp, err := r.assembleBaseApp(svcs, sockPath, settings, authCfg, paths.EndpointFile)
	if err != nil {
		return err
	}

	// 4. 挂接外部 Context 取消监听及 --ephemeral 父进程退场守卫。
	stopCtxWatch := make(chan struct{})
	defer close(stopCtxWatch)
	if ctx != nil {
		go func() {
			select {
			case <-ctx.Done():
				_ = r.Shutdown()
			case <-stopCtxWatch:
			}
		}()
	}

	if r.deps.Ephemeral {
		go r.watchEphemeralParent()
	}

	stopQuotaAutoRefresh := usageMgr.StartAutoRefresh(ctx, usage.DefaultAutoRefreshInterval)
	defer stopQuotaAutoRefresh()

	// 仅在常驻获排他锁且非 --ephemeral 模式下启动每日过期回收与孤儿 blob GC 协程（design/0071 §2.2）。
	if !r.deps.Ephemeral && r.artifactSvc != nil {
		r.mu.RLock()
		hasHostLock := r.hostLock != nil
		r.mu.RUnlock()
		if hasHostLock {
			baseCtx := ctx
			if baseCtx == nil {
				baseCtx = context.Background()
			}
			gcCtx, gcCancel := context.WithCancel(baseCtx)
			gcDone := make(chan struct{})
			artSvc := r.artifactSvc
			go func() {
				defer close(gcDone)
				ticker := time.NewTicker(24 * time.Hour)
				defer ticker.Stop()
				for {
					select {
					case <-gcCtx.Done():
						return
					case <-r.stopGuard:
						return
					case <-ticker.C:
						resp, gcErr := artSvc.PurgeExpiredArtifacts(gcCtx, &corev1.PurgeExpiredArtifactsRequest{})
						if gcErr != nil {
							if gcCtx.Err() == nil {
								slog.Warn("app: daily artifact gc failed", "error", gcErr)
							}
							continue
						}
						if resp != nil && (resp.GetPurgedArtifacts() > 0 || resp.GetPurgedBlobs() > 0) {
							slog.Info("app: daily artifact gc completed",
								"purged_artifacts", resp.GetPurgedArtifacts(),
								"purged_blobs", resp.GetPurgedBlobs(),
								"reclaimed_bytes", resp.GetReclaimedBytes(),
							)
						}
					}
				}
			}()
			defer func() {
				gcCancel()
				<-gcDone
			}()
		}
	}

	appErr := baseApp.Run()
	r.guardOnce.Do(func() { close(r.stopGuard) })
	if appErr != nil {
		return appErr
	}
	return nil
}

// ==============================
// 私有默认 MCP Bridge 装配与临时边车父进程守卫
// ==============================

func (r *Runtime) probeInstallInfo() daemon.InstallInfo {
	if r.deps.InstallProbe != nil {
		return r.deps.InstallProbe()
	}
	homeDir := r.deps.HomeDir
	verdorHome := r.deps.VerdorHome
	if r.deps.Config != nil {
		paths := r.deps.Config.Paths()
		if homeDir == "" {
			homeDir = paths.HomeDir
		}
		if verdorHome == "" {
			verdorHome = paths.RootDir
		}
	}
	return ProbeInstallInfo(InstallProbeOptions{
		Ephemeral:  r.deps.Ephemeral,
		HomeDir:    homeDir,
		VerdorHome: verdorHome,
	})
}

func (r *Runtime) buildDefaultMCPBridge() (contracts.MCPBridge, *mcpbridge.ExternalMCPPool, error) {
	router := mcpbridge.NewRouter()
	r.mcpRouter = router
	if r.corePool != nil {
		router.SetNativeToolObserver(nativeToolObserverFunc(r.corePool.DispatchNativeToolEvent))
	}

	if r.skills != nil {
		skillProv, err := mcpbridge.NewSkillToolProvider(r.skills, func(c context.Context, sessionID string) (mcpbridge.SessionSkillContext, error) {
			if r.corePool == nil {
				return mcpbridge.SessionSkillContext{}, nil
			}
			projID, wsRoot, _, rErr := r.corePool.ResolveSessionSkillContext(c, sessionID)
			if rErr != nil {
				return mcpbridge.SessionSkillContext{}, rErr
			}
			return mcpbridge.SessionSkillContext{
				ProjectID:     projID,
				WorkspaceRoot: wsRoot,
			}, nil
		})
		if err != nil {
			return nil, nil, err
		}
		if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
			Name:     "skills",
			Provider: skillProv,
			Executor: skillProv,
		}); err != nil {
			return nil, nil, err
		}
		if r.corePool != nil {
			skillProv.SetSuppressedEcosystemLookup(r.corePool.SuppressedEcosystemForSession)
			scopedSkills, ssErr := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
				Router:       router,
				ProviderName: "skills",
				AllowedNames: []string{mcpbridge.ToolNameListSkills, mcpbridge.ToolNameReadSkill},
			})
			if ssErr != nil {
				return nil, nil, ssErr
			}
			r.corePool.SetSkillTools(scopedSkills)
		}
	}

	if r.deps.Store != nil {
		tagProv, err := mcpbridge.NewTagToolProvider(
			r.deps.Store,
			func(c context.Context, sessionID string) (string, error) {
				if r.corePool == nil {
					return "", nil
				}
				return r.corePool.ResolveSessionTagMeta(c, sessionID)
			},
			func(c context.Context, sessionID string) {
				if r.corePool != nil {
					r.corePool.NotifySessionTagsChanged(c, sessionID)
				}
			},
		)
		if err != nil {
			return nil, nil, err
		}
		if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
			Name:     "tags",
			Provider: tagProv,
			Executor: tagProv,
		}); err != nil {
			return nil, nil, err
		}
		if r.mcpToolAdapter != nil {
			r.mcpToolAdapter.SetTagToolRouter(tagProv)
		}
	}

	if r.corePool != nil {
		repoRenameProv, rrErr := mcpbridge.NewRepoRenameToolProvider(
			r.corePool.CanProposeRepoRename,
			r.corePool.ProposeRepoRename,
		)
		if rrErr != nil {
			return nil, nil, rrErr
		}
		if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
			Name:     "repo_rename",
			Provider: repoRenameProv,
			Executor: repoRenameProv,
		}); err != nil {
			return nil, nil, err
		}
		if r.mcpToolAdapter != nil {
			r.mcpToolAdapter.SetRepoRenameToolRouter(repoRenameProv)
		}
	}

	if r.mcpToolAdapter != nil {
		if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
			Name:     "daemon",
			Provider: r.mcpToolAdapter,
			Executor: r.mcpToolAdapter,
		}); err != nil {
			return nil, nil, err
		}
		if r.corePool != nil {
			scopedPlugins, spErr := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
				Router:          router,
				ProviderName:    "daemon",
				AllowedPrefixes: []string{"plugin__"},
			})
			if spErr != nil {
				return nil, nil, spErr
			}
			r.corePool.SetPluginToolRouter(scopedPlugins)
		}
	}

	if r.browserHub != nil {
		browserProv, bErr := mcpbridge.NewBrowserToolProvider(mcpbridge.BrowserToolProviderOptions{
			Backend:       r.browserHub,
			ConfigManager: r.deps.Config,
			Authorizer: func(c context.Context, sessionID, toolName, summary, argsJSON string) (bool, string, error) {
				if r.corePool == nil {
					return false, "approval broker unavailable (fail-closed)", nil
				}
				return r.corePool.AuthorizeBrowserTool(c, sessionID, toolName, summary, argsJSON)
			},
			ResolveBinding: r.browserHub.ResolveBindingForSession,
			VerifyBinding:  r.browserHub.VerifyBindingSnapshot,
			IsYOLOSession: func(c context.Context, sessionID string) bool {
				return r.corePool != nil && r.corePool.IsSessionYOLOPermissionMode(c, sessionID)
			},
			IsAutomationSession: func(c context.Context, sessionID string) bool {
				return r.corePool != nil && r.corePool.IsAutomationOriginatedSession(c, sessionID)
			},
		})
		if bErr != nil {
			return nil, nil, bErr
		}
		if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
			Name:     "browser",
			Prefix:   mcpbridge.BrowserToolPrefix,
			Provider: browserProv,
			Executor: browserProv,
		}); err != nil {
			return nil, nil, err
		}
		if r.corePool != nil {
			scopedBrowser, sbErr := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
				Router:          router,
				ProviderName:    "browser",
				AllowedPrefixes: []string{mcpbridge.BrowserToolPrefix},
				SessionAllow: func(c context.Context, sessionID string) bool {
					return !r.corePool.IsAutomationOriginatedSession(c, sessionID)
				},
			})
			if sbErr != nil {
				return nil, nil, sbErr
			}
			r.corePool.SetBrowserTools(scopedBrowser)
		}
	}

	if r.computerHub != nil {
		computerProv, cErr := mcpbridge.NewComputerToolProvider(mcpbridge.ComputerToolProviderOptions{
			Backend:       r.computerHub,
			ConfigManager: r.deps.Config,
			AllowSessionScopeAccess: func(c context.Context, sessionID string) bool {
				if r.corePool == nil {
					return false
				}
				return r.corePool.AllowSessionScopedComputerTools(c, sessionID)
			},
		})
		if cErr != nil {
			return nil, nil, cErr
		}
		if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
			Name:     "computer",
			Prefix:   mcpbridge.ComputerToolPrefix,
			Provider: computerProv,
			Executor: computerProv,
		}); err != nil {
			return nil, nil, err
		}
		if r.corePool != nil {
			scopedComputer, scErr := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
				Router:          router,
				ProviderName:    "computer",
				AllowedPrefixes: []string{mcpbridge.ComputerToolPrefix},
			})
			if scErr != nil {
				return nil, nil, scErr
			}
			r.corePool.SetComputerTools(scopedComputer)
		}
	}

	if r.artifactTools != nil {
		if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
			Name:     "artifacts",
			Provider: r.artifactTools,
			Executor: r.artifactTools,
		}); err != nil {
			return nil, nil, err
		}
		if r.corePool != nil {
			scopedArtifact, saErr := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
				Router:          router,
				ProviderName:    "artifacts",
				AllowedPrefixes: []string{mcpbridge.ArtifactToolPrefix, mcpbridge.CommentToolPrefix},
			})
			if saErr != nil {
				return nil, nil, saErr
			}
			r.corePool.SetArtifactTools(scopedArtifact)
		}
	}

	if r.automationSvc != nil {
		autoProv, aErr := mcpbridge.NewAutomationToolProvider(mcpbridge.AutomationToolProviderOptions{
			Service: r.automationSvc,
			CanMutate: func(c context.Context, sessionID string) (bool, string) {
				if r.corePool == nil {
					return false, "session pool unavailable"
				}
				return r.corePool.IsTopLevelUserSession(c, sessionID)
			},
			ResolveScope: func(c context.Context, sessionID string) (string, string, bool) {
				if r.corePool == nil {
					return "", "", false
				}
				return r.corePool.ResolveSessionScopeForAutomation(c, sessionID)
			},
			Authorizer: func(c context.Context, sessionID, toolName, summary, argsJSON string) (bool, string, error) {
				if r.corePool == nil {
					return false, "approval broker unavailable (fail-closed)", nil
				}
				return r.corePool.AuthorizeAutomationTool(c, sessionID, toolName, summary, argsJSON)
			},
		})
		if aErr != nil {
			return nil, nil, aErr
		}
		if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
			Name:     "automation",
			Provider: autoProv,
			Executor: autoProv,
		}); err != nil {
			return nil, nil, err
		}
	}

	// 快捷终端只读溯源内置工具（verdor_read_shell_output，支持 nil-safe runner 静态枚举 64 项门禁，design/0104 P0-08）。
	var qsRunner contracts.QuickShellRunner
	if r.background != nil {
		qsRunner = r.background.QuickShellRunner()
	}
	quickShellProv := mcpbridge.NewQuickShellToolProvider(qsRunner)
	if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
		Name:     "quick_shell",
		Provider: quickShellProv,
		Executor: quickShellProv,
	}); err != nil {
		return nil, nil, err
	}
	if r.corePool != nil {
		scopedQuickShell, sqErr := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
			Router:       router,
			ProviderName: "quick_shell",
			AllowedNames: []string{mcpbridge.ToolNameReadShellOutput},
		})
		if sqErr != nil {
			return nil, nil, sqErr
		}
		r.corePool.SetQuickShellTools(scopedQuickShell)
	}

	approvalHook := mcpbridge.ToolApprovalHook(func(c context.Context, req contracts.MCPToolCallRequest, def contracts.MCPToolDefinition) (bool, string, error) {
		if r.corePool == nil {
			return false, "approval broker unavailable", nil
		}
		return r.corePool.AuthorizeExternalMCPTool(c, req, def)
	})
	extPool := mcpbridge.NewExternalMCPPool(mcpbridge.ExternalPoolOptions{
		ConfigProvider: func(c context.Context) ([]contracts.McpServerConfig, error) {
			return r.aggregateExternalMCPConfigs(c)
		},
		// 遵守 ExternalPoolOptions 约定：仅使用池级 ApprovalHook 拦截 CallTool，不设 RequiresApproval=true 以避免与 Router 二次审批重复触发。
		ApprovalHook: approvalHook,
		NetworkProxy: r.proxyMgr,
	})
	if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
		Name:     "external_mcp",
		Prefix:   mcpbridge.ExternalMCPToolPrefix,
		Provider: extPool,
		Executor: extPool,
	}); err != nil {
		_ = extPool.Close(context.Background())
		return nil, nil, err
	}

	shimCmd := r.deps.ShimBinaryPath
	if shimCmd == "" {
		if exe, err := os.Executable(); err == nil {
			shimCmd = exe
		}
	}

	srv, err := mcpbridge.NewServer(mcpbridge.ServerOptions{
		Router:        router,
		ServerName:    contracts.DefaultMCPBridgeServerName,
		ServerVersion: r.deps.DaemonVersion,
		ShimCommand:   shimCmd,
	})
	if err != nil {
		_ = extPool.Close(context.Background())
		return nil, nil, err
	}
	if r.corePool != nil {
		r.corePool.SetComputerTokenAuth(srv)
	}
	return srv, extPool, nil
}

type nativeToolObserverFunc func(contracts.NativeToolEvent)

// OnNativeToolEvent 实现 [contracts.NativeToolObserver]，将原生内置工具执行事件转发至底层观测函数。
func (f nativeToolObserverFunc) OnNativeToolEvent(ev contracts.NativeToolEvent) {
	if f != nil {
		f(ev)
	}
}

type appComputerTurnStarter struct {
	pool *daemon.DaemonCorePool
}

// StartComputerTurn 实现本机 Computer Use 回合启动器契约，将受控顶层回合提交委托给 [daemon.DaemonCorePool.StartComputerTurn]。
func (s *appComputerTurnStarter) StartComputerTurn(ctx context.Context, req computer.ComputerStartTurnInput) (computer.ComputerStartTurnResult, error) {
	if s == nil || s.pool == nil {
		return computer.ComputerStartTurnResult{}, contracts.ErrComputerUnavailable
	}
	res, err := s.pool.StartComputerTurn(ctx, daemon.StartComputerTurnRequest{
		SessionID:         req.SessionID,
		ClientCmdID:       req.ClientCmdID,
		SubmitTurn:        req.SubmitTurn,
		TargetAlias:       req.TargetAlias,
		TargetFingerprint: req.TargetFingerprint,
		OnTurnAllocated:   req.OnTurnAllocated,
	})
	if err != nil {
		return computer.ComputerStartTurnResult{}, err
	}
	return computer.ComputerStartTurnResult{
		TurnID: res.TurnID,
		Seq:    res.Seq,
	}, nil
}

func (r *Runtime) localComputerServer() corev1.ComputerServiceServer {
	r.mu.RLock()
	hub := r.computerHub
	r.mu.RUnlock()
	if hub == nil {
		return nil
	}
	return daemon.NewComputerServer(hub)
}

func (r *Runtime) aggregateExternalMCPConfigs(ctx context.Context) ([]contracts.McpServerConfig, error) {
	var merged []contracts.McpServerConfig
	seen := make(map[string]struct{})
	resolved := contracts.ResolveMarketplaceSettings(nil)
	homeDir := ""
	if r.deps.Config != nil {
		homeDir = strings.TrimSpace(r.deps.Config.Paths().HomeDir)
		if cfg, sErr := r.deps.Config.Settings(ctx); sErr == nil && cfg != nil {
			resolved = contracts.ResolveMarketplaceSettings(cfg.Plugins)
		}
		if !resolved.PluginsEnabled {
			return nil, nil
		}
		base, err := r.deps.Config.ListMcpServers(ctx)
		if err != nil {
			return nil, err
		}
		for _, srv := range base {
			name := strings.TrimSpace(srv.Name)
			if name == "" {
				continue
			}
			seen[name] = struct{}{}
			merged = append(merged, srv)
		}
	}
	if homeDir == "" {
		homeDir, _ = os.UserHomeDir()
	}

	r.mu.RLock()
	broker := r.pluginBroker
	r.mu.RUnlock()
	if broker != nil {
		for _, srv := range broker.ListEnabledMcpServers(ctx) {
			name := strings.TrimSpace(srv.Name)
			if name == "" {
				continue
			}
			if _, exists := seen[name]; exists {
				continue
			}
			seen[name] = struct{}{}
			merged = append(merged, srv)
		}
	}

	overrideStore, _ := r.deps.Store.(contracts.ExternalDiscoveryOverrideStore)
	extServers, _ := mcpbridge.DiscoverExternalMCPServers(ctx, mcpbridge.ExternalMCPDiscoveryOptions{
		HomeDir:       homeDir,
		Settings:      resolved,
		OverrideStore: overrideStore,
	})
	for _, srv := range extServers {
		name := strings.TrimSpace(srv.Name)
		if name == "" || !srv.Enabled || srv.ApprovalState != contracts.DiscoveryApprovalActive {
			continue
		}
		if _, exists := seen[name]; exists {
			continue
		}
		seen[name] = struct{}{}
		merged = append(merged, srv)
	}
	return merged, nil
}

// NewDefaultHarnessProvider 装配 VerdorDaemon 标准执行引擎注册表：
// 包含内生 Bamboo、原生外部专有驱动（Antigravity、Pi、Claude Code `stream-json`、Codex `app-server`）
// 以及 25 款精选原生态 ACP 驱动（Claude Code 与 Codex 严禁进入统一 ACP 池，遵循 design/0046、design/0048 与 design/0049）。
func NewDefaultHarnessProvider(
	cfg contracts.ConfigManager,
	sup *supervisor.ProcessSupervisor,
	bg *background.BackgroundManager,
) (contracts.HarnessProvider, error) {
	daemonDir := ""
	stateDir := ""
	if cfg != nil {
		daemonDir = cfg.Paths().DaemonDir
		stateDir = cfg.Paths().StateDir
	}
	var authTerm contracts.AuthTerminalRunner
	var managedTerm contracts.ManagedTerminalRunner
	if bg != nil {
		authTerm = bg
		managedTerm = bg
	}
	reg := harness.NewRegistry(
		harness.DriverDeps{
			Config:          cfg,
			Supervisor:      sup,
			AuthTerminal:    authTerm,
			ManagedTerminal: managedTerm,
		},
		bamboo.NewDriver(cfg),
		external.NewAntigravityDriverWithPaths(daemonDir, stateDir),
		external.NewPiDriver(),
		harness.NewStrategyDriver(
			corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			"stream-json",
			nil,
			external.NewClaudeCodeDriver(),
		),
		harness.NewStrategyDriver(
			corev1.HarnessKind_HARNESS_KIND_CODEX,
			"app-server",
			nil,
			external.NewCodexDriverWithConfig(cfg),
		),
	)
	external.RegisterCuratedACPDrivers(reg, cfg)
	reg.SetAuthProvider(external.NewACPAuthCoordinator(external.ACPAuthCoordinatorOptions{
		Registry:     reg,
		Config:       cfg,
		Supervisor:   sup,
		AuthTerminal: authTerm,
	}))
	reg.SetInstallerProvider(external.NewACPManagedInstaller(external.ACPManagedInstallerOptions{
		Registry:  reg,
		Config:    cfg,
		DaemonDir: daemonDir,
	}))
	return reg, nil
}

func (r *Runtime) watchEphemeralParent() {
	reader := r.deps.ParentWatchReader
	if reader == nil {
		reader = os.Stdin
	}

	eofCh := make(chan struct{})
	if reader != nil {
		go func() {
			defer close(eofCh)
			buf := make([]byte, 64)
			for {
				_, err := reader.Read(buf)
				if err != nil {
					return
				}
			}
		}()
	}

	initialPPID := os.Getppid()
	var ticker *time.Ticker
	var tickCh <-chan time.Time
	if !r.deps.DisableParentPIDWatch {
		ticker = time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		tickCh = ticker.C
	}

	for {
		select {
		case <-r.stopGuard:
			return
		case <-eofCh:
			_ = r.Shutdown()
			return
		case <-tickCh:
			cur := os.Getppid()
			if cur == 1 || cur != initialPPID {
				_ = r.Shutdown()
				return
			}
		}
	}
}

// syncLinkedArtifactWorkspaceFile 为关联工作区 Markdown 文件的 document 产物提供生产级双向同步写回（P0-7）：
// 严格核验 mountID 确属当前 (projectID, sessionID) 授权挂载，取出 ActiveTargetPath，
// 并以 ExpectedSha256 乐观锁 + ForceOverwrite=false 调用 WorkspaceManager.WriteWorkspaceFile。
func (r *Runtime) syncLinkedArtifactWorkspaceFile(
	ctx context.Context,
	projectID, sessionID, mountID, relativePath, expectedSHA256 string,
	content []byte,
) (string, error) {
	if r == nil || r.deps.Workspace == nil {
		return "", fmt.Errorf("%w: workspace manager is unavailable for linked artifact sync", contracts.ErrPreconditionFailed)
	}
	wantMount := strings.TrimSpace(mountID)
	relPath := strings.TrimSpace(relativePath)
	if wantMount == "" || relPath == "" {
		return "", fmt.Errorf("%w: mount_id and relative_path are required", contracts.ErrInvalidArgument)
	}
	cleanRel, err := artifact.ValidateRelativePath(relPath)
	if err != nil {
		return "", err
	}
	lowerExt := strings.ToLower(filepath.Ext(cleanRel))
	if lowerExt != ".md" && lowerExt != ".markdown" {
		return "", contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonArtifactInvalidPath,
			fmt.Sprintf("linked_relative_path %q must end with .md or .markdown", cleanRel),
			map[string]string{"relative_path": cleanRel},
		)
	}

	targetRoot, err := r.resolveLinkedArtifactMountRoot(ctx, strings.TrimSpace(projectID), strings.TrimSpace(sessionID), wantMount)
	if err != nil {
		return "", err
	}

	expected := strings.TrimSpace(expectedSHA256)
	resp, err := r.deps.Workspace.WriteWorkspaceFile(ctx, targetRoot, cleanRel, string(content), expected, contracts.WriteWorkspaceFileOptions{
		CreateIfMissing: false,
		ForceOverwrite:  false,
	})
	if err != nil && expected == "" && (errors.Is(err, os.ErrNotExist) || errors.Is(err, contracts.ErrNotFound)) {
		resp, err = r.deps.Workspace.WriteWorkspaceFile(ctx, targetRoot, cleanRel, string(content), "", contracts.WriteWorkspaceFileOptions{
			CreateIfMissing: true,
			ForceOverwrite:  false,
		})
	}
	if err != nil {
		return "", err
	}
	if resp.GetConflict() {
		return "", fmt.Errorf("%w: linked workspace file %q changed externally (latest_sha256=%s)",
			contracts.ErrWorkspaceExternalDrift, cleanRel, resp.GetLatestSha256())
	}
	return resp.GetSha256(), nil
}

func (r *Runtime) resolveLinkedArtifactMountRoot(ctx context.Context, projectID, sessionID, wantMount string) (string, error) {
	if sessionID != "" && r.corePool != nil {
		sc, err := r.corePool.ResolveArtifactSessionContext(ctx, sessionID)
		if err != nil || sc == nil {
			return "", fmt.Errorf("%w: unable to resolve authorized mounts for session %q", contracts.ErrPermissionDenied, sessionID)
		}
		if projectID != "" && strings.TrimSpace(sc.ProjectID) != "" && strings.TrimSpace(sc.ProjectID) != projectID {
			return "", fmt.Errorf("%w: session %q does not belong to project %q", contracts.ErrPermissionDenied, sessionID, projectID)
		}
		for _, m := range sc.AuthorizedMounts {
			if m.MountID == wantMount || m.MountAlias == wantMount {
				if root := strings.TrimSpace(m.ActiveTargetPath); root != "" {
					return root, nil
				}
			}
		}
		return "", fmt.Errorf("%w: mount %q is not authorized for session %q", contracts.ErrPermissionDenied, wantMount, sessionID)
	}

	if projectID != "" && r.projects != nil {
		details, err := r.projects.GetProject(ctx, projectID)
		if err != nil || details == nil {
			return "", fmt.Errorf("%w: unable to resolve mounts for project %q", contracts.ErrPermissionDenied, projectID)
		}
		for _, m := range details.Mounts {
			if m == nil || m.Status == contracts.MountStatusDetached || m.Status == contracts.MountStatusMissing {
				continue
			}
			if m.MountID == wantMount || m.MountAlias == wantMount {
				root := strings.TrimSpace(m.ActiveTargetPath)
				if root == "" {
					root = strings.TrimSpace(m.OriginRootPath)
				}
				if root != "" {
					return root, nil
				}
			}
		}
		return "", fmt.Errorf("%w: mount %q is not attached to project %q", contracts.ErrPermissionDenied, wantMount, projectID)
	}

	return "", fmt.Errorf("%w: authorized project_id or session_id is required to sync linked workspace file", contracts.ErrPermissionDenied)
}
