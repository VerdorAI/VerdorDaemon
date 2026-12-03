package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/internal/preview"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/google/uuid"
)

// ==============================
// 导出运行时配置、句柄与生命周期方法
// ==============================

// RuntimeDeps 提供构造 [Runtime] 所需的依赖注入契约集合。
// 所有跨模块协作均通过 `internal/contracts` 接口进行类型约束。
type RuntimeDeps struct {
	Config        contracts.ConfigManager       // 必填，管理本地路径、主机身份、配置与 TLS 证书
	Store         contracts.Store               // 可选（但持久化会话依赖），SQLite 单写入队列存储实例
	Workspace     contracts.WorkspaceManager    // 可选，工作区校验、Git 与技能管理实例
	Projects      contracts.ProjectManager      // 可选，虚拟项目空间与项目库白名单管理器；为 nil 且 Store 非空时自动构造
	Harnesses     contracts.HarnessProvider     // 可选，多 Harness 探测与会话开启提供者
	Supervisor    *supervisor.ProcessSupervisor // 可选，未注入时由 Runtime 按模式自行创建
	Background    *background.BackgroundManager // 可选，未注入时由 Runtime 结合 NoticeBus 创建
	DaemonEpoch   string                        // 可选启动代际标识；为空时自动生成 `epoch_<uuid>`
	DaemonVersion string                        // 对外通告的守护进程版本号；为空时回退为 `"0.1.0-dev"`

	HeartbeatInterval time.Duration // 通知总线与后台任务心跳间隔；零值采用下游默认值
	SubscriberBufSize int           // 会话事件订阅缓冲容量；零值采用下游默认值

	Ephemeral  bool   // 启用 Electron 临时边车隔离模式：跳过锁与端点发布、禁用 Direct TLS 并监听父进程退出
	SocketPath string // 监听的 UDS 绝对路径；在 Ephemeral 模式下必填，否则按配置与默认路径回退

	ParentWatchReader     io.Reader // 在 Ephemeral 模式下覆盖 os.Stdin 作为父进程存活管道读取端
	DisableParentPIDWatch bool      // 是否在 Ephemeral 模式下禁用父进程 PID 变化轮询（多用于测试）

	WorkspaceServer corev1.WorkspaceServiceServer // 可选 WorkspaceService 实现覆盖；为 nil 时使用默认适配器
	ConfigServer    corev1.ConfigServiceServer    // 可选 ConfigService 实现覆盖；为 nil 时使用默认适配器
	PluginServer    corev1.PluginServiceServer    // 可选 PluginService 实现覆盖；为 nil 时自动装配 Broker 与预览服务
	ProjectServer   corev1.ProjectServiceServer   // 可选 ProjectService 实现覆盖；为 nil 时使用默认适配器
}

// Runtime 基于 `bamboo-base/application/v2` 编排 VerdorDaemon 的完整运行态生命周期。
type Runtime struct {
	deps        RuntimeDeps // 冻结的构造依赖配置
	daemonEpoch string      // 本次启动周期的唯一代际标识
	daemonID    string      // 从 ConfigManager 加载的持久节点 ID
	hostname    string      // 节点对外展示主机名
	socketPath  string      // 实际绑定监听的 UDS 路径

	app          *application.App              // 底层 bamboo-base 应用调度器
	supervisor   *supervisor.ProcessSupervisor // 进程组隔离与回收监管器
	background   *background.BackgroundManager // 后台进程与终端任务管理器
	noticeBus    *daemon.NoticeBus             // 全局系统通知事件总线
	projects     contracts.ProjectManager      // 虚拟项目空间与项目库白名单管理器
	corePool     *daemon.DaemonCorePool        // 多会话 Actor 池核心调度器
	pluginBroker *plugin.Broker                // 内置扩展插件经纪人（未覆盖 PluginServer 时初始化）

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
func NewRuntime(deps RuntimeDeps) (*Runtime, error) {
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

// Background 返回初始化完成后的后台任务管理器 [background.BackgroundManager]；在 [Runtime.Run] 初始化前可能为 nil。
func (r *Runtime) Background() *background.BackgroundManager {
	return r.background
}

// Supervisor 返回初始化完成后的进程监管器 [supervisor.ProcessSupervisor]；在 [Runtime.Run] 初始化前可能为 nil。
func (r *Runtime) Supervisor() *supervisor.ProcessSupervisor {
	return r.supervisor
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
		lock, err := AcquireHostLock(paths.LockFile)
		if err != nil {
			return err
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
	if err := transport.ValidateUnixSocketPath(sockPath); err != nil {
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
	if workspace, ok := r.deps.Workspace.(interface {
		SetNoticePublisher(func(*corev1.WorkspaceFsChangedNotice))
		io.Closer
	}); ok {
		workspace.SetNoticePublisher(r.noticeBus.PublishWorkspaceFsChanged)
		defer func() {
			if err := workspace.Close(); err != nil {
				runErr = errors.Join(runErr, fmt.Errorf("app: close workspace watches: %w", err))
			}
		}()
	}

	bg := r.deps.Background
	if bg == nil {
		bg = background.NewBackgroundManager(background.ManagerConfig{
			Supervisor:        sup,
			Workspace:         r.deps.Workspace,
			NoticePublisher:   r.noticeBus,
			DaemonEpoch:       r.daemonEpoch,
			HeartbeatInterval: r.deps.HeartbeatInterval,
		})
	}
	r.background = bg

	projectMgr := r.deps.Projects
	if projectMgr == nil && r.deps.Store != nil {
		projectMgr = project.NewManager(r.deps.Store, paths, r.deps.Workspace)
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

	var poolOpts []daemon.PoolOption
	if projectMgr != nil {
		poolOpts = append(poolOpts, daemon.WithProjectManager(projectMgr))
	}
	r.corePool = daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:             r.deps.Store,
		Config:            r.deps.Config,
		Workspace:         r.deps.Workspace,
		Harnesses:         r.deps.Harnesses,
		Background:        bg,
		NoticeBus:         r.noticeBus,
		DaemonEpoch:       r.daemonEpoch,
		HeartbeatInterval: r.deps.HeartbeatInterval,
		SubscriberBufSize: r.deps.SubscriberBufSize,
	}, poolOpts...)

	wsServer := r.deps.WorkspaceServer
	if wsServer == nil {
		wsServer = daemon.NewWorkspaceServer(r.deps.Workspace, r.corePool)
	}
	cfgServer := r.deps.ConfigServer
	if cfgServer == nil {
		cfgServer = daemon.NewConfigServer(r.deps.Config, r.deps.Store)
	}
	projServer := r.deps.ProjectServer
	if projServer == nil {
		projServer = daemon.NewProjectServer(projectMgr, r.noticeBus, r.corePool)
	}
	pluginServer := r.deps.PluginServer
	if pluginServer == nil {
		broker := plugin.NewBroker(plugin.BrokerConfig{
			ConfigManager: r.deps.Config,
			Store:         r.deps.Store,
			Notices:       r.noticeBus,
			PromptSink:    r.corePool,
			SocketDir:     paths.StateDir,
			HostVersion:   r.deps.DaemonVersion,
		})
		r.pluginBroker = broker
		r.corePool.SetPluginRuntime(broker)
		previewSvc := preview.NewService(preview.WithPluginResolver(broker))
		pluginServer = daemon.NewPluginServerWithRuntime(previewSvc, broker)
	}

	svcs := transport.Services{
		Node: daemon.NewNodeServer(daemon.NodeServerConfig{
			Config:        r.deps.Config,
			Harnesses:     r.deps.Harnesses,
			DaemonID:      r.daemonID,
			DaemonEpoch:   r.daemonEpoch,
			Hostname:      r.hostname,
			DaemonVersion: r.deps.DaemonVersion,
			Ephemeral:     r.deps.Ephemeral,
		}),
		Notice:     daemon.NewNoticeServer(r.noticeBus),
		Session:    daemon.NewSessionServer(r.corePool),
		Background: r.background,
		Workspace:  wsServer,
		Config:     cfgServer,
		Plugin:     pluginServer,
		Project:    projServer,
	}

	// 3. 装配 bamboo-base/application/v2 生命周期插件图。
	baseApp, err := r.assembleBaseApp(svcs, sockPath, settings, paths.EndpointFile)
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

	appErr := baseApp.Run()
	r.guardOnce.Do(func() { close(r.stopGuard) })
	if appErr != nil {
		return appErr
	}
	return nil
}

// ==============================
// 私有临时边车父进程守卫
// ==============================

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
