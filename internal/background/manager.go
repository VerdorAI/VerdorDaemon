package background

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// 后台 PTY 管理的默认尺寸、保活周期与订阅缓冲参数。
const (
	defaultCols              = 120              // 未显式指定时的默认终端列数
	defaultRows              = 36               // 未显式指定时的默认终端行数
	defaultHeartbeatInterval = 25 * time.Second // WatchBackground 流默认心跳周期
	defaultPromoteDelay      = 10 * time.Second // 普通同步 ACP 受管命令的默认 10s 晋升门禁
	subscriberQueueSize      = 256              // 单个订阅者的有界输出帧队列长度
	replayChunkBytes         = 32 * 1024        // 历史字节重放时的单帧最大分片大小（32 KiB）
)

// ==============================
// 导出接口、配置与管理器核心
// ==============================

// NoticePublisher 抽象将后台任务生命周期状态变化推送到全局通知总线的能力。
type NoticePublisher interface {
	// PublishBackgroundTask 向通知总线发布一条后台任务状态通知。
	PublishBackgroundTask(notice *corev1.BackgroundTaskNotice)
}

// ManagerConfig 定义构造 [BackgroundManager] 所需的依赖与运行参数。
type ManagerConfig struct {
	Supervisor        *supervisor.ProcessSupervisor // 进程组监控器，用于登记与级联终止后台 PTY 进程树；为 nil 时退化为单进程管理
	Workspace         contracts.WorkspaceManager    // 工作区管理器，用于校验并解析用户终端的 workspace_root；为 nil 时跳过校验
	NetworkProxy      *netproxy.Manager             // 可选统一网络代理管理器，用于新派生 PTY/命令按作用域注入代理环境变量
	NoticePublisher   NoticePublisher               // 任务状态变更通知发布器；为 nil 时不发布全局通知
	DaemonEpoch       string                        // 当前守护进程启动纪元标识，写入订阅心跳帧与持久化任务记录中
	HomeDir           string                        // 可选宿主机用户主目录覆写，供无项目态用户终端默认工作目录解析（design/0102）
	HeartbeatInterval time.Duration                 // 流订阅心跳发送间隔；小于等于 0 时回退为 25 秒
	RingBufferBytes   int                           // 单个任务输出环形缓冲区容量；小于等于 0 时采用 [DefaultRingBufferBytes]，否则钳位在最小与最大值之间
}

// RuntimeDeps 封装由装配层（internal/app）在启动期注入的持久化、滚存日志、脱敏与自动化投影依赖，
// 严守 internal/background 不反向导入 internal/daemon、internal/storage 或 internal/automation 的分层红线。
type RuntimeDeps struct {
	Repo                    contracts.BackgroundTaskRepository   // SQLite 任务元数据与时间线事件仓储
	LogStore                *TaskLogStore                        // 受 0700/0600 保护的有界滚存日志库
	Sanitizer               contracts.LogTextSanitizer           // 可选虚拟路径还原与附加文本脱敏钩子
	AutoProjector           contracts.SessionAutomationProjector // 会话关联自动化只读投影器
	NoticePublisher         NoticePublisher                      // 全局后台任务状态变更通知发布器
	ExternalStopper         contracts.ExternalTaskStopper        // 可选外部引擎协议原生单任务直停路由器（如 Claude stop_task）
	OnUserStopped           contracts.TaskUserStoppedHook        // 可选用户主动直停后的会话时间线原位收敛钩子
	QuickShellScopeResolver contracts.QuickShellScopeResolver    // 可选快捷终端作用域与目录边界授权校验器（design/0104）
	NetworkProxy            *netproxy.Manager                    // 可选统一网络代理管理器（非 nil 时注入替换）
	DaemonEpoch             string                               // 可选覆盖当前守护进程代际标识
}

// StartSessionPtySpec 描述待派生的会话级 Agent 后台 PTY 启动规格。
type StartSessionPtySpec struct {
	SessionID     string   // 所属会话标识（必填，为空时 [BackgroundManager.StartSessionPty] 返回错误）
	WorkspaceRoot string   // 进程启动工作目录；为空时回退为当前工作目录
	Command       string   // 待执行命令路径；为空时使用平台默认 Shell
	Args          []string // 传递给命令的参数列表
	Env           []string // 进程环境变量列表；为空时继承当前进程环境并附加 TERM=xterm-256color
	Cols          uint32   // 初始终端列数；为 0 时使用默认值 120
	Rows          uint32   // 初始终端行数；为 0 时使用默认值 36
	Title         string   // 任务展示标题；为空时回退为实际执行命令名
	Kind          string   // 任务类型标签；为空时默认使用 "agent_pty"
}

// BackgroundManager 实现 [corev1.BackgroundServiceServer]、[contracts.AuthTerminalRunner]、
// [contracts.ManagedTerminalRunner] 与 [contracts.SessionBackgroundSink]，
// 统一托管工作区级用户交互 PTY、会话级 Agent 后台 PTY、ACP 强只读受管终端、外部观测异步任务及隔离认证 PTY。
//
// 该类型可安全被多个 gRPC 服务协程及会话管理协程并发访问；严禁在构造函数或本包内调用
// ReconcileStaleTasksOnStartup，该重启收敛必须由装配层在持有常驻排他 HostLock 后显式执行。
type BackgroundManager struct {
	corev1.UnimplementedBackgroundServiceServer

	supervisor        *supervisor.ProcessSupervisor    // 进程组追踪与级联查杀器
	workspace         contracts.WorkspaceManager       // 工作区根目录合法性校验器
	proxyMgr          atomic.Pointer[netproxy.Manager] // 可选守护进程统一网络代理管理器（nil-safe）
	homeDir           string                           // 可选宿主机用户主目录覆写（design/0102）
	heartbeatInterval time.Duration                    // 订阅流心跳周期
	ringBufferBytes   int                           // 单任务字节环形缓冲区容量

	nextSubID atomic.Uint64 // 递增分配订阅者 ID 的原子计数器

	secretMu       sync.RWMutex      // 保护会话级精确敏感令牌映射
	sessionSecrets map[string]string // sessionID -> 注册的会话 MCP Bearer Token

	quickShellConcMu   sync.Mutex     // 串行化同会话快捷终端并发上限预留与扣减
	quickShellInFlight map[string]int // sessionID -> 正在启动中的快捷终端预留计数

	mu                      sync.RWMutex                         // 保护 tasks、acpHandles 及运行时注入依赖
	repo                    contracts.BackgroundTaskRepository   // 可选持久化任务仓储
	logStore                *TaskLogStore                        // 可选有界滚存日志库
	sanitizer               contracts.LogTextSanitizer           // 可选虚拟路径还原脱敏钩子
	autoProjector           contracts.SessionAutomationProjector // 可选自动化只读投影器
	noticePublisher         NoticePublisher                      // 全局状态通知发布器
	externalStopper         contracts.ExternalTaskStopper        // 可选外部引擎协议原生单任务直停回调
	onUserStopped           contracts.TaskUserStoppedHook        // 可选用户主动直停会话原位收敛钩子
	quickShellScopeResolver contracts.QuickShellScopeResolver    // 可选快捷终端授权与目录边界解析器（design/0104）
	quickShellExitHook      contracts.QuickShellExitHook         // 可选快捷终端退出异步通知钩子（design/0104）
	daemonEpoch             string                               // 守护进程启动纪元标识
	promoteDelay            time.Duration                        // ACP 短命令 10s 晋升门禁延迟
	tasks                   map[string]*managedTask              // 以 taskID 为键的受管与观测任务表
	acpHandles              map[string]*managedTask              // 尚未被代理 Release 的 ACP 终端句柄索引
}

// NewBackgroundManager 根据 cfg 创建并初始化一个 [BackgroundManager] 实例。
//
// 心跳周期小于等于 0 时回退为 25 秒；环形缓冲区容量小于等于 0 时取 [DefaultRingBufferBytes]，
// 其余情况自动钳位到 [[MinRingBufferBytes], [MaxRingBufferBytes]] 区间内。
func NewBackgroundManager(cfg ManagerConfig) *BackgroundManager {
	hb := cfg.HeartbeatInterval
	if hb <= 0 {
		hb = defaultHeartbeatInterval
	}
	ringBytes := cfg.RingBufferBytes
	if ringBytes <= 0 {
		ringBytes = DefaultRingBufferBytes
	} else if ringBytes < MinRingBufferBytes {
		ringBytes = MinRingBufferBytes
	} else if ringBytes > MaxRingBufferBytes {
		ringBytes = MaxRingBufferBytes
	}
	m := &BackgroundManager{
		supervisor:        cfg.Supervisor,
		workspace:         cfg.Workspace,
		noticePublisher:   cfg.NoticePublisher,
		daemonEpoch:       cfg.DaemonEpoch,
		homeDir:           strings.TrimSpace(cfg.HomeDir),
		heartbeatInterval: hb,
		ringBufferBytes:   ringBytes,
		promoteDelay:       defaultPromoteDelay,
		sessionSecrets:     make(map[string]string),
		quickShellInFlight: make(map[string]int),
		tasks:              make(map[string]*managedTask),
		acpHandles:         make(map[string]*managedTask),
	}
	m.proxyMgr.Store(cfg.NetworkProxy)
	return m
}

// SetNetworkProxy 并发安全地注入或替换守护进程统一网络代理管理器（nil-safe）。
// 新创建的 USER_PTY / AGENT_PTY 与 ACP 受管命令按 ScopeTerminal 注入代理，隔离认证 PTY 按 ScopeHarness 注入代理；
// 绝不向已运行中的 PTY 强写 stdin 或修改用户 Shell 启动脚本（design/0089 §4.1）。
func (m *BackgroundManager) SetNetworkProxy(mgr *netproxy.Manager) {
	if m == nil {
		return
	}
	m.proxyMgr.Store(mgr)
}

func (m *BackgroundManager) networkProxy() *netproxy.Manager {
	if m == nil {
		return nil
	}
	return m.proxyMgr.Load()
}

// SetRuntimeDeps 并发安全地注入仓储、滚存日志库、脱敏函数、自动化投影器与通知发布器。
// 若注入了 LogStore，会自动挂接活跃任务判定与 LRU 淘汰时标记 status_reason="log_evicted" 的默认回调。
func (m *BackgroundManager) SetRuntimeDeps(deps RuntimeDeps) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if deps.Repo != nil {
		m.repo = deps.Repo
	}
	if deps.LogStore != nil {
		m.logStore = deps.LogStore
	}
	if deps.Sanitizer != nil {
		m.sanitizer = deps.Sanitizer
	}
	if deps.AutoProjector != nil {
		m.autoProjector = deps.AutoProjector
	}
	if deps.NoticePublisher != nil {
		m.noticePublisher = deps.NoticePublisher
	}
	if deps.ExternalStopper != nil {
		m.externalStopper = deps.ExternalStopper
	}
	if deps.OnUserStopped != nil {
		m.onUserStopped = deps.OnUserStopped
	}
	if deps.QuickShellScopeResolver != nil {
		m.quickShellScopeResolver = deps.QuickShellScopeResolver
	}
	if deps.NetworkProxy != nil {
		m.proxyMgr.Store(deps.NetworkProxy)
	}
	if epoch := strings.TrimSpace(deps.DaemonEpoch); epoch != "" {
		m.daemonEpoch = epoch
	}
	logStore := m.logStore
	m.mu.Unlock()

	if logStore != nil {
		logStore.SetCallbacks(
			func(taskID string) bool {
				t := m.getTask(taskID)
				if t == nil {
					return false
				}
				return IsTaskStatusActive(t.currentStatus())
			},
			func(taskID, _ string) {
				m.markTaskLogEvicted(taskID)
			},
		)
	}
}

// SetPromoteDelayForTests 覆盖 ACP 短命令晋升门禁时长（供确定性单元测试注入短窗口，生产默认 10 秒）。
func (m *BackgroundManager) SetPromoteDelayForTests(d time.Duration) {
	if m == nil || d <= 0 {
		return
	}
	m.mu.Lock()
	m.promoteDelay = d
	m.mu.Unlock()
}

// RegisterSessionSecret 注册指定会话的精确敏感令牌（如 MCP Bearer Token），
// 使该会话内所有任务日志流在脱敏阶段优先将其精确替换为 [redact.Placeholder]。
func (m *BackgroundManager) RegisterSessionSecret(sessionID, token string) {
	if m == nil {
		return
	}
	sid := strings.TrimSpace(sessionID)
	tok := strings.TrimSpace(token)
	if sid == "" || tok == "" {
		return
	}
	m.secretMu.Lock()
	m.sessionSecrets[sid] = tok
	m.secretMu.Unlock()
}

// UnregisterSessionSecret 注销指定会话已登记的精确敏感令牌。
func (m *BackgroundManager) UnregisterSessionSecret(sessionID string) {
	if m == nil {
		return
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return
	}
	m.secretMu.Lock()
	delete(m.sessionSecrets, sid)
	m.secretMu.Unlock()
}

// UnregisterSessionSecretIfMatch 仅当当前登记的会话精确令牌与 token 完全一致时才注销，
// 防止旧休眠收尾协程误删并发刚签发的新会话 MCP Bearer Token。
func (m *BackgroundManager) UnregisterSessionSecretIfMatch(sessionID, token string) {
	if m == nil {
		return
	}
	sid := strings.TrimSpace(sessionID)
	tok := strings.TrimSpace(token)
	if sid == "" || tok == "" {
		return
	}
	m.secretMu.Lock()
	if m.sessionSecrets[sid] == tok {
		delete(m.sessionSecrets, sid)
	}
	m.secretMu.Unlock()
}

// CreateUserTerminal 创建一个作用域为 TASK_SCOPE_WORKSPACE 的用户交互式 PTY 终端。
//
// 若请求为 nil 返回 [codes.InvalidArgument]；若指定了 workspace_root 且配置了工作区管理器，
// 将校验并规范化路径。创建者的 x-verdor-client-id 元数据将作为初始视口所有者记录在任务中。
func (m *BackgroundManager) CreateUserTerminal(ctx context.Context, req *corev1.CreateUserTerminalRequest) (*corev1.CreateUserTerminalResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	wsRoot := strings.TrimSpace(req.GetWorkspaceRoot())
	if wsRoot != "" && m.workspace != nil {
		resolved, err := m.workspace.ValidateRoot(ctx, wsRoot)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid workspace_root: %v", err)
		}
		wsRoot = resolved
	} else if wsRoot == "" {
		if home := utility.ResolveCanonicalHomeDir(m.homeDir); home != "" {
			wsRoot = home
		} else {
			wsRoot, _ = os.Getwd()
		}
	}

	shellPath := req.GetShell()
	if shellPath == "" {
		shellPath = defaultShell()
	}

	cols := req.GetCols()
	if cols == 0 {
		cols = defaultCols
	}
	rows := req.GetRows()
	if rows == 0 {
		rows = defaultRows
	}
	title := req.GetTitle()
	if title == "" {
		title = "Terminal"
	}

	clientID := extractClientID(ctx)
	task, err := m.spawnPtyTask(spawnSpec{
		scope:         corev1.TaskScope_TASK_SCOPE_WORKSPACE,
		category:      corev1.TaskCategory_TASK_CATEGORY_USER_PTY,
		sourceEngine:  "local",
		workspaceRoot: wsRoot,
		command:       shellPath,
		cols:          cols,
		rows:          rows,
		title:         title,
		kind:          "user_pty",
		initialOwner:  clientID,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create user terminal: %v", err)
	}

	return &corev1.CreateUserTerminalResponse{
		Task: task.summary(),
	}, nil
}

// StartSessionPty 派生一个归属于指定会话（TASK_SCOPE_SESSION）的 Agent 后台 PTY 任务。
//
// 返回创建后的任务摘要、受管进程组 PGID 以及错误。当后续对对应 sessionID 调用
// DeleteSession 或 [BackgroundManager.KillBySession] 时，整个进程组（-pgid / Job Object）将被级联终止。
func (m *BackgroundManager) StartSessionPty(ctx context.Context, spec StartSessionPtySpec) (*corev1.BackgroundTaskSummary, int, error) {
	if spec.SessionID == "" {
		return nil, 0, fmt.Errorf("background: session_id is required")
	}
	cmdName := spec.Command
	if cmdName == "" {
		cmdName = defaultShell()
	}
	wsRoot := spec.WorkspaceRoot
	if wsRoot == "" {
		wsRoot, _ = os.Getwd()
	}
	cols := spec.Cols
	if cols == 0 {
		cols = defaultCols
	}
	rows := spec.Rows
	if rows == 0 {
		rows = defaultRows
	}
	kind := spec.Kind
	if kind == "" {
		kind = "agent_pty"
	}
	title := spec.Title
	if title == "" {
		title = cmdName
	}

	task, err := m.spawnPtyTask(spawnSpec{
		scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		category:      corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY,
		sourceEngine:  "local",
		sessionID:     spec.SessionID,
		workspaceRoot: wsRoot,
		command:       cmdName,
		args:          spec.Args,
		env:           spec.Env,
		cols:          cols,
		rows:          rows,
		title:         title,
		kind:          kind,
	})
	if err != nil {
		return nil, 0, err
	}
	return task.summary(), task.pgid, nil
}

// StartAuthPty 实现 [contracts.AuthTerminalRunner]，启动一个与工作台右侧用户终端完全隔离的认证 PTY 任务。
//
// 该任务使用 kind="harness_auth_pty"，不会出现在 [BackgroundManager.ListBackgroundTasks] 结果中，
// 也不会写入 SQLite/TaskLogStore 或计入普通后台运行任务统计；前端与 CLI 仍可通过返回的 taskID 完成交互认证。
func (m *BackgroundManager) StartAuthPty(ctx context.Context, spec contracts.AuthPtySpec) (string, <-chan contracts.AuthPtyExit, error) {
	if m == nil {
		return "", nil, fmt.Errorf("background: manager is nil")
	}
	cmdName := strings.TrimSpace(spec.Command)
	if cmdName == "" {
		return "", nil, fmt.Errorf("background: auth pty command is required")
	}
	wsRoot := strings.TrimSpace(spec.Dir)
	if wsRoot == "" {
		if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
			wsRoot = home
		} else {
			wsRoot, _ = os.Getwd()
		}
	}
	cols := spec.Cols
	if cols == 0 {
		cols = 100
	}
	rows := spec.Rows
	if rows == 0 {
		rows = 30
	}
	providerID := strings.TrimSpace(spec.ProviderID)
	title := "Auth"
	if providerID != "" {
		title = "Auth: " + providerID
	}

	task, err := m.spawnPtyTask(spawnSpec{
		scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		category:      corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY,
		sourceEngine:  providerID,
		sessionID:     "auth_" + providerID,
		workspaceRoot: wsRoot,
		command:       cmdName,
		args:          append([]string(nil), spec.Args...),
		env:           append([]string(nil), spec.Env...),
		cols:          cols,
		rows:          rows,
		title:         title,
		kind:          authPtyTaskKind,
	})
	if err != nil {
		return "", nil, err
	}

	exitCh := make(chan contracts.AuthPtyExit, 1)
	go func() {
		defer close(exitCh)
		if ctx != nil {
			select {
			case <-task.done:
			case <-ctx.Done():
				_ = m.killTask(task)
				<-task.done
			}
		} else {
			<-task.done
		}
		task.mu.RLock()
		code := int(task.exitCode)
		st := task.status
		task.mu.RUnlock()
		var runErr error
		if ctx != nil && ctx.Err() != nil && st == corev1.TaskStatus_TASK_STATUS_KILLED {
			runErr = ctx.Err()
		}
		tail := ""
		if task.ring != nil {
			if raw, _, _ := task.ring.ReadSince(0); len(raw) > 0 {
				if len(raw) > 1024 {
					raw = raw[len(raw)-1024:]
				}
				tail = strings.TrimSpace(string(raw))
			}
		}
		exitCh <- contracts.AuthPtyExit{
			ExitCode: code,
			Err:      runErr,
			Tail:     tail,
		}
	}()

	return task.id, exitCh, nil
}

// ListBackgroundTasks 按请求中的会话 ID、工作区根目录、作用域、历史与自动化投影开关返回任务摘要列表。
//
// 关键防全表扫红线：当 session_id 与 workspace_root 均为空时，严禁扫描 SQLite 历史表，
// 仅返回内存中处于活跃态且已通过晋升门禁的受管任务（自动过滤隔离认证 PTY 与未晋升短命 ACP 槽）。
func (m *BackgroundManager) ListBackgroundTasks(ctx context.Context, req *corev1.ListBackgroundTasksRequest) (*corev1.ListBackgroundTasksResponse, error) {
	var (
		sessionFilter      string
		workspaceFilter    string
		scopeFilter        corev1.TaskScope
		includeHistorical  bool
		includeAutomations bool
	)
	if req != nil {
		sessionFilter = strings.TrimSpace(req.GetSessionId())
		workspaceFilter = normalizeWorkspaceFilter(req.GetWorkspaceRoot())
		scopeFilter = req.GetScope()
		includeHistorical = req.GetIncludeHistorical()
		includeAutomations = req.GetIncludeAutomations()
	}

	unscoped := sessionFilter == "" && workspaceFilter == ""

	m.mu.RLock()
	repo := m.repo
	autoProjector := m.autoProjector
	memTasks := make([]*managedTask, 0, len(m.tasks))
	for _, t := range m.tasks {
		memTasks = append(memTasks, t)
	}
	m.mu.RUnlock()

	byID := make(map[string]*corev1.BackgroundTaskSummary, len(memTasks))
	for _, t := range memTasks {
		if t == nil || t.kind == authPtyTaskKind || !t.isPromoted() {
			continue
		}
		s := t.summary()
		if unscoped {
			if !IsTaskStatusActive(s.GetStatus()) {
				continue
			}
			if scopeFilter != corev1.TaskScope_TASK_SCOPE_UNSPECIFIED && s.GetScope() != scopeFilter {
				continue
			}
			byID[s.GetTaskId()] = s
			continue
		}
		if sessionFilter != "" && s.GetSessionId() != sessionFilter {
			continue
		}
		if workspaceFilter != "" && normalizeWorkspaceFilter(s.GetWorkspaceRoot()) != workspaceFilter {
			continue
		}
		if scopeFilter != corev1.TaskScope_TASK_SCOPE_UNSPECIFIED && s.GetScope() != scopeFilter {
			continue
		}
		if !includeHistorical && !IsTaskStatusActive(s.GetStatus()) {
			continue
		}
		byID[s.GetTaskId()] = s
	}

	// 仅在显式限定 session_id 或 workspace_root 且 include_historical=true 时合并 SQLite 历史任务（内存态优先）。
	if !unscoped && includeHistorical && repo != nil {
		limit := workspaceTaskRetentionCap
		if sessionFilter != "" {
			limit = sessionTaskRetentionCap
		}
		dbTasks, err := repo.ListBackgroundTasks(ctx, sessionFilter, workspaceFilter, scopeFilter, true, limit)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list persisted background tasks: %v", err)
		}
		for _, dt := range dbTasks {
			if dt == nil || dt.GetTaskId() == "" {
				continue
			}
			if _, exists := byID[dt.GetTaskId()]; exists {
				continue
			}
			dt.Capabilities = ComputeTaskCapabilitiesForTask(dt.GetCategory(), dt.GetStatus(), dt.GetScheduleMeta(), dt.GetSourceEngine(), dt.GetExternalTaskId())
			byID[dt.GetTaskId()] = dt
		}
	}

	// 仅在指定 session_id 且 include_automations=true 时并入会话关联自动化只读投影。
	if sessionFilter != "" && includeAutomations && autoProjector != nil {
		autoTasks, err := autoProjector.ListSessionAutomationTasks(ctx, sessionFilter)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list session automation tasks: %v", err)
		}
		for _, at := range autoTasks {
			if at == nil || at.GetTaskId() == "" {
				continue
			}
			if _, exists := byID[at.GetTaskId()]; exists {
				continue
			}
			at.Capabilities = ComputeTaskCapabilitiesForTask(at.GetCategory(), at.GetStatus(), at.GetScheduleMeta(), at.GetSourceEngine(), at.GetExternalTaskId())
			byID[at.GetTaskId()] = at
		}
	}

	list := make([]*corev1.BackgroundTaskSummary, 0, len(byID))
	for _, s := range byID {
		list = append(list, s)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].CreatedUnixMs != list[j].CreatedUnixMs {
			return list[i].CreatedUnixMs < list[j].CreatedUnixMs
		}
		return list[i].TaskId < list[j].TaskId
	})
	return &corev1.ListBackgroundTasksResponse{Tasks: list}, nil
}

var _ contracts.SubsystemGoroutineCounter = (*BackgroundManager)(nil)

// EstimatedGoroutineCount 实现 [contracts.SubsystemGoroutineCounter]，
// 估算后台终端与日志观测子系统当前活跃协程数：每个运行中受管任务 2 协程（输出读环 + 退出等待）、
// 加上活跃 WatchBackground 订阅流与异步滚存日志写盘器协程（design/0101）。
func (m *BackgroundManager) EstimatedGoroutineCount() uint32 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	tasks := make([]*managedTask, 0, len(m.tasks))
	for _, t := range m.tasks {
		if t != nil {
			tasks = append(tasks, t)
		}
	}
	m.mu.RUnlock()

	var count uint32
	for _, t := range tasks {
		t.mu.RLock()
		if !t.isObserved && t.status == corev1.TaskStatus_TASK_STATUS_RUNNING {
			count += 2
		}
		if len(t.subs) > 0 {
			count += uint32(len(t.subs))
		}
		lw := t.logWriter
		tw := t.transcriptWriter
		t.mu.RUnlock()
		if lw != nil && !lw.isClosed() {
			count++
		}
		if tw != nil && !tw.isClosed() {
			count++
		}
	}
	return count
}

// RunningTaskCount 返回当前处于运行态（TASK_STATUS_RUNNING）且已晋升的受管后台任务总数（并发安全轻量统计）。
func (m *BackgroundManager) RunningTaskCount() uint32 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	tasks := make([]*managedTask, 0, len(m.tasks))
	for _, t := range m.tasks {
		if t != nil && t.kind != authPtyTaskKind {
			tasks = append(tasks, t)
		}
	}
	m.mu.RUnlock()

	var count uint32
	for _, t := range tasks {
		t.mu.RLock()
		running := t.promoted && t.status == corev1.TaskStatus_TASK_STATUS_RUNNING
		t.mu.RUnlock()
		if running {
			count++
		}
	}
	return count
}

// KillBySession 级联终止归属于 sessionID 的所有运行中宿主受管会话级进程任务
// （AGENT_PTY / ACP_HOSTED_TERMINAL / USER_QUICK_SHELL）。
//
// 返回成功发出终止信号的任务数量与汇总错误；TASK_SCOPE_WORKSPACE 作用域的用户交互终端与已终态历史任务不受影响。
func (m *BackgroundManager) KillBySession(sessionID string) (uint32, error) {
	if sessionID == "" {
		return 0, nil
	}
	m.mu.RLock()
	var targets []*managedTask
	for _, t := range m.tasks {
		if t != nil && !t.isObserved && t.scope == corev1.TaskScope_TASK_SCOPE_SESSION && t.sessionID == sessionID {
			t.mu.RLock()
			running := t.status == corev1.TaskStatus_TASK_STATUS_RUNNING
			t.mu.RUnlock()
			if running {
				targets = append(targets, t)
			}
		}
	}
	m.mu.RUnlock()

	var errs []error
	var killed uint32
	for _, t := range targets {
		if err := m.killTaskWithReason(t, "session_teardown"); err != nil {
			errs = append(errs, err)
		} else {
			killed++
		}
	}
	return killed, errors.Join(errs...)
}

// KillAll 终止全部宿主受管后台任务（工作区与会话作用域）并排空观测任务的异步日志写盘器，通常在优雅关闭时调用。
func (m *BackgroundManager) KillAll() error {
	m.mu.RLock()
	targets := make([]*managedTask, 0, len(m.tasks))
	for _, t := range m.tasks {
		if t != nil {
			targets = append(targets, t)
		}
	}
	m.mu.RUnlock()

	var errs []error
	for _, t := range targets {
		t.stopPromoteTimer()
		if t.isObserved {
			m.flushAndCloseTaskOutput(t)
			continue
		}
		if err := m.killTaskWithReason(t, "session_teardown"); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ==============================
// 私有辅助方法与依赖访问器
// ==============================

const authPtyTaskKind = "harness_auth_pty"

var (
	_ contracts.AuthTerminalRunner    = (*BackgroundManager)(nil)
	_ contracts.ManagedTerminalRunner = (*BackgroundManager)(nil)
	_ contracts.SessionBackgroundSink = (*BackgroundManager)(nil)
)

func (m *BackgroundManager) getTask(taskID string) *managedTask {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.tasks[taskID]
}

func (m *BackgroundManager) getRepo() contracts.BackgroundTaskRepository {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.repo
}

func (m *BackgroundManager) getLogStore() *TaskLogStore {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.logStore
}

func (m *BackgroundManager) getSanitizer() contracts.LogTextSanitizer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sanitizer
}

func (m *BackgroundManager) getAutoProjector() contracts.SessionAutomationProjector {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.autoProjector
}

func (m *BackgroundManager) getExternalStopper() contracts.ExternalTaskStopper {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.externalStopper
}

func (m *BackgroundManager) getOnUserStopped() contracts.TaskUserStoppedHook {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.onUserStopped
}

func (m *BackgroundManager) getQuickShellScopeResolver() contracts.QuickShellScopeResolver {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.quickShellScopeResolver
}

func (m *BackgroundManager) getQuickShellExitHook() contracts.QuickShellExitHook {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.quickShellExitHook
}

func (m *BackgroundManager) getDaemonEpoch() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.daemonEpoch
}

func (m *BackgroundManager) getPromoteDelay() time.Duration {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.promoteDelay <= 0 {
		return defaultPromoteDelay
	}
	return m.promoteDelay
}

func (m *BackgroundManager) lookupSessionSecrets(sessionID string) []string {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil
	}
	m.secretMu.RLock()
	tok := m.sessionSecrets[sid]
	m.secretMu.RUnlock()
	if tok == "" {
		return nil
	}
	return []string{tok}
}

func (m *BackgroundManager) newStreamSanitizer(sessionID string) *StreamSanitizer {
	return NewStreamSanitizer(sessionID, m.lookupSessionSecrets, m.getSanitizer())
}

func (m *BackgroundManager) sanitizePlainText(sessionID, raw string) string {
	if raw == "" {
		return ""
	}
	out := raw
	for _, tok := range m.lookupSessionSecrets(sessionID) {
		if strings.Contains(out, tok) {
			out = strings.ReplaceAll(out, tok, redact.Placeholder)
		}
	}
	out, _ = redact.SanitizeSecretsWithoutEmail(out)
	if hook := m.getSanitizer(); hook != nil {
		out = hook(sessionID, out)
	}
	return out
}

func (m *BackgroundManager) persistTaskMeta(ctx context.Context, task *managedTask) {
	if task == nil || task.kind == authPtyTaskKind {
		return
	}
	task.ioMu.Lock()
	relPath := task.logRelPath
	task.ioMu.Unlock()
	m.persistTaskMetaWithRelPath(ctx, task, relPath)
}

func (m *BackgroundManager) persistTaskMetaWithRelPath(ctx context.Context, task *managedTask, relPath string) {
	if task == nil || task.kind == authPtyTaskKind {
		return
	}
	repo := m.getRepo()
	if repo == nil {
		return
	}
	summary := task.summary()
	_ = repo.UpsertBackgroundTask(ctx, summary, relPath, m.getDaemonEpoch())
}

func (m *BackgroundManager) pruneExcessTasks(ctx context.Context, sessionID, workspaceRoot string) {
	repo := m.getRepo()
	if repo == nil {
		return
	}
	var (
		pruned []string
		err    error
	)
	if strings.TrimSpace(sessionID) != "" {
		pruned, err = repo.PruneExcessBackgroundTasks(ctx, sessionID, "", sessionTaskRetentionCap)
	} else if strings.TrimSpace(workspaceRoot) != "" {
		pruned, err = repo.PruneExcessBackgroundTasks(ctx, "", workspaceRoot, workspaceTaskRetentionCap)
	}
	if err != nil || len(pruned) == 0 {
		return
	}
	if logStore := m.getLogStore(); logStore != nil {
		for _, p := range pruned {
			_ = logStore.DeleteLog(p)
		}
	}
}

func (m *BackgroundManager) markTaskLogEvicted(taskID string) {
	if strings.TrimSpace(taskID) == "" {
		return
	}
	if t := m.getTask(taskID); t != nil {
		t.mu.Lock()
		if !IsTaskStatusActive(t.status) {
			t.statusReason = "log_evicted"
			t.transcriptAvailable = false
		}
		t.mu.Unlock()
	}
	repo := m.getRepo()
	if repo == nil {
		return
	}
	ctx := context.Background()
	rec, relPath, err := repo.GetBackgroundTask(ctx, taskID)
	if err != nil || rec == nil || IsTaskStatusActive(rec.GetStatus()) {
		return
	}
	rec.StatusReason = "log_evicted"
	rec.TranscriptAvailable = false
	rec.Capabilities = ComputeTaskCapabilitiesForTask(rec.GetCategory(), rec.GetStatus(), rec.GetScheduleMeta(), rec.GetSourceEngine(), rec.GetExternalTaskId())
	_ = repo.UpsertBackgroundTask(ctx, rec, relPath, m.getDaemonEpoch())
}

func (m *BackgroundManager) publishNotice(summary *corev1.BackgroundTaskSummary) {
	m.mu.RLock()
	pub := m.noticePublisher
	m.mu.RUnlock()
	if pub == nil || summary == nil || summary.Kind == authPtyTaskKind {
		return
	}
	pub.PublishBackgroundTask(&corev1.BackgroundTaskNotice{
		TaskId:        summary.TaskId,
		SessionId:     summary.SessionId,
		WorkspaceRoot: summary.WorkspaceRoot,
		Scope:         summary.Scope,
		Status:        summary.Status,
		Title:         summary.Title,
	})
}

func normalizeWorkspaceFilter(ws string) string {
	trimmed := strings.TrimSpace(ws)
	if trimmed == "" {
		return ""
	}
	if resolved, err := filepath.EvalSymlinks(trimmed); err == nil {
		return resolved
	}
	return filepath.Clean(trimmed)
}

func extractClientID(ctx context.Context) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(contracts.MetadataClientID); len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}
