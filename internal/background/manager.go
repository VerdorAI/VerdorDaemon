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
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// 后台 PTY 管理的默认尺寸、保活周期与订阅缓冲参数。
const (
	defaultCols              = 120              // 未显式指定时的默认终端列数
	defaultRows              = 36               // 未显式指定时的默认终端行数
	defaultHeartbeatInterval = 25 * time.Second // WatchBackground 流默认心跳周期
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
	NoticePublisher   NoticePublisher               // 任务状态变更通知发布器；为 nil 时不发布全局通知
	DaemonEpoch       string                        // 当前守护进程启动纪元标识，写入订阅心跳帧中
	HeartbeatInterval time.Duration                 // 流订阅心跳发送间隔；小于等于 0 时回退为 25 秒
	RingBufferBytes   int                           // 单个任务输出环形缓冲区容量；小于等于 0 时采用 [DefaultRingBufferBytes]，否则钳位在最小与最大值之间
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

// BackgroundManager 实现 [corev1.BackgroundServiceServer] 与 [contracts.AuthTerminalRunner]，
// 统一托管工作区级用户交互 PTY、会话级 Agent 后台 PTY 与隔离的外部引擎认证 PTY。
//
// 该类型可安全被多个 gRPC 服务协程及会话管理协程并发访问；内部任务表与各任务运行态均由互斥锁保护，
// 并结合 [supervisor.ProcessSupervisor] 确保进程组级的可靠隔离与清理。
type BackgroundManager struct {
	corev1.UnimplementedBackgroundServiceServer

	supervisor        *supervisor.ProcessSupervisor // 进程组追踪与级联查杀器
	workspace         contracts.WorkspaceManager    // 工作区根目录合法性校验器
	noticePublisher   NoticePublisher               // 全局状态通知发布器
	daemonEpoch       string                        // 守护进程启动纪元标识
	heartbeatInterval time.Duration                 // 订阅流心跳周期
	ringBufferBytes   int                           // 单任务字节环形缓冲区容量

	nextSubID atomic.Uint64           // 递增分配订阅者 ID 的原子计数器
	mu        sync.RWMutex            // 保护 tasks 注册表的读写锁
	tasks     map[string]*managedTask // 以 taskID 为键的受管任务映射表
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
	return &BackgroundManager{
		supervisor:        cfg.Supervisor,
		workspace:         cfg.Workspace,
		noticePublisher:   cfg.NoticePublisher,
		daemonEpoch:       cfg.DaemonEpoch,
		heartbeatInterval: hb,
		ringBufferBytes:   ringBytes,
		tasks:             make(map[string]*managedTask),
	}
}

// CreateUserTerminal 创建一个作用域为 TASK_SCOPE_WORKSPACE 的用户交互式 PTY 终端。
//
// 若请求为 nil 返回 [codes.InvalidArgument]；若指定了 workspace_root 且配置了工作区管理器，
// 将校验并规范化路径。创建者的 x-verdor-client-id 元数据将作为初始视口所有者记录在任务中。
func (m *BackgroundManager) CreateUserTerminal(ctx context.Context, req *corev1.CreateUserTerminalRequest) (*corev1.CreateUserTerminalResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	wsRoot := req.GetWorkspaceRoot()
	if wsRoot != "" && m.workspace != nil {
		resolved, err := m.workspace.ValidateRoot(ctx, wsRoot)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid workspace_root: %v", err)
		}
		wsRoot = resolved
	} else if wsRoot == "" {
		wsRoot, _ = os.Getwd()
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
// 也不会计入普通后台运行任务统计；前端与 CLI 仍可通过返回的 taskID 调用 WatchBackground / WriteTaskInput /
// ResizeTask / ClaimViewport 完成完整终端交互。当 ctx 提前取消时，将自动终止对应认证进程树。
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

// ListBackgroundTasks 按请求中的会话 ID、工作区根目录与作用域条件过滤并返回后台任务摘要列表。
//
// 结果按任务创建时间（CreatedUnixMs）升序排列；req 为 nil 时返回所有已知用户与会话任务（自动过滤隔离认证 PTY）。
func (m *BackgroundManager) ListBackgroundTasks(_ context.Context, req *corev1.ListBackgroundTasksRequest) (*corev1.ListBackgroundTasksResponse, error) {
	var sessionFilter, workspaceFilter string
	var scopeFilter corev1.TaskScope
	if req != nil {
		sessionFilter = req.GetSessionId()
		workspaceFilter = strings.TrimSpace(req.GetWorkspaceRoot())
		if workspaceFilter != "" {
			if resolved, err := filepath.EvalSymlinks(workspaceFilter); err == nil {
				workspaceFilter = resolved
			} else {
				workspaceFilter = filepath.Clean(workspaceFilter)
			}
		}
		scopeFilter = req.GetScope()
	}

	m.mu.RLock()
	list := make([]*corev1.BackgroundTaskSummary, 0, len(m.tasks))
	for _, t := range m.tasks {
		if t.kind == authPtyTaskKind {
			continue
		}
		s := t.summary()
		if sessionFilter != "" && s.SessionId != sessionFilter {
			continue
		}
		if workspaceFilter != "" && s.WorkspaceRoot != workspaceFilter {
			continue
		}
		if scopeFilter != corev1.TaskScope_TASK_SCOPE_UNSPECIFIED && s.Scope != scopeFilter {
			continue
		}
		list = append(list, s)
	}
	m.mu.RUnlock()

	sort.Slice(list, func(i, j int) bool {
		return list[i].CreatedUnixMs < list[j].CreatedUnixMs
	})
	return &corev1.ListBackgroundTasksResponse{Tasks: list}, nil
}

// RunningTaskCount 返回当前处于运行态（TASK_STATUS_RUNNING）的后台 PTY 任务总数（并发安全的轻量只读统计）。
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
		running := t.status == corev1.TaskStatus_TASK_STATUS_RUNNING
		t.mu.RUnlock()
		if running {
			count++
		}
	}
	return count
}

// KillBySession 级联终止归属于 sessionID 的所有 TASK_SCOPE_SESSION 后台任务。
//
// 返回成功发出终止信号的任务数量与汇总错误；TASK_SCOPE_WORKSPACE 作用域的用户交互终端不会受此操作影响。
// 当 sessionID 为空时直接返回 (0, nil)。
func (m *BackgroundManager) KillBySession(sessionID string) (uint32, error) {
	if sessionID == "" {
		return 0, nil
	}
	m.mu.RLock()
	var targets []*managedTask
	for _, t := range m.tasks {
		if t.scope == corev1.TaskScope_TASK_SCOPE_SESSION && t.sessionID == sessionID {
			targets = append(targets, t)
		}
	}
	m.mu.RUnlock()

	var errs []error
	var killed uint32
	for _, t := range targets {
		if err := m.killTask(t); err != nil {
			errs = append(errs, err)
		} else {
			killed++
		}
	}
	return killed, errors.Join(errs...)
}

// KillAll 终止全部受管后台任务（同时包含工作区作用域与会话作用域），通常在守护进程优雅关闭时调用。
func (m *BackgroundManager) KillAll() error {
	m.mu.RLock()
	targets := make([]*managedTask, 0, len(m.tasks))
	for _, t := range m.tasks {
		targets = append(targets, t)
	}
	m.mu.RUnlock()

	var errs []error
	for _, t := range targets {
		if err := m.killTask(t); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ==============================
// 私有辅助方法
// ==============================

const authPtyTaskKind = "harness_auth_pty"

var _ contracts.AuthTerminalRunner = (*BackgroundManager)(nil)

func (m *BackgroundManager) getTask(taskID string) *managedTask {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.tasks[taskID]
}

func (m *BackgroundManager) publishNotice(summary *corev1.BackgroundTaskSummary) {
	if m.noticePublisher == nil || summary == nil || summary.Kind == authPtyTaskKind {
		return
	}
	m.noticePublisher.PublishBackgroundTask(&corev1.BackgroundTaskNotice{
		TaskId:        summary.TaskId,
		SessionId:     summary.SessionId,
		WorkspaceRoot: summary.WorkspaceRoot,
		Scope:         summary.Scope,
		Status:        summary.Status,
		Title:         summary.Title,
	})
}

func extractClientID(ctx context.Context) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(contracts.MetadataClientID); len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}
