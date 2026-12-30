package external

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 私有契约断言与多路复用连接错误定义
// ==============================

var (
	_ acp.Client = (*acpMuxClientHandler)(nil)

	errACPMuxConnClosed      = errors.New("ACP mux connection is closed")
	errACPDuplicateSessionID = errors.New("ACP agent returned duplicate session ID on multiplexed connection")
	errACPMuxNotPoolable     = errors.New("ACP agent does not satisfy multiplexing pool eligibility gate")
)

// ==============================
// 私有共享多路复用连接与路由处理器
// ==============================

// acpMuxConnection 表示共享连接池中单个受 [supervisor.ProcessSupervisor] 监管的 ACP 子进程及其双向传输连接。
//
// 锁序约束（严禁违背）：
//   - acpMuxPool.mu → acpMuxConnection.mu → acpSession.mu；
//   - 持有 mu 期间严禁启动子进程、发起任何 ACP RPC 或回调 pool 方法。
type acpMuxConnection struct {
	key                    ACPBucketKey                    // 所属隔离指纹桶键
	bucketHash             string                          // 隔离指纹桶稳定摘要，供会话 PoolMetadata 上报
	poolWorkDir            string                          // 共享池进程专属洁净空临时工作目录（停机或退出后清理）
	createdAt              time.Time                       // 底层外部进程拉起时刻，用于跨代老化轮转判定
	proc                   *supervisor.ManagedProcess      // 受监管的子进程组句柄
	stdinW                 *os.File                        // 写入子进程标准输入的管道句柄
	stdoutR                *os.File                        // 读取子进程标准输出的管道句柄
	stderrBuf              *tailBuffer                     // 子进程标准错误输出尾部诊断缓冲
	conn                   *acp.ClientSideConnection       // 共享 stdio ACP 双向客户端连接
	initResp               acp.InitializeResponse          // Initialize 握手返回的代理能力快照
	supportsClose          bool                            // 代理是否声明支持 session/close
	supportsDelete         bool                            // 代理是否声明支持 session/delete
	supportsFork           bool                            // 代理是否声明支持 session/fork（用于零损预分叉回退）
	supportsOptions        bool                            // 代理是否声明支持不稳定接口 session/options 探测默认配置项
	supportsAdditionalDirs bool                            // 代理是否声明支持会话级 AdditionalDirectories
	supportsPromptImage    bool                            // 代理在 initialize 中是否声明支持内联图片 Prompt 块
	supportsResume         bool                            // 代理是否声明支持 session/resume
	supportsLoad           bool                            // 代理是否声明支持 session/load
	enableElicitation      bool                            // 本连接是否启用 ACP Elicitation（默认 false，关闭时拒绝入站征询）
	enableTerminalHost     bool                            // 本连接是否启用 ACP terminal/* 客户端只读终端代管能力
	managedTerminal        contracts.ManagedTerminalRunner // 反转注入的 ACP 受管终端代管器（严禁直接依赖 internal/background）

	mu                sync.RWMutex                                // 保护下方连接级状态、路由表、首探单飞与槽位计数
	httpMCPVerified   bool                                        // 标记本连接是否已通过显式声明或实测回连确认支持 HTTP MCP
	probeInFlight     chan struct{}                               // 非空时表示已有单飞协程正在锁外执行首次 HTTP MCP 回连探针
	openedSessions    int                                         // 累计在本连接上发起的新建/恢复/预热会话次数（含 Warmup）
	sessions          map[acp.SessionId]*acpSession               // 按对端 SessionId 索引的活跃逻辑会话路由表
	childSessions     map[acp.SessionId]*acpSubagentBinding       // 按子代理 SessionId 索引的受限外部子会话路由表
	terminalOwners    map[string]string                           // 全局多租户受管终端归属表（terminalID -> acpSessionID）
	earlyChildUpdates map[acp.SessionId][]acp.SessionNotification // 先于 subagent_update/SessionReference 到达的子代理前置事件缓冲
	earlyChildOrder   []acp.SessionId                             // 前置事件缓冲的子会话插入顺序，用于超限 FIFO 淘汰
	closingSessionIDs map[acp.SessionId]chan struct{}             // 正在执行 session/close 的外部会话屏障表，防止同 ID 并发 resume/load 冲突
	reservedSlots     int                                         // 已预占但尚未完成建会挂载（或正在 close/warmup）的槽位计数
	emptySince        time.Time                                   // sessions 与 reservedSlots 均归零时的空置起始时刻
	draining          bool                                        // 标记连接已失效退场，停止接纳新会话，待存量会话结束后回收
	closing           bool                                        // 标记连接已进入停机流程（由 Close 或 EvictIdle 原子认领）
	exited            bool                                        // 标记底层子进程已退出
	exitErr           error                                       // 底层子进程 Wait 返回的退出错误
	closed            bool                                        // 标记 watchProcess 已完成全部收尾收敛

	procWaitDone     chan struct{}           // 底层 proc.Wait() 完成且状态写回后关闭
	watchDone        chan struct{}           // watchProcess 完全收敛退出后关闭
	closeOnce        sync.Once               // 确保 Close 幂等执行一次
	onProcessExit    func(*acpMuxConnection) // 进程退出后立即从池摘除本连接的回调（锁外调用）
	onDrainedEmpty   func(*acpMuxConnection) // draining 连接最后一个槽位释放后异步触发回收的回调（锁外调用）
	onCloseUncertain func(*acpMuxConnection) // 逻辑会话 session/close RPC 超时或失败后将连接退出复用的回调（锁外调用）
}

// acpMuxClientHandler 为共享 [acpMuxConnection] 实现 [acp.Client] 接口，
// 依据 ACP 回调参数中的 SessionId 将事件、权限审批与文件沙箱精确隔离路由到目标逻辑 [*acpSession]。
type acpMuxClientHandler struct {
	conn *acpMuxConnection
}

// SessionUpdate 实现 [acp.Client]，在共享复用连接上按 SessionId 隔离分发会话更新或暂存早到子代理帧。
func (h *acpMuxClientHandler) SessionUpdate(_ context.Context, params acp.SessionNotification) error {
	if strings.TrimSpace(string(params.SessionId)) == "" {
		return nil
	}
	sess, sub := h.conn.lookupRouteOrBufferEarlyUpdate(params)
	if sess == nil {
		return nil
	}
	return handleACPSessionUpdate(sess, sub, params)
}

// RequestPermission 实现 [acp.Client]，在共享复用连接上按 SessionId 将权限请求隔离路由至对应逻辑会话。
func (h *acpMuxClientHandler) RequestPermission(ctx context.Context, req acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
	if strings.TrimSpace(string(req.SessionId)) == "" {
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	}
	sess, sub := h.conn.lookupRoute(req.SessionId)
	if sess == nil {
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	}
	return handleACPRequestPermission(ctx, sess, sub, req)
}

// ReadTextFile 实现 [acp.Client]，在共享复用连接上按逻辑会话沙箱边界安全读取工作区文本文件。
func (h *acpMuxClientHandler) ReadTextFile(_ context.Context, req acp.ReadTextFileRequest) (acp.ReadTextFileResponse, error) {
	if strings.TrimSpace(string(req.SessionId)) == "" {
		return acp.ReadTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": "missing ACP sessionId"})
	}
	sess, sub := h.conn.lookupRoute(req.SessionId)
	if sess == nil {
		return acp.ReadTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("unknown ACP sessionId %q", req.SessionId)})
	}
	return handleACPReadTextFile(sess, sub, req)
}

// WriteTextFile 实现 [acp.Client]，在共享复用连接上按逻辑会话沙箱边界安全写入工作区文本文件。
func (h *acpMuxClientHandler) WriteTextFile(_ context.Context, req acp.WriteTextFileRequest) (acp.WriteTextFileResponse, error) {
	if strings.TrimSpace(string(req.SessionId)) == "" {
		return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": "missing ACP sessionId"})
	}
	sess, sub := h.conn.lookupRoute(req.SessionId)
	if sess == nil {
		return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("unknown ACP sessionId %q", req.SessionId)})
	}
	return handleACPWriteTextFile(sess, sub, req)
}

// CreateTerminal 实现 [acp.Client]，在共享复用连接上为目标逻辑会话创建强只读受管命令终端。
func (h *acpMuxClientHandler) CreateTerminal(ctx context.Context, req acp.CreateTerminalRequest) (acp.CreateTerminalResponse, error) {
	if h == nil || h.conn == nil || !h.conn.enableTerminalHost || h.conn.managedTerminal == nil {
		return acp.CreateTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalCreate)
	}
	if strings.TrimSpace(string(req.SessionId)) == "" {
		return acp.CreateTerminalResponse{}, acp.NewInvalidParams(map[string]any{"error": "missing ACP sessionId"})
	}
	sess, sub := h.conn.lookupRoute(req.SessionId)
	if sess == nil {
		return acp.CreateTerminalResponse{}, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("unknown ACP sessionId %q", req.SessionId)})
	}
	return handleACPCreateTerminal(ctx, sess, sub, h.conn, req)
}

// KillTerminal 实现 [acp.Client]，校验多租户终端归属后终止目标受管命令进程组。
func (h *acpMuxClientHandler) KillTerminal(ctx context.Context, req acp.KillTerminalRequest) (acp.KillTerminalResponse, error) {
	if h == nil || h.conn == nil {
		return acp.KillTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalKill)
	}
	verdorSessionID, runner, err := h.conn.verifyTerminalOwner(req.SessionId, req.TerminalId, acp.ClientMethodTerminalKill, false)
	if err != nil {
		return acp.KillTerminalResponse{}, err
	}
	if err := runner.KillManagedCommand(ctx, verdorSessionID, string(req.TerminalId)); err != nil {
		return acp.KillTerminalResponse{}, err
	}
	return acp.KillTerminalResponse{}, nil
}

// ReleaseTerminal 实现 [acp.Client]，校验多租户终端归属后释放目标受管终端句柄。
func (h *acpMuxClientHandler) ReleaseTerminal(ctx context.Context, req acp.ReleaseTerminalRequest) (acp.ReleaseTerminalResponse, error) {
	if h == nil || h.conn == nil {
		return acp.ReleaseTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalRelease)
	}
	verdorSessionID, runner, err := h.conn.verifyTerminalOwner(req.SessionId, req.TerminalId, acp.ClientMethodTerminalRelease, true)
	if err != nil {
		return acp.ReleaseTerminalResponse{}, err
	}
	if err := runner.ReleaseManagedCommand(ctx, verdorSessionID, string(req.TerminalId)); err != nil {
		return acp.ReleaseTerminalResponse{}, err
	}
	return acp.ReleaseTerminalResponse{}, nil
}

// TerminalOutput 实现 [acp.Client]，校验多租户终端归属后返回目标受管终端的输出快照。
func (h *acpMuxClientHandler) TerminalOutput(ctx context.Context, req acp.TerminalOutputRequest) (acp.TerminalOutputResponse, error) {
	if h == nil || h.conn == nil {
		return acp.TerminalOutputResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalOutput)
	}
	verdorSessionID, runner, err := h.conn.verifyTerminalOwner(req.SessionId, req.TerminalId, acp.ClientMethodTerminalOutput, false)
	if err != nil {
		return acp.TerminalOutputResponse{}, err
	}
	output, truncated, exitCode, signal, err := runner.ReadManagedOutput(ctx, verdorSessionID, string(req.TerminalId))
	if err != nil {
		return acp.TerminalOutputResponse{}, err
	}
	return buildACPTerminalOutputResponse(output, truncated, exitCode, signal), nil
}

// WaitForTerminalExit 实现 [acp.Client]，校验多租户终端归属后等待受管终端退出。
func (h *acpMuxClientHandler) WaitForTerminalExit(ctx context.Context, req acp.WaitForTerminalExitRequest) (acp.WaitForTerminalExitResponse, error) {
	if h == nil || h.conn == nil {
		return acp.WaitForTerminalExitResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalWaitForExit)
	}
	verdorSessionID, runner, err := h.conn.verifyTerminalOwner(req.SessionId, req.TerminalId, acp.ClientMethodTerminalWaitForExit, false)
	if err != nil {
		return acp.WaitForTerminalExitResponse{}, err
	}
	exitCode, signal, err := runner.WaitManagedExit(ctx, verdorSessionID, string(req.TerminalId))
	if err != nil {
		return acp.WaitForTerminalExitResponse{}, err
	}
	return buildACPWaitForTerminalExitResponse(exitCode, signal), nil
}

// CreateElicitation 实现 [acp.Client]，按会话范围路由交互请求；多租户下存在歧义的请求级交互保守拒绝。
func (h *acpMuxClientHandler) CreateElicitation(ctx context.Context, req acp.CreateElicitationRequest) (acp.CreateElicitationResponse, error) {
	if !h.conn.enableElicitation {
		return acp.CreateElicitationResponse{}, acp.NewMethodNotFound(acp.ClientMethodElicitationCreate)
	}
	sid, isRequestScope, ok := extractElicitationScope(req)
	if !ok {
		return declineElicitationResponse(), nil
	}
	var (
		sess *acpSession
		sub  *acpSubagentBinding
	)
	if isRequestScope {
		sess = h.conn.lookupSoleSession()
		if sess == nil {
			slog.Warn("ACP mux connection declined request-scoped elicitation due to multi-tenant ambiguity")
			return declineElicitationResponse(), nil
		}
	} else {
		sess, sub = h.conn.lookupRoute(sid)
		if sess == nil {
			return declineElicitationResponse(), nil
		}
	}
	return handleACPCreateElicitation(ctx, sess, sub, req)
}

// CompleteElicitation 实现 [acp.Client]，在共享连接所挂会话中定位并收敛对应 Elicitation 交互。
func (h *acpMuxClientHandler) CompleteElicitation(_ context.Context, params acp.CompleteElicitationNotification) error {
	if params.ElicitationId == "" {
		return nil
	}
	for _, sess := range h.conn.snapshotSessions() {
		if sess.completeElicitation(params.ElicitationId) {
			break
		}
	}
	return nil
}

// ==============================
// 私有连接构造、槽位管理与会话生命周期方法
// ==============================

func newACPMuxConnection(
	ctx context.Context,
	key ACPBucketKey,
	bucketHash string,
	cfg ACPLaunchConfig,
	deps harness.DriverDeps,
	onExit func(*acpMuxConnection),
	onDrainedEmpty func(*acpMuxConnection),
	onCloseUncertain func(*acpMuxConnection),
) (*acpMuxConnection, error) {
	if strings.TrimSpace(cfg.Command) == "" {
		return nil, fmt.Errorf("%w: ACP command is required", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	sup, err := resolveACPSupervisor(deps)
	if err != nil {
		return nil, err
	}

	// 为共享父进程创建独立洁净的空临时工作目录，既避免绑定单会话或 Warmup 临时目录被删，
	// 又严禁把包含大量历史临时条目的系统 os.TempDir() 根目录暴露给子进程或意外继承仓库 AGENTS.md；
	// 各会话真实目录均通过 ACP RPC Cwd 字段下发。
	poolWorkDir, mkErr := os.MkdirTemp("", "verdor-acp-pool-*")
	procDir := strings.TrimSpace(poolWorkDir)
	if mkErr != nil || procDir == "" {
		if mkErr == nil {
			mkErr = fmt.Errorf("empty isolated pool workdir")
		}
		return nil, fmt.Errorf("create isolated acp pool workdir: %w", mkErr)
	}
	if abs, absErr := filepath.Abs(procDir); absErr == nil {
		procDir = abs
	}
	cleanupWorkDir := func() {
		if poolWorkDir != "" {
			_ = os.RemoveAll(poolWorkDir)
		}
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		cleanupWorkDir()
		return nil, fmt.Errorf("create stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		cleanupWorkDir()
		return nil, fmt.Errorf("create stdout pipe: %w", err)
	}

	stderrBuf := newTailBuffer(defaultStderrTailBytes)
	label := cfg.Label
	if label == "" {
		label = "acp"
	}

	poolEnv := cfg.Env
	if len(poolEnv) > 0 {
		poolEnv = netproxy.FinalizeChildEnv(poolEnv)
	}
	// 共享进程归属 Scope="harness_pool" 且不绑定单个 SessionID，避免任意单会话清理或 KillBySession 误杀同桶共享父进程。
	mp, err := sup.StartCommand(context.Background(), supervisor.ProcessSpec{
		Name:      cfg.Command,
		Args:      cfg.Args,
		Dir:       procDir,
		Env:       poolEnv,
		Stdin:     stdinR,
		Stdout:    stdoutW,
		Stderr:    stderrBuf,
		Scope:     "harness_pool",
		SessionID: "",
		Label:     label + "-pool",
	})
	_ = stdinR.Close()
	_ = stdoutW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		cleanupWorkDir()
		return nil, fmt.Errorf("start pooled ACP process %q: %w", cfg.Command, err)
	}

	enableTerminalHost := cfg.EnableTerminalHost && deps.ManagedTerminal != nil

	mc := &acpMuxConnection{
		key:                key,
		bucketHash:         bucketHash,
		poolWorkDir:        poolWorkDir,
		createdAt:          time.Now(),
		proc:               mp,
		stdinW:             stdinW,
		stdoutR:            stdoutR,
		stderrBuf:          stderrBuf,
		enableElicitation:  cfg.EnableElicitation,
		enableTerminalHost: enableTerminalHost,
		managedTerminal:    deps.ManagedTerminal,
		sessions:           make(map[acp.SessionId]*acpSession),
		childSessions:      make(map[acp.SessionId]*acpSubagentBinding),
		terminalOwners:     make(map[string]string),
		closingSessionIDs:  make(map[acp.SessionId]chan struct{}),
		emptySince:         time.Now(),
		procWaitDone:       make(chan struct{}),
		watchDone:          make(chan struct{}),
		onProcessExit:      onExit,
		onDrainedEmpty:     onDrainedEmpty,
		onCloseUncertain:   onCloseUncertain,
	}

	handler := &acpMuxClientHandler{conn: mc}
	conn := acp.NewClientSideConnection(handler, stdinW, stdoutR)
	conn.SetLogger(newACPSDKLogger("acp_mux", cfg.ProviderID, label))
	mc.conn = conn

	go mc.watchProcess()

	initCfg := cfg
	initCfg.EnableTerminalHost = enableTerminalHost
	initResp, err := initACPConnection(ctx, conn, initCfg)
	if err != nil {
		_ = mc.Close(context.Background())
		tail := strings.TrimSpace(stderrBuf.String())
		if tail != "" {
			return nil, fmt.Errorf("acp initialize failed: %w (stderr: %s)", err, tail)
		}
		return nil, fmt.Errorf("acp initialize failed: %w", err)
	}

	mc.initResp = initResp
	mc.supportsClose = initResp.AgentCapabilities.SessionCapabilities.Close != nil
	mc.supportsDelete = initResp.AgentCapabilities.SessionCapabilities.Delete != nil
	mc.supportsFork = initResp.AgentCapabilities.SessionCapabilities.Fork != nil
	mc.supportsOptions = initResp.AgentCapabilities.SessionCapabilities.Options != nil
	mc.supportsAdditionalDirs = initResp.AgentCapabilities.SessionCapabilities.AdditionalDirectories != nil
	mc.supportsPromptImage = initResp.AgentCapabilities.PromptCapabilities.Image
	mc.supportsResume = initResp.AgentCapabilities.SessionCapabilities.Resume != nil
	mc.supportsLoad = initResp.AgentCapabilities.LoadSession
	mc.mu.Lock()
	mc.httpMCPVerified = initResp.AgentCapabilities.McpCapabilities.Http
	mc.mu.Unlock()

	return mc, nil
}

func (c *acpMuxConnection) meetsLifecycleGate() bool {
	return c.supportsClose && (c.supportsLoad || c.supportsResume)
}

func (c *acpMuxConnection) isHTTPMCPVerified() bool {
	c.mu.RLock()
	v := c.httpMCPVerified
	c.mu.RUnlock()
	return v
}

func (c *acpMuxConnection) setHTTPMCPVerified(v bool) {
	c.mu.Lock()
	c.httpMCPVerified = v
	c.mu.Unlock()
}

// acquireHTTPProbeLeadership 以单飞通道协调未验证热槽的首次 HTTP MCP 回连探针，
// 绝不在持锁状态下执行慢速 RPC，使并发等待方在 ctx 取消或连接关闭时可立即退场并归还槽位。
func (c *acpMuxConnection) acquireHTTPProbeLeadership(ctx context.Context) (isLeader bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		c.mu.Lock()
		if c.exited || c.closed || c.closing {
			c.mu.Unlock()
			return false, errACPMuxConnClosed
		}
		if c.httpMCPVerified {
			c.mu.Unlock()
			return false, nil
		}
		if c.probeInFlight == nil {
			c.probeInFlight = make(chan struct{})
			c.mu.Unlock()
			return true, nil
		}
		waitCh := c.probeInFlight
		c.mu.Unlock()

		select {
		case <-waitCh:
		case <-c.procWaitDone:
			return false, errACPMuxConnClosed
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

func (c *acpMuxConnection) finishHTTPProbeLeadership() {
	c.mu.Lock()
	ch := c.probeInFlight
	c.probeInFlight = nil
	c.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (c *acpMuxConnection) isDead() bool {
	c.mu.RLock()
	dead := c.exited || c.closed || c.closing
	c.mu.RUnlock()
	return dead
}

func (c *acpMuxConnection) isLive() bool {
	c.mu.RLock()
	live := !c.exited && !c.closed
	c.mu.RUnlock()
	return live
}

func (c *acpMuxConnection) isClosingOrClosed() bool {
	c.mu.RLock()
	closing := c.closing || c.exited || c.closed
	c.mu.RUnlock()
	return closing
}

func (c *acpMuxConnection) processPID() int {
	if c == nil || c.proc == nil {
		return 0
	}
	return c.proc.Record.PID
}

func (c *acpMuxConnection) processKey() string {
	pid := c.processPID()
	if pid <= 0 {
		return ""
	}
	return fmt.Sprintf("pid:%d", pid)
}

func (c *acpMuxConnection) openFDCount() (int, bool) {
	return supervisor.ProcessOpenFDCount(c.processPID())
}

func (c *acpMuxConnection) exceededRotationBudget(maxCumulativeSessions int, maxAge time.Duration) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.draining || c.closing || c.exited || c.closed {
		return true
	}
	if maxCumulativeSessions > 0 && c.openedSessions >= maxCumulativeSessions {
		return true
	}
	if maxAge > 0 && c.openedSessions > 0 && !c.createdAt.IsZero() && time.Since(c.createdAt) >= maxAge {
		return true
	}
	return false
}

func (c *acpMuxConnection) lookupRoute(sid acp.SessionId) (*acpSession, *acpSubagentBinding) {
	if sid == "" {
		return nil, nil
	}
	c.mu.RLock()
	if sess := c.sessions[sid]; sess != nil {
		c.mu.RUnlock()
		return sess, nil
	}
	if sub := c.childSessions[sid]; sub != nil && sub.Parent != nil {
		cp := cloneSubagentBinding(sub)
		c.mu.RUnlock()
		return cp.Parent, cp
	}
	c.mu.RUnlock()
	return nil, nil
}

const maxMuxEarlyChildSessions = 64

// lookupRouteOrBufferEarlyUpdate 在单锁原子窗口内查找路由；若目标子会话尚未注册，
// 立刻写入有界前置缓冲，彻底消除“lookup miss → 并发注册 → buffer 丢失”的 TOCTOU 竞态。
func (c *acpMuxConnection) lookupRouteOrBufferEarlyUpdate(params acp.SessionNotification) (*acpSession, *acpSubagentBinding) {
	sid := params.SessionId
	if c == nil || strings.TrimSpace(string(sid)) == "" {
		return nil, nil
	}
	if sess, sub := c.lookupRoute(sid); sess != nil {
		return sess, sub
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if sess := c.sessions[sid]; sess != nil {
		return sess, nil
	}
	if sub := c.childSessions[sid]; sub != nil && sub.Parent != nil {
		cp := cloneSubagentBinding(sub)
		return cp.Parent, cp
	}
	if c.exited || c.closed || c.closing {
		return nil, nil
	}
	if c.earlyChildUpdates == nil {
		c.earlyChildUpdates = make(map[acp.SessionId][]acp.SessionNotification)
	}
	if _, exists := c.earlyChildUpdates[sid]; !exists {
		if len(c.earlyChildOrder) >= maxMuxEarlyChildSessions {
			evict := c.earlyChildOrder[0]
			c.earlyChildOrder = c.earlyChildOrder[1:]
			delete(c.earlyChildUpdates, evict)
		}
		c.earlyChildOrder = append(c.earlyChildOrder, sid)
	}
	buf := c.earlyChildUpdates[sid]
	if len(buf) < maxEarlyUpdatesPerSubagent {
		c.earlyChildUpdates[sid] = append(buf, params)
	}
	return nil, nil
}

func (c *acpMuxConnection) registerChildSession(parentExtID, childID acp.SessionId, binding *acpSubagentBinding) []acp.SessionNotification {
	if c == nil || parentExtID == "" || childID == "" || binding == nil || binding.Parent == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.exited || c.closed {
		return nil
	}
	// 强校验父会话仍存活在共享路由表中，防止父关闭级联清理后被迟到的 subagent_update 重新插回僵尸子路由。
	if c.sessions[parentExtID] != binding.Parent {
		return nil
	}
	if c.childSessions == nil {
		c.childSessions = make(map[acp.SessionId]*acpSubagentBinding)
	}
	// 防止重复子 ID 覆盖另一活跃父会话的既有归属。
	if existing := c.childSessions[childID]; existing != nil && existing.Parent != binding.Parent {
		slog.Warn("ACP mux rejected duplicate subagent sessionId from different parent",
			"subagent_id", string(childID),
			"parent_session_id", string(parentExtID),
		)
		return nil
	}
	c.childSessions[childID] = cloneSubagentBinding(binding)

	var early []acp.SessionNotification
	if len(c.earlyChildUpdates) > 0 {
		if queued := c.earlyChildUpdates[childID]; len(queued) > 0 {
			early = queued
			delete(c.earlyChildUpdates, childID)
			for i, id := range c.earlyChildOrder {
				if id == childID {
					c.earlyChildOrder = append(c.earlyChildOrder[:i], c.earlyChildOrder[i+1:]...)
					break
				}
			}
		}
	}
	return early
}

func (c *acpMuxConnection) hasPendingElicitation(id acp.ElicitationId) bool {
	if c == nil || id == "" {
		return false
	}
	for _, sess := range c.snapshotSessions() {
		if sess.hasPendingElicitation(id) {
			return true
		}
	}
	return false
}

func (c *acpMuxConnection) lookupSoleSession() *acpSession {
	c.mu.RLock()
	defer c.mu.RUnlock()
	// 仅当连接上恰好存在 1 个活跃会话且无正在建会/关闭中的预占槽位时才允许路由 RequestScope 征询。
	if len(c.sessions) != 1 || c.reservedSlots != 0 {
		return nil
	}
	for _, sess := range c.sessions {
		return sess
	}
	return nil
}

func (c *acpMuxConnection) snapshotSessions() []*acpSession {
	c.mu.RLock()
	out := make([]*acpSession, 0, len(c.sessions))
	for _, sess := range c.sessions {
		if sess != nil {
			out = append(out, sess)
		}
	}
	c.mu.RUnlock()
	return out
}

func (c *acpMuxConnection) tryReserveSlot(maxSessions int) bool {
	if maxSessions <= 0 {
		maxSessions = contracts.DefaultMaxSessionsPerACPProcess
	}
	c.mu.Lock()
	if c.draining || c.closing || c.exited || c.closed {
		c.mu.Unlock()
		return false
	}
	if len(c.sessions)+c.reservedSlots >= maxSessions {
		c.mu.Unlock()
		return false
	}
	c.reservedSlots++
	c.emptySince = time.Time{}
	c.mu.Unlock()
	return true
}

func (c *acpMuxConnection) activeLoad() int {
	c.mu.RLock()
	load := len(c.sessions) + c.reservedSlots
	c.mu.RUnlock()
	return load
}

func (c *acpMuxConnection) releaseReservedSlot() {
	c.mu.Lock()
	if c.reservedSlots > 0 {
		c.reservedSlots--
	}
	shouldReap := false
	if len(c.sessions) == 0 && c.reservedSlots == 0 && !c.exited && !c.closed {
		c.emptySince = time.Now()
		shouldReap = c.draining && !c.closing && c.onDrainedEmpty != nil
	}
	c.mu.Unlock()

	if shouldReap {
		go c.onDrainedEmpty(c)
	}
}

func (c *acpMuxConnection) markDraining() (alreadyEmpty bool) {
	c.mu.Lock()
	c.draining = true
	if len(c.sessions) == 0 && c.reservedSlots == 0 && !c.exited && !c.closed && !c.closing {
		if c.emptySince.IsZero() {
			c.emptySince = time.Now()
		}
		alreadyEmpty = true
	}
	c.mu.Unlock()
	return alreadyEmpty
}

func (c *acpMuxConnection) idleSnapshot() (idleEmpty bool, emptySince time.Time, draining bool) {
	c.mu.RLock()
	idleEmpty = len(c.sessions) == 0 && c.reservedSlots == 0 && !c.exited && !c.closed && !c.closing
	emptySince = c.emptySince
	draining = c.draining
	c.mu.RUnlock()
	return idleEmpty, emptySince, draining
}

func (c *acpMuxConnection) tryClaimForEviction() bool {
	c.mu.Lock()
	if len(c.sessions) == 0 && c.reservedSlots == 0 && !c.exited && !c.closed && !c.closing {
		c.closing = true
		c.draining = true
		c.mu.Unlock()
		return true
	}
	c.mu.Unlock()
	return false
}

func (c *acpMuxConnection) waitSessionClosing(ctx context.Context, sid acp.SessionId) error {
	if sid == "" {
		return nil
	}
	for {
		c.mu.RLock()
		ch := c.closingSessionIDs[sid]
		dead := c.exited || c.closed
		c.mu.RUnlock()
		if ch == nil || dead {
			return nil
		}
		select {
		case <-ch:
		case <-c.procWaitDone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *acpMuxConnection) unregisterTerminals(termIDs []string) {
	if c == nil || len(termIDs) == 0 {
		return
	}
	c.mu.Lock()
	for _, tid := range termIDs {
		delete(c.terminalOwners, tid)
	}
	c.mu.Unlock()
}

// verifyTerminalOwner 强校验 terminalID 归属 reqSessionID，按严格锁序 acpMuxConnection.mu -> acpSession.mu
// 读取真源会话 ID（并在 remove=true 时移除登记），返回前释放全部锁，保证后续阻塞或进程操作在锁外执行。
func (c *acpMuxConnection) verifyTerminalOwner(
	reqSessionID acp.SessionId,
	terminalID acp.TerminalId,
	method string,
	remove bool,
) (verdorSessionID string, runner contracts.ManagedTerminalRunner, err error) {
	if c == nil || !c.enableTerminalHost || c.managedTerminal == nil {
		return "", nil, acp.NewMethodNotFound(method)
	}
	sid := strings.TrimSpace(string(reqSessionID))
	if sid == "" {
		return "", nil, acp.NewInvalidParams(map[string]any{"error": "missing ACP sessionId"})
	}
	tid := strings.TrimSpace(string(terminalID))
	if tid == "" {
		return "", nil, acp.NewInvalidParams(map[string]any{"error": "terminalId is required"})
	}

	c.mu.Lock()
	owner, exists := c.terminalOwners[tid]
	if !exists {
		c.mu.Unlock()
		return "", nil, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("unknown terminalId %q", tid)})
	}
	if owner != sid {
		c.mu.Unlock()
		return "", nil, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("terminal %q does not belong to session %q", tid, sid)})
	}
	var sess *acpSession
	if s := c.sessions[acp.SessionId(sid)]; s != nil {
		sess = s
	} else if sub := c.childSessions[acp.SessionId(sid)]; sub != nil && sub.Parent != nil {
		sess = sub.Parent
	}
	if sess == nil {
		if remove {
			delete(c.terminalOwners, tid)
		}
		c.mu.Unlock()
		return "", nil, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("unknown ACP sessionId %q", sid)})
	}
	if remove {
		delete(c.terminalOwners, tid)
	}
	sess.mu.Lock()
	if remove {
		delete(sess.managedTerminals, tid)
		delete(sess.terminalSessionOwners, tid)
	}
	verdorSessionID = sess.effectiveManagedSessionIDLocked()
	runner = c.managedTerminal
	if runner == nil {
		runner = sess.managedTerminal
	}
	sess.mu.Unlock()
	c.mu.Unlock()

	if runner == nil {
		return "", nil, acp.NewMethodNotFound(method)
	}
	return verdorSessionID, runner, nil
}

func (c *acpMuxConnection) closeLogicalSession(sid acp.SessionId, sess *acpSession, supportsClose bool) {
	var doneCh chan struct{}
	needRPC := false
	shouldReap := false

	c.mu.Lock()
	if sid != "" && c.sessions[sid] == sess {
		delete(c.sessions, sid)
	}
	removedOwners := make(map[string]struct{})
	if sid != "" {
		removedOwners[string(sid)] = struct{}{}
	}
	// 级联清除该父逻辑会话名下的全部外部子代理路由，杜绝连接池复用期内存泄漏。
	for childID, binding := range c.childSessions {
		if binding == nil || binding.Parent == sess {
			delete(c.childSessions, childID)
			removedOwners[string(childID)] = struct{}{}
		}
	}
	for termID, owner := range c.terminalOwners {
		if _, match := removedOwners[owner]; match {
			delete(c.terminalOwners, termID)
		}
	}
	if !c.exited && !c.closed && supportsClose && sid != "" && c.conn != nil {
		doneCh = make(chan struct{})
		c.closingSessionIDs[sid] = doneCh
		c.reservedSlots++
		c.emptySince = time.Time{}
		needRPC = true
	} else if len(c.sessions) == 0 && c.reservedSlots == 0 && !c.exited && !c.closed {
		c.emptySince = time.Now()
		shouldReap = c.draining && !c.closing && c.onDrainedEmpty != nil
	}
	c.mu.Unlock()

	if needRPC {
		rpcCtx, cancel := context.WithTimeout(context.Background(), defaultACPCloseRPCWait)
		_, closeErr := c.conn.CloseSession(rpcCtx, acp.CloseSessionRequest{
			SessionId: sid,
		})
		cancel()

		closeUncertain := false
		c.mu.Lock()
		if closeErr != nil && !c.exited && !c.closed {
			// 远端关闭结果不确定（超时或报错）：在撤销 ID 屏障前先把本连接退出复用，杜绝同 ID 再次落到本连接冲突。
			c.draining = true
			closeUncertain = true
		}
		if c.closingSessionIDs[sid] == doneCh {
			delete(c.closingSessionIDs, sid)
		}
		if c.reservedSlots > 0 {
			c.reservedSlots--
		}
		if len(c.sessions) == 0 && c.reservedSlots == 0 && !c.exited && !c.closed {
			c.emptySince = time.Now()
			shouldReap = c.draining && !c.closing && c.onDrainedEmpty != nil
		}
		c.mu.Unlock()
		close(doneCh)

		if closeUncertain && c.onCloseUncertain != nil {
			c.onCloseUncertain(c)
		}
	}

	if shouldReap {
		go c.onDrainedEmpty(c)
	}
}

// openSession 在已预占 1 个槽位的共享连接上建立或恢复逻辑 [*acpSession]。
// 本方法接管调用方预占的槽位：成功时将槽位原子转为 sessions 路由项，任意失败路径均负责释放槽位。
func (c *acpMuxConnection) openSession(
	ctx context.Context,
	cfg ACPLaunchConfig,
	forceHTTPMCP bool,
) (*acpSession, error) {
	slotTransferred := false
	var preRegistered acp.SessionId
	var sess *acpSession
	defer func() {
		if !slotTransferred {
			if preRegistered != "" && sess != nil {
				c.mu.Lock()
				if c.sessions[preRegistered] == sess {
					delete(c.sessions, preRegistered)
				}
				c.mu.Unlock()
			}
			c.releaseReservedSlot()
		}
	}()

	if ctx == nil {
		ctx = context.Background()
	}
	if c.isDead() {
		return nil, errACPMuxConnClosed
	}

	c.mu.Lock()
	c.openedSessions++
	c.mu.Unlock()

	workspaceRoot, effectiveCWD, err := normalizeACPWorkspacePaths(cfg.WorkspaceRoot, cfg.EffectiveCWD)
	if err != nil {
		return nil, err
	}

	kind := cfg.Kind
	if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		kind = corev1.HarnessKind_HARNESS_KIND_ACP
	}

	allowedPaths := buildACPAllowedPaths(
		cfg.ProjectID,
		workspaceRoot,
		effectiveCWD,
		cfg.AdditionalDirs,
		cfg.SandboxAllowedPaths,
	)

	caps := buildACPObservedCapabilities(kind, c.initResp, cfg.NonStreamingOutput, cfg.SupportsSkillIsolation)

	// 共享连接池绝不注入 stdio MCP shim（forbidStdio = true），杜绝关闭会话后遗留子进程。
	mcpServers := buildACPMcpServersWithMode(cfg.MCPBridge, c.initResp.AgentCapabilities.McpCapabilities, forceHTTPMCP, true)
	addDirs := prepareACPAdditionalDirs(cfg.AdditionalDirs, c.supportsAdditionalDirs)
	initialAddDirsFP := ""
	if c.supportsAdditionalDirs {
		initialAddDirsFP = fingerprintNormalizedDirs(addDirs)
	}
	effectiveSysPrompt := resolveEffectiveACPSystemPrompt(cfg, len(mcpServers) > 0)
	sysPrompt, sysPromptMeta, fallbackSysPrompt := prepareACPSystemPromptForAgent(effectiveSysPrompt, kind, c.initResp, cfg.DisableAgyMetaSystemPrompt)
	compactReminder := ""
	if len(mcpServers) > 0 {
		compactReminder = resolveCompactSkillReminder(cfg)
	}

	sess = &acpSession{
		sessionID:              strings.TrimSpace(cfg.SessionID),
		kind:                   kind,
		providerID:             contracts.ResolveEffectiveProviderID(cfg.ProviderID, kind),
		projectID:              strings.TrimSpace(cfg.ProjectID),
		workspaceRoot:          workspaceRoot,
		effectiveCWD:           effectiveCWD,
		staticAddDirs:          mergeAllowedDirs(cfg.StaticAdditionalDirs),
		allowedPaths:           allowedPaths,
		allowedLogRoots:        buildACPAllowedLogRoots(cfg, workspaceRoot, effectiveCWD, allowedPaths),
		caps:                   caps,
		supportsClose:          c.supportsClose,
		supportsDelete:         c.supportsDelete,
		supportsFork:           c.supportsFork,
		supportsResume:         c.supportsResume,
		supportsLoad:           c.supportsLoad,
		supportsAdditionalDirs: c.supportsAdditionalDirs,
		promptImageKnown:       true,
		supportsPromptImage:    c.supportsPromptImage || kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		agyTurnUsage:           kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY && hasAgyTurnUsageCapability(c.initResp),
		enableElicitation:      c.enableElicitation,
		enableTerminalHost:     c.enableTerminalHost,
		managedTerminal:        c.managedTerminal,
		purgeProfileJSON:       strings.TrimSpace(cfg.PurgeProfileJSON),
		mcpServers:             mcpServers,
		addDirs:                addDirs,
		sysPrompt:              sysPrompt,
		sysPromptMeta:          sysPromptMeta,
		fallbackSystemPrompt:   fallbackSysPrompt,
		compactSkillReminder:   compactReminder,
		initialAddDirsFP:       initialAddDirsFP,
		autoApprovePermissions: cfg.AutoApprovePermissions,
		restartOnModeSwitch:    cfg.RestartOnModeSwitch,
		pooled:                 true,
		sharedConn:             c,
		bucketKey:              c.bucketHash,
		proc:                   c.proc,
		stderrBuf:              c.stderrBuf,
		conn:                   c.conn,
		events:                 make(chan contracts.CanonicalEvent, defaultEventBufSize),
		pendingSystemPrompt:    fallbackSysPrompt,
		toolCalls:              make(map[string]*trackedToolCall),
		pendingApprovals:       make(map[string]*pendingApproval),
		managedTerminals:       make(map[string]struct{}),
		terminalSessionOwners:  make(map[string]string),
		closedCh:               make(chan struct{}),
		eventsClosed:           make(chan struct{}),
		procWaitDone:           c.procWaitDone,
	}
	sess.initBGTracker(cfg.PromoteAfter, nil)

	var (
		acpSessID     acp.SessionId
		configOptions []acp.SessionConfigOption
		modeState     *acp.SessionModeState
		resumed       bool
	)

	// 若带有历史 ExternalSessionID，须在同一连接锁内核验关闭屏障与占用唯一性后再发恢复 RPC，
	// 严禁在目标 ID 已被同连接另一会话占用时仍向对端发送 resume/load 干扰原会话。
	if extID := strings.TrimSpace(cfg.ExternalSessionID); extID != "" {
		targetID := acp.SessionId(extID)
		for {
			if waitErr := c.waitSessionClosing(ctx, targetID); waitErr != nil {
				return nil, waitErr
			}
			c.mu.Lock()
			if c.exited || c.closed {
				c.mu.Unlock()
				return nil, errACPMuxConnClosed
			}
			if c.closingSessionIDs[targetID] != nil {
				c.mu.Unlock()
				continue
			}
			if c.sessions[targetID] != nil {
				c.mu.Unlock()
				return nil, fmt.Errorf("%w: %q", errACPDuplicateSessionID, targetID)
			}
			c.sessions[targetID] = sess
			preRegistered = targetID
			c.mu.Unlock()
			break
		}

		sessionMeta := buildACPSessionMeta(sysPromptMeta, cfg.ProviderID, cfg.AutoApprovePermissions)
		switch {
		case c.supportsResume:
			resResp, resErr := c.conn.ResumeSession(ctx, acp.ResumeSessionRequest{
				SessionId:             targetID,
				Cwd:                   effectiveCWD,
				McpServers:            mcpServers,
				AdditionalDirectories: addDirs,
				SystemPrompt:          sysPrompt,
				Meta:                  sessionMeta,
			})
			if resErr == nil {
				acpSessID = targetID
				configOptions = resResp.ConfigOptions
				modeState = resResp.Modes
				resumed = true
			}
		case c.supportsLoad:
			loadResp, loadErr := c.conn.LoadSession(ctx, acp.LoadSessionRequest{
				SessionId:             targetID,
				Cwd:                   effectiveCWD,
				McpServers:            mcpServers,
				AdditionalDirectories: addDirs,
				SystemPrompt:          sysPrompt,
				Meta:                  sessionMeta,
			})
			if loadErr == nil {
				acpSessID = targetID
				configOptions = loadResp.ConfigOptions
				modeState = loadResp.Modes
				resumed = true
			}
		}

		if resumed {
			// 恢复/模式重启已有历史会话时严禁重注 Tier C <system_instructions> 污染历史中部（design/0095）。
			sess.pendingSystemPrompt = ""
		}

		if !resumed && preRegistered != "" {
			c.mu.Lock()
			if c.sessions[preRegistered] == sess {
				delete(c.sessions, preRegistered)
			}
			c.mu.Unlock()
			preRegistered = ""
		}
		if !resumed && ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}

	if !resumed {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		sessionMeta := buildACPSessionMeta(sysPromptMeta, cfg.ProviderID, cfg.AutoApprovePermissions)
		newResp, newErr := c.conn.NewSession(ctx, acp.NewSessionRequest{
			Cwd:                   effectiveCWD,
			McpServers:            mcpServers,
			AdditionalDirectories: addDirs,
			SystemPrompt:          sysPrompt,
			Meta:                  sessionMeta,
		})
		if newErr != nil {
			if isACPAuthRequiredError(newErr) {
				return nil, buildACPAuthRequiredError(cfg.ProviderID, cfg.Label, newErr, c.initResp.AuthMethods)
			}
			tail := strings.TrimSpace(c.stderrBuf.String())
			if tail != "" {
				return nil, fmt.Errorf("acp session/new failed: %w (stderr: %s)", newErr, tail)
			}
			return nil, fmt.Errorf("acp session/new failed: %w", newErr)
		}
		acpSessID = newResp.SessionId
		configOptions = newResp.ConfigOptions
		modeState = newResp.Modes
	}

	sess.mu.Lock()
	sess.externalSessionID = string(acpSessID)
	if modeState != nil {
		sess.availableModes = append([]acp.SessionMode(nil), modeState.AvailableModes...)
		sess.currentMode = string(modeState.CurrentModeId)
	}
	sess.mu.Unlock()
	sess.setConfigOptions(configOptions)

	// 原子校验连接存活与 SessionId 唯一性，并将预占槽位转为路由表正式条目。
	c.mu.Lock()
	if c.exited || c.closed {
		if preRegistered != "" && c.sessions[preRegistered] == sess {
			delete(c.sessions, preRegistered)
		}
		c.mu.Unlock()
		return nil, errACPMuxConnClosed
	}
	if existing, exists := c.sessions[acpSessID]; exists && existing != sess {
		if preRegistered != "" && c.sessions[preRegistered] == sess {
			delete(c.sessions, preRegistered)
		}
		c.mu.Unlock()
		return nil, fmt.Errorf("%w: %q", errACPDuplicateSessionID, acpSessID)
	}
	c.sessions[acpSessID] = sess
	if c.reservedSlots > 0 {
		c.reservedSlots--
	}
	c.emptySince = time.Time{}
	slotTransferred = true
	c.mu.Unlock()

	// 路由挂载完成后再下发初始 mode/model/effort，确保对端推送的 ConfigOptionUpdate 准确落入本会话。
	sess.applyInitialSessionOptions(ctx, acpSessID, cfg, configOptions)

	return sess, nil
}

func (c *acpMuxConnection) observedCapabilities(cfg ACPLaunchConfig) *corev1.HarnessCapabilities {
	kind := cfg.Kind
	if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		kind = corev1.HarnessKind_HARNESS_KIND_ACP
	}
	return buildACPObservedCapabilities(kind, c.initResp, cfg.NonStreamingOutput, cfg.SupportsSkillIsolation)
}

// warmupSessionConfigOptions 在已预占 1 个槽位的共享连接上探测实时动态配置项并立即释放槽位（零新开进程、零路由污染）。
// 当代理声明支持 `session/options` 时优先调用零建会接口 `UnstableSessionOptions`；失败或未声明时降级走 `session/new` + `session/close`。
func (c *acpMuxConnection) warmupSessionConfigOptions(
	ctx context.Context,
	tmpDir string,
	autoApprove bool,
) ([]*corev1.SessionConfigOption, error) {
	defer c.releaseReservedSlot()

	if ctx == nil {
		ctx = context.Background()
	}
	if c.isDead() {
		return nil, errACPMuxConnClosed
	}

	c.mu.Lock()
	c.openedSessions++
	c.mu.Unlock()

	absDir, err := filepath.Abs(tmpDir)
	if err != nil {
		return nil, fmt.Errorf("resolve warmup temp dir: %w", err)
	}

	if c.supportsOptions && absDir != "" && c.conn != nil {
		optResp, optErr := c.conn.UnstableSessionOptions(ctx, acp.UnstableSessionOptionsRequest{
			Cwd: absDir,
		})
		if optErr == nil {
			return convertACPConfigOptions(optResp.ConfigOptions, autoApprove), nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if c.isDead() {
			return nil, errACPMuxConnClosed
		}
	}

	newResp, err := c.conn.NewSession(ctx, acp.NewSessionRequest{
		Cwd:        absDir,
		McpServers: []acp.McpServer{},
	})
	if err != nil {
		tail := strings.TrimSpace(c.stderrBuf.String())
		if tail != "" {
			return nil, fmt.Errorf("acp warmup session/new failed: %w (stderr: %s)", err, tail)
		}
		return nil, fmt.Errorf("acp warmup session/new failed: %w", err)
	}

	opts := convertACPConfigOptions(newResp.ConfigOptions, autoApprove)
	if newResp.SessionId != "" && !c.isDead() {
		opts = probeACPPerModelEffortsViaSetter(ctx, opts, func(probeCtx context.Context, modelOptionID, modelValue string) ([]*corev1.SessionConfigOption, error) {
			resp, setErr := c.conn.SetSessionConfigOption(probeCtx, acp.SetSessionConfigOptionRequest{
				ValueId: &acp.SetSessionConfigOptionValueId{
					SessionId: newResp.SessionId,
					ConfigId:  acp.SessionConfigId(modelOptionID),
					Value:     acp.SessionConfigValueId(modelValue),
				},
			})
			if setErr != nil {
				return nil, setErr
			}
			if len(resp.ConfigOptions) == 0 {
				return nil, nil
			}
			return convertACPConfigOptions(resp.ConfigOptions, autoApprove), nil
		})
	}

	if c.supportsClose && newResp.SessionId != "" && !c.isDead() {
		doneCh := make(chan struct{})
		c.mu.Lock()
		c.closingSessionIDs[newResp.SessionId] = doneCh
		c.mu.Unlock()

		closeCtx, cancel := context.WithTimeout(context.Background(), defaultACPCloseRPCWait)
		_, _ = c.conn.CloseSession(closeCtx, acp.CloseSessionRequest{
			SessionId: newResp.SessionId,
		})
		cancel()

		c.mu.Lock()
		if c.closingSessionIDs[newResp.SessionId] == doneCh {
			delete(c.closingSessionIDs, newResp.SessionId)
		}
		c.mu.Unlock()
		close(doneCh)
	}

	return opts, nil
}

// Close 幂等关闭共享 ACP 复用连接、关闭子进程标准输入并清理底层进程树。
func (c *acpMuxConnection) Close(ctx context.Context) error {
	var closeErr error
	c.closeOnce.Do(func() {
		if ctx == nil {
			ctx = context.Background()
		}

		c.mu.Lock()
		c.closing = true
		c.draining = true
		c.mu.Unlock()

		if c.stdinW != nil {
			_ = c.stdinW.Close()
		}
		if c.proc != nil {
			if err := c.proc.Kill(); err != nil {
				closeErr = err
			}
		}
		if c.stdoutR != nil {
			_ = c.stdoutR.Close()
		}

		select {
		case <-c.watchDone:
		case <-ctx.Done():
			if closeErr == nil {
				closeErr = ctx.Err()
			}
		case <-time.After(5 * time.Second):
		}
		if c.poolWorkDir != "" {
			_ = os.RemoveAll(c.poolWorkDir)
		}
	})
	return closeErr
}

func (c *acpMuxConnection) watchProcess() {
	defer close(c.watchDone)

	var waitErr error
	if c.proc != nil {
		waitErr = c.proc.Wait()
	}
	if c.poolWorkDir != "" {
		_ = os.RemoveAll(c.poolWorkDir)
	}

	// 进程退出后立即回调池摘除本故障连接（不持 c.mu，严守锁序），杜绝后续新建会话命中僵尸连接。
	if c.onProcessExit != nil {
		c.onProcessExit(c)
	}

	c.mu.Lock()
	c.exited = true
	c.exitErr = waitErr
	parentClosing := c.closing
	activeSessions := make([]*acpSession, 0, len(c.sessions))
	for _, sess := range c.sessions {
		if sess != nil {
			activeSessions = append(activeSessions, sess)
		}
	}
	c.sessions = make(map[acp.SessionId]*acpSession)
	c.childSessions = make(map[acp.SessionId]*acpSubagentBinding)
	c.terminalOwners = make(map[string]string)
	c.earlyChildUpdates = nil
	c.earlyChildOrder = nil
	c.mu.Unlock()

	// 先将退出错误同步写入各逻辑会话，再广播 procWaitDone，保证唤醒的 runTurn 读取到完整退出上下文。
	for _, sess := range activeSessions {
		sess.markParentExited(waitErr)
	}
	close(c.procWaitDone)

	stderrTail := ""
	if c.stderrBuf != nil {
		stderrTail = strings.TrimSpace(c.stderrBuf.String())
	}

	var wg sync.WaitGroup
	for _, sess := range activeSessions {
		wg.Add(1)
		go func(s *acpSession) {
			defer wg.Done()
			s.handleSharedProcessExit(waitErr, stderrTail, parentClosing)
		}(sess)
	}
	wg.Wait()

	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
}
