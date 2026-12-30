package external

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 公开认证与注销协调器构造
// ==============================

// 认证流程公开错误码（design/0046 §5）。
const (
	AuthErrInvalidProvider   = "INVALID_PROVIDER"
	AuthErrNotInstalled      = "NOT_INSTALLED"
	AuthErrNoAuthMethods     = "NO_AUTH_METHODS"
	AuthErrMethodNotFound    = "METHOD_NOT_FOUND"
	AuthErrTerminalMissing   = "AUTH_TERMINAL_UNAVAILABLE"
	AuthErrTerminalFailed    = "TERMINAL_AUTH_FAILED"
	AuthErrAuthenticateError = "AUTHENTICATE_FAILED"
	AuthErrVerifyFailed      = "VERIFY_FAILED"
)

// ACPAuthCoordinatorOptions 定义构造 [ACPAuthCoordinator] 所需的注册表、监督器与隔离 PTY 运行器。
type ACPAuthCoordinatorOptions struct {
	Registry     *harness.Registry             // 所属 Harness 注册表
	Config       contracts.ConfigManager       // 配置管理器
	Supervisor   *supervisor.ProcessSupervisor // 子进程监督器
	AuthTerminal contracts.AuthTerminalRunner  // 隔离认证 PTY 运行器（由 internal/background 实现经 contracts 注入）
	NetworkProxy *netproxy.Manager             // 可选守护进程统一网络代理管理器（nil-safe）
}

// ACPAuthCoordinator 实现 [contracts.HarnessAuthProvider]，统一编排 ACP 代理的
// `agent` OAuth（含 URL Elicitation 防死锁推送）、`terminal` 隔离 PTY 交互登录、
// 登录后 `session/new` 闭环复核以及 `logout` 注销清理。
type ACPAuthCoordinator struct {
	reg          *harness.Registry
	cfg          contracts.ConfigManager
	sup          *supervisor.ProcessSupervisor
	authTerminal contracts.AuthTerminalRunner
	proxyMgr     atomic.Pointer[netproxy.Manager]

	mu               sync.Mutex
	accountAuthLocks sync.Map // map[string]*sync.Mutex 按 (provider_id, account_id) 单飞串行化认证与登出
}

// NewACPAuthCoordinator 构造 ACP 认证与注销协调器实例。
func NewACPAuthCoordinator(opts ACPAuthCoordinatorOptions) *ACPAuthCoordinator {
	c := &ACPAuthCoordinator{
		reg:          opts.Registry,
		cfg:          opts.Config,
		sup:          opts.Supervisor,
		authTerminal: opts.AuthTerminal,
	}
	c.proxyMgr.Store(opts.NetworkProxy)
	return c
}

// SetNetworkProxy 动态注入或替换守护进程统一网络代理管理器（nil-safe）。
func (c *ACPAuthCoordinator) SetNetworkProxy(mgr *netproxy.Manager) {
	if c == nil {
		return
	}
	c.proxyMgr.Store(mgr)
}

func (c *ACPAuthCoordinator) networkProxy() *netproxy.Manager {
	if c == nil {
		return nil
	}
	return c.proxyMgr.Load()
}

// SetAuthTerminalRunner 动态挂载或更新隔离认证 PTY 运行器。
func (c *ACPAuthCoordinator) SetAuthTerminalRunner(runner contracts.AuthTerminalRunner) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.authTerminal = runner
	c.mu.Unlock()
}

// StartHarnessAuth 实现 [contracts.HarnessAuthProvider.StartHarnessAuth]。
func (c *ACPAuthCoordinator) StartHarnessAuth(
	ctx context.Context,
	rawProviderID string,
	methodID string,
	emit func(*corev1.StartHarnessAuthResponse) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	pid := contracts.NormalizeProviderID(rawProviderID)
	send := func(frame *corev1.StartHarnessAuthResponse) error {
		if emit == nil || frame == nil {
			return nil
		}
		if frame.ProviderId == "" {
			frame.ProviderId = pid
		}
		return emit(frame)
	}
	sendFail := func(code, msg, mtype string) error {
		return send(&corev1.StartHarnessAuthResponse{
			ProviderId: pid,
			Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_FAILED,
			MethodType: mtype,
			Completed:  false,
			Message:    msg,
			ErrorCode:  code,
		})
	}

	if pid == "" {
		return sendFail(AuthErrInvalidProvider, "provider_id is required", "")
	}

	resolved, drv, err := c.resolveAuthLaunchTarget(ctx, pid)
	if err != nil {
		return sendFail(AuthErrNotInstalled, err.Error(), "")
	}

	loc := i18n.LocaleFromContext(ctx)
	if err := send(&corev1.StartHarnessAuthResponse{
		ProviderId: pid,
		Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_STARTING,
		Message:    i18n.T(loc, "harness.auth_starting", nil),
	}); err != nil {
		return err
	}

	// 1. 启动临时 ACP 进程执行 initialize，采集真实 AuthMethods 与代理能力。
	proc, conn, handler, initResp, err := c.startAuthACPProcess(ctx, pid, resolved, send)
	if err != nil {
		return sendFail(AuthErrAuthenticateError, i18n.T(loc, "harness.auth_init_failed", map[string]string{"error": err.Error()}), "")
	}
	defer proc.close()

	methods := extractACPAuthMethodSpecs(initResp.AuthMethods)
	canLogout := initResp.AgentCapabilities.Auth.Logout != nil
	if len(methods) == 0 {
		// 代理未声明 AuthMethods 时，直接通过 session/new 检测是否已就绪。
		if verifyErr := c.verifySessionNew(ctx, conn, initResp, resolved.workDir); verifyErr == nil {
			if drv != nil {
				drv.RecordObservedAuthState(corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED, methods, canLogout)
			}
			c.invalidateProvider(pid)
			return send(&corev1.StartHarnessAuthResponse{
				ProviderId: pid,
				Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_COMPLETED,
				Completed:  true,
				Message:    i18n.T(loc, "harness.auth_ready", nil),
			})
		}
		return sendFail(AuthErrNoAuthMethods, i18n.T(loc, "harness.auth_no_methods", nil), "")
	}

	selected, ok := selectAuthMethodForProvider(pid, methods, methodID)
	if !ok {
		return sendFail(AuthErrMethodNotFound, i18n.T(loc, "harness.auth_method_not_found", map[string]string{"method": methodID}), "")
	}

	switch selected.Type {
	case "terminal":
		// terminal 认证使用独立隔离 PTY 运行代理登录子命令，先释放临时 initialize 连接避免文件锁冲突。
		proc.close()
		return c.runTerminalAuthFlow(ctx, pid, resolved, drv, selected, methods, canLogout, send)
	default:
		return c.runAgentAuthFlow(ctx, pid, resolved, drv, conn, handler, initResp, selected, methods, canLogout, send)
	}
}

// LogoutHarness 实现 [contracts.HarnessAuthProvider.LogoutHarness]。
func (c *ACPAuthCoordinator) LogoutHarness(ctx context.Context, rawProviderID string) (*corev1.LogoutHarnessResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	pid := contracts.NormalizeProviderID(rawProviderID)
	if pid == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}

	loc := i18n.LocaleFromContext(ctx)
	resolved, drv, err := c.resolveAuthLaunchTarget(ctx, pid)
	if err != nil {
		c.invalidateProvider(pid)
		return &corev1.LogoutHarnessResponse{
			ProviderId: pid,
			LoggedOut:  false,
			Message:    i18n.T(loc, "harness.auth_not_installed", map[string]string{"error": err.Error()}),
		}, nil
	}

	proc, conn, _, initResp, err := c.startAuthACPProcess(ctx, pid, resolved, nil)
	if err != nil {
		c.invalidateProvider(pid)
		return &corev1.LogoutHarnessResponse{
			ProviderId: pid,
			LoggedOut:  false,
			Message:    i18n.T(loc, "harness.auth_logout_connect_failed", map[string]string{"error": err.Error()}),
		}, nil
	}
	defer proc.close()

	methods := extractACPAuthMethodSpecs(initResp.AuthMethods)
	if initResp.AgentCapabilities.Auth.Logout == nil {
		c.invalidateProvider(pid)
		return &corev1.LogoutHarnessResponse{
			ProviderId: pid,
			LoggedOut:  false,
			Message:    i18n.T(loc, "harness.auth_logout_unsupported", nil),
		}, nil
	}

	if _, err := conn.Logout(ctx, acp.LogoutRequest{}); err != nil {
		return &corev1.LogoutHarnessResponse{
			ProviderId: pid,
			LoggedOut:  false,
			Message:    i18n.T(loc, "harness.auth_logout_failed", map[string]string{"error": err.Error()}),
		}, nil
	}
	if drv != nil {
		drv.RecordObservedAuthState(corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED, methods, true)
	}
	c.invalidateProvider(pid)
	return &corev1.LogoutHarnessResponse{
		ProviderId: pid,
		LoggedOut:  true,
		Message:    i18n.T(loc, "harness.auth_logout_done", nil),
	}, nil
}

// ==============================
// 私有认证模式编排（agent / terminal / 复核）
// ==============================

var _ contracts.HarnessAuthProvider = (*ACPAuthCoordinator)(nil)

type authLaunchTarget struct {
	providerID     string
	binaryPath     string
	acpArgs        []string
	authBaseCmd    string   // 供 terminal 认证复用：未经 Windows .cmd 包装的原始入口命令
	authPrefixArgs []string // 供 terminal 认证复用：需保留的调用前缀（如 npx --yes <pkg> / uvx <pkg>）
	env            []string
	workDir        string
}

func (c *ACPAuthCoordinator) runAgentAuthFlow(
	ctx context.Context,
	pid string,
	target authLaunchTarget,
	drv *ACPProfileDriver,
	conn *acp.ClientSideConnection,
	handler *authClientHandler,
	initResp acp.InitializeResponse,
	selected contracts.AuthMethodSpec,
	allMethods []contracts.AuthMethodSpec,
	canLogout bool,
	send func(*corev1.StartHarnessAuthResponse) error,
) error {
	loc := i18n.LocaleFromContext(ctx)
	_ = handler
	if _, err := conn.Authenticate(ctx, acp.AuthenticateRequest{
		MethodId: acp.AuthMethodId(selected.ID),
	}); err != nil {
		return send(&corev1.StartHarnessAuthResponse{
			ProviderId: pid,
			Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_FAILED,
			MethodType: "agent",
			Completed:  false,
			Message:    i18n.T(loc, "harness.auth_incomplete", map[string]string{"error": err.Error()}),
			ErrorCode:  AuthErrAuthenticateError,
		})
	}

	if err := send(&corev1.StartHarnessAuthResponse{
		ProviderId: pid,
		Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_VERIFYING,
		MethodType: "agent",
		Message:    i18n.T(loc, "harness.auth_verifying", nil),
	}); err != nil {
		return err
	}

	if err := c.verifySessionNew(ctx, conn, initResp, target.workDir); err != nil {
		return send(&corev1.StartHarnessAuthResponse{
			ProviderId: pid,
			Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_FAILED,
			MethodType: "agent",
			Completed:  false,
			Message:    i18n.T(loc, "harness.auth_verify_failed", map[string]string{"error": err.Error()}),
			ErrorCode:  AuthErrVerifyFailed,
		})
	}

	if drv != nil {
		drv.RecordObservedAuthState(corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED, allMethods, canLogout)
	}
	c.invalidateProvider(pid)
	return send(&corev1.StartHarnessAuthResponse{
		ProviderId: pid,
		Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_COMPLETED,
		MethodType: "agent",
		Completed:  true,
		Message:    i18n.T(loc, "harness.auth_completed", nil),
	})
}

func (c *ACPAuthCoordinator) runTerminalAuthFlow(
	ctx context.Context,
	pid string,
	target authLaunchTarget,
	drv *ACPProfileDriver,
	selected contracts.AuthMethodSpec,
	allMethods []contracts.AuthMethodSpec,
	canLogout bool,
	send func(*corev1.StartHarnessAuthResponse) error,
) error {
	loc := i18n.LocaleFromContext(ctx)
	c.mu.Lock()
	runner := c.authTerminal
	c.mu.Unlock()
	if runner == nil {
		return send(&corev1.StartHarnessAuthResponse{
			ProviderId: pid,
			Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_FAILED,
			MethodType: "terminal",
			Completed:  false,
			Message:    i18n.T(loc, "harness.auth_terminal_disabled", nil),
			ErrorCode:  AuthErrTerminalMissing,
		})
	}

	baseCmd := strings.TrimSpace(target.authBaseCmd)
	if baseCmd == "" {
		baseCmd = target.binaryPath
	}
	termArgs := make([]string, 0, len(target.authPrefixArgs)+len(selected.Args))
	termArgs = append(termArgs, target.authPrefixArgs...)
	termArgs = append(termArgs, selected.Args...)
	cmdPath, wrappedArgs := wrapWindowsCmdIfNeeded(baseCmd, termArgs)
	mergedEnv := netproxy.FinalizeChildEnv(mergeProfileEnvSlice(target.env, selected.Env))

	taskID, doneCh, err := runner.StartAuthPty(ctx, contracts.AuthPtySpec{
		ProviderID: pid,
		Command:    cmdPath,
		Args:       wrappedArgs,
		Env:        mergedEnv,
		Dir:        target.workDir,
		Cols:       100,
		Rows:       30,
	})
	if err != nil {
		return send(&corev1.StartHarnessAuthResponse{
			ProviderId: pid,
			Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_FAILED,
			MethodType: "terminal",
			Completed:  false,
			Message:    fmt.Sprintf("启动交互认证终端失败: %v", err),
			ErrorCode:  AuthErrTerminalFailed,
		})
	}

	if err := send(&corev1.StartHarnessAuthResponse{
		ProviderId: pid,
		Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_TERMINAL_REQUIRED,
		MethodType: "terminal",
		PtyTaskId:  taskID,
		Message:    "请在认证终端中完成登录操作",
	}); err != nil {
		return err
	}

	var exitRes contracts.AuthPtyExit
	select {
	case <-ctx.Done():
		return ctx.Err()
	case res, ok := <-doneCh:
		if !ok {
			return send(&corev1.StartHarnessAuthResponse{
				ProviderId: pid,
				Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_FAILED,
				MethodType: "terminal",
				PtyTaskId:  taskID,
				Completed:  false,
				Message:    "认证终端意外关闭",
				ErrorCode:  AuthErrTerminalFailed,
			})
		}
		exitRes = res
	}

	if exitRes.Err != nil || exitRes.ExitCode != 0 {
		detail := fmt.Sprintf("认证终端退出码 %d", exitRes.ExitCode)
		if exitRes.Err != nil {
			detail = exitRes.Err.Error()
		}
		return send(&corev1.StartHarnessAuthResponse{
			ProviderId: pid,
			Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_FAILED,
			MethodType: "terminal",
			PtyTaskId:  taskID,
			Completed:  false,
			Message:    fmt.Sprintf("终端登录未完成（%s）", detail),
			ErrorCode:  AuthErrTerminalFailed,
		})
	}

	if err := send(&corev1.StartHarnessAuthResponse{
		ProviderId: pid,
		Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_VERIFYING,
		MethodType: "terminal",
		PtyTaskId:  taskID,
		Message:    "正在校验认证结果",
	}); err != nil {
		return err
	}

	// 启动新一轮临时 ACP 握手并尝试 session/new，确保凭据真实生效。
	verifyProc, verifyConn, _, verifyInit, err := c.startAuthACPProcess(ctx, pid, target, nil)
	if err != nil {
		return send(&corev1.StartHarnessAuthResponse{
			ProviderId: pid,
			Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_FAILED,
			MethodType: "terminal",
			PtyTaskId:  taskID,
			Completed:  false,
			Message:    fmt.Sprintf("认证复核启动失败: %v", err),
			ErrorCode:  AuthErrVerifyFailed,
		})
	}
	defer verifyProc.close()

	if err := c.verifySessionNew(ctx, verifyConn, verifyInit, target.workDir); err != nil {
		return send(&corev1.StartHarnessAuthResponse{
			ProviderId: pid,
			Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_FAILED,
			MethodType: "terminal",
			PtyTaskId:  taskID,
			Completed:  false,
			Message:    fmt.Sprintf("认证复核未通过，请确认登录是否成功: %v", err),
			ErrorCode:  AuthErrVerifyFailed,
		})
	}

	if drv != nil {
		drv.RecordObservedAuthState(corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED, allMethods, canLogout)
	}
	c.invalidateProvider(pid)
	return send(&corev1.StartHarnessAuthResponse{
		ProviderId: pid,
		Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_COMPLETED,
		MethodType: "terminal",
		PtyTaskId:  taskID,
		Completed:  true,
		Message:    "登录已完成",
	})
}

func (c *ACPAuthCoordinator) verifySessionNew(
	ctx context.Context,
	conn *acp.ClientSideConnection,
	initResp acp.InitializeResponse,
	workDir string,
) error {
	verifyCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	resp, err := conn.NewSession(verifyCtx, acp.NewSessionRequest{
		Cwd:        workDir,
		McpServers: []acp.McpServer{},
	})
	if err != nil {
		return err
	}
	if initResp.AgentCapabilities.SessionCapabilities.Close != nil && resp.SessionId != "" {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		_, _ = conn.CloseSession(closeCtx, acp.CloseSessionRequest{SessionId: resp.SessionId})
		closeCancel()
	}
	return nil
}

// ==============================
// 私有临时 ACP 进程、专用 ClientHandler 与目标解析
// ==============================

type managedAuthACPProc struct {
	stdinW  io.Closer
	stdoutR io.Closer
	mp      *supervisor.ManagedProcess
	once    sync.Once
}

func (p *managedAuthACPProc) close() {
	if p == nil {
		return
	}
	p.once.Do(func() {
		if p.stdinW != nil {
			_ = p.stdinW.Close()
		}
		if p.stdoutR != nil {
			_ = p.stdoutR.Close()
		}
		if p.mp != nil {
			_ = p.mp.Kill()
			_ = p.mp.Wait()
		}
	})
}

func (c *ACPAuthCoordinator) startAuthACPProcess(
	ctx context.Context,
	pid string,
	target authLaunchTarget,
	send func(*corev1.StartHarnessAuthResponse) error,
) (*managedAuthACPProc, *acp.ClientSideConnection, *authClientHandler, acp.InitializeResponse, error) {
	sup := c.sup
	if sup == nil {
		created, sErr := supervisor.NewProcessSupervisor(os.TempDir(), "auth")
		if sErr != nil {
			return nil, nil, nil, acp.InitializeResponse{}, fmt.Errorf("create auth process supervisor: %w", sErr)
		}
		sup = created
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, nil, nil, acp.InitializeResponse{}, err
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return nil, nil, nil, acp.InitializeResponse{}, err
	}

	authEnv := target.env
	if len(authEnv) > 0 {
		authEnv = netproxy.FinalizeChildEnv(authEnv)
	}
	stderrBuf := newTailBuffer(defaultStderrTailBytes)
	cmdPath, wrappedArgs := wrapWindowsCmdIfNeeded(target.binaryPath, target.acpArgs)
	mp, err := sup.StartCommand(ctx, supervisor.ProcessSpec{
		Name:   cmdPath,
		Args:   wrappedArgs,
		Dir:    target.workDir,
		Env:    authEnv,
		Stdin:  stdinR,
		Stdout: stdoutW,
		Stderr: stderrBuf,
		Scope:  "harness-auth",
		Label:  pid + "-auth",
	})
	_ = stdinR.Close()
	_ = stdoutW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		return nil, nil, nil, acp.InitializeResponse{}, err
	}

	proc := &managedAuthACPProc{stdinW: stdinW, stdoutR: stdoutR, mp: mp}
	handler := &authClientHandler{providerID: pid, send: send}
	conn := acp.NewClientSideConnection(handler, stdinW, stdoutR)
	conn.SetLogger(newACPSDKLogger("acp_auth", pid, pid+"-auth"))

	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	initResp, err := conn.Initialize(initCtx, acp.InitializeRequest{
		ProtocolVersion: acp.ProtocolVersionNumber,
		ClientInfo: &acp.Implementation{
			Name:    "verdor-daemon",
			Version: "1.0.0",
		},
		ClientCapabilities: acp.ClientCapabilities{
			Auth: acp.AuthCapabilities{
				Terminal: true,
			},
			Elicitation: &acp.ElicitationCapabilities{
				Url: &acp.ElicitationUrlCapabilities{},
			},
		},
	})
	if err != nil {
		proc.close()
		return nil, nil, nil, acp.InitializeResponse{}, fmt.Errorf("%s", formatACPErrorWithStderr("initialize", err, stderrBuf))
	}
	return proc, conn, handler, initResp, nil
}

// authClientHandler 为认证阶段专用 ACP Client 实现：
// 收到代理下发的 URL Elicitation 时立即推送 URL_REQUIRED 帧并返回 accepted，绝不阻塞死锁。
type authClientHandler struct {
	providerID string
	send       func(*corev1.StartHarnessAuthResponse) error
}

// ReadTextFile 实现 [acp.Client]，认证阶段拒绝所有文件系统读取回调。
func (h *authClientHandler) ReadTextFile(_ context.Context, _ acp.ReadTextFileRequest) (acp.ReadTextFileResponse, error) {
	return acp.ReadTextFileResponse{}, acp.NewMethodNotFound("fs/read_text_file")
}

// WriteTextFile 实现 [acp.Client]，认证阶段拒绝所有文件系统写入回调。
func (h *authClientHandler) WriteTextFile(_ context.Context, _ acp.WriteTextFileRequest) (acp.WriteTextFileResponse, error) {
	return acp.WriteTextFileResponse{}, acp.NewMethodNotFound("fs/write_text_file")
}

// RequestPermission 实现 [acp.Client]，认证阶段自动取消所有工具权限请求。
func (h *authClientHandler) RequestPermission(_ context.Context, _ acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
	return acp.RequestPermissionResponse{
		Outcome: acp.RequestPermissionOutcome{
			Cancelled: &acp.RequestPermissionOutcomeCancelled{Outcome: "cancelled"},
		},
	}, nil
}

// SessionUpdate 实现 [acp.Client]，认证阶段忽略常规会话增量通知。
func (h *authClientHandler) SessionUpdate(_ context.Context, _ acp.SessionNotification) error {
	return nil
}

// CreateTerminal 实现 [acp.Client]，认证阶段不提供托管终端创建能力。
func (h *authClientHandler) CreateTerminal(_ context.Context, _ acp.CreateTerminalRequest) (acp.CreateTerminalResponse, error) {
	return acp.CreateTerminalResponse{}, acp.NewMethodNotFound("terminal/create")
}

// KillTerminal 实现 [acp.Client]，认证阶段不提供托管终端终止能力。
func (h *authClientHandler) KillTerminal(_ context.Context, _ acp.KillTerminalRequest) (acp.KillTerminalResponse, error) {
	return acp.KillTerminalResponse{}, acp.NewMethodNotFound("terminal/kill")
}

// TerminalOutput 实现 [acp.Client]，认证阶段不提供托管终端输出读取能力。
func (h *authClientHandler) TerminalOutput(_ context.Context, _ acp.TerminalOutputRequest) (acp.TerminalOutputResponse, error) {
	return acp.TerminalOutputResponse{}, acp.NewMethodNotFound("terminal/output")
}

// ReleaseTerminal 实现 [acp.Client]，认证阶段不提供托管终端释放能力。
func (h *authClientHandler) ReleaseTerminal(_ context.Context, _ acp.ReleaseTerminalRequest) (acp.ReleaseTerminalResponse, error) {
	return acp.ReleaseTerminalResponse{}, acp.NewMethodNotFound("terminal/release")
}

// WaitForTerminalExit 实现 [acp.Client]，认证阶段不提供托管终端等待退出能力。
func (h *authClientHandler) WaitForTerminalExit(_ context.Context, _ acp.WaitForTerminalExitRequest) (acp.WaitForTerminalExitResponse, error) {
	return acp.WaitForTerminalExitResponse{}, acp.NewMethodNotFound("terminal/wait_for_exit")
}

// CreateElicitation 实现 [acp.Client]，将代理下发的认证 URL 即时推送至认证流并返回接受以防阻塞。
func (h *authClientHandler) CreateElicitation(_ context.Context, req acp.CreateElicitationRequest) (acp.CreateElicitationResponse, error) {
	if req.Url != nil && strings.TrimSpace(req.Url.Url) != "" {
		if h.send != nil {
			msg := strings.TrimSpace(req.Url.Message)
			if msg == "" {
				msg = "请在浏览器中打开以下链接完成授权"
			}
			_ = h.send(&corev1.StartHarnessAuthResponse{
				ProviderId: h.providerID,
				Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_URL_REQUIRED,
				MethodType: "agent",
				AuthUrl:    strings.TrimSpace(req.Url.Url),
				Message:    msg,
			})
		}
		return acp.CreateElicitationResponse{
			Accept: &acp.CreateElicitationAccept{Action: "accept"},
		}, nil
	}
	return acp.CreateElicitationResponse{
		Decline: &acp.CreateElicitationDecline{Action: "decline"},
	}, nil
}

// CompleteElicitation 实现 [acp.Client]，认证阶段忽略表单完成通知。
func (h *authClientHandler) CompleteElicitation(_ context.Context, _ acp.CompleteElicitationNotification) error {
	return nil
}

func (c *ACPAuthCoordinator) resolveAuthLaunchTarget(ctx context.Context, pid string) (authLaunchTarget, *ACPProfileDriver, error) {
	if c.reg == nil {
		return authLaunchTarget{}, nil, fmt.Errorf("harness registry unavailable")
	}
	drv, ok := c.reg.DriverByProviderID(pid)
	if !ok || drv == nil {
		return authLaunchTarget{}, nil, fmt.Errorf("provider %q is not registered", pid)
	}

	var cfgEntry *contracts.HarnessConfigEntry
	if c.cfg != nil {
		if settings, err := c.cfg.Settings(ctx); err == nil && settings != nil && settings.Harnesses != nil {
			if e, exists := settings.Harnesses[pid]; exists {
				cp := e
				cfgEntry = &cp
			}
		}
	}

	workDir, _ := os.UserHomeDir()
	if strings.TrimSpace(workDir) == "" {
		workDir, _ = os.Getwd()
	}

	if profDrv, ok := drv.(*ACPProfileDriver); ok {
		resolved := profDrv.resolveTarget(ctx, cfgEntry, nil, false)
		if resolved.Err != nil || strings.TrimSpace(resolved.BinaryPath) == "" {
			reason := ""
			if resolved.Err != nil {
				reason = resolved.Err.Error()
			}
			return authLaunchTarget{}, profDrv, fmt.Errorf("%s 尚未安装或不可用（%s）", profDrv.profile.DisplayName, reason)
		}
		env := netproxy.FinalizeChildEnv(enrichedProcessEnv(mergeProfileEnvSlice(buildProcessEnvWithProxy(c.networkProxy(), cfgEntry, nil), resolved.ExtraEnv), filepath.Dir(resolved.BinaryPath)))
		baseCmd := resolved.AuthBaseCmd
		if baseCmd == "" {
			baseCmd = resolved.BinaryPath
		}
		return authLaunchTarget{
			providerID:     pid,
			binaryPath:     resolved.BinaryPath,
			acpArgs:        append([]string(nil), resolved.Args...),
			authBaseCmd:    baseCmd,
			authPrefixArgs: append([]string(nil), resolved.AuthPrefixArgs...),
			env:            env,
			workDir:        workDir,
		}, profDrv, nil
	}

	if agyDrv, ok := drv.(*AntigravityDriver); ok {
		daemonDir := agyDrv.daemonDir
		if daemonDir == "" && c.cfg != nil {
			daemonDir = strings.TrimSpace(c.cfg.Paths().DaemonDir)
		}
		resolved := resolveAntigravityLaunchTarget(cfgEntry, nil, daemonDir, antigravityProtocolACP)
		if resolved.err != nil {
			return authLaunchTarget{}, nil, fmt.Errorf("Antigravity 尚未安装")
		}
		if resolved.source == "managed" && resolved.managedManifest != nil {
			m := resolved.managedManifest
			return authLaunchTarget{
				providerID:     pid,
				binaryPath:     m.EntryCmd,
				acpArgs:        append([]string(nil), m.Args...),
				authBaseCmd:    m.EntryCmd,
				authPrefixArgs: deriveAntigravityAuthPrefixArgs(m.Args),
				env:            netproxy.FinalizeChildEnv(enrichedProcessEnv(mergeProfileEnvSlice(buildProcessEnvWithProxy(c.networkProxy(), cfgEntry, nil), m.Env), filepath.Dir(m.EntryCmd))),
				workDir:        workDir,
			}, nil, nil
		}
		agyEnv := enrichedProcessEnv(buildProcessEnvWithProxy(c.networkProxy(), cfgEntry, nil), filepath.Dir(resolved.binaryPath))
		if strings.TrimSpace(workDir) != "" && strings.TrimSpace(optionValueFromEnvSlice(agyEnv, "GEMINI_DIR")) == "" {
			agyEnv = setProcessEnvKey(agyEnv, "GEMINI_DIR", filepath.Join(workDir, ".gemini"))
		}
		agyEnv = netproxy.FinalizeChildEnv(agyEnv)
		return authLaunchTarget{
			providerID:     pid,
			binaryPath:     resolved.binaryPath,
			acpArgs:        []string{"acp", "--stdio"},
			authBaseCmd:    resolved.binaryPath,
			authPrefixArgs: []string{"acp"},
			env:            agyEnv,
			workDir:        workDir,
		}, nil, nil
	}

	return authLaunchTarget{}, nil, fmt.Errorf("provider %q does not support ACP authentication flow", pid)
}

// invalidateProvider 仅清空探测与预热缓存并标记旧复用桶 draining，严禁 ClosePool 导致 sync.Once 复用池永久报 closed（P1-1）。
func (c *ACPAuthCoordinator) invalidateProvider(pid string) {
	if c.reg == nil {
		return
	}
	c.reg.InvalidateProvider(pid)
}

func selectAuthMethod(methods []contracts.AuthMethodSpec, requestedID string) (contracts.AuthMethodSpec, bool) {
	return selectAuthMethodForProvider("", methods, requestedID)
}

func selectAuthMethodForProvider(providerID string, methods []contracts.AuthMethodSpec, requestedID string) (contracts.AuthMethodSpec, bool) {
	req := strings.TrimSpace(requestedID)
	if req != "" {
		for _, m := range methods {
			if strings.EqualFold(strings.TrimSpace(m.ID), req) {
				return m, true
			}
		}
		return contracts.AuthMethodSpec{}, false
	}
	// Antigravity v1.6.1 的 oauth-personal 会拉起本地 127.0.0.1/onboarding 引导页且不回传 URL Elicitation；
	// 优先选择 terminal（`agy acp --login`），直接输出真正的 Google OAuth 登录地址并支持粘贴授权码闭环。
	if contracts.NormalizeProviderID(providerID) == "antigravity" {
		for _, m := range methods {
			if m.Type == "terminal" {
				return m, true
			}
		}
	}
	// 默认优先 agent（原生浏览器 OAuth），其次 terminal。
	for _, m := range methods {
		if m.Type == "agent" {
			return m, true
		}
	}
	if len(methods) > 0 {
		return methods[0], true
	}
	return contracts.AuthMethodSpec{}, false
}

func deriveAntigravityAuthPrefixArgs(args []string) []string {
	if len(args) > 0 && strings.TrimSpace(args[0]) == "acp" {
		return []string{"acp"}
	}
	return nil
}

func optionValueFromEnvSlice(env []string, key string) string {
	prefix := key + "="
	for _, item := range env {
		if strings.HasPrefix(item, prefix) {
			return strings.TrimPrefix(item, prefix)
		}
	}
	return ""
}
