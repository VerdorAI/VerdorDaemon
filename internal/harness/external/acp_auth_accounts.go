package external

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出多账号隔离认证与登出实现（design/0068）
// ==============================

var _ contracts.HarnessAccountAuthProvider = (*ACPAuthCoordinator)(nil)

// StartHarnessAccountAuth 在目标 (provider_id, account_id) 的独立隔离环境中流式执行认证，
// 按 (provider_id, account_id) 单飞加锁，认证成功后只读提取脱敏身份、检测重复账号提醒并精准失效该账号缓存。
func (c *ACPAuthCoordinator) StartHarnessAccountAuth(
	ctx context.Context,
	rawProviderID string,
	rawAccountID string,
	methodID string,
	emit func(*corev1.StartHarnessAuthResponse) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	pid := contracts.NormalizeProviderID(rawProviderID)
	aid := contracts.NormalizeAccountID(rawAccountID)

	acctMu := c.lockAccountAuth(pid, aid)
	acctMu.Lock()
	defer acctMu.Unlock()

	send := func(frame *corev1.StartHarnessAuthResponse) error {
		if emit == nil || frame == nil {
			return nil
		}
		if frame.ProviderId == "" {
			frame.ProviderId = pid
		}
		frame.AccountId = aid
		return emit(frame)
	}
	sendFail := func(code, msg, mtype string) error {
		return send(&corev1.StartHarnessAuthResponse{
			ProviderId: pid,
			AccountId:  aid,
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

	loc := i18n.LocaleFromContext(ctx)
	// 解析目标账号运行时信息（若为非默认账号，必须已在 settings.json 注册且拥有受管隔离目录）。
	var resolvedAcct *contracts.ResolvedHarnessAccount
	if acctMgr, ok := c.cfg.(contracts.HarnessAccountConfigManager); ok && acctMgr != nil {
		rt, rerr := acctMgr.ResolveHarnessAccountRuntime(ctx, pid, aid)
		if rerr != nil {
			return sendFail(AuthErrAuthenticateError, i18n.T(loc, "harness.auth_account_env_failed", map[string]string{"error": rerr.Error()}), "")
		}
		resolvedAcct = rt
	} else if aid != contracts.DefaultHarnessAccountID {
		return sendFail(AuthErrAuthenticateError, i18n.T(loc, "harness.auth_multi_account_unsupported", nil), "")
	}

	// 原生 CLI 交互认证路径：codex / claude-code 走隔离终端 PTY 执行官方登录子命令；
	// pi 直接读取本机模型与配置列表，不支持内置登录认证。
	switch pid {
	case "codex", "claude-code":
		return c.runNativeCLIAccountAuth(ctx, pid, aid, resolvedAcct, send, sendFail)
	case "antigravity":
		return c.runAntigravityAccountAuth(ctx, pid, aid, methodID, resolvedAcct, send, sendFail)
	case "pi":
		return sendFail(AuthErrNoAuthMethods, i18n.T(loc, "harness.auth_pi_unsupported", nil), "")
	default:
		if aid != contracts.DefaultHarnessAccountID {
			return sendFail(AuthErrAuthenticateError, i18n.T(loc, "harness.auth_engine_multi_unsupported", map[string]string{"provider": pid}), "")
		}
		return c.StartHarnessAuth(ctx, pid, methodID, send)
	}
}

// LogoutHarnessAccount 退出指定 (provider_id, account_id) 的登录态并仅精准驱逐该账号的缓存与连接桶。
func (c *ACPAuthCoordinator) LogoutHarnessAccount(
	ctx context.Context,
	rawProviderID string,
	rawAccountID string,
) (*corev1.LogoutHarnessResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	pid := contracts.NormalizeProviderID(rawProviderID)
	aid := contracts.NormalizeAccountID(rawAccountID)
	if pid == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}

	acctMu := c.lockAccountAuth(pid, aid)
	acctMu.Lock()
	defer acctMu.Unlock()

	var resolvedAcct *contracts.ResolvedHarnessAccount
	if acctMgr, ok := c.cfg.(contracts.HarnessAccountConfigManager); ok && acctMgr != nil {
		if rt, err := acctMgr.ResolveHarnessAccountRuntime(ctx, pid, aid); err == nil {
			resolvedAcct = rt
		}
	}

	switch pid {
	case "antigravity":
		return c.logoutAntigravityAccount(ctx, aid, resolvedAcct)
	case "codex":
		return c.logoutCodexAccount(ctx, aid, resolvedAcct)
	case "claude-code":
		return c.logoutClaudeAccount(ctx, aid, resolvedAcct)
	case "pi":
		return c.logoutPiAccount(ctx, aid, resolvedAcct)
	default:
		resp, err := c.LogoutHarness(ctx, pid)
		if resp != nil {
			resp.AccountId = aid
		}
		return resp, err
	}
}

// ==============================
// 私有四引擎隔离认证、登出与重复身份检测助手
// ==============================

func (c *ACPAuthCoordinator) lockAccountAuth(pid, aid string) *sync.Mutex {
	key := pid + "|" + contracts.NormalizeAccountID(aid)
	actual, _ := c.accountAuthLocks.LoadOrStore(key, &sync.Mutex{})
	return actual.(*sync.Mutex)
}

func (c *ACPAuthCoordinator) invalidateAccount(pid, aid string) {
	if c.reg == nil {
		return
	}
	c.reg.InvalidateAccount(pid, aid)
}

func (c *ACPAuthCoordinator) runAntigravityAccountAuth(
	ctx context.Context,
	pid string,
	aid string,
	methodID string,
	account *contracts.ResolvedHarnessAccount,
	send func(*corev1.StartHarnessAuthResponse) error,
	sendFail func(code, msg, mtype string) error,
) error {
	resolved, drv, err := c.resolveAuthLaunchTarget(ctx, pid)
	if err != nil {
		return sendFail(AuthErrNotInstalled, err.Error(), "")
	}

	// 非默认账号在短命认证子进程中隔离 HOME 与 GEMINI_DIR，并附加 --gemini-dir，严禁触碰宿主机 ~/.gemini。
	var geminiDir string
	if isManagedNonDefaultAccount(account) {
		isoDir := strings.TrimSpace(account.IsolatedDir)
		geminiDir = filepath.Join(isoDir, ".gemini")
		_ = os.MkdirAll(geminiDir, 0o700)
		resolved.env = buildAntigravityShortLivedEnv(resolved.env, account)
		resolved.acpArgs = append(append([]string(nil), resolved.acpArgs...), "--gemini-dir", geminiDir)
		if len(resolved.authPrefixArgs) > 0 {
			resolved.authPrefixArgs = append(append([]string(nil), resolved.authPrefixArgs...), "--gemini-dir", geminiDir)
		}
	} else {
		if c.cfg != nil && strings.TrimSpace(c.cfg.Paths().HomeDir) != "" {
			geminiDir = filepath.Join(strings.TrimSpace(c.cfg.Paths().HomeDir), ".gemini")
		} else if home, herr := os.UserHomeDir(); herr == nil {
			geminiDir = filepath.Join(home, ".gemini")
		}
	}

	loc := i18n.LocaleFromContext(ctx)
	if err := send(&corev1.StartHarnessAuthResponse{
		ProviderId: pid,
		AccountId:  aid,
		Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_STARTING,
		Message:    i18n.T(loc, "harness.auth_account_starting", nil),
	}); err != nil {
		return err
	}

	proc, conn, handler, initResp, err := c.startAuthACPProcess(ctx, pid, resolved, send)
	if err != nil {
		return sendFail(AuthErrAuthenticateError, i18n.T(loc, "harness.auth_init_failed", map[string]string{"error": err.Error()}), "")
	}
	defer proc.close()

	methods := extractACPAuthMethodSpecs(initResp.AuthMethods)
	canLogout := initResp.AgentCapabilities.Auth.Logout != nil
	if len(methods) == 0 {
		if verifyErr := c.verifySessionNew(ctx, conn, initResp, resolved.workDir); verifyErr == nil {
			maskedID, planLabel, dupLabel := c.postAuthObserveAccount(ctx, pid, aid, geminiDir, "", account)
			c.invalidateAccount(pid, aid)
			return send(&corev1.StartHarnessAuthResponse{
				ProviderId:              pid,
				AccountId:               aid,
				Stage:                   corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_COMPLETED,
				Completed:               true,
				Message:                 i18n.T(loc, "harness.auth_account_ready", nil),
				MaskedIdentity:          maskedID,
				PlanLabel:               planLabel,
				DuplicateOfAccountLabel: dupLabel,
			})
		}
		return sendFail(AuthErrNoAuthMethods, i18n.T(loc, "harness.auth_antigravity_no_methods", nil), "")
	}

	selected, ok := selectAuthMethodForProvider(pid, methods, methodID)
	if !ok {
		return sendFail(AuthErrMethodNotFound, i18n.T(loc, "harness.auth_method_not_found", map[string]string{"method": methodID}), "")
	}

	var completedFrame *corev1.StartHarnessAuthResponse
	interceptSend := func(frame *corev1.StartHarnessAuthResponse) error {
		if frame != nil && frame.Stage == corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_COMPLETED {
			completedFrame = frame
			return nil
		}
		return send(frame)
	}

	var flowErr error
	if selected.Type == "terminal" {
		proc.close()
		flowErr = c.runTerminalAuthFlow(ctx, pid, resolved, drv, selected, methods, canLogout, interceptSend)
	} else {
		flowErr = c.runAgentAuthFlow(ctx, pid, resolved, drv, conn, handler, initResp, selected, methods, canLogout, interceptSend)
	}
	if flowErr != nil {
		return flowErr
	}
	if completedFrame != nil {
		maskedID, planLabel, dupLabel := c.postAuthObserveAccount(ctx, pid, aid, geminiDir, "", account)
		completedFrame.AccountId = aid
		completedFrame.MaskedIdentity = maskedID
		completedFrame.PlanLabel = planLabel
		completedFrame.DuplicateOfAccountLabel = dupLabel
		c.invalidateAccount(pid, aid)
		return send(completedFrame)
	}
	return nil
}

func (c *ACPAuthCoordinator) runNativeCLIAccountAuth(
	ctx context.Context,
	pid string,
	aid string,
	account *contracts.ResolvedHarnessAccount,
	send func(*corev1.StartHarnessAuthResponse) error,
	sendFail func(code, msg, mtype string) error,
) error {
	loc := i18n.LocaleFromContext(ctx)
	c.mu.Lock()
	runner := c.authTerminal
	c.mu.Unlock()
	if runner == nil {
		return sendFail(AuthErrTerminalMissing, i18n.T(loc, "harness.auth_terminal_disabled", nil), "terminal")
	}

	var cfgEntry *contracts.HarnessConfigEntry
	if c.cfg != nil {
		if settings, err := c.cfg.Settings(ctx); err == nil && settings != nil && settings.Harnesses != nil {
			if e, ok := settings.Harnesses[pid]; ok {
				cp := e
				cfgEntry = &cp
			}
		}
	}

	var (
		binPath    string
		cliArgs    []string
		err        error
		checkDir   string
		homeEnvKey string
	)

	switch pid {
	case "codex":
		binPath, err = resolveCodexBinary(cfgEntry)
		if err != nil {
			return sendFail(AuthErrNotInstalled, i18n.T(loc, "harness.auth_codex_not_installed", map[string]string{"error": err.Error()}), "terminal")
		}
		cliArgs = []string{"login"}
		if isManagedNonDefaultAccount(account) {
			checkDir = strings.TrimSpace(account.IsolatedDir)
			_ = os.MkdirAll(checkDir, 0o700)
			homeEnvKey = "CODEX_HOME"
		} else if c.cfg != nil && strings.TrimSpace(c.cfg.Paths().HomeDir) != "" {
			checkDir = filepath.Join(strings.TrimSpace(c.cfg.Paths().HomeDir), ".codex")
		}
	case "claude-code":
		binPath, err = resolveClaudeBinary(cfgEntry)
		if err != nil {
			return sendFail(AuthErrNotInstalled, i18n.T(loc, "harness.auth_claude_not_installed", map[string]string{"error": err.Error()}), "terminal")
		}
		cliArgs = []string{"auth", "login"}
		if isManagedNonDefaultAccount(account) {
			checkDir = strings.TrimSpace(account.IsolatedDir)
			_ = os.MkdirAll(checkDir, 0o700)
			homeEnvKey = "CLAUDE_CONFIG_DIR"
		} else if c.cfg != nil && strings.TrimSpace(c.cfg.Paths().HomeDir) != "" {
			checkDir = filepath.Join(strings.TrimSpace(c.cfg.Paths().HomeDir), ".claude")
		}
	}

	env := enrichedProcessEnv(buildProcessEnvWithProxy(c.networkProxy(), cfgEntry, nil), filepath.Dir(binPath))
	if homeEnvKey != "" {
		env = setProcessEnvKey(env, homeEnvKey, checkDir)
	}
	env = netproxy.FinalizeChildEnv(applyAccountEnv(env, account))

	workDir := ""
	if c.cfg != nil {
		workDir = strings.TrimSpace(c.cfg.Paths().HomeDir)
	}
	if workDir == "" {
		workDir, _ = os.UserHomeDir()
	}

	if err := send(&corev1.StartHarnessAuthResponse{
		ProviderId: pid,
		AccountId:  aid,
		Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_STARTING,
		MethodType: "terminal",
		Message:    i18n.T(loc, "harness.auth_terminal_starting", nil),
	}); err != nil {
		return err
	}

	cmdPath, wrappedArgs := wrapWindowsCmdIfNeeded(binPath, cliArgs)
	taskID, doneCh, err := runner.StartAuthPty(ctx, contracts.AuthPtySpec{
		ProviderID: pid,
		Command:    cmdPath,
		Args:       wrappedArgs,
		Env:        env,
		Dir:        workDir,
		Cols:       100,
		Rows:       30,
	})
	if err != nil {
		return sendFail(AuthErrTerminalFailed, i18n.T(loc, "harness.auth_terminal_start_failed", map[string]string{"error": err.Error()}), "terminal")
	}

	if err := send(&corev1.StartHarnessAuthResponse{
		ProviderId: pid,
		AccountId:  aid,
		Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_TERMINAL_REQUIRED,
		MethodType: "terminal",
		PtyTaskId:  taskID,
		Message:    i18n.T(loc, "harness.auth_terminal_prompt", nil),
	}); err != nil {
		return err
	}

	var exitRes contracts.AuthPtyExit
	select {
	case <-ctx.Done():
		return ctx.Err()
	case res, ok := <-doneCh:
		if !ok {
			return sendFail(AuthErrTerminalFailed, i18n.T(loc, "harness.auth_terminal_closed", nil), "terminal")
		}
		exitRes = res
	}
	if exitRes.Err != nil || exitRes.ExitCode != 0 {
		detail := i18n.T(loc, "harness.auth_terminal_exit_code", map[string]string{"code": strconv.Itoa(exitRes.ExitCode)})
		if exitRes.Err != nil {
			detail = exitRes.Err.Error()
		}
		return sendFail(AuthErrTerminalFailed, i18n.T(loc, "harness.auth_terminal_incomplete", map[string]string{"detail": detail}), "terminal")
	}

	if err := send(&corev1.StartHarnessAuthResponse{
		ProviderId: pid,
		AccountId:  aid,
		Stage:      corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_VERIFYING,
		MethodType: "terminal",
		PtyTaskId:  taskID,
		Message:    i18n.T(loc, "harness.auth_account_verifying", nil),
	}); err != nil {
		return err
	}

	maskedID, planLabel, dupLabel := c.postAuthObserveAccount(ctx, pid, aid, checkDir, "", account)
	c.invalidateAccount(pid, aid)
	return send(&corev1.StartHarnessAuthResponse{
		ProviderId:              pid,
		AccountId:               aid,
		Stage:                   corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_COMPLETED,
		MethodType:              "terminal",
		PtyTaskId:               taskID,
		Completed:               true,
		Message:                 i18n.T(loc, "harness.auth_account_completed", nil),
		MaskedIdentity:          maskedID,
		PlanLabel:               planLabel,
		DuplicateOfAccountLabel: dupLabel,
	})
}

func (c *ACPAuthCoordinator) postAuthObserveAccount(
	ctx context.Context,
	pid string,
	aid string,
	checkDir string,
	explicitPlan string,
	account *contracts.ResolvedHarnessAccount,
) (maskedIdentity, planLabel, duplicateOfLabel string) {
	switch pid {
	case "antigravity":
		maskedIdentity, _ = inspectAntigravityObservedIdentity(checkDir)
		if maskedIdentity == "" {
			if target, _, err := c.resolveAuthLaunchTarget(ctx, pid); err == nil && target.binaryPath != "" {
				if loggedIn, statusIdentity, checked := inspectAntigravityLoginStatusWithProxy(ctx, target.binaryPath, account, c.networkProxy()); checked && loggedIn {
					maskedIdentity = statusIdentity
				}
			}
		}
	case "codex":
		meta := inspectCodexLocalAuthInDir(checkDir)
		maskedIdentity = meta.maskedEmail
		planLabel = meta.planLabel
	case "claude-code":
		if checkDir != "" {
			for _, name := range []string{".credentials.json", "credentials.json"} {
				if raw, err := readRegularFileNoSymlink(filepath.Join(checkDir, name), quotaMaxLocalFileBytes); err == nil && len(raw) > 0 {
					_, p := parseClaudeOAuthCredentialJSON(raw)
					if p != "" {
						planLabel = p
						break
					}
				}
			}
		}
	}
	if planLabel == "" {
		planLabel = strings.TrimSpace(explicitPlan)
	}

	if acctMgr, ok := c.cfg.(contracts.HarnessAccountConfigManager); ok && acctMgr != nil {
		if maskedIdentity != "" || planLabel != "" {
			_ = acctMgr.UpdateHarnessAccountObservedIdentity(ctx, pid, aid, maskedIdentity, planLabel)
		}
		if maskedIdentity != "" {
			if _, accounts, err := acctMgr.ListHarnessAccounts(ctx, pid); err == nil {
				for _, other := range accounts {
					if contracts.NormalizeAccountID(other.AccountID) == aid {
						continue
					}
					if strings.EqualFold(strings.TrimSpace(other.MaskedIdentity), maskedIdentity) {
						duplicateOfLabel = strings.TrimSpace(other.Label)
						break
					}
				}
			}
		}
	}
	return maskedIdentity, planLabel, duplicateOfLabel
}

func (c *ACPAuthCoordinator) logoutAntigravityAccount(
	ctx context.Context,
	aid string,
	account *contracts.ResolvedHarnessAccount,
) (*corev1.LogoutHarnessResponse, error) {
	if !isManagedNonDefaultAccount(account) {
		resp, err := c.LogoutHarness(ctx, "antigravity")
		if resp != nil {
			resp.AccountId = aid
		}
		return resp, err
	}
	gemDir := filepath.Join(strings.TrimSpace(account.IsolatedDir), ".gemini")
	// 优先调用隔离环境下的 `agy logout`（失败不阻断），并安全移除隔离目录内的非软链凭据文件。
	if binPath, err := resolveAgyBinary(nil, nil); err == nil && binPath != "" {
		runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		cmd := utility.NewHiddenCommandContext(runCtx, binPath, "logout")
		cmd.Env = buildAntigravityShortLivedEnv(applyHarnessProxyBaseEnv(c.networkProxy()), account)
		_ = cmd.Run()
		cancel()
	}
	for _, rel := range []string{
		"oauth_creds.json",
		"google_accounts.json",
		"auth.json",
		"antigravity-cli/antigravity-oauth-token",
		"antigravity-cli/antigravity-oauth-token-unified",
		"antigravity-cli/antigravity-oauth-token-unified-session",
		"antigravity-cli/jetski_state.pbtxt",
		"antigravity/antigravity_state.pbtxt",
	} {
		removeRegularFileNoSymlinkQuiet(filepath.Join(gemDir, filepath.FromSlash(rel)))
	}
	c.invalidateAccount("antigravity", aid)
	return &corev1.LogoutHarnessResponse{
		ProviderId: "antigravity",
		AccountId:  aid,
		LoggedOut:  true,
		Message:    "已退出该账号登录并清理隔离凭据",
	}, nil
}

func (c *ACPAuthCoordinator) logoutCodexAccount(
	ctx context.Context,
	aid string,
	account *contracts.ResolvedHarnessAccount,
) (*corev1.LogoutHarnessResponse, error) {
	if isManagedNonDefaultAccount(account) {
		isoDir := strings.TrimSpace(account.IsolatedDir)
		if binPath, err := resolveCodexBinary(nil); err == nil && binPath != "" {
			runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			cmd := utility.NewHiddenCommandContext(runCtx, binPath, "logout")
			cmd.Env = netproxy.FinalizeChildEnv(applyAccountEnv(setProcessEnvKey(enrichedProcessEnv(applyHarnessProxyBaseEnv(c.networkProxy()), filepath.Dir(binPath)), "CODEX_HOME", isoDir), account))
			_ = cmd.Run()
			cancel()
		}
		removeRegularFileNoSymlinkQuiet(filepath.Join(isoDir, "auth.json"))
		c.invalidateAccount("codex", aid)
		return &corev1.LogoutHarnessResponse{
			ProviderId: "codex",
			AccountId:  aid,
			LoggedOut:  true,
			Message:    "已退出该 Codex 账号并清理隔离凭据",
		}, nil
	}
	if binPath, err := resolveCodexBinary(nil); err == nil && binPath != "" {
		runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		cmd := utility.NewHiddenCommandContext(runCtx, binPath, "logout")
		cmd.Env = netproxy.FinalizeChildEnv(enrichedProcessEnv(applyHarnessProxyBaseEnv(c.networkProxy()), filepath.Dir(binPath)))
		_ = cmd.Run()
		cancel()
	}
	c.invalidateAccount("codex", aid)
	return &corev1.LogoutHarnessResponse{
		ProviderId: "codex",
		AccountId:  aid,
		LoggedOut:  true,
		Message:    "已退出本机默认 Codex 登录态并清理缓存",
	}, nil
}

func (c *ACPAuthCoordinator) logoutClaudeAccount(
	ctx context.Context,
	aid string,
	account *contracts.ResolvedHarnessAccount,
) (*corev1.LogoutHarnessResponse, error) {
	env := applyHarnessProxyBaseEnv(c.networkProxy())
	if binPath, err := resolveClaudeBinary(nil); err == nil && binPath != "" {
		env = enrichedProcessEnv(env, filepath.Dir(binPath))
		if isManagedNonDefaultAccount(account) {
			env = setProcessEnvKey(env, "CLAUDE_CONFIG_DIR", strings.TrimSpace(account.IsolatedDir))
		}
		env = netproxy.FinalizeChildEnv(applyAccountEnv(env, account))
		runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		cmd := utility.NewHiddenCommandContext(runCtx, binPath, "auth", "logout")
		cmd.Env = env
		_ = cmd.Run()
		cancel()
	}
	if isManagedNonDefaultAccount(account) {
		isoDir := strings.TrimSpace(account.IsolatedDir)
		removeRegularFileNoSymlinkQuiet(filepath.Join(isoDir, ".credentials.json"))
		removeRegularFileNoSymlinkQuiet(filepath.Join(isoDir, "credentials.json"))
	}
	c.invalidateAccount("claude-code", aid)
	return &corev1.LogoutHarnessResponse{
		ProviderId: "claude-code",
		AccountId:  aid,
		LoggedOut:  true,
		Message:    "已退出 Claude Code 账号并清理缓存",
	}, nil
}

func (c *ACPAuthCoordinator) logoutPiAccount(
	_ context.Context,
	aid string,
	account *contracts.ResolvedHarnessAccount,
) (*corev1.LogoutHarnessResponse, error) {
	if isManagedNonDefaultAccount(account) {
		removeRegularFileNoSymlinkQuiet(filepath.Join(strings.TrimSpace(account.IsolatedDir), "auth.json"))
		c.invalidateAccount("pi", aid)
		return &corev1.LogoutHarnessResponse{
			ProviderId: "pi",
			AccountId:  aid,
			LoggedOut:  true,
			Message:    "已清理该 Pi 账号的隔离凭据并刷新缓存",
		}, nil
	}
	c.invalidateAccount("pi", aid)
	return &corev1.LogoutHarnessResponse{
		ProviderId: "pi",
		AccountId:  aid,
		LoggedOut:  false,
		Message:    "Pi 直接读取本机模型与配置列表，无需在幽篁内登录或退出",
	}, nil
}

func removeRegularFileNoSymlinkQuiet(path string) {
	info, err := os.Lstat(path)
	if err != nil {
		return
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return
	}
	_ = os.Remove(path)
}
