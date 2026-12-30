package external

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Pi 驱动与入口方法
// ==============================

// PiDriver 通过 `pi --mode rpc` 接入外部 Pi 编码代理实现 [harness.Driver] 接口。
// 每次开启会话都会隔离 `--session-dir`（并在配置要求时隔离 `PI_CODING_AGENT_DIR`），
// 所有文件引用与交互控制均经由标准流 JSONL RPC 通信，绝不向命令行传递 `@file` 参数。
type PiDriver struct {
	proxyMgr atomic.Pointer[netproxy.Manager]
}

// NewPiDriver 创建 Pi 外部执行引擎驱动实例。
func NewPiDriver() *PiDriver {
	return &PiDriver{}
}

// SetNetworkProxy 注入或替换守护进程统一网络代理管理器（nil-safe）。
func (d *PiDriver) SetNetworkProxy(mgr *netproxy.Manager) {
	if d == nil {
		return
	}
	d.proxyMgr.Store(mgr)
}

func (d *PiDriver) networkProxy() *netproxy.Manager {
	if d == nil {
		return nil
	}
	return d.proxyMgr.Load()
}

// Kind 返回 [corev1.HarnessKind_HARNESS_KIND_PI]。
func (d *PiDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_PI
}

// ProviderID 返回 Pi 的全局唯一逻辑助手标识。
func (d *PiDriver) ProviderID() string {
	return "pi"
}

// Probe 定位 Pi 可执行文件，执行版本号与隔离参数支持度探测。
// 当 `pi` 二进制缺失或版本探测失败时诚实上报不可用状态及原因，绝不静默降级至其他引擎。
func (d *PiDriver) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	info := &corev1.HarnessInfo{
		Kind:         corev1.HarnessKind_HARNESS_KIND_PI,
		Id:           "pi",
		DisplayName:  "Pi Coding Agent",
		Protocol:     piProtocolName,
		Group:        corev1.HarnessGroup_HARNESS_GROUP_NATIVE,
		Tier:         corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		IconKey:      "pi",
		InstallState: corev1.HarnessInstallState_HARNESS_INSTALL_STATE_NOT_INSTALLED,
		HomepageUrl:  "https://github.com/badlogic/pi-mono",
		InstallHint:  "npm install -g @mariozechner/pi-coding-agent",
		Capabilities: piCapabilities(),
	}

	binaryPath, err := resolvePiBinary(cfg)
	if err != nil {
		info.Available = false
		info.UnavailableReason = err.Error()
		return info
	}

	probeCtx := ctx
	if probeCtx == nil {
		probeCtx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(probeCtx, piProbeTimeout)
	defer cancel()

	var stdout, stderr bytes.Buffer
	probeEnv := enrichedProcessEnv(nil, filepath.Dir(binaryPath))
	cmd := utility.NewHiddenCommandContext(probeCtx, binaryPath, "--no-extensions", "--offline", "--version")
	cmd.Env = probeEnv
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		stdout.Reset()
		stderr.Reset()
		fallbackCmd := utility.NewHiddenCommandContext(probeCtx, binaryPath, "--version")
		fallbackCmd.Env = probeEnv
		fallbackCmd.Stdout = &stdout
		fallbackCmd.Stderr = &stderr
		if fbErr := fallbackCmd.Run(); fbErr != nil {
			reason := fmt.Sprintf("pi --version failed: %v", fbErr)
			if msg := strings.TrimSpace(stderr.String()); msg != "" {
				reason = fmt.Sprintf("%s (%s)", reason, firstLine(msg))
			}
			info.Available = false
			info.UnavailableReason = reason
			return info
		}
	}

	ver := parsePiVersionOutput(stdout.String())
	if ver == "" {
		ver = parsePiVersionOutput(stderr.String())
	}
	isoProbe := ProbePiIsolation(probeCtx, binaryPath)
	info.Capabilities = piCapabilitiesForProbe(isoProbe)
	info.Available = true
	info.Version = ver
	info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_SYSTEM_INSTALLED
	info.InstalledSource = "system"
	info.ResolvedBinary = binaryPath
	info.HasSystemBinary = true
	return info
}

// Open 在 [supervisor.ProcessSupervisor] 隔离下启动 `pi --mode rpc --session-dir <isolated>` 子进程，
// 按 `verdor_managed` / `passthrough` 策略构建安全配置目录与内嵌 `verdor_bridge.mjs` 扩展，
// 完成 `get_state`、桥接握手与运行时模型/思考档位水合后返回可用的 [contracts.HarnessSession]。
func (d *PiDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	binaryPath, err := resolvePiBinary(cfg)
	if err != nil {
		return nil, fmt.Errorf("pi open: %w", err)
	}

	effectiveCWD := strings.TrimSpace(opts.EffectiveCWD)
	if effectiveCWD == "" {
		effectiveCWD = strings.TrimSpace(opts.WorkspaceRoot)
	}
	if effectiveCWD == "" {
		effectiveCWD = "."
	}

	daemonDir := resolvePiDaemonDir(deps.Config)
	sessionDir := resolvePiSessionDir(daemonDir, cfg, opts)
	if err := os.MkdirAll(sessionDir, 0o700); err != nil {
		return nil, fmt.Errorf("pi open: create isolated session dir %q: %w", sessionDir, err)
	}

	initCtx, cancelInit := withDefaultTimeout(ctx, piInitStateTimeout)
	defer cancelInit()

	isoProbe := ProbePiIsolation(initCtx, binaryPath)
	isoBuilder := NewIsolationProfileBuilderFromConfig(deps.Config)
	isoMode := resolveIsolationMode(opts.IsolationMode, cfg)

	var (
		bridgePath      string
		bridgeAttempted bool
		bridgeInitWarn  string
	)
	if isoProbe.SupportsExtensionFlag &&
		!piOptionBool("disable_bridge", opts, cfg) &&
		!piOptionBool("disable_bridge_extension", opts, cfg) {
		stateDir := daemonDir
		if isoBuilder != nil && strings.TrimSpace(isoBuilder.StateDir()) != "" {
			stateDir = isoBuilder.StateDir()
		}
		extracted, bErr := EnsurePiBridgeExtension(stateDir)
		if bErr != nil {
			bridgeInitWarn = fmt.Sprintf("Verdor Pi 桥接扩展准备失败，已降级为只读/基础审批模式：%v", bErr)
		} else if extracted != "" {
			bridgePath = extracted
			bridgeAttempted = true
		}
	}

	var isoProfile *PiIsolationProfile
	hasFallbackMCP := false
	if isoBuilder != nil && (isoMode == contracts.HarnessIsolationModeVerdorManaged || isManagedNonDefaultAccount(opts.AccountRuntime)) {
		useFallbackMCP := !bridgeAttempted && opts.MCPBridge != nil && strings.TrimSpace(opts.MCPBridge.EndpointURL) != ""
		hasFallbackMCP = useFallbackMCP
		isoProfile, err = isoBuilder.BuildPiProfile(PiProfileOptions{
			IsolationMode:      isoMode,
			Probe:              isoProbe,
			RequireAuth:        shouldRequirePiAuth(binaryPath, cfg, opts.HarnessOptions),
			AllowExtensionsRaw: piOptionString("allow_extensions", opts, cfg),
			MCPBridge:          opts.MCPBridge,
			UseFallbackMCPFile: useFallbackMCP,
			Account:            opts.AccountRuntime,
		})
		if err != nil {
			return nil, fmt.Errorf("pi open: isolation profile: %w", err)
		}
	}

	permMode := resolvePiInitialPermissionMode(opts, cfg, bridgeAttempted)
	thinkingLevel := resolvePiInitialThinking(opts, cfg)
	targetProvider, targetModelID := resolvePiInitialModel(opts)

	exposesMCP := opts.MCPBridge != nil && (bridgeAttempted || hasFallbackMCP)
	skillsSummary := ""
	if exposesMCP {
		skillsSummary = opts.SkillsSummary
	}

	var appendSystemPromptFile string
	effectiveSystemPrompt := composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary, skillsSummary)
	if effectiveSystemPrompt != "" && isoProbe.SupportsAppendSystemPrompt {
		tmpFile, tErr := writePiAppendSystemPromptTempFile(effectiveSystemPrompt)
		if tErr == nil {
			appendSystemPromptFile = tmpFile
		}
	}

	args := buildPiArgs(sessionDir, effectiveCWD, opts, cfg, isoProfile, isoProbe, bridgePath, permMode, appendSystemPromptFile)
	env, err := buildPiEnvWithProxy(d.networkProxy(), daemonDir, binaryPath, opts, cfg, isoProfile, permMode, bridgeAttempted)
	if err != nil {
		if appendSystemPromptFile != "" {
			_ = os.Remove(appendSystemPromptFile)
		}
		return nil, fmt.Errorf("pi open: prepare env: %w", err)
	}

	sup := deps.Supervisor
	if sup == nil {
		sup, err = supervisor.NewProcessSupervisor("", "pi-fallback")
		if err != nil {
			if appendSystemPromptFile != "" {
				_ = os.Remove(appendSystemPromptFile)
			}
			return nil, fmt.Errorf("pi open: init fallback supervisor: %w", err)
		}
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		if appendSystemPromptFile != "" {
			_ = os.Remove(appendSystemPromptFile)
		}
		return nil, fmt.Errorf("pi open: create stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		if appendSystemPromptFile != "" {
			_ = os.Remove(appendSystemPromptFile)
		}
		return nil, fmt.Errorf("pi open: create stdout pipe: %w", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		if appendSystemPromptFile != "" {
			_ = os.Remove(appendSystemPromptFile)
		}
		return nil, fmt.Errorf("pi open: create stderr pipe: %w", err)
	}

	// 向 StartCommand 传入 nil 上下文，使子进程生命周期完全交由 Close() 与 ProcessSupervisor 管控，而非绑定短生命周期的 Open 上下文。
	mp, err := sup.StartCommand(nil, supervisor.ProcessSpec{
		Name:      binaryPath,
		Args:      args,
		Dir:       effectiveCWD,
		Env:       env,
		Stdin:     stdinR,
		Stdout:    stdoutW,
		Stderr:    stderrW,
		Scope:     "harness",
		SessionID: opts.SessionID,
		Label:     "pi-rpc",
		WithTTY:   false,
	})
	_ = stdinR.Close()
	_ = stdoutW.Close()
	_ = stderrW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stderrR.Close()
		if appendSystemPromptFile != "" {
			_ = os.Remove(appendSystemPromptFile)
		}
		return nil, fmt.Errorf("pi open: start process: %w", err)
	}

	supportsSkillIso := isoProfile != nil && isoProfile.SupportsSkillIsolation
	if isoMode == contracts.HarnessIsolationModePassthrough {
		supportsSkillIso = false
	}

	sess := &piSession{
		supervisor:             sup,
		proc:                   mp,
		pgid:                   mp.Record.PGID,
		stdin:                  stdinW,
		stdout:                 stdoutR,
		stderr:                 stderrR,
		stderrTail:             newTailBuffer(piStderrTailCap),
		events:                 make(chan contracts.CanonicalEvent, piEventChannelBufSize),
		stopEmitCh:             make(chan struct{}),
		cmdWaitDone:            make(chan struct{}),
		doneCh:                 make(chan struct{}),
		pendingCmds:            make(map[string]chan piRPCResponse),
		pendingApprovals:       make(map[string]piPendingApproval),
		toolStartTimes:         make(map[string]time.Time),
		toolPartialOutput:      make(map[string]string),
		streamTextByIdx:        make(map[int]string),
		streamThinkingByIdx:    make(map[int]string),
		toolArgTracker:         harness.NewToolArgStreamTracker(harness.ToolArgStreamTrackerOptions{}),
		bridgeReadyCh:          make(chan struct{}),
		externalSessionID:      opts.ExternalSessionID,
		modelProvider:          targetProvider,
		modelID:                targetModelID,
		thinkingLevel:          thinkingLevel,
		permissionMode:         permMode,
		bridgeAttempted:        bridgeAttempted,
		isoMode:                isoMode,
		supportsSkillIsolation: supportsSkillIso,
		hasFallbackMCP:         hasFallbackMCP,
		exposesMCPTools:        exposesMCP,
		registeredReposSummary: effectiveSystemPrompt,
		summaryInjected:        opts.Restoring && strings.TrimSpace(opts.ExternalSessionID) != "",
		systemPromptInjected:   appendSystemPromptFile != "",
		appendSystemPromptFile: appendSystemPromptFile,
		bgPromoteAfter:         resolveBGTrackPromoteAfter(opts, cfg),
	}

	sess.startBackgroundLoops(mp)

	// 通过只读 get_state 探查初始状态以捕获外部会话 ID，同时验证 RPC 循环响应正常且不污染用户会话目录。
	if resp, err := sess.sendCommand(initCtx, piRPCRequest{Type: "get_state"}); err != nil {
		_ = sess.Close(context.Background())
		tail := strings.TrimSpace(sess.stderrTail.String())
		if tail != "" {
			return nil, fmt.Errorf("pi open: initial get_state failed: %w (stderr: %s)", err, tail)
		}
		return nil, fmt.Errorf("pi open: initial get_state failed: %w", err)
	} else if err := sess.ensureAutoCompaction(initCtx, resp); err != nil {
		_ = sess.Close(context.Background())
		return nil, fmt.Errorf("pi open: %w", err)
	}

	if bridgeAttempted {
		bridgeTimer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-sess.bridgeReadyCh:
		case <-bridgeTimer.C:
		case <-initCtx.Done():
		}
		bridgeTimer.Stop()
	}

	sess.hydrateRuntimeState(initCtx)

	if bridgeInitWarn != "" {
		sess.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			NoticeLevel:   "warning",
			NoticeCode:    "pi_bridge_fallback",
			NoticeMessage: bridgeInitWarn,
		})
	} else if bridgeAttempted && !sess.isBridgeReady() {
		sess.stateMu.Lock()
		bErrMsg := sess.bridgeError
		sess.stateMu.Unlock()
		if bErrMsg != "" {
			sess.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventSystemNotice,
				NoticeLevel:   "warning",
				NoticeCode:    "pi_bridge_fallback",
				NoticeMessage: "Verdor Pi 桥接扩展未就绪（已降级为基础审批模式）：" + bErrMsg,
			})
		}
	}
	if isoProfile != nil {
		for _, w := range isoProfile.Warnings {
			sess.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventSystemNotice,
				NoticeLevel:   "warning",
				NoticeCode:    "pi_isolation_warning",
				NoticeMessage: w,
			})
		}
	}

	return sess, nil
}

// ==============================
// 私有常量、契约断言与环境解析辅助
// ==============================

const (
	piProtocolName         = "pi-jsonl-rpc"         // Pi 驱动上报的协议名称标识
	piStdoutReaderBufSize  = 64 * 1024              // Pi 标准输出行读缓冲初始大小（字节）
	piStderrTailCap        = 8 * 1024               // Pi 标准错误环形尾部缓冲最大容量（字节）
	piEventChannelBufSize  = 256                    // Pi 会话规范事件输出通道缓冲大小
	piProbeTimeout         = 5 * time.Second        // 执行 pi --version 探测的超时上限
	piInitStateTimeout     = 20 * time.Second       // 启动后首次 get_state RPC 握手的超时上限
	piGracefulCloseTimeout = 500 * time.Millisecond // 关闭 stdin 后等待 Pi 主进程优雅退出的宽限时间
)

var (
	_ harness.Driver                 = (*PiDriver)(nil)
	_ contracts.HarnessStoragePurger = (*PiDriver)(nil)
)

func piCapabilities() *corev1.HarnessCapabilities {
	return piCapabilitiesForRuntime(true, true, true)
}

func piCapabilitiesForProbe(probe PiIsolationProbe) *corev1.HarnessCapabilities {
	supportsSkillIso := probe.SupportsNoExtensions && probe.SupportsSkillFlags && (probe.SupportsAgentDir || probe.Probed)
	return piCapabilitiesForRuntime(supportsSkillIso, probe.SupportsExtensionFlag, probe.SupportsExtensionFlag)
}

func piCapabilitiesForRuntime(supportsSkillIsolation, supportsMCPOverride, supportsApprovalRewrite bool) *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		SupportsSteer:                true,
		SupportsFollowUp:             true,
		SupportsApprovalRewrite:      supportsApprovalRewrite,
		SupportsCheckpointUndo:       false,
		UsesCoreModelCatalog:         false,
		SupportsSessionResume:        true,
		SupportsStreaming:            true,
		SupportsToolApproval:         true,
		SupportsSkillIsolation:       supportsSkillIsolation,
		SupportsMcpOverride:          supportsMCPOverride,
		SupportsSessionFork:          true,
		SupportsQueueControl:         true,
		SupportsStructuredUiPrompt:        true,
		SupportsConversationRollback:      true,
		SupportsCrossProviderContinuation: true,
		SupportsNativeModelSwitch:         true,
		PromptImageCapability:             corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED,
	}
}

func resolvePiBinary(cfg *contracts.HarnessConfigEntry) (string, error) {
	if cfg != nil && strings.TrimSpace(cfg.BinaryPath) != "" {
		explicit := strings.TrimSpace(cfg.BinaryPath)
		if strings.ContainsRune(explicit, os.PathSeparator) || strings.HasPrefix(explicit, ".") {
			resolved, err := resolveExecutable(explicit)
			if err != nil {
				return "", fmt.Errorf("configured pi binary %q is unavailable: %w", explicit, err)
			}
			return resolved, nil
		}
		resolved, err := findCommandWithFallback(explicit)
		if err != nil {
			return "", fmt.Errorf("configured pi binary %q not found in PATH or common user bin directories: %w", explicit, err)
		}
		return resolved, nil
	}

	var extraCandidates []string
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		extraCandidates = append(extraCandidates,
			filepath.Join(home, ".local", "bin", "pi"),
			filepath.Join(home, ".pi", "agent", "bin", "pi"),
		)
	}
	if resolved, err := findCommandWithFallback("pi", extraCandidates...); err == nil {
		return resolved, nil
	}

	return "", errors.New("pi binary not found in PATH or common user bin directories (e.g. ~/.local/bin/pi, /opt/homebrew/bin/pi)")
}

func parsePiVersionOutput(out string) string {
	lines := strings.Split(out, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "[") {
			continue
		}
		return line
	}
	return ""
}

func resolvePiDaemonDir(cfgMgr contracts.ConfigManager) string {
	if cfgMgr != nil {
		if dir := strings.TrimSpace(cfgMgr.Paths().DaemonDir); dir != "" {
			return dir
		}
	}
	if vh := strings.TrimSpace(os.Getenv("VERDOR_HOME")); vh != "" && filepath.IsAbs(vh) {
		return filepath.Join(filepath.Clean(vh), "daemon")
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".verdor", "daemon")
	}
	return filepath.Join(os.TempDir(), "verdor-daemon")
}

func resolvePiSessionDir(daemonDir string, cfg *contracts.HarnessConfigEntry, opts contracts.OpenSessionOptions) string {
	if v := strings.TrimSpace(opts.HarnessOptions["session_dir"]); v != "" {
		return v
	}
	if cfg != nil {
		if v := strings.TrimSpace(cfg.Options["session_dir"]); v != "" {
			return v
		}
	}
	return filepath.Join(daemonDir, "harnesses", "pi", "sessions")
}

func buildPiArgs(
	sessionDir string,
	effectiveCWD string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	isoProfile *PiIsolationProfile,
	isoProbe PiIsolationProbe,
	bridgePath string,
	permMode string,
	appendSystemPromptFile string,
) []string {
	// 在 `pi --mode rpc` 下严禁向 CLI 传递任何 `@file` 形式参数。
	args := []string{"--mode", "rpc", "--session-dir", sessionDir}

	if extID := strings.TrimSpace(opts.ExternalSessionID); extID != "" {
		args = append(args, "--session", extID)
	}

	provider, modelID := resolvePiInitialModel(opts)
	if modelID != "" {
		if provider != "" {
			args = append(args, "--provider", provider, "--model", modelID)
		} else {
			args = append(args, "--model", modelID)
		}
	}

	if isoProfile != nil && len(isoProfile.ExtraArgs) > 0 {
		args = append(args, isoProfile.ExtraArgs...)
	} else if piOptionBool("no_extensions", opts, cfg) && (isoProbe.SupportsNoExtensions || !isoProbe.Probed) {
		args = append(args, "--no-extensions")
	}

	if bridgePath != "" && isoProbe.SupportsExtensionFlag {
		args = append(args, "-e", bridgePath)
	} else if permMode == "plan" && isoProbe.SupportsToolsFlag {
		args = append(args, "--tools", "read,grep,find,ls")
	}

	if isoProfile != nil && isoProfile.SupportsSkillIsolation && isoProbe.SupportsSkillFlags {
		skillsDir := filepath.Join(effectiveCWD, ".agents", "skills")
		if st, err := os.Stat(skillsDir); err == nil && st.IsDir() {
			args = append(args, "--skill", skillsDir)
		}
	}

	if appendSystemPromptFile != "" && isoProbe.SupportsAppendSystemPrompt {
		args = append(args, "--append-system-prompt", appendSystemPromptFile)
	}

	if thinking := resolvePiInitialThinking(opts, cfg); thinking != "" && !strings.HasPrefix(thinking, "@") {
		args = append(args, "--thinking", thinking)
	}

	return args
}

func buildPiEnv(
	daemonDir string,
	binaryPath string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	isoProfile *PiIsolationProfile,
	permMode string,
	bridgeAttempted bool,
) ([]string, error) {
	return buildPiEnvWithProxy(nil, daemonDir, binaryPath, opts, cfg, isoProfile, permMode, bridgeAttempted)
}

func buildPiEnvWithProxy(
	proxyMgr *netproxy.Manager,
	daemonDir string,
	binaryPath string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	isoProfile *PiIsolationProfile,
	permMode string,
	bridgeAttempted bool,
) ([]string, error) {
	env := buildProcessEnvWithProxy(proxyMgr, cfg, opts.HarnessOptions)
	env = enrichedProcessEnv(env, filepath.Dir(binaryPath))
	if isoProfile != nil && isoProfile.ProfileDir != "" && (isoProfile.Mode == contracts.HarnessIsolationModeVerdorManaged || isManagedNonDefaultAccount(opts.AccountRuntime)) {
		env = setProcessEnvKey(env, "PI_CODING_AGENT_DIR", isoProfile.ProfileDir)
	} else if isManagedNonDefaultAccount(opts.AccountRuntime) {
		env = setProcessEnvKey(env, "PI_CODING_AGENT_DIR", strings.TrimSpace(opts.AccountRuntime.IsolatedDir))
	} else if resolveIsolationMode(opts.IsolationMode, cfg) != contracts.HarnessIsolationModePassthrough && piOptionBool("isolate_agent_dir", opts, cfg) {
		agentDir := filepath.Join(daemonDir, "harnesses", "pi", "agent")
		if err := os.MkdirAll(agentDir, 0o700); err != nil {
			return nil, fmt.Errorf("create isolated agent dir %q: %w", agentDir, err)
		}
		env = setProcessEnvKey(env, "PI_CODING_AGENT_DIR", agentDir)
	}
	env = applyAccountEnv(env, opts.AccountRuntime)
	if projectID := strings.TrimSpace(opts.ProjectID); projectID != "" {
		env = setProcessEnvKey(env, "VERDOR_PROJECT_ID", projectID)
	}
	if allowed := mergeAllowedDirs(opts.SandboxAllowedPaths); len(allowed) > 0 {
		env = setProcessEnvKey(env, "VERDOR_SANDBOX_ALLOWED_PATHS", strings.Join(allowed, string(os.PathListSeparator)))
	}
	if opts.MCPBridge != nil && strings.TrimSpace(opts.MCPBridge.EndpointURL) != "" {
		env = setProcessEnvKey(env, contracts.EnvMCPBridgeEndpoint, strings.TrimSpace(opts.MCPBridge.EndpointURL))
		env = setProcessEnvKey(env, contracts.EnvMCPBridgeToken, opts.MCPBridge.Token)
		if sid := strings.TrimSpace(opts.MCPBridge.SessionID); sid != "" {
			env = setProcessEnvKey(env, contracts.EnvMCPBridgeSessionID, sid)
		}
		serverName := strings.TrimSpace(opts.MCPBridge.ServerName)
		if serverName == "" {
			serverName = contracts.DefaultMCPBridgeServerName
		}
		env = setProcessEnvKey(env, "VERDOR_PI_MCP_SERVER_NAME", serverName)
	}
	if bridgeAttempted {
		env = setProcessEnvKey(env, "VERDOR_PI_PERMISSION_MODE", permMode)
	}
	return netproxy.FinalizeChildEnv(env), nil
}

func resolvePiInitialPermissionMode(opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry, bridgeAttempted bool) string {
	candidates := []string{
		piOptionString("mode", opts, cfg),
		piOptionString("permission_mode", opts, cfg),
		piOptionString("approval_policy", opts, cfg),
	}
	if piOptionBool("dangerously_skip_permissions", opts, cfg) {
		candidates = append(candidates, "yolo")
	}
	if cfg != nil && strings.TrimSpace(cfg.DefaultPermissionMode) != "" {
		candidates = append(candidates, cfg.DefaultPermissionMode)
	}
	mode := ""
	for _, raw := range candidates {
		if norm := normalizePiPermissionMode(raw); norm != "" {
			mode = norm
			break
		}
	}
	if mode == "" {
		mode = "default"
	}
	if !bridgeAttempted && mode != "plan" {
		mode = "yolo"
	}
	return mode
}

func resolvePiInitialThinking(opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry) string {
	for _, key := range []string{"effort", "thought_level", "thinking"} {
		if raw := piOptionString(key, opts, cfg); raw != "" {
			if norm := normalizePiThinkingLevel(raw); norm != "" {
				return norm
			}
			return raw
		}
	}
	return ""
}

func writePiAppendSystemPromptTempFile(summary string) (string, error) {
	f, err := os.CreateTemp("", "verdor-pi-sysprompt-*.txt")
	if err != nil {
		return "", err
	}
	path := f.Name()
	if err := os.Chmod(path, 0o600); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", err
	}
	if _, err := f.WriteString(summary); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", err
	}
	return path, nil
}

func piOptionString(key string, opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry) string {
	if opts.HarnessOptions != nil {
		if v := strings.TrimSpace(opts.HarnessOptions[key]); v != "" {
			return v
		}
	}
	if cfg != nil && cfg.Options != nil {
		if v := strings.TrimSpace(cfg.Options[key]); v != "" {
			return v
		}
	}
	return ""
}

func piOptionBool(key string, opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry) bool {
	return strings.EqualFold(piOptionString(key, opts, cfg), "true")
}

func formatPiTurnMessage(input contracts.TurnInput) string {
	var mentions []string
	for _, m := range input.Mentions {
		if trimmed := strings.TrimSpace(m); trimmed != "" {
			mentions = append(mentions, trimmed)
		}
	}
	var attachedFiles []string
	for _, att := range input.Attachments {
		if att.Kind == corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE {
			continue
		}
		if p := strings.TrimSpace(att.LocalPath); p != "" {
			attachedFiles = append(attachedFiles, p)
		}
	}

	prompt := input.Prompt
	if strings.TrimSpace(prompt) == "" && len(input.Attachments) > 0 {
		prompt = "请结合附带的图片或文件协助处理。"
	}
	if len(mentions) == 0 && len(attachedFiles) == 0 {
		return prompt
	}

	var b strings.Builder
	if len(mentions) > 0 {
		b.WriteString("Referenced files:\n")
		for _, m := range mentions {
			b.WriteString("- ")
			b.WriteString(m)
			b.WriteByte('\n')
		}
		b.WriteByte('\n')
	}
	if len(attachedFiles) > 0 {
		b.WriteString("Attached files:\n")
		for _, p := range attachedFiles {
			b.WriteString("- ")
			b.WriteString(p)
			b.WriteByte('\n')
		}
		b.WriteByte('\n')
	}
	b.WriteString(prompt)
	return b.String()
}

func extractPiTurnImages(input contracts.TurnInput) []piRPCImage {
	var images []piRPCImage
	for _, att := range input.Attachments {
		if att.Kind != corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE || len(att.Data) == 0 {
			continue
		}
		mime := strings.TrimSpace(att.MimeType)
		if mime == "" {
			mime = "image/png"
		}
		images = append(images, piRPCImage{
			Type:     "image",
			Data:     base64.StdEncoding.EncodeToString(att.Data),
			MimeType: mime,
		})
	}
	return images
}

// resolvePiInitialModel 优先采用重启/切换传入的 HarnessOptions["model"] 覆写（兼容 provider::model 与 provider/model），
// 未指定时回退至 SessionRecord 的 ModelProvider / ModelID。
func resolvePiInitialModel(opts contracts.OpenSessionOptions) (string, string) {
	if override := strings.TrimSpace(optionValue(opts.HarnessOptions, "model")); override != "" {
		if p, m, ok := strings.Cut(override, "::"); ok && strings.TrimSpace(p) != "" && strings.TrimSpace(m) != "" {
			return splitPiCompositeModel(p, m)
		}
		return splitPiCompositeModel("", override)
	}
	return splitPiCompositeModel(opts.ModelProvider, opts.ModelID)
}
