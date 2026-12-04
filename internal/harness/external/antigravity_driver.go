package external

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 导出 Antigravity 驱动与入口方法
// ==============================

// AntigravityDriver 为 Google Antigravity CLI（`agy`）实现 [harness.Driver] 契约。
//
// 主选协议（`protocol = "acp"`，默认）通过 [OpenACPSession] 启动 `agy acp --stdio`，
// 仅传递经 `agy acp --help` 验证的 CLI 标志（`--sandbox`、`--agent`、`--add-dir`、
// `--dangerously-skip-permissions`、`--log-file`），并通过 ACP RPC 应用 `mode`、`model` 与 `effort`。
//
// 回退协议（`protocol = "stream-json"`）在 [supervisor.ProcessSupervisor] 隔离下启动
// `agy --input-format stream-json --output-format stream-json -p=`，转发 `--mode`、`--model`、
// `--effort`、`--sandbox`、`--agent`、`--add-dir` 与 `--conversation <external_session_id>`，
// 并使用无 64 KiB 截断限制的 `bufio.Reader.ReadBytes('\n')` 持续读取 NDJSON 事件流。
type AntigravityDriver struct{}

// NewAntigravityDriver 创建 Antigravity（`agy`）执行引擎驱动实例。
func NewAntigravityDriver() *AntigravityDriver {
	return &AntigravityDriver{}
}

// Kind 返回 [corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY]。
func (d *AntigravityDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY
}

// Probe 定位宿主机上的 `agy` 可执行文件并通过 `agy --version` 获取真实版本号，
// 按实际配置的协议返回可用性与能力元数据，缺失或禁用时绝不静默降级至其他驱动。
func (d *AntigravityDriver) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	protoName := resolveAntigravityProtocol(cfg, nil)
	if protoName != antigravityProtocolACP && protoName != antigravityProtocolStreamJSON {
		protoName = antigravityProtocolACP
	}

	info := &corev1.HarnessInfo{
		Kind:         corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		Id:           "antigravity",
		DisplayName:  "Antigravity (agy)",
		Protocol:     protoName,
		Capabilities: antigravityCapabilities(protoName),
	}

	if cfg != nil && !cfg.Enabled {
		info.Available = false
		info.UnavailableReason = "disabled in daemon settings"
		return info
	}

	binPath, err := resolveAgyBinary(cfg, nil)
	if err != nil {
		info.Available = false
		info.UnavailableReason = fmt.Sprintf("antigravity CLI (agy) not found: %v", err)
		return info
	}

	version, err := probeAgyVersion(ctx, binPath)
	if err != nil {
		info.Available = false
		info.UnavailableReason = fmt.Sprintf("failed to probe %s --version: %v", binPath, err)
		return info
	}

	isoProbe := ProbeAntigravityIsolation(ctx, binPath)
	if protoName == antigravityProtocolStreamJSON {
		info.Capabilities.SupportsSkillIsolation = isoProbe.SupportsStreamDisableSlashCommands && isoProbe.SupportsStreamGeminiDir
		info.Capabilities.SupportsMcpOverride = false
	} else {
		info.Capabilities.SupportsSkillIsolation = isoProbe.SupportsACPSkillIsolation
		info.Capabilities.SupportsMcpOverride = true
	}

	info.Available = true
	info.Version = version
	return info
}

// Open 根据生效的协议模式（主选 `acp` 或回退 `stream-json`）启动 Antigravity 会话。
// 若配置显式禁用或二进制不可用返回包裹 [contracts.ErrPreconditionFailed] 的错误；
// 若请求了未知协议名称则返回包裹 [contracts.ErrInvalidArgument] 的错误。
func (d *AntigravityDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if cfg != nil && !cfg.Enabled {
		return nil, fmt.Errorf("%w: antigravity harness is disabled in settings", contracts.ErrPreconditionFailed)
	}

	protoName := resolveAntigravityProtocol(cfg, opts.HarnessOptions)
	switch protoName {
	case antigravityProtocolACP, antigravityProtocolStreamJSON:
	default:
		return nil, fmt.Errorf("%w: unsupported antigravity protocol %q (expected %q or %q)",
			contracts.ErrInvalidArgument, protoName, antigravityProtocolACP, antigravityProtocolStreamJSON)
	}

	binPath, err := resolveAgyBinary(cfg, opts.HarnessOptions)
	if err != nil {
		return nil, fmt.Errorf("%w: antigravity CLI (agy) not found: %v", contracts.ErrPreconditionFailed, err)
	}

	if protoName == antigravityProtocolStreamJSON {
		return openAntigravityStreamJSON(ctx, binPath, opts, cfg, deps)
	}

	return openAntigravityACP(ctx, binPath, opts, cfg, deps)
}

// ==============================
// 私有常量、契约断言与启动解析辅助
// ==============================

const (
	antigravityProtocolACP        = "acp"           // 默认选用的 Antigravity ACP 通信协议标识
	antigravityProtocolStreamJSON = "stream-json"   // 回退选用的 Antigravity NDJSON 多轮流式协议标识
	defaultAgyProbeTimeout        = 5 * time.Second // 执行 agy --version 探测的最大等待时长
	defaultStreamJSONReaderBuf    = 64 * 1024       // NDJSON 标准输出流初始读缓冲大小（字节）
	defaultStreamJSONInterruptLag = 2 * time.Second // stream-json 发送中断信号后强制中止会话的宽限时长
)

var _ harness.Driver = (*AntigravityDriver)(nil)

func openAntigravityACP(
	ctx context.Context,
	binPath string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	isoProbe := ProbeAntigravityIsolation(ctx, binPath)
	isoMode := resolveIsolationMode(opts.IsolationMode, cfg)
	isoBuilder := NewIsolationProfileBuilderFromConfig(deps.Config)
	isoProfile, err := isoBuilder.BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: isoMode,
		Protocol:      antigravityProtocolACP,
		Probe:         isoProbe,
		RequireAuth:   shouldRequireAntigravityAuth(binPath, cfg, opts.HarnessOptions),
	})
	if err != nil {
		return nil, err
	}

	// 仅传递经 `agy acp --help` 验证支持的标志：
	// --stdio、--include-default-customizations=false、--gemini-dir、--sandbox、--agent、--add-dir（可重复）、
	// --dangerously-skip-permissions、--log-file。
	// --mode、--model 与 --effort 不是 `agy acp` 的 CLI 标志，需写入 ACPLaunchConfig 交由 OpenACPSession 经 RPC 下发。
	args := []string{"acp", "--stdio"}
	if len(isoProfile.ExtraACPArgs) > 0 {
		args = append(args, isoProfile.ExtraACPArgs...)
	}

	if isTruthyOption(firstNonEmpty(optionValue(opts.HarnessOptions, "sandbox"), configOption(cfg, "sandbox"))) {
		args = append(args, "--sandbox")
	}
	if agent := firstNonEmpty(optionValue(opts.HarnessOptions, "agent"), configOption(cfg, "agent")); agent != "" {
		args = append(args, "--agent", agent)
	}
	addDirs := mergeAllowedDirs(
		parseListOption(firstNonEmpty(
			optionValue(opts.HarnessOptions, "add_dir"),
			optionValue(opts.HarnessOptions, "add_dirs"),
			configOption(cfg, "add_dir"),
			configOption(cfg, "add_dirs"),
		)),
		opts.SandboxAllowedPaths,
	)
	for _, dir := range addDirs {
		args = append(args, "--add-dir", dir)
	}
	skipPermissions := shouldSkipPermissions(cfg, opts.HarnessOptions)
	if skipPermissions {
		args = append(args, "--dangerously-skip-permissions")
	}
	if logFile := firstNonEmpty(optionValue(opts.HarnessOptions, "log_file"), configOption(cfg, "log_file")); logFile != "" {
		args = append(args, "--log-file", logFile)
	}
	if extra := parseArgsOption(firstNonEmpty(optionValue(opts.HarnessOptions, "extra_args"), configOption(cfg, "extra_args"))); len(extra) > 0 {
		args = append(args, extra...)
	}

	rawMode := firstNonEmpty(
		optionValue(opts.HarnessOptions, "mode"),
		optionValue(opts.HarnessOptions, "permission_mode"),
		configOption(cfg, "mode"),
		configPermissionMode(cfg),
	)
	mode := mapAgyMode(rawMode)
	model := firstNonEmpty(optionValue(opts.HarnessOptions, "model"), opts.ModelID, configOption(cfg, "model"))
	effort := firstNonEmpty(optionValue(opts.HarnessOptions, "effort"), configOption(cfg, "effort"))

	launchCfg := ACPLaunchConfig{
		Kind:                   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		Command:                binPath,
		Args:                   args,
		Env:                    buildProcessEnv(cfg, opts.HarnessOptions),
		SessionID:              opts.SessionID,
		WorkspaceRoot:          opts.WorkspaceRoot,
		EffectiveCWD:           opts.EffectiveCWD,
		ExternalSessionID:      opts.ExternalSessionID,
		Label:                  "antigravity-acp",
		Protocol:               antigravityProtocolACP,
		Mode:                   mode,
		Model:                  model,
		Effort:                 effort,
		AdditionalDirs:         addDirs,
		SandboxAllowedPaths:    opts.SandboxAllowedPaths,
		SystemPrompt:           composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary),
		MCPBridge:              opts.MCPBridge,
		SupportsSkillIsolation: isoProfile.SupportsSkillIsolation,
		AutoApprovePermissions: skipPermissions,
		RestartOnModeSwitch:    true,
	}
	return OpenACPSession(ctx, launchCfg, deps)
}

func openAntigravityStreamJSON(
	ctx context.Context,
	binPath string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	workspaceRoot := strings.TrimSpace(opts.WorkspaceRoot)
	effectiveCWD := strings.TrimSpace(opts.EffectiveCWD)
	if effectiveCWD == "" {
		effectiveCWD = workspaceRoot
	}
	if workspaceRoot == "" {
		workspaceRoot = effectiveCWD
	}
	if workspaceRoot == "" {
		wd, err := os.Getwd()
		if err != nil {
			return nil, fmt.Errorf("resolve working directory: %w", err)
		}
		workspaceRoot = wd
		effectiveCWD = wd
	}
	var err error
	if workspaceRoot, err = filepath.Abs(workspaceRoot); err != nil {
		return nil, fmt.Errorf("resolve absolute workspace root: %w", err)
	}
	if effectiveCWD, err = filepath.Abs(effectiveCWD); err != nil {
		return nil, fmt.Errorf("resolve absolute cwd: %w", err)
	}

	sup := deps.Supervisor
	if sup == nil {
		sup, err = supervisor.NewProcessSupervisor("", "ephemeral")
		if err != nil {
			return nil, fmt.Errorf("create fallback process supervisor: %w", err)
		}
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return nil, fmt.Errorf("create stdout pipe: %w", err)
	}

	stderrBuf := newTailBuffer(defaultStderrTailBytes)
	isoProbe := ProbeAntigravityIsolation(ctx, binPath)
	isoMode := resolveIsolationMode(opts.IsolationMode, cfg)
	isoProfile, isoErr := NewIsolationProfileBuilderFromConfig(deps.Config).BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: isoMode,
		Protocol:      antigravityProtocolStreamJSON,
		Probe:         isoProbe,
		RequireAuth:   shouldRequireAntigravityAuth(binPath, cfg, opts.HarnessOptions),
	})
	if isoErr != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return nil, isoErr
	}

	args := buildAgyStreamJSONArgs(opts, cfg)
	if len(isoProfile.ExtraStreamArgs) > 0 {
		args = append(args, isoProfile.ExtraStreamArgs...)
	}

	mp, err := sup.StartCommand(context.Background(), supervisor.ProcessSpec{
		Name:      binPath,
		Args:      args,
		Dir:       effectiveCWD,
		Env:       buildProcessEnv(cfg, opts.HarnessOptions),
		Stdin:     stdinR,
		Stdout:    stdoutW,
		Stderr:    stderrBuf,
		Scope:     "harness",
		SessionID: opts.SessionID,
		Label:     "antigravity-stream-json",
	})
	_ = stdinR.Close()
	_ = stdoutW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		return nil, fmt.Errorf("start antigravity stream-json process %q: %w", binPath, err)
	}

	streamCaps := antigravityCapabilities(antigravityProtocolStreamJSON)
	streamCaps.SupportsSkillIsolation = isoProfile.SupportsSkillIsolation

	sess := &antigravityStreamSession{
		workspaceRoot:          workspaceRoot,
		effectiveCWD:           effectiveCWD,
		externalSessionID:      strings.TrimSpace(opts.ExternalSessionID),
		registeredReposSummary: strings.TrimSpace(opts.RegisteredReposSummary),
		caps:                   streamCaps,
		proc:                   mp,
		stdinW:                 stdinW,
		stdoutR:                stdoutR,
		stderrBuf:              stderrBuf,
		events:                 make(chan contracts.CanonicalEvent, defaultEventBufSize),
		closedCh:               make(chan struct{}),
		eventsClosed:           make(chan struct{}),
		readDone:               make(chan struct{}),
		watchDone:              make(chan struct{}),
	}

	go sess.readLoop()
	go sess.watchProcess()

	return sess, nil
}

func antigravityCapabilities(protoName string) *corev1.HarnessCapabilities {
	if protoName == antigravityProtocolStreamJSON {
		return &corev1.HarnessCapabilities{
			SupportsSteer:           false,
			SupportsFollowUp:        false,
			SupportsApprovalRewrite: false,
			SupportsCheckpointUndo:  false,
			UsesCoreModelCatalog:    false,
			SupportsSessionResume:   true,
			SupportsStreaming:       true,
			SupportsToolApproval:    false,
			SupportsSkillIsolation:  false,
			SupportsMcpOverride:     false,
		}
	}
	return &corev1.HarnessCapabilities{
		SupportsSteer:           false,
		SupportsFollowUp:        false,
		SupportsApprovalRewrite: false,
		SupportsCheckpointUndo:  false,
		UsesCoreModelCatalog:    false,
		SupportsSessionResume:   true,
		SupportsStreaming:       true,
		SupportsToolApproval:    true,
		SupportsSkillIsolation:  false,
		SupportsMcpOverride:     true,
	}
}

func resolveAntigravityProtocol(cfg *contracts.HarnessConfigEntry, opts map[string]string) string {
	p := strings.ToLower(firstNonEmpty(
		optionValue(opts, "protocol"),
		configOption(cfg, "protocol"),
	))
	if p == "" {
		return antigravityProtocolACP
	}
	return p
}

func resolveAgyBinary(cfg *contracts.HarnessConfigEntry, opts map[string]string) (string, error) {
	if explicit := firstNonEmpty(optionValue(opts, "binary_path"), optionValue(opts, "command")); explicit != "" {
		return resolveExecutable(explicit)
	}
	if cfg != nil && strings.TrimSpace(cfg.BinaryPath) != "" {
		// 配置了显式 binary_path 时严禁静默回退到 PATH 检索，避免掩盖路径配置错误。
		return resolveExecutable(cfg.BinaryPath)
	}

	if found, err := exec.LookPath("agy"); err == nil {
		return found, nil
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidate := filepath.Join(home, ".local", "bin", "agy")
		if resolved, resErr := resolveExecutable(candidate); resErr == nil {
			return resolved, nil
		}
	}
	return "", errors.New("executable \"agy\" not found in PATH or ~/.local/bin/agy")
}

func probeAgyVersion(ctx context.Context, binPath string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, defaultAgyProbeTimeout)
	defer cancel()

	cmd := exec.CommandContext(probeCtx, binPath, "--version")
	out, err := cmd.CombinedOutput()
	if err != nil {
		trimmed := strings.TrimSpace(string(out))
		if trimmed != "" {
			return "", fmt.Errorf("%w: %s", err, trimmed)
		}
		return "", err
	}
	for _, line := range strings.Split(string(out), "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			return trimmed, nil
		}
	}
	return "unknown", nil
}

func mapAgyMode(mode string) string {
	trimmed := strings.ToLower(strings.TrimSpace(mode))
	if trimmed == "" || trimmed == "default" || contracts.IsYOLOPermissionMode(trimmed) {
		return ""
	}
	switch trimmed {
	case "accept-edits", "accept_edits", "auto", "plan":
		if strings.EqualFold(mode, "accept_edits") {
			return "accept-edits"
		}
		return trimmed
	default:
		return strings.TrimSpace(mode)
	}
}

func shouldSkipPermissions(cfg *contracts.HarnessConfigEntry, opts map[string]string) bool {
	if raw := firstNonEmpty(
		optionValue(opts, "dangerously_skip_permissions"),
		configOption(cfg, "dangerously_skip_permissions"),
	); raw != "" {
		if isTruthyOption(raw) {
			return true
		}
		if strings.EqualFold(strings.TrimSpace(raw), "false") || strings.TrimSpace(raw) == "0" {
			return false
		}
	}
	permMode := firstNonEmpty(
		optionValue(opts, "mode"),
		optionValue(opts, "permission_mode"),
		configPermissionMode(cfg),
	)
	return contracts.IsYOLOPermissionMode(permMode)
}
