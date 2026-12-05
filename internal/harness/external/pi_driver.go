package external

import (
	"bytes"
	"context"
	"encoding/base64"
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
// 导出 Pi 驱动与入口方法
// ==============================

// PiDriver 通过 `pi --mode rpc` 接入外部 Pi 编码代理实现 [harness.Driver] 接口。
// 每次开启会话都会隔离 `--session-dir`（并在配置要求时隔离 `PI_CODING_AGENT_DIR`），
// 所有文件引用与交互控制均经由标准流 JSONL RPC 通信，绝不向命令行传递 `@file` 参数。
type PiDriver struct{}

// NewPiDriver 创建 Pi 外部执行引擎驱动实例。
func NewPiDriver() *PiDriver {
	return &PiDriver{}
}

// Kind 返回 [corev1.HarnessKind_HARNESS_KIND_PI]。
func (d *PiDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_PI
}

// Probe 定位 Pi 可执行文件并通过 `pi --version` 解析其真实版本号。
// 当 `pi` 二进制缺失或版本探测失败时诚实上报不可用状态及原因，绝不静默降级至其他引擎。
func (d *PiDriver) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	info := &corev1.HarnessInfo{
		Kind:         corev1.HarnessKind_HARNESS_KIND_PI,
		Id:           "pi",
		DisplayName:  "Pi Coding Agent",
		Protocol:     piProtocolName,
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
	cmd := exec.CommandContext(probeCtx, binaryPath, "--version")
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		reason := fmt.Sprintf("pi --version failed: %v", err)
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			reason = fmt.Sprintf("%s (%s)", reason, firstLine(msg))
		}
		info.Available = false
		info.UnavailableReason = reason
		return info
	}

	ver := parsePiVersionOutput(stdout.String())
	if ver == "" {
		ver = parsePiVersionOutput(stderr.String())
	}
	info.Available = true
	info.Version = ver
	return info
}

// Open 在 [supervisor.ProcessSupervisor] 隔离下启动 `pi --mode rpc --session-dir <isolated>` 子进程，
// 启动后台流读写与退出监听协程，并通过只读 `get_state` 握手确认 RPC 通道畅通后返回可用的 [contracts.HarnessSession]。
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

	args := buildPiArgs(sessionDir, opts, cfg)
	env, err := buildPiEnv(daemonDir, opts, cfg)
	if err != nil {
		return nil, fmt.Errorf("pi open: prepare env: %w", err)
	}

	sup := deps.Supervisor
	if sup == nil {
		sup, err = supervisor.NewProcessSupervisor("", "pi-fallback")
		if err != nil {
			return nil, fmt.Errorf("pi open: init fallback supervisor: %w", err)
		}
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("pi open: create stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return nil, fmt.Errorf("pi open: create stdout pipe: %w", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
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
		return nil, fmt.Errorf("pi open: start process: %w", err)
	}

	sess := &piSession{
		supervisor:        sup,
		proc:              mp,
		pgid:              mp.Record.PGID,
		stdin:             stdinW,
		stdout:            stdoutR,
		stderr:            stderrR,
		stderrTail:        newPiTailBuffer(piStderrTailCap),
		events:            make(chan contracts.CanonicalEvent, piEventChannelBufSize),
		stopEmitCh:        make(chan struct{}),
		cmdWaitDone:       make(chan struct{}),
		doneCh:            make(chan struct{}),
		pendingCmds:       make(map[string]chan piRPCResponse),
		pendingApprovals:  make(map[string]piPendingApproval),
		toolStartTimes:    make(map[string]time.Time),
		toolPartialOutput: make(map[string]string),
		externalSessionID:      opts.ExternalSessionID,
		modelProvider:          opts.ModelProvider,
		modelID:                opts.ModelID,
		registeredReposSummary: strings.TrimSpace(opts.RegisteredReposSummary),
	}

	sess.startBackgroundLoops(mp)

	// 通过只读 get_state 探查初始状态以捕获外部会话 ID，同时验证 RPC 循环响应正常且不污染用户会话目录。
	initCtx := ctx
	if _, hasDeadline := initCtx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		initCtx, cancel = context.WithTimeout(initCtx, piInitStateTimeout)
		defer cancel()
	}
	if resp, err := sess.sendCommand(initCtx, piRPCRequest{Type: "get_state"}); err != nil {
		_ = sess.Close(context.Background())
		tail := strings.TrimSpace(sess.stderrTail.String())
		if tail != "" {
			return nil, fmt.Errorf("pi open: initial get_state failed: %w (stderr: %s)", err, tail)
		}
		return nil, fmt.Errorf("pi open: initial get_state failed: %w", err)
	} else if resp.Success {
		sess.applyStateResponse(resp.Data)
	}

	return sess, nil
}

// ==============================
// 私有常量、契约断言与环境解析辅助
// ==============================

const (
	piProtocolName          = "pi-jsonl-rpc"         // Pi 驱动上报的协议名称标识
	piStdoutReaderBufSize   = 64 * 1024              // Pi 标准输出行读缓冲初始大小（字节）
	piStderrTailCap         = 8 * 1024               // Pi 标准错误环形尾部缓冲最大容量（字节）
	piEventChannelBufSize   = 256                    // Pi 会话规范事件输出通道缓冲大小
	piProbeTimeout          = 5 * time.Second        // 执行 pi --version 探测的超时上限
	piInitStateTimeout      = 20 * time.Second       // 启动后首次 get_state RPC 握手的超时上限
	piGracefulCloseTimeout  = 500 * time.Millisecond // 关闭 stdin 后等待 Pi 主进程优雅退出的宽限时间
	piAgentEndFallbackDelay = 60 * time.Millisecond  // 兼容旧版 Pi 缺少 agent_settled 事件时的兜底结算延迟
)

var _ harness.Driver = (*PiDriver)(nil)

func piCapabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		SupportsSteer:           true,
		SupportsFollowUp:        true,
		SupportsApprovalRewrite: false,
		SupportsCheckpointUndo:  false,
		UsesCoreModelCatalog:    false,
		SupportsSessionResume:   true,
		SupportsStreaming:       true,
		SupportsToolApproval:    true,
		SupportsSkillIsolation:  false,
		SupportsMcpOverride:     false,
	}
}

func resolvePiBinary(cfg *contracts.HarnessConfigEntry) (string, error) {
	if cfg != nil && strings.TrimSpace(cfg.BinaryPath) != "" {
		explicit := strings.TrimSpace(cfg.BinaryPath)
		if strings.ContainsRune(explicit, os.PathSeparator) || strings.HasPrefix(explicit, ".") {
			if err := verifyExecutableFile(explicit); err != nil {
				return "", fmt.Errorf("configured pi binary %q is unavailable: %w", explicit, err)
			}
			return explicit, nil
		}
		resolved, err := exec.LookPath(explicit)
		if err != nil {
			return "", fmt.Errorf("configured pi binary %q not found in PATH: %w", explicit, err)
		}
		return resolved, nil
	}

	if resolved, err := exec.LookPath("pi"); err == nil {
		return resolved, nil
	}

	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates := []string{
			filepath.Join(home, ".local", "bin", "pi"),
			filepath.Join(home, ".pi", "agent", "bin", "pi"),
		}
		for _, candidate := range candidates {
			if verifyExecutableFile(candidate) == nil {
				return candidate, nil
			}
		}
	}

	return "", errors.New("pi binary not found in PATH or ~/.local/bin/pi")
}

func verifyExecutableFile(path string) error {
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if st.IsDir() {
		return errors.New("path is a directory")
	}
	if st.Mode()&0o111 == 0 {
		return errors.New("file is not executable")
	}
	return nil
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

func firstLine(s string) string {
	if idx := strings.IndexByte(s, '\n'); idx >= 0 {
		return strings.TrimSpace(s[:idx])
	}
	return strings.TrimSpace(s)
}

func resolvePiDaemonDir(cfgMgr contracts.ConfigManager) string {
	if cfgMgr != nil {
		if dir := strings.TrimSpace(cfgMgr.Paths().DaemonDir); dir != "" {
			return dir
		}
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

func buildPiArgs(sessionDir string, opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry) []string {
	// 在 `pi --mode rpc` 下严禁向 CLI 传递任何 `@file` 形式参数。
	args := []string{"--mode", "rpc", "--session-dir", sessionDir}

	if extID := strings.TrimSpace(opts.ExternalSessionID); extID != "" {
		args = append(args, "--session", extID)
	}

	modelID := strings.TrimSpace(opts.ModelID)
	provider := strings.TrimSpace(opts.ModelProvider)
	if modelID != "" {
		if provider != "" {
			args = append(args, "--provider", provider, "--model", modelID)
		} else {
			args = append(args, "--model", modelID)
		}
	}

	if piOptionBool("no_extensions", opts, cfg) {
		args = append(args, "--no-extensions")
	}
	if thinking := piOptionString("thinking", opts, cfg); thinking != "" && !strings.HasPrefix(thinking, "@") {
		args = append(args, "--thinking", thinking)
	}

	return args
}

func buildPiEnv(daemonDir string, opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry) ([]string, error) {
	env := os.Environ()
	isolate := piOptionBool("isolate_agent_dir", opts, cfg) || (cfg != nil && cfg.InjectVerdorAPI)
	if isolate {
		agentDir := filepath.Join(daemonDir, "harnesses", "pi", "agent")
		if err := os.MkdirAll(agentDir, 0o700); err != nil {
			return nil, fmt.Errorf("create isolated agent dir %q: %w", agentDir, err)
		}
		env = setPiEnvVar(env, "PI_CODING_AGENT_DIR", agentDir)
	}
	if projectID := strings.TrimSpace(opts.ProjectID); projectID != "" {
		env = setPiEnvVar(env, "VERDOR_PROJECT_ID", projectID)
	}
	if allowed := mergeAllowedDirs(opts.SandboxAllowedPaths); len(allowed) > 0 {
		env = setPiEnvVar(env, "VERDOR_SANDBOX_ALLOWED_PATHS", strings.Join(allowed, string(os.PathListSeparator)))
	}
	return env, nil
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

func setPiEnvVar(env []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	replaced := false
	for _, kv := range env {
		if strings.HasPrefix(kv, prefix) {
			if !replaced {
				out = append(out, prefix+value)
				replaced = true
			}
			continue
		}
		out = append(out, kv)
	}
	if !replaced {
		out = append(out, prefix+value)
	}
	return out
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
