package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
)

const (
	defaultHandoffWaitLockMs   = 15000
	defaultRestartVerifyWindow = 15 * time.Second
)

// terminatePIDFn 为停止目标进程的实现钩子，生产环境恒为 terminatePID，仅在单测中可替换验证未误发信号。
var terminatePIDFn = terminatePID

type restartDaemonResult struct {
	Restarted     bool   `json:"restarted"`
	Supervised    bool   `json:"supervised,omitempty"`
	PreviousPID   int    `json:"previous_pid,omitempty"`
	PreviousEpoch string `json:"previous_epoch,omitempty"`
	NewPID        int    `json:"new_pid,omitempty"`
	NewEpoch      string `json:"new_epoch,omitempty"`
	NewVersion    string `json:"new_version,omitempty"`
	Socket        string `json:"socket,omitempty"`
}

// spawnHandoffDaemonFn 允许测试替换重启派生实现，以断言 --verdor-home / VERDOR_HOME 透传参数。
var spawnHandoffDaemonFn = spawnHandoffDaemon

// buildHandoffDaemonCommand 构造带 --wait-lock-ms 与隔离根透传的锁接力子进程命令。
func buildHandoffDaemonCommand(exePath, homeDir, verdorHome, socketPath string, waitLockMs int) (*exec.Cmd, error) {
	target := strings.TrimSpace(exePath)
	if target == "" {
		var err error
		target, err = os.Executable()
		if err != nil {
			return nil, fmt.Errorf("app: resolve current executable for restart: %w", err)
		}
	}
	if resolved, err := filepath.EvalSymlinks(target); err == nil && resolved != "" {
		target = resolved
	}
	if waitLockMs <= 0 {
		waitLockMs = defaultHandoffWaitLockMs
	}
	if waitLockMs > int(MaxWaitLockTimeout/time.Millisecond) {
		waitLockMs = int(MaxWaitLockTimeout / time.Millisecond)
	}

	args := []string{
		"daemon",
		"--foreground",
		"--wait-lock-ms", strconv.Itoa(waitLockMs),
	}
	if h := strings.TrimSpace(homeDir); h != "" {
		args = append(args, "--home", h)
	}
	if vh := strings.TrimSpace(verdorHome); vh != "" {
		args = append(args, "--verdor-home", vh)
	}
	if s := strings.TrimSpace(socketPath); s != "" {
		args = append(args, "--socket", s)
	}

	cmd := exec.Command(target, args...)
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	if vh := strings.TrimSpace(verdorHome); vh != "" {
		cmd.Env = withEnvVar(os.Environ(), "VERDOR_HOME", vh)
	}
	configureDetachedProcess(cmd)
	return cmd, nil
}

// spawnHandoffDaemon 以独立会话（detached）派生新版 verdor daemon 进程并携带 --wait-lock-ms 等待锁接力。
func spawnHandoffDaemon(exePath, homeDir, verdorHome, socketPath string, waitLockMs int) (int, error) {
	cmd, err := buildHandoffDaemonCommand(exePath, homeDir, verdorHome, socketPath, waitLockMs)
	if err != nil {
		return 0, err
	}
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("app: spawn handoff daemon %q: %w", cmd.Path, err)
	}
	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
		_ = cmd.Process.Release()
	}
	return pid, nil
}

func withEnvVar(env []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	replaced := false
	for _, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			if !replaced {
				out = append(out, prefix+value)
				replaced = true
			}
			continue
		}
		out = append(out, entry)
	}
	if !replaced {
		out = append(out, prefix+value)
	}
	return out
}

func effectiveIsolatedVerdorHome(paths contracts.Paths, explicitVerdorHome string) string {
	root := strings.TrimSpace(paths.RootDir)
	if root != "" && !config.IsDefaultVerdorRoot(root, paths.HomeDir) {
		return root
	}
	return strings.TrimSpace(explicitVerdorHome)
}

// restartSelf 在 UpdateDaemon 替换磁盘二进制后执行安全自举重启：
//   - 若处于外部服务监督（VERDOR_SUPERVISED=1 或 INVOCATION_ID 非空），直接优雅 Shutdown 交由监督器重拉；
//   - 否则先派生带 --wait-lock-ms 15000 的 detached 新版进程，再调用当前实例优雅 Shutdown 释放锁与资源。
func (r *Runtime) restartSelf(ctx context.Context) error {
	if r.deps.RestartOverride != nil {
		return r.deps.RestartOverride(ctx)
	}
	install := r.probeInstallInfo()
	if install.Supervised {
		return r.Shutdown()
	}
	var verdorHome string
	if r.deps.Config != nil {
		verdorHome = effectiveIsolatedVerdorHome(r.deps.Config.Paths(), r.deps.VerdorHome)
	} else {
		verdorHome = strings.TrimSpace(r.deps.VerdorHome)
	}
	if _, err := spawnHandoffDaemonFn(install.ExecutablePath, r.deps.HomeDir, verdorHome, r.deps.SocketPath, defaultHandoffWaitLockMs); err != nil {
		return err
	}
	return r.Shutdown()
}

// probeRunningDaemon 探测本机常驻 Daemon 是否正在运行并返回其握手摘要、端点记录与套接字路径。
func probeRunningDaemon(ctx context.Context, paths contracts.Paths, socketOverride string) (*corev1.HandshakeResponse, *contracts.EndpointRecord, string, error) {
	var (
		sock = strings.TrimSpace(socketOverride)
		ep   *contracts.EndpointRecord
	)
	if rec, err := ReadEndpoint(paths.EndpointFile); err == nil && rec != nil {
		ep = rec
		if sock == "" {
			sock = strings.TrimSpace(rec.Address)
		}
	}
	if sock == "" {
		return nil, ep, "", os.ErrNotExist
	}

	conn, err := transport.NewLocalGRPCClient(sock)
	if err != nil {
		return nil, ep, sock, err
	}
	defer func() { _ = conn.Close() }()

	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	hs, err := corev1.NewNodeServiceClient(conn).Handshake(callCtx, &corev1.HandshakeRequest{
		ClientKind:      "cli",
		ClientId:        "verdor-ctl",
		ProtocolVersion: contracts.ProtocolVersion,
	})
	if err != nil {
		return nil, ep, sock, err
	}
	return hs, ep, sock, nil
}

// restartRunningDaemon 安全重启当前运行中的本机常驻 Daemon：
// 先校验活跃回合/后台任务数（未传 force 时阻断），再执行监督器退出重拉或 detached 锁接力重启并等待新 epoch 上线。
func restartRunningDaemon(
	ctx context.Context,
	cfgMgr contracts.ConfigManager,
	homeDir string,
	socketOverride string,
	force bool,
) (*restartDaemonResult, error) {
	paths := cfgMgr.Paths()
	hs, ep, sock, err := probeRunningDaemon(ctx, paths, socketOverride)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, errors.New("daemon is not running (endpoint.json not found)")
		}
		return nil, fmt.Errorf("daemon is not reachable at %s: %w", sock, err)
	}
	if ep == nil || ep.PID <= 0 {
		return nil, errors.New("cannot determine running daemon PID from endpoint.json")
	}
	if err := verifyRestartTargetIdentity(hs, ep, sock); err != nil {
		return nil, err
	}
	if hs.GetEphemeral() {
		return nil, errors.New("cannot restart an ephemeral daemon via verdor ctl restart")
	}

	activeTurns := hs.GetActiveTurnCount()
	runningTasks := hs.GetRunningTaskCount()
	if (activeTurns > 0 || runningTasks > 0) && !force {
		return nil, fmt.Errorf("daemon has %d active turn(s) and %d running task(s); wait for completion or pass --force", activeTurns, runningTasks)
	}

	oldEpoch := hs.GetDaemonEpoch()
	oldPID := ep.PID
	supervised := hs.GetInstallKind() == corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_SYSTEM_SERVICE

	if !supervised {
		exePath, exeErr := os.Executable()
		if exeErr != nil {
			return nil, fmt.Errorf("locate verdor executable: %w", exeErr)
		}
		verdorHome := effectiveIsolatedVerdorHome(paths, "")
		if _, spawnErr := spawnHandoffDaemonFn(exePath, homeDir, verdorHome, socketOverride, defaultHandoffWaitLockMs); spawnErr != nil {
			return nil, spawnErr
		}
	}

	if killErr := terminatePIDFn(oldPID); killErr != nil {
		return nil, fmt.Errorf("signal running daemon pid %d: %w", oldPID, killErr)
	}

	newHS, newEP, newSock, waitErr := waitForNewDaemonEpoch(ctx, paths, socketOverride, oldEpoch, defaultRestartVerifyWindow)
	if waitErr != nil {
		return nil, waitErr
	}
	newPID := 0
	if newEP != nil {
		newPID = newEP.PID
	}
	return &restartDaemonResult{
		Restarted:     true,
		Supervised:    supervised,
		PreviousPID:   oldPID,
		PreviousEpoch: oldEpoch,
		NewPID:        newPID,
		NewEpoch:      newHS.GetDaemonEpoch(),
		NewVersion:    newHS.GetDaemonVersion(),
		Socket:        newSock,
	}, nil
}

func waitForNewDaemonEpoch(
	ctx context.Context,
	paths contracts.Paths,
	socketOverride string,
	oldEpoch string,
	timeout time.Duration,
) (*corev1.HandshakeResponse, *contracts.EndpointRecord, string, error) {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()

	for {
		if hs, ep, sock, err := probeRunningDaemon(ctx, paths, socketOverride); err == nil && hs != nil {
			if hs.GetDaemonEpoch() != "" && hs.GetDaemonEpoch() != oldEpoch {
				return hs, ep, sock, nil
			}
		}
		if time.Now().After(deadline) {
			return nil, nil, "", fmt.Errorf("timed out waiting for restarted daemon (previous epoch %s)", oldEpoch)
		}
		select {
		case <-ctx.Done():
			return nil, nil, "", ctx.Err()
		case <-ticker.C:
		}
	}
}

// verifyRestartTargetIdentity 在向 endpoint.json 记录的 PID 发送停止信号前，强制核验
// 实际连接的 socket 路径及握手返回的 daemon_id / daemon_epoch 与 endpoint.json 一致，
// 防止 --socket 与 --home 指向不同实例时错杀无关守护进程。
func verifyRestartTargetIdentity(hs *corev1.HandshakeResponse, ep *contracts.EndpointRecord, connectedSocket string) error {
	if ep == nil {
		return errors.New("endpoint.json is missing; refusing to signal daemon PID")
	}
	epAddr := strings.TrimSpace(ep.Address)
	if epAddr == "" {
		return errors.New("endpoint.json has empty socket address; refusing to signal daemon PID")
	}
	normConnected := normalizeSocketPath(connectedSocket)
	normEndpoint := normalizeSocketPath(epAddr)
	if normConnected == "" || normConnected != normEndpoint {
		return fmt.Errorf(
			"refusing to restart: connected socket %q does not match endpoint.json socket %q (--socket and --home point to different daemon instances)",
			connectedSocket,
			epAddr,
		)
	}
	if epID := strings.TrimSpace(ep.DaemonID); epID != "" {
		hsID := strings.TrimSpace(hs.GetDaemonId())
		if hsID != epID {
			return fmt.Errorf(
				"refusing to restart: handshake daemon_id %q does not match endpoint.json daemon_id %q (--socket and --home point to different daemon instances)",
				hsID,
				epID,
			)
		}
	}
	if epEpoch := strings.TrimSpace(ep.DaemonEpoch); epEpoch != "" {
		hsEpoch := strings.TrimSpace(hs.GetDaemonEpoch())
		if hsEpoch != epEpoch {
			return fmt.Errorf(
				"refusing to restart: handshake daemon_epoch %q does not match endpoint.json daemon_epoch %q (--socket and --home point to different daemon instances)",
				hsEpoch,
				epEpoch,
			)
		}
	}
	return nil
}

// normalizeSocketPath 对本地端点路径做归一化：
// Windows Named Pipe 在内核中大小写不敏感，统一转为小写；Unix UDS 做 Clean + Abs + 符号链接归一化（兼容 macOS /tmp -> /private/tmp）。
func normalizeSocketPath(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, `\\.\pipe\`) || strings.HasPrefix(trimmed, "//./pipe/") {
		return strings.ToLower(strings.ReplaceAll(trimmed, "/", `\`))
	}
	cleaned := filepath.Clean(trimmed)
	if abs, err := filepath.Abs(cleaned); err == nil && abs != "" {
		cleaned = abs
	}
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil && resolved != "" {
		return filepath.Clean(resolved)
	}
	dir := filepath.Dir(cleaned)
	if resolvedDir, err := filepath.EvalSymlinks(dir); err == nil && resolvedDir != "" {
		return filepath.Join(resolvedDir, filepath.Base(cleaned))
	}
	return cleaned
}
