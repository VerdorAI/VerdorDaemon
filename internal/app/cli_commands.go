package app

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
	"github.com/VerdorAI/VerdorDaemon/internal/updater"
	"github.com/google/uuid"
	"google.golang.org/grpc"
)

// ==============================
// daemon 与 once 子命令处理
// ==============================

func runDaemonCmd(ctx context.Context, args []string, factory DependencyFactory) error {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	fs.SetOutput(factory.stderr())
	foreground := fs.Bool("foreground", true, "run daemon in foreground")
	ephemeral := fs.Bool("ephemeral", false, "run isolated ephemeral sidecar without daemon.lock or endpoint.json")
	socketPath := fs.String("socket", "", "unix domain socket path (required for --ephemeral)")
	homeDir := fs.String("home", "", "override home directory")
	verdorHome := fs.String("verdor-home", "", "override verdor runtime root directory (preserves real HOME)")
	waitLockMs := fs.Int("wait-lock-ms", 0, "milliseconds to wait for host lock handoff during restart (max 60000)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	_ = *foreground

	clampedWaitMs := *waitLockMs
	if clampedWaitMs < 0 {
		clampedWaitMs = 0
	}
	if clampedWaitMs > int(MaxWaitLockTimeout/time.Millisecond) {
		clampedWaitMs = int(MaxWaitLockTimeout / time.Millisecond)
	}

	cfgMgr, err := factory.openConfig(*homeDir, *verdorHome)
	if err != nil {
		return err
	}
	if cleanupLogger := setupDaemonFileLogger(cfgMgr.Paths().LogsDir, factory.stderr()); cleanupLogger != nil {
		defer cleanupLogger()
	}
	slog.Info("starting verdor daemon",
		"ephemeral", *ephemeral,
		"socket", *socketPath,
		"verdor_root", cfgMgr.Paths().RootDir,
		"logs_dir", cfgMgr.Paths().LogsDir,
	)
	var store contracts.Store
	if factory.OpenStore != nil {
		store, err = factory.OpenStore(cfgMgr.Paths())
		if err != nil {
			return err
		}
		defer func() { _ = store.Close() }()
	}
	ws, err := factory.openWorkspace(cfgMgr.Paths())
	if err != nil {
		return err
	}

	stateDir := cfgMgr.Paths().StateDir
	if *ephemeral {
		stateDir = ""
	}
	epochHint := "epoch_" + uuid.NewString()
	sup, err := supervisor.NewProcessSupervisor(stateDir, epochHint)
	if err != nil {
		return err
	}
	bg := background.NewBackgroundManager(background.ManagerConfig{
		Supervisor:  sup,
		Workspace:   ws,
		DaemonEpoch: epochHint,
	})

	var harnesses contracts.HarnessProvider
	if factory.NewHarnesses != nil {
		harnesses, err = factory.NewHarnesses(cfgMgr, sup, bg)
		if err != nil {
			return err
		}
	}

	rt, err := NewRuntime(RuntimeDeps{
		Config:            cfgMgr,
		Store:             store,
		Workspace:         ws,
		Harnesses:         harnesses,
		Supervisor:        sup,
		Background:        bg,
		DaemonEpoch:       epochHint,
		DaemonVersion:     factory.DaemonVersion,
		Ephemeral:         *ephemeral,
		SocketPath:        *socketPath,
		HomeDir:           *homeDir,
		VerdorHome:        *verdorHome,
		WaitLockTimeout:   time.Duration(clampedWaitMs) * time.Millisecond,
		ParentWatchReader: factory.stdin(),
	})
	if err != nil {
		return err
	}
	if runErr := rt.Run(ctx); runErr != nil {
		slog.Error("daemon runtime exited with error", "error", runErr)
		return runErr
	}
	return nil
}

const daemonLogMaxBytes int64 = 5 * 1024 * 1024

// rotatingLogWriter 维护并发安全的运行期按容量滚动日志文件写入器（design/0077），
// 每次写入前均执行脱敏与容量检查，严格保持 0600 权限并拒绝符号链接目标。
type rotatingLogWriter struct {
	mu       sync.Mutex
	logsDir  string
	logPath  string
	bakPath  string
	maxBytes int64
	file     *os.File
	curSize  int64
}

func newRotatingLogWriter(logsDir string, maxBytes int64) (*rotatingLogWriter, error) {
	trimmed := strings.TrimSpace(logsDir)
	if trimmed == "" {
		return nil, errors.New("empty logsDir")
	}
	if maxBytes <= 0 {
		maxBytes = daemonLogMaxBytes
	}
	if err := os.MkdirAll(trimmed, 0o700); err != nil {
		return nil, err
	}
	w := &rotatingLogWriter{
		logsDir:  trimmed,
		logPath:  filepath.Join(trimmed, "daemon.log"),
		bakPath:  filepath.Join(trimmed, "daemon.log.1"),
		maxBytes: maxBytes,
	}
	if err := w.openOrRotateLocked(); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *rotatingLogWriter) openOrRotateLocked() error {
	if info, err := os.Lstat(w.logPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("refusing non-regular or symlink log file: %s", w.logPath)
		}
		if info.Size() >= w.maxBytes {
			if bInfo, bErr := os.Lstat(w.bakPath); bErr == nil {
				if bInfo.Mode()&os.ModeSymlink != 0 || !bInfo.Mode().IsRegular() {
					return fmt.Errorf("refusing non-regular or symlink backup log file: %s", w.bakPath)
				}
			}
			_ = os.Rename(w.logPath, w.bakPath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	f, err := os.OpenFile(w.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	w.file = f
	w.curSize = info.Size()
	return nil
}

// Write 实现 [io.Writer]，对日志正文执行脱敏并在超出单文件体积上限时以非符号链接校验安全滚动切换至备份文件（design/0077）。
func (w *rotatingLogWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	cleaned := []byte(redact.SanitizeText(string(p)))

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		if err := w.openOrRotateLocked(); err != nil {
			return 0, err
		}
	}
	if w.curSize+int64(len(cleaned)) >= w.maxBytes && w.curSize > 0 {
		_ = w.file.Close()
		w.file = nil
		if info, err := os.Lstat(w.logPath); err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() {
			if bInfo, bErr := os.Lstat(w.bakPath); bErr != nil || (bInfo.Mode()&os.ModeSymlink == 0 && bInfo.Mode().IsRegular()) {
				_ = os.Rename(w.logPath, w.bakPath)
			}
		}
		if err := w.openOrRotateLocked(); err != nil {
			return 0, err
		}
	}
	n, err := w.file.Write(cleaned)
	w.curSize += int64(n)
	if err != nil {
		return n, err
	}
	return len(p), nil
}

// Close 实现 [io.Closer]，幂等关闭当前打开的滚动日志文件句柄。
func (w *rotatingLogWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

// setupDaemonFileLogger 将守护进程结构化日志同时输出到 stderr 与宿主机 LogsDir 下的 daemon.log（0600 权限、运行期滚动并拒绝符号链接）。
func setupDaemonFileLogger(logsDir string, stderrW io.Writer) func() {
	return setupDaemonFileLoggerWithLimit(logsDir, stderrW, daemonLogMaxBytes)
}

func setupDaemonFileLoggerWithLimit(logsDir string, stderrW io.Writer, maxBytes int64) func() {
	rw, err := newRotatingLogWriter(logsDir, maxBytes)
	if err != nil {
		return nil
	}
	var out io.Writer = rw
	if stderrW != nil && strings.TrimSpace(os.Getenv("VERDOR_DETACHED_FILE_LOG_ONLY")) != "1" {
		out = io.MultiWriter(stderrW, rw)
	}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelInfo})))
	return func() {
		slog.SetDefault(prev)
		_ = rw.Close()
	}
}

func runOnceCmd(ctx context.Context, args []string, factory DependencyFactory) error {
	fs := flag.NewFlagSet("once", flag.ContinueOnError)
	fs.SetOutput(factory.stderr())
	harnessFlag := fs.String("harness", "bamboo", "harness kind (bamboo|claude_code|codex|pi|acp|antigravity)")
	workspaceFlag := fs.String("workspace", "", "workspace directory")
	homeDir := fs.String("home", "", "override home directory")
	verdorHome := fs.String("verdor-home", "", "override verdor runtime root directory")
	modelFlag := fs.String("model", "", "optional model override as provider/model_id")
	normalizedArgs := hoistOnceFlags(args)
	if err := fs.Parse(normalizedArgs); err != nil {
		return err
	}
	prompt := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if prompt == "" {
		return errors.New("usage: verdor once \"<prompt>\" [--harness <kind>] [--workspace <dir>] [--home <dir>] [--verdor-home <dir>]")
	}

	if !factory.hasConfigFactory() || factory.NewHarnesses == nil {
		return errors.New("cli: NewConfig and NewHarnesses factories are required for once mode")
	}
	cfgMgr, err := factory.openConfig(*homeDir, *verdorHome)
	if err != nil {
		return err
	}

	wsRoot := *workspaceFlag
	if wsRoot == "" {
		wsRoot, _ = os.Getwd()
	}
	ws, err := factory.openWorkspace(cfgMgr.Paths())
	if err != nil {
		return err
	}
	if ws != nil {
		if resolved, vErr := ws.ValidateRoot(ctx, wsRoot); vErr == nil {
			wsRoot = resolved
		}
	}

	sup, err := supervisor.NewProcessSupervisor("", "once")
	if err != nil {
		return err
	}
	defer func() { _ = sup.KillAll() }()

	bg := background.NewBackgroundManager(background.ManagerConfig{
		Supervisor:  sup,
		Workspace:   ws,
		DaemonEpoch: "once",
	})
	defer func() { _ = bg.KillAll() }()

	harnesses, err := factory.NewHarnesses(cfgMgr, sup, bg)
	if err != nil {
		return err
	}

	var instruction contracts.InstructionSnapshot
	if snap, iErr := cfgMgr.ResolveInstruction(ctx); iErr == nil && snap != nil {
		instruction = *snap
	}

	var modelProvider, modelID string
	if *modelFlag != "" {
		if parts := strings.SplitN(*modelFlag, "/", 2); len(parts) == 2 {
			modelProvider, modelID = parts[0], parts[1]
		} else {
			modelID = *modelFlag
		}
	} else if settings, sErr := cfgMgr.Settings(ctx); sErr == nil && settings != nil {
		modelProvider = settings.DefaultProvider
		modelID = settings.DefaultModel
	}

	kind, providerID := parseHarnessTarget(*harnessFlag)
	hSess, err := harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
		SessionID:     "once_" + uuid.NewString(),
		WorkspaceRoot: wsRoot,
		EffectiveCWD:  wsRoot,
		HarnessKind:   kind,
		ProviderID:    providerID,
		ModelProvider: modelProvider,
		ModelID:       modelID,
		Instruction:   instruction,
	})
	if err != nil {
		return err
	}
	defer func() { _ = hSess.Close(context.Background()) }()

	turnID := "turn_" + uuid.NewString()
	if _, err := hSess.StartTurn(ctx, contracts.TurnInput{
		TurnID:        turnID,
		Prompt:        prompt,
		ModelProvider: modelProvider,
		ModelID:       modelID,
	}); err != nil {
		return err
	}

	out := factory.stdout()
	evCh := hSess.Events()
	wroteNewline := false
	for {
		select {
		case <-ctx.Done():
			_ = hSess.Interrupt(context.Background(), turnID, "context canceled")
			return ctx.Err()
		case ev, ok := <-evCh:
			if !ok {
				if !wroteNewline {
					_, _ = fmt.Fprintln(out)
				}
				return nil
			}
			switch ev.Kind {
			case contracts.CanonicalEventTextDelta:
				_, _ = io.WriteString(out, ev.TextDelta)
				wroteNewline = strings.HasSuffix(ev.TextDelta, "\n")
			case contracts.CanonicalEventTurnSettled:
				if !wroteNewline {
					_, _ = fmt.Fprintln(out)
				}
				if ev.TurnStatus == corev1.TurnStatus_TURN_STATUS_FAILED {
					return fmt.Errorf("turn failed: %s", ev.ErrorMessage)
				}
				return nil
			}
		}
	}
}

// hoistOnceFlags 将 `verdor once` 中位于 `<prompt>` 之后的合法值型标志前置，
// 兼容 `verdor once "hi" --verdor-home /tmp/x` 与 `verdor once --verdor-home /tmp/x "hi"` 两种写法，并尊重 `--` 终止符。
func hoistOnceFlags(args []string) []string {
	valueFlags := map[string]struct{}{
		"harness":     {},
		"workspace":   {},
		"home":        {},
		"verdor-home": {},
		"model":       {},
	}
	flagsPart := make([]string, 0, len(args))
	positional := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positional = append(positional, args[i:]...)
			break
		}
		if strings.HasPrefix(arg, "-") && len(arg) > 1 {
			trimmed := strings.TrimLeft(arg, "-")
			name := trimmed
			hasEq := false
			if eqIdx := strings.IndexByte(trimmed, '='); eqIdx >= 0 {
				name = trimmed[:eqIdx]
				hasEq = true
			}
			if _, isVal := valueFlags[name]; isVal {
				flagsPart = append(flagsPart, arg)
				if !hasEq && i+1 < len(args) {
					i++
					flagsPart = append(flagsPart, args[i])
				}
				continue
			}
		}
		positional = append(positional, arg)
	}
	return append(flagsPart, positional...)
}

// ==============================
// identity 与 ctl 子命令控制面分发
// ==============================

func runIdentityCmd(ctx context.Context, args []string, factory DependencyFactory) error {
	fs := flag.NewFlagSet("identity", flag.ContinueOnError)
	fs.SetOutput(factory.stderr())
	homeDir := fs.String("home", "", "override home directory")
	verdorHome := fs.String("verdor-home", "", "override verdor runtime root directory")
	socketOverride := fs.String("socket", "", "override unix socket path")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfgMgr, err := factory.openConfig(*homeDir, *verdorHome)
	if err != nil {
		return err
	}
	sock := *socketOverride
	if sock == "" {
		if ep, epErr := ReadEndpoint(cfgMgr.Paths().EndpointFile); epErr == nil && ep != nil && ep.Address != "" {
			sock = ep.Address
		}
	}
	return outputIdentity(ctx, cfgMgr, sock, *asJSON, factory.stdout())
}

// outputIdentity 渲染宿主机非敏感身份摘要（含完整公钥 hex 与 8 位短指纹 XXXX-XXXX），严禁输出任何私钥字段。
func outputIdentity(ctx context.Context, cfgMgr contracts.ConfigManager, sock string, asJSON bool, out io.Writer) error {
	var (
		daemonID string
		hostHash string
		hostname string
		pubHex   string
		fullFP   string
		certSHA  string
		loaded   bool
	)

	if sock != "" {
		if conn, err := transport.NewLocalGRPCClient(sock); err == nil {
			callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			resp, rpcErr := corev1.NewConfigServiceClient(conn).GetIdentity(callCtx, &corev1.GetIdentityRequest{})
			cancel()
			_ = conn.Close()
			if rpcErr == nil && resp != nil {
				daemonID = resp.GetDaemonId()
				hostHash = resp.GetHostHash()
				hostname = resp.GetHostname()
				pubHex = resp.GetStaticPublicKeyHex()
				fullFP = resp.GetStaticPublicKeyFingerprint()
				certSHA = resp.GetDirectCertSha256()
				loaded = true
			}
		}
	}

	if !loaded {
		ident, err := cfgMgr.Identity(ctx)
		if err != nil {
			return err
		}
		daemonID = ident.DaemonID
		hostHash = ident.HostHash
		hostname = ident.Hostname
		pubHex = ident.StaticPublicKeyHex
		fullFP = ident.StaticPublicKeyFingerprint
		if b, tlsErr := cfgMgr.DirectTLSConfig(ctx); tlsErr == nil && b != nil {
			certSHA = b.CertSHA256
		}
	}

	shortFP := formatIdentityShortFingerprint(pubHex, fullFP)
	if asJSON {
		return writeJSON(out, map[string]any{
			"daemon_id":                     daemonID,
			"host_hash":                     hostHash,
			"hostname":                      hostname,
			"static_public_key_hex":         pubHex,
			"pubkey_short_fingerprint":      shortFP,
			"static_public_key_fingerprint": fullFP,
			"direct_cert_sha256":            certSHA,
		})
	}
	_, _ = fmt.Fprintf(out, "daemon_id: %s\nhost_hash: %s\nhostname: %s\nstatic_public_key_hex: %s\npubkey_short_fingerprint: %s\nstatic_pubkey_fingerprint: %s\ndirect_cert_sha256: %s\n",
		daemonID, hostHash, hostname, pubHex, shortFP, fullFP, certSHA)
	return nil
}

func formatIdentityShortFingerprint(pubHex, fullFP string) string {
	if raw, err := hex.DecodeString(strings.TrimSpace(pubHex)); err == nil && len(raw) > 0 {
		return transport.FormatShortPubKeyFingerprint(raw)
	}
	trimmedFP := strings.TrimSpace(fullFP)
	if len(trimmedFP) >= 8 {
		upper := strings.ToUpper(trimmedFP[:8])
		return upper[:4] + "-" + upper[4:8]
	}
	return ""
}

func runCtlCmd(ctx context.Context, args []string, factory DependencyFactory) error {
	if len(args) == 0 {
		return errors.New("usage: verdor ctl <status|stop|restart|doctor|harnesses|identity> [--home <dir>] [--verdor-home <dir>] [--socket <path>] [--force] [--json]")
	}
	sub := args[0]
	fs := flag.NewFlagSet("ctl "+sub, flag.ContinueOnError)
	fs.SetOutput(factory.stderr())
	homeDir := fs.String("home", "", "override home directory")
	verdorHome := fs.String("verdor-home", "", "override verdor runtime root directory")
	socketOverride := fs.String("socket", "", "override unix socket path")
	force := fs.Bool("force", false, "force restart even when active turns or background tasks are running")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	cfgMgr, err := factory.openConfig(*homeDir, *verdorHome)
	if err != nil {
		return err
	}
	paths := cfgMgr.Paths()

	resolveSocket := func() (string, *contracts.EndpointRecord) {
		if *socketOverride != "" {
			return *socketOverride, nil
		}
		ep, epErr := ReadEndpoint(paths.EndpointFile)
		if epErr == nil && ep != nil && ep.Address != "" {
			return ep.Address, ep
		}
		return "", nil
	}

	dial := func(sock string) (*grpc.ClientConn, error) {
		return transport.NewLocalGRPCClient(sock)
	}

	out := factory.stdout()

	switch sub {
	case "status":
		sock, ep := resolveSocket()
		if sock == "" {
			if *asJSON {
				return writeJSON(out, map[string]any{"running": false, "reason": "endpoint.json not found"})
			}
			_, _ = fmt.Fprintln(out, "status: stopped (endpoint.json not found)")
			return nil
		}
		conn, err := dial(sock)
		if err != nil {
			return err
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
			if *asJSON {
				return writeJSON(out, map[string]any{"running": false, "socket": sock, "error": err.Error()})
			}
			_, _ = fmt.Fprintf(out, "status: stale endpoint (%s): %v\n", sock, err)
			return nil
		}
		pid := 0
		if ep != nil {
			pid = ep.PID
		}
		if *asJSON {
			return writeJSON(out, map[string]any{
				"running":        true,
				"pid":            pid,
				"socket":         sock,
				"daemon_id":      hs.GetDaemonId(),
				"daemon_epoch":   hs.GetDaemonEpoch(),
				"hostname":       hs.GetHostname(),
				"ephemeral":      hs.GetEphemeral(),
				"daemon_version": hs.GetDaemonVersion(),
				"capabilities":   hs.GetCapabilities(),
			})
		}
		_, _ = fmt.Fprintf(out, "status: running\ndaemon_id: %s\ndaemon_epoch: %s\npid: %d\nsocket: %s\nversion: %s\n",
			hs.GetDaemonId(), hs.GetDaemonEpoch(), pid, sock, hs.GetDaemonVersion())
		return nil

	case "stop":
		hs, ep, sock, err := probeRunningDaemon(ctx, paths, *socketOverride)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				_, _ = fmt.Fprintln(out, "daemon is not running")
				return nil
			}
			return fmt.Errorf("refusing to stop stale or unreachable daemon endpoint (%s): %w", sock, err)
		}
		if ep == nil || ep.PID <= 0 {
			return errors.New("cannot determine running daemon PID from endpoint.json")
		}
		if err := verifyRestartTargetIdentity(hs, ep, sock); err != nil {
			return err
		}
		if err := terminatePIDFn(ep.PID); err != nil {
			return fmt.Errorf("stop daemon pid %d: %w", ep.PID, err)
		}
		_, _ = fmt.Fprintf(out, "sent shutdown signal to daemon pid %d (epoch %s)\n", ep.PID, ep.DaemonEpoch)
		return nil

	case "restart":
		res, err := restartRunningDaemon(ctx, cfgMgr, *homeDir, *socketOverride, *force)
		if err != nil {
			return err
		}
		if *asJSON {
			return writeJSON(out, res)
		}
		_, _ = fmt.Fprintf(out, "restarted daemon: pid %d -> %d, epoch %s -> %s (version %s)\n",
			res.PreviousPID, res.NewPID, res.PreviousEpoch, res.NewEpoch, res.NewVersion)
		return nil

	case "identity":
		sock, _ := resolveSocket()
		return outputIdentity(ctx, cfgMgr, sock, *asJSON, out)

	case "harnesses":
		sock, _ := resolveSocket()
		if sock != "" {
			if conn, err := dial(sock); err == nil {
				callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				resp, rpcErr := corev1.NewNodeServiceClient(conn).ListHarnesses(callCtx, &corev1.ListHarnessesRequest{ForceProbe: true})
				cancel()
				_ = conn.Close()
				if rpcErr == nil {
					return renderHarnesses(out, resp.GetHarnesses(), *asJSON)
				}
			}
		}
		if factory.NewHarnesses == nil {
			return errors.New("harnesses probe unavailable offline")
		}
		prov, err := factory.NewHarnesses(cfgMgr, nil, nil)
		if err != nil {
			return err
		}
		list, err := prov.ListHarnesses(ctx, true)
		if err != nil {
			return err
		}
		return renderHarnesses(out, list, *asJSON)

	case "doctor":
		sock, _ := resolveSocket()
		if sock != "" {
			if conn, err := dial(sock); err == nil {
				callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				resp, rpcErr := corev1.NewConfigServiceClient(conn).GetDiagnostics(callCtx, &corev1.GetDiagnosticsRequest{})
				cancel()
				_ = conn.Close()
				if rpcErr == nil {
					return renderDiagnostics(out, resp, *asJSON)
				}
			}
		}
		var store contracts.Store
		if factory.OpenStore != nil {
			store, _ = factory.OpenStore(paths)
			if store != nil {
				defer func() { _ = store.Close() }()
			}
		}
		diag, err := cfgMgr.Diagnostics(ctx, store)
		if err != nil {
			return err
		}
		return renderDiagnostics(out, diag, *asJSON)

	default:
		return fmt.Errorf("unknown ctl command %q (expected status|stop|restart|doctor|harnesses|identity)", sub)
	}
}

// ==============================
// mcp-bridge 轻量 stdio shim 子命令
// ==============================

const (
	mcpBridgeReaderBufSize = 64 * 1024
	mcpBridgeMaxReqBytes   = 4 * 1024 * 1024 // 单帧最大 4 MiB，防止畸形超长行导致 OOM
	mcpBridgeMaxRespBytes  = 16 * 1024 * 1024
	mcpBridgeHTTPTimeout   = 5 * time.Minute
)

// runMCPBridgeCmd 实现 `verdor mcp-bridge [--session <id>]` 轻量 stdio JSON-RPC 2.0 转发 shim。
//
// 安全约束：仅从环境变量 VERDOR_MCP_ENDPOINT 与 VERDOR_MCP_TOKEN 读取网关端点和一次性会话 Token，
// 绝不接受通过命令行参数传入 Token（防止 ps 进程列表泄露）。
func runMCPBridgeCmd(ctx context.Context, args []string, factory DependencyFactory) error {
	if ctx == nil {
		ctx = context.Background()
	}
	fs := flag.NewFlagSet("mcp-bridge", flag.ContinueOnError)
	fs.SetOutput(factory.stderr())
	sessionFlag := fs.String("session", "", "optional diagnostic session id")
	if err := fs.Parse(args); err != nil {
		return err
	}
	_ = strings.TrimSpace(*sessionFlag)

	endpoint := strings.TrimSpace(os.Getenv(contracts.EnvMCPBridgeEndpoint))
	token := strings.TrimSpace(os.Getenv(contracts.EnvMCPBridgeToken))
	if endpoint == "" || token == "" {
		err := fmt.Errorf("mcp-bridge requires %s and %s environment variables", contracts.EnvMCPBridgeEndpoint, contracts.EnvMCPBridgeToken)
		_, _ = fmt.Fprintln(factory.stderr(), err.Error())
		return err
	}

	client := &http.Client{
		Timeout:   mcpBridgeHTTPTimeout,
		Transport: &http.Transport{Proxy: nil}, // 本机回环 MCP 网关永久免疫代理设置（design/0089）。
	}
	reader := bufio.NewReaderSize(factory.stdin(), mcpBridgeReaderBufSize)
	stdout := factory.stdout()
	stderr := factory.stderr()

	for {
		line, tooLarge, readErr := readBoundedMCPBridgeLine(reader, mcpBridgeMaxReqBytes)
		if tooLarge {
			reqID, _, _ := extractJSONRPCRequestID(line)
			if wErr := writeJSONRPCErrorLine(stdout, reqID, -32600, "request frame exceeds 4 MiB limit"); wErr != nil {
				_, _ = fmt.Fprintf(stderr, "mcp-bridge write error: %v\n", wErr)
				return wErr
			}
		} else if trimmed := bytes.TrimSpace(line); len(trimmed) > 0 {
			if err := forwardMCPBridgeFrame(ctx, client, endpoint, token, trimmed, stdout, stderr); err != nil {
				_, _ = fmt.Fprintf(stderr, "mcp-bridge write error: %v\n", err)
				return err
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return nil
			}
			_, _ = fmt.Fprintf(stderr, "mcp-bridge stdin read error: %v\n", readErr)
			return readErr
		}
	}
}

func forwardMCPBridgeFrame(
	ctx context.Context,
	client *http.Client,
	endpoint string,
	token string,
	payload []byte,
	stdout io.Writer,
	stderr io.Writer,
) error {
	reqID, hasID, parseErr := extractJSONRPCRequestID(payload)
	if parseErr != nil {
		return writeJSONRPCErrorLine(stdout, nil, -32700, fmt.Sprintf("invalid JSON-RPC payload: %v", parseErr))
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		if !hasID {
			_, _ = fmt.Fprintf(stderr, "mcp-bridge build request error: %v\n", err)
			return nil
		}
		return writeJSONRPCErrorLine(stdout, reqID, -32002, fmt.Sprintf("build mcp-bridge request failed: %v", err))
	}
	httpReq.Header.Set("Authorization", "Bearer "+token)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json, text/event-stream")

	resp, err := client.Do(httpReq)
	if err != nil {
		if !hasID {
			_, _ = fmt.Fprintf(stderr, "mcp-bridge transport error: %v\n", err)
			return nil
		}
		return writeJSONRPCErrorLine(stdout, reqID, -32002, fmt.Sprintf("mcp-bridge transport error: %v", err))
	}
	defer func() { _ = resp.Body.Close() }()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, mcpBridgeMaxRespBytes))
	if readErr != nil {
		if !hasID {
			_, _ = fmt.Fprintf(stderr, "mcp-bridge read response error: %v\n", readErr)
			return nil
		}
		return writeJSONRPCErrorLine(stdout, reqID, -32002, fmt.Sprintf("mcp-bridge read response failed: %v", readErr))
	}
	trimmedBody := bytes.TrimSpace(body)

	// Notification 或 202/204 空响应不向 stdout 输出任何内容。
	if !hasID {
		if resp.StatusCode >= 400 {
			_, _ = fmt.Fprintf(stderr, "mcp-bridge notification rejected: HTTP %d\n", resp.StatusCode)
		}
		return nil
	}
	if (resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusNoContent) && len(trimmedBody) == 0 {
		return nil
	}

	if resp.StatusCode >= 400 {
		if code, msg, hasErrObj, respHasID := parseJSONRPCErrorObject(trimmedBody); hasErrObj {
			if respHasID {
				return writeSingleLineJSON(stdout, trimmedBody)
			}
			// 网关返回 413 等未携带原 id 的 JSON-RPC 错误帧时，保留原请求 id 回写合法错误帧。
			return writeJSONRPCErrorLine(stdout, reqID, code, msg)
		}
		code := -32000
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			code = -32001
		}
		msg := fmt.Sprintf("mcp-bridge HTTP %d", resp.StatusCode)
		if len(trimmedBody) > 0 {
			msg = fmt.Sprintf("%s: %s", msg, string(trimmedBody))
		}
		return writeJSONRPCErrorLine(stdout, reqID, code, msg)
	}

	if len(trimmedBody) == 0 {
		return nil
	}

	// 若网关以 text/event-stream 返回事件流，提取全部 data 帧并逐行转发至 stdout。
	if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		for f := range mcpbridge.SSEDataFrames(trimmedBody, mcpBridgeMaxRespBytes) {
			if err := writeSingleLineJSON(stdout, f); err != nil {
				return err
			}
		}
		return nil
	}

	return writeSingleLineJSON(stdout, trimmedBody)
}

func extractJSONRPCRequestID(raw []byte) (json.RawMessage, bool, error) {
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, false, err
	}
	idRaw, exists := envelope["id"]
	if !exists {
		return nil, false, nil
	}
	trimmed := bytes.TrimSpace(idRaw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, false, nil
	}
	return trimmed, true, nil
}

func readBoundedMCPBridgeLine(r *bufio.Reader, maxBytes int) ([]byte, bool, error) {
	var buf bytes.Buffer
	tooLarge := false
	for {
		frag, err := r.ReadSlice('\n')
		if !tooLarge {
			if buf.Len()+len(frag) > maxBytes {
				tooLarge = true
				buf.Reset()
			} else {
				_, _ = buf.Write(frag)
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return buf.Bytes(), tooLarge, err
	}
}

func parseJSONRPCErrorObject(raw []byte) (code int, message string, ok bool, hasID bool) {
	if len(raw) == 0 || raw[0] != '{' {
		return 0, "", false, false
	}
	var obj struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Error   *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil || obj.JSONRPC != "2.0" || obj.Error == nil {
		return 0, "", false, false
	}
	trimmedID := bytes.TrimSpace(obj.ID)
	hasID = len(trimmedID) > 0 && !bytes.Equal(trimmedID, []byte("null"))
	return obj.Error.Code, obj.Error.Message, true, hasID
}

func writeJSONRPCErrorLine(w io.Writer, id json.RawMessage, code int, message string) error {
	var idVal any
	if len(id) > 0 {
		idVal = id
	}
	resp := map[string]any{
		"jsonrpc": "2.0",
		"id":      idVal,
		"error": map[string]any{
			"code":    code,
			"message": message,
		},
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	_, err = w.Write(append(raw, '\n'))
	return err
}

func writeSingleLineJSON(w io.Writer, raw []byte) error {
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, raw); err == nil {
		compacted.WriteByte('\n')
		_, wErr := w.Write(compacted.Bytes())
		return wErr
	}
	single := bytes.ReplaceAll(raw, []byte("\r"), nil)
	single = bytes.ReplaceAll(single, []byte("\n"), []byte(" "))
	single = append(single, '\n')
	_, wErr := w.Write(single)
	return wErr
}

func runUpdateCmd(ctx context.Context, args []string, factory DependencyFactory) error {
	fs := flag.NewFlagSet("update", flag.ContinueOnError)
	fs.SetOutput(factory.stderr())
	checkOnly := fs.Bool("check", false, "only check for updates without replacing binary")
	verifyFile := fs.String("verify-only", "", "verify SHA-256 and optional Ed25519 signature of a local file")
	expectedSHA := fs.String("sha256", "", "expected 64-hex SHA-256 digest for --verify-only")
	sigB64 := fs.String("sig", "", "base64 Ed25519 signature for --verify-only")
	pubKeyB64 := fs.String("pubkey", "", "base64 Ed25519 public key (defaults to VERDOR_UPDATE_PUBKEY or built-in key)")
	channel := fs.String("channel", "", "release channel (stable|beta|nightly; defaults to settings.update.channel or stable)")
	baseURL := fs.String("base-url", "", "override VerdorIndex update origin")
	homeDir := fs.String("home", "", "override home directory")
	verdorHome := fs.String("verdor-home", "", "override verdor runtime root directory")
	socketOverride := fs.String("socket", "", "override unix socket path for daemon restart")
	restart := fs.Bool("restart", false, "restart running local daemon after replacing binary")
	force := fs.Bool("force", false, "force restart even when active turns or background tasks are running")
	asJSON := fs.Bool("json", false, "render output as JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if strings.TrimSpace(*verifyFile) != "" {
		pubKey, err := updater.ResolvePublicKey(*pubKeyB64)
		if err != nil {
			return err
		}
		if err := updater.VerifyFileIntegrity(*verifyFile, *expectedSHA, *sigB64, pubKey); err != nil {
			return err
		}
		if *asJSON {
			return writeJSON(factory.stdout(), map[string]any{
				"verified":         true,
				"verified_ed25519": len(pubKey) > 0,
				"file":             *verifyFile,
			})
		}
		_, _ = fmt.Fprintf(factory.stdout(), "SHA-256 verified: %s\n", *verifyFile)
		return nil
	}

	var cfgMgr contracts.ConfigManager
	explicitRootRequested := strings.TrimSpace(*homeDir) != "" ||
		strings.TrimSpace(*verdorHome) != "" ||
		strings.TrimSpace(os.Getenv("VERDOR_HOME")) != ""
	if factory.hasConfigFactory() {
		mgr, cfgErr := factory.openConfig(*homeDir, *verdorHome)
		if cfgErr != nil {
			if explicitRootRequested {
				return fmt.Errorf("initialize config for update target root: %w", cfgErr)
			}
		} else {
			cfgMgr = mgr
		}
	} else if explicitRootRequested {
		return errors.New("cli: NewConfig factory is required when --home/--verdor-home/VERDOR_HOME is set")
	}

	rawChannel := strings.TrimSpace(*channel)
	if rawChannel == "" && cfgMgr != nil {
		if settings, sErr := cfgMgr.Settings(ctx); sErr == nil && settings != nil {
			rawChannel, _ = contracts.ResolveUpdateConfig(settings.Update)
		}
	}
	effectiveChannel, err := contracts.NormalizeUpdateChannel(rawChannel)
	if err != nil {
		return err
	}

	opts := updater.Options{
		BaseURL:         *baseURL,
		Channel:         effectiveChannel,
		CurrentVersion:  factory.DaemonVersion,
		CoreProtocol:    contracts.ProtocolVersion,
		PublicKeyBase64: *pubKeyB64,
	}

	if *checkOnly {
		checked, err := updater.CheckUpdate(ctx, opts)
		if err != nil {
			return err
		}
		if *asJSON {
			return writeJSON(factory.stdout(), checked)
		}
		if !checked.HasUpdate {
			_, _ = fmt.Fprintf(factory.stdout(), "verdor is up to date (%s)\n", checked.LatestVersion)
			return nil
		}
		_, _ = fmt.Fprintf(factory.stdout(), "update available: %s (mandatory=%v)\n", checked.LatestVersion, checked.Mandatory)
		return nil
	}

	outcome, err := updater.SelfUpdate(ctx, opts)
	if err != nil {
		return err
	}

	var (
		daemonRunning bool
		runningPID    int
		runningVer    string
		restartRes    *restartDaemonResult
	)
	if outcome.Updated && cfgMgr != nil {
		if hs, ep, _, probeErr := probeRunningDaemon(ctx, cfgMgr.Paths(), *socketOverride); probeErr == nil && hs != nil && !hs.GetEphemeral() {
			daemonRunning = true
			runningVer = hs.GetDaemonVersion()
			if ep != nil {
				runningPID = ep.PID
			}
			if *restart {
				restartRes, err = restartRunningDaemon(ctx, cfgMgr, *homeDir, *socketOverride, *force)
				if err != nil {
					return err
				}
			}
		}
	}

	if *asJSON {
		if daemonRunning || restartRes != nil {
			return writeJSON(factory.stdout(), map[string]any{
				"checked":          outcome.Checked,
				"updated":          outcome.Updated,
				"replaced_binary":  outcome.ReplacedBinary,
				"selected_source":  outcome.SelectedSource,
				"verified_ed25519": outcome.VerifiedEd25519,
				"daemon_running":   daemonRunning,
				"restart":          restartRes,
			})
		}
		return writeJSON(factory.stdout(), outcome)
	}
	if !outcome.Updated {
		_, _ = fmt.Fprintf(factory.stdout(), "verdor is already on latest version (%s)\n", outcome.Checked.LatestVersion)
		return nil
	}
	_, _ = fmt.Fprintf(factory.stdout(), "updated verdor to %s from %s\n", outcome.Checked.LatestVersion, outcome.SelectedSource)
	if restartRes != nil {
		_, _ = fmt.Fprintf(factory.stdout(), "restarted daemon: pid %d -> %d, epoch %s -> %s (version %s)\n",
			restartRes.PreviousPID, restartRes.NewPID, restartRes.PreviousEpoch, restartRes.NewEpoch, restartRes.NewVersion)
	} else if daemonRunning {
		_, _ = fmt.Fprintf(factory.stdout(), "note: running daemon (pid=%d, version=%s) is still on the previous version; run 'verdor ctl restart' or pass '--restart' to apply immediately.\n",
			runningPID, runningVer)
	}
	return nil
}
