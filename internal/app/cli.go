package app

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/background"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// DependencyFactory decouples CLI command dispatch from concrete config/storage/workspace/harness
// constructors so cmd/zephyr/main.go can wire them cleanly.
type DependencyFactory struct {
	DaemonVersion string
	NewConfig     func(homeDir string) (contracts.ConfigManager, error)
	OpenStore     func(paths contracts.Paths) (contracts.Store, error)
	NewWorkspace  func() (contracts.WorkspaceManager, error)
	NewHarnesses  func(cfg contracts.ConfigManager, sup *supervisor.ProcessSupervisor, bg *background.BackgroundManager) (contracts.HarnessProvider, error)

	Stdout io.Writer
	Stderr io.Writer
	Stdin  io.Reader
}

func (f *DependencyFactory) stdout() io.Writer {
	if f.Stdout != nil {
		return f.Stdout
	}
	return os.Stdout
}

func (f *DependencyFactory) stderr() io.Writer {
	if f.Stderr != nil {
		return f.Stderr
	}
	return os.Stderr
}

func (f *DependencyFactory) stdin() io.Reader {
	if f.Stdin != nil {
		return f.Stdin
	}
	return os.Stdin
}

// RunCLI dispatches ZephyrDaemon's four-mode single-binary CLI:
//   - zephyr daemon [--foreground] [--ephemeral] [--socket <path>] [--home <dir>]
//   - zephyr once "<prompt>" [--harness <kind>] [--workspace <dir>] [--home <dir>] [--model <provider/id>]
//   - zephyr ctl <status|stop|doctor|harnesses|identity> [--home <dir>] [--socket <path>] [--json]
func RunCLI(ctx context.Context, args []string, factory DependencyFactory) error {
	if len(args) == 0 {
		printUsage(factory.stdout())
		return nil
	}
	switch args[0] {
	case "daemon":
		return runDaemonCmd(ctx, args[1:], factory)
	case "once":
		return runOnceCmd(ctx, args[1:], factory)
	case "ctl":
		return runCtlCmd(ctx, args[1:], factory)
	case "version", "--version", "-v":
		ver := factory.DaemonVersion
		if ver == "" {
			ver = "0.1.0-dev"
		}
		_, _ = fmt.Fprintf(factory.stdout(), "zephyr %s\n", ver)
		return nil
	case "help", "--help", "-h":
		printUsage(factory.stdout())
		return nil
	default:
		printUsage(factory.stderr())
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, `ZephyrDaemon (zephyr) - Autonomous Multi-Harness Agent Daemon

Usage:
  zephyr daemon [--foreground] [--ephemeral] [--socket <path>] [--home <dir>]
  zephyr once "<prompt>" [--harness <kind>] [--workspace <dir>] [--model <provider/id>] [--home <dir>]
  zephyr ctl <status|stop|doctor|harnesses|identity> [--home <dir>] [--socket <path>] [--json]
  zephyr version`)
}

func runDaemonCmd(ctx context.Context, args []string, factory DependencyFactory) error {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	fs.SetOutput(factory.stderr())
	foreground := fs.Bool("foreground", true, "run daemon in foreground")
	ephemeral := fs.Bool("ephemeral", false, "run isolated ephemeral sidecar without daemon.lock or endpoint.json")
	socketPath := fs.String("socket", "", "unix domain socket path (required for --ephemeral)")
	homeDir := fs.String("home", "", "override home directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	_ = *foreground

	if factory.NewConfig == nil {
		return errors.New("cli: NewConfig factory is required")
	}
	cfgMgr, err := factory.NewConfig(*homeDir)
	if err != nil {
		return err
	}
	var store contracts.Store
	if factory.OpenStore != nil {
		store, err = factory.OpenStore(cfgMgr.Paths())
		if err != nil {
			return err
		}
		defer func() { _ = store.Close() }()
	}
	var ws contracts.WorkspaceManager
	if factory.NewWorkspace != nil {
		ws, err = factory.NewWorkspace()
		if err != nil {
			return err
		}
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
		ParentWatchReader: factory.stdin(),
	})
	if err != nil {
		return err
	}
	return rt.Run(ctx)
}

func runOnceCmd(ctx context.Context, args []string, factory DependencyFactory) error {
	fs := flag.NewFlagSet("once", flag.ContinueOnError)
	fs.SetOutput(factory.stderr())
	harnessFlag := fs.String("harness", "bamboo", "harness kind (bamboo|claude_code|codex|pi|acp|antigravity)")
	workspaceFlag := fs.String("workspace", "", "workspace directory")
	homeDir := fs.String("home", "", "override home directory")
	modelFlag := fs.String("model", "", "optional model override as provider/model_id")
	if err := fs.Parse(args); err != nil {
		return err
	}
	prompt := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if prompt == "" {
		return errors.New("usage: zephyr once \"<prompt>\" [--harness <kind>] [--workspace <dir>]")
	}

	if factory.NewConfig == nil || factory.NewHarnesses == nil {
		return errors.New("cli: NewConfig and NewHarnesses factories are required for once mode")
	}
	cfgMgr, err := factory.NewConfig(*homeDir)
	if err != nil {
		return err
	}

	wsRoot := *workspaceFlag
	if wsRoot == "" {
		wsRoot, _ = os.Getwd()
	}
	var ws contracts.WorkspaceManager
	if factory.NewWorkspace != nil {
		ws, err = factory.NewWorkspace()
		if err != nil {
			return err
		}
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

	kind := parseHarnessKind(*harnessFlag)
	hSess, err := harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
		SessionID:     "once_" + uuid.NewString(),
		WorkspaceRoot: wsRoot,
		EffectiveCWD:  wsRoot,
		HarnessKind:   kind,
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

func runCtlCmd(ctx context.Context, args []string, factory DependencyFactory) error {
	if len(args) == 0 {
		return errors.New("usage: zephyr ctl <status|stop|doctor|harnesses|identity> [--home <dir>] [--socket <path>] [--json]")
	}
	sub := args[0]
	fs := flag.NewFlagSet("ctl "+sub, flag.ContinueOnError)
	fs.SetOutput(factory.stderr())
	homeDir := fs.String("home", "", "override home directory")
	socketOverride := fs.String("socket", "", "override unix socket path")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	if factory.NewConfig == nil {
		return errors.New("cli: NewConfig factory is required")
	}
	cfgMgr, err := factory.NewConfig(*homeDir)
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
		return grpc.NewClient(
			"unix://"+sock,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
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
			ClientId:        "zephyr-ctl",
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
		ep, err := ReadEndpoint(paths.EndpointFile)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				_, _ = fmt.Fprintln(out, "daemon is not running")
				return nil
			}
			return err
		}
		if err := terminatePID(ep.PID); err != nil {
			return fmt.Errorf("stop daemon pid %d: %w", ep.PID, err)
		}
		_, _ = fmt.Fprintf(out, "sent shutdown signal to daemon pid %d (epoch %s)\n", ep.PID, ep.DaemonEpoch)
		return nil

	case "identity":
		sock, _ := resolveSocket()
		if sock != "" {
			if conn, err := dial(sock); err == nil {
				callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				resp, rpcErr := corev1.NewConfigServiceClient(conn).GetIdentity(callCtx, &corev1.GetIdentityRequest{})
				cancel()
				_ = conn.Close()
				if rpcErr == nil {
					if *asJSON {
						return writeJSON(out, resp)
					}
					_, _ = fmt.Fprintf(out, "daemon_id: %s\nhost_hash: %s\nhostname: %s\nstatic_pubkey_fingerprint: %s\ndirect_cert_sha256: %s\n",
						resp.GetDaemonId(), resp.GetHostHash(), resp.GetHostname(), resp.GetStaticPublicKeyFingerprint(), resp.GetDirectCertSha256())
					return nil
				}
			}
		}
		ident, err := cfgMgr.Identity(ctx)
		if err != nil {
			return err
		}
		certSHA := ""
		if b, tlsErr := cfgMgr.DirectTLSConfig(ctx); tlsErr == nil && b != nil {
			certSHA = b.CertSHA256
		}
		if *asJSON {
			return writeJSON(out, map[string]any{
				"daemon_id":                     ident.DaemonID,
				"host_hash":                     ident.HostHash,
				"hostname":                      ident.Hostname,
				"static_public_key_hex":         ident.StaticPublicKeyHex,
				"static_public_key_fingerprint": ident.StaticPublicKeyFingerprint,
				"direct_cert_sha256":            certSHA,
			})
		}
		_, _ = fmt.Fprintf(out, "daemon_id: %s\nhost_hash: %s\nhostname: %s\nstatic_pubkey_fingerprint: %s\ndirect_cert_sha256: %s\n",
			ident.DaemonID, ident.HostHash, ident.Hostname, ident.StaticPublicKeyFingerprint, certSHA)
		return nil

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
		return fmt.Errorf("unknown ctl command %q (expected status|stop|doctor|harnesses|identity)", sub)
	}
}

func renderHarnesses(w io.Writer, list []*corev1.HarnessInfo, asJSON bool) error {
	if asJSON {
		return writeJSON(w, list)
	}
	for _, h := range list {
		state := "unavailable"
		if h.GetAvailable() {
			state = "available"
		}
		_, _ = fmt.Fprintf(w, "- %-14s %-12s version=%-10s %s\n", h.GetId(), state, h.GetVersion(), h.GetUnavailableReason())
	}
	return nil
}

func renderDiagnostics(w io.Writer, d *corev1.GetDiagnosticsResponse, asJSON bool) error {
	if asJSON {
		return writeJSON(w, d)
	}
	_, _ = fmt.Fprintf(w, "daemon_dir: %s\nsocket_path: %s\ndatabase_ok: %v\ninstruction: %s (%s)\n",
		d.GetDaemonDir(), d.GetSocketPath(), d.GetDatabaseOk(), d.GetInstructionSource().String(), d.GetInstructionPath())
	for _, c := range d.GetChecks() {
		_, _ = fmt.Fprintf(w, "  [%s] %s: %s\n", c.GetStatus(), c.GetName(), c.GetMessage())
	}
	return nil
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func parseHarnessKind(raw string) corev1.HarnessKind {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "bamboo":
		return corev1.HarnessKind_HARNESS_KIND_BAMBOO
	case "acp":
		return corev1.HarnessKind_HARNESS_KIND_ACP
	case "antigravity", "agy":
		return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY
	case "pi":
		return corev1.HarnessKind_HARNESS_KIND_PI
	case "claude", "claude_code", "claude-code":
		return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE
	case "codex":
		return corev1.HarnessKind_HARNESS_KIND_CODEX
	default:
		return corev1.HarnessKind_HARNESS_KIND_BAMBOO
	}
}
