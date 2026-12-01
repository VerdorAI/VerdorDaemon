package external

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
)

const (
	antigravityProtocolACP        = "acp"
	antigravityProtocolStreamJSON = "stream-json"

	defaultAgyProbeTimeout        = 5 * time.Second
	defaultStreamJSONReaderBuf    = 64 * 1024
	defaultStreamJSONInterruptLag = 2 * time.Second
)

var (
	_ harness.Driver           = (*AntigravityDriver)(nil)
	_ contracts.HarnessSession = (*antigravityStreamSession)(nil)
)

// AntigravityDriver implements harness.Driver for Google Antigravity CLI (`agy`).
//
// Primary protocol (`protocol = "acp"`, default): launches `agy acp --stdio`
// through OpenACPSession, passing verified `agy acp` CLI flags (`--sandbox`,
// `--agent`, `--add-dir`, `--dangerously-skip-permissions`, `--log-file`) and
// applying session mode/model/effort over ACP RPCs.
//
// Fallback protocol (`protocol = "stream-json"`): launches
// `agy --input-format stream-json --output-format stream-json -p=` under
// ProcessSupervisor, forwarding `--mode`, `--model`, `--effort`, `--sandbox`,
// `--agent`, `--add-dir`, and `--conversation <external_session_id>` and
// streaming NDJSON lines via bufio.Reader.ReadBytes('\n') without a 64 KiB cap.
type AntigravityDriver struct{}

// NewAntigravityDriver creates a new Antigravity (`agy`) harness driver.
func NewAntigravityDriver() *AntigravityDriver {
	return &AntigravityDriver{}
}

// Kind returns HARNESS_KIND_ANTIGRAVITY.
func (d *AntigravityDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY
}

// Probe locates the `agy` binary, extracts its version via `agy --version`, and
// returns honest availability and capability metadata without silent fallback.
func (d *AntigravityDriver) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	proto := resolveAntigravityProtocol(cfg, nil)
	if proto != antigravityProtocolACP && proto != antigravityProtocolStreamJSON {
		proto = antigravityProtocolACP
	}

	info := &corev1.HarnessInfo{
		Kind:         corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		Id:           "antigravity",
		DisplayName:  "Antigravity (agy)",
		Protocol:     proto,
		Capabilities: antigravityCapabilities(proto),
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

	info.Available = true
	info.Version = version
	return info
}

// Open launches an Antigravity session using either the primary ACP transport
// or the stream-json NDJSON fallback transport.
func (d *AntigravityDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if cfg != nil && !cfg.Enabled {
		return nil, fmt.Errorf("%w: antigravity harness is disabled in settings", contracts.ErrPreconditionFailed)
	}

	proto := resolveAntigravityProtocol(cfg, opts.HarnessOptions)
	switch proto {
	case antigravityProtocolACP, antigravityProtocolStreamJSON:
	default:
		return nil, fmt.Errorf("%w: unsupported antigravity protocol %q (expected %q or %q)",
			contracts.ErrInvalidArgument, proto, antigravityProtocolACP, antigravityProtocolStreamJSON)
	}

	binPath, err := resolveAgyBinary(cfg, opts.HarnessOptions)
	if err != nil {
		return nil, fmt.Errorf("%w: antigravity CLI (agy) not found: %v", contracts.ErrPreconditionFailed, err)
	}

	if proto == antigravityProtocolStreamJSON {
		return openAntigravityStreamJSON(ctx, binPath, opts, cfg, deps)
	}

	return openAntigravityACP(ctx, binPath, opts, cfg, deps)
}

func openAntigravityACP(
	ctx context.Context,
	binPath string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	// Only pass flags verified against `agy acp --help` (v1.5.21):
	// --stdio, --sandbox, --agent, --add-dir (repeatable), --dangerously-skip-permissions, --log-file.
	// Note: --mode, --model, --effort are NOT CLI flags on `agy acp`; they are
	// forwarded through ACPLaunchConfig so OpenACPSession applies them via ACP RPCs.
	args := []string{"acp", "--stdio"}

	if isTruthyOption(firstNonEmpty(optionValue(opts.HarnessOptions, "sandbox"), configOption(cfg, "sandbox"))) {
		args = append(args, "--sandbox")
	}
	if agent := firstNonEmpty(optionValue(opts.HarnessOptions, "agent"), configOption(cfg, "agent")); agent != "" {
		args = append(args, "--agent", agent)
	}
	addDirs := parseListOption(firstNonEmpty(
		optionValue(opts.HarnessOptions, "add_dir"),
		optionValue(opts.HarnessOptions, "add_dirs"),
		configOption(cfg, "add_dir"),
		configOption(cfg, "add_dirs"),
	))
	for _, dir := range addDirs {
		args = append(args, "--add-dir", dir)
	}
	if shouldSkipPermissions(cfg, opts.HarnessOptions) {
		args = append(args, "--dangerously-skip-permissions")
	}
	if logFile := firstNonEmpty(optionValue(opts.HarnessOptions, "log_file"), configOption(cfg, "log_file")); logFile != "" {
		args = append(args, "--log-file", logFile)
	}
	if extra := parseArgsOption(firstNonEmpty(optionValue(opts.HarnessOptions, "extra_args"), configOption(cfg, "extra_args"))); len(extra) > 0 {
		args = append(args, extra...)
	}

	mode := mapAgyMode(firstNonEmpty(optionValue(opts.HarnessOptions, "mode"), configOption(cfg, "mode"), configPermissionMode(cfg)))
	model := firstNonEmpty(optionValue(opts.HarnessOptions, "model"), opts.ModelID, configOption(cfg, "model"))
	effort := firstNonEmpty(optionValue(opts.HarnessOptions, "effort"), configOption(cfg, "effort"))

	launchCfg := ACPLaunchConfig{
		Kind:              corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		Command:           binPath,
		Args:              args,
		Env:               buildProcessEnv(cfg, opts.HarnessOptions),
		SessionID:         opts.SessionID,
		WorkspaceRoot:     opts.WorkspaceRoot,
		EffectiveCWD:      opts.EffectiveCWD,
		ExternalSessionID: opts.ExternalSessionID,
		Label:             "antigravity-acp",
		Protocol:          antigravityProtocolACP,
		Mode:              mode,
		Model:             model,
		Effort:            effort,
		AdditionalDirs:    addDirs,
		SystemPrompt:      opts.Instruction.Content,
	}
	return OpenACPSession(ctx, launchCfg, deps)
}

func antigravityCapabilities(proto string) *corev1.HarnessCapabilities {
	if proto == antigravityProtocolStreamJSON {
		return &corev1.HarnessCapabilities{
			SupportsSteer:           false,
			SupportsFollowUp:        false,
			SupportsApprovalRewrite: false,
			SupportsCheckpointUndo:  false,
			UsesCoreModelCatalog:    false,
			SupportsSessionResume:   true,
			SupportsStreaming:       true,
			SupportsToolApproval:    false,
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
		// When an explicit binary_path is configured, never silently fall back to PATH.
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
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "default", "bypass", "dangerously-skip-permissions":
		return ""
	case "accept-edits", "accept_edits", "auto", "plan":
		if strings.EqualFold(mode, "accept_edits") {
			return "accept-edits"
		}
		return strings.ToLower(strings.TrimSpace(mode))
	default:
		return strings.TrimSpace(mode)
	}
}

func shouldSkipPermissions(cfg *contracts.HarnessConfigEntry, opts map[string]string) bool {
	if isTruthyOption(firstNonEmpty(
		optionValue(opts, "dangerously_skip_permissions"),
		configOption(cfg, "dangerously_skip_permissions"),
	)) {
		return true
	}
	permMode := strings.ToLower(firstNonEmpty(
		optionValue(opts, "permission_mode"),
		configPermissionMode(cfg),
	))
	return permMode == "bypass" || permMode == "dangerously-skip-permissions"
}

// --- Antigravity stream-json fallback implementation ---

type antigravityStreamSession struct {
	workspaceRoot     string
	effectiveCWD      string
	externalSessionID string
	caps              *corev1.HarnessCapabilities

	proc      *supervisor.ManagedProcess
	stdinW    *os.File
	stdoutR   *os.File
	stderrBuf *tailBuffer

	events chan contracts.CanonicalEvent

	mu         sync.Mutex
	stdinMu    sync.Mutex
	activeTurn *activeTurnState
	closing    bool
	closed     bool
	exited     bool
	exitErr    error

	closedCh     chan struct{}
	eventsClosed chan struct{}
	readDone     chan struct{}
	watchDone    chan struct{}
	closeOnce    sync.Once
}

func buildAgyStreamJSONArgs(opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry) []string {
	// Verified via `agy` probe: `-p` consumes the next token as prompt unless attached
	// via `-p=`. Passing `--input-format stream-json --output-format stream-json -p=`
	// puts `agy` in NDJSON multi-turn print mode without consuming other flags.
	args := []string{
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"-p=",
	}

	if mode := mapAgyMode(firstNonEmpty(optionValue(opts.HarnessOptions, "mode"), configOption(cfg, "mode"), configPermissionMode(cfg))); mode != "" {
		args = append(args, "--mode", mode)
	}
	if model := firstNonEmpty(optionValue(opts.HarnessOptions, "model"), opts.ModelID, configOption(cfg, "model")); model != "" {
		args = append(args, "--model", model)
	}
	if effort := firstNonEmpty(optionValue(opts.HarnessOptions, "effort"), configOption(cfg, "effort")); effort != "" {
		args = append(args, "--effort", effort)
	}
	if isTruthyOption(firstNonEmpty(optionValue(opts.HarnessOptions, "sandbox"), configOption(cfg, "sandbox"))) {
		args = append(args, "--sandbox")
	}
	if agent := firstNonEmpty(optionValue(opts.HarnessOptions, "agent"), configOption(cfg, "agent")); agent != "" {
		args = append(args, "--agent", agent)
	}
	addDirs := parseListOption(firstNonEmpty(
		optionValue(opts.HarnessOptions, "add_dir"),
		optionValue(opts.HarnessOptions, "add_dirs"),
		configOption(cfg, "add_dir"),
		configOption(cfg, "add_dirs"),
	))
	for _, dir := range addDirs {
		args = append(args, "--add-dir", dir)
	}
	if extID := strings.TrimSpace(opts.ExternalSessionID); extID != "" {
		args = append(args, "--conversation", extID)
	}
	if shouldSkipPermissions(cfg, opts.HarnessOptions) {
		args = append(args, "--dangerously-skip-permissions")
	}
	if logFile := firstNonEmpty(optionValue(opts.HarnessOptions, "log_file"), configOption(cfg, "log_file")); logFile != "" {
		args = append(args, "--log-file", logFile)
	}
	if extra := parseArgsOption(firstNonEmpty(optionValue(opts.HarnessOptions, "extra_args"), configOption(cfg, "extra_args"))); len(extra) > 0 {
		args = append(args, extra...)
	}
	return args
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
	args := buildAgyStreamJSONArgs(opts, cfg)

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

	sess := &antigravityStreamSession{
		workspaceRoot:     workspaceRoot,
		effectiveCWD:      effectiveCWD,
		externalSessionID: strings.TrimSpace(opts.ExternalSessionID),
		caps:              antigravityCapabilities(antigravityProtocolStreamJSON),
		proc:              mp,
		stdinW:            stdinW,
		stdoutR:           stdoutR,
		stderrBuf:         stderrBuf,
		events:            make(chan contracts.CanonicalEvent, defaultEventBufSize),
		closedCh:          make(chan struct{}),
		eventsClosed:      make(chan struct{}),
		readDone:          make(chan struct{}),
		watchDone:         make(chan struct{}),
	}

	go sess.readLoop()
	go sess.watchProcess()

	return sess, nil
}

func (s *antigravityStreamSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY
}

func (s *antigravityStreamSession) Capabilities() *corev1.HarnessCapabilities {
	if s.caps == nil {
		return &corev1.HarnessCapabilities{}
	}
	return proto.Clone(s.caps).(*corev1.HarnessCapabilities)
}

func (s *antigravityStreamSession) ExternalSessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.externalSessionID
}

// PGID returns the isolated OS process group ID for diagnostics and tests.
func (s *antigravityStreamSession) PGID() int {
	if s.proc == nil {
		return 0
	}
	return s.proc.Record.PGID
}

func (s *antigravityStreamSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}

func (s *antigravityStreamSession) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	if ctx != nil && ctx.Err() != nil {
		return contracts.TurnHandle{}, ctx.Err()
	}

	turnID := strings.TrimSpace(input.TurnID)
	if turnID == "" {
		turnID = "turn_" + uuid.NewString()
	}

	s.mu.Lock()
	if s.closing || s.closed || s.exited {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: antigravity stream-json session is closed", contracts.ErrPreconditionFailed)
	}
	if s.activeTurn != nil {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: turn %s is already active", contracts.ErrPreconditionFailed, s.activeTurn.id)
	}
	extID := s.externalSessionID
	turn := &activeTurnState{
		id:       turnID,
		cancel:   func() {},
		cancelCh: make(chan struct{}),
		done:     make(chan struct{}),
	}
	s.activeTurn = turn
	s.mu.Unlock()

	promptText := input.Prompt
	if len(input.Mentions) > 0 {
		promptText = promptText + "\n\nReferenced files:\n" + strings.Join(input.Mentions, "\n")
	}

	payload := map[string]any{
		"type": "user",
		"message": map[string]any{
			"role": "user",
			"content": []map[string]any{
				{
					"type": "text",
					"text": promptText,
				},
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		s.clearTurn(turn)
		return contracts.TurnHandle{}, fmt.Errorf("marshal stream-json user turn: %w", err)
	}
	raw = append(raw, '\n')

	s.stdinMu.Lock()
	_, writeErr := s.stdinW.Write(raw)
	s.stdinMu.Unlock()
	if writeErr != nil {
		s.clearTurn(turn)
		return contracts.TurnHandle{}, fmt.Errorf("write stream-json user turn: %w", writeErr)
	}

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: extID,
	}, nil
}

func (s *antigravityStreamSession) clearTurn(turn *activeTurnState) {
	if turn == nil {
		return
	}
	s.mu.Lock()
	if s.activeTurn == turn {
		s.activeTurn = nil
	}
	s.mu.Unlock()
	select {
	case <-turn.done:
	default:
		close(turn.done)
	}
}

func (s *antigravityStreamSession) Steer(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}

func (s *antigravityStreamSession) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}

func (s *antigravityStreamSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return contracts.ErrUnsupported
}

func (s *antigravityStreamSession) Interrupt(_ context.Context, turnID string, _ string) error {
	s.mu.Lock()
	turn := s.activeTurn
	if turn == nil || (turnID != "" && turn.id != turnID) {
		s.mu.Unlock()
		return nil
	}
	if !turn.interrupted {
		turn.interrupted = true
		close(turn.cancelCh)
	}
	pgid := 0
	if s.proc != nil {
		pgid = s.proc.Record.PGID
	}
	s.mu.Unlock()

	// Send both a structured interrupt control frame (if supported by the peer)
	// and SIGINT to the isolated process group.
	ctrl := []byte(`{"type":"control_request","subtype":"interrupt"}` + "\n")
	s.stdinMu.Lock()
	_, _ = s.stdinW.Write(ctrl)
	s.stdinMu.Unlock()

	if pgid > 0 {
		_ = syscall.Kill(-pgid, syscall.SIGINT)
	}

	go func() {
		timer := time.NewTimer(defaultStreamJSONInterruptLag)
		defer timer.Stop()
		select {
		case <-turn.done:
		case <-s.closedCh:
		case <-timer.C:
			s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_ABORTED, "", nil)
			if s.proc != nil {
				_ = s.proc.Kill()
			}
		}
	}()

	return nil
}

func (s *antigravityStreamSession) Close(ctx context.Context) error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		if s.activeTurn != nil && !s.activeTurn.interrupted {
			s.activeTurn.interrupted = true
			close(s.activeTurn.cancelCh)
		}
		s.mu.Unlock()

		close(s.closedCh)

		if s.stdinW != nil {
			_ = s.stdinW.Close()
		}
		if s.proc != nil {
			if err := s.proc.Kill(); err != nil {
				closeErr = err
			}
		}
		if s.stdoutR != nil {
			_ = s.stdoutR.Close()
		}

		if ctx == nil {
			ctx = context.Background()
		}
		select {
		case <-s.watchDone:
		case <-ctx.Done():
			if closeErr == nil {
				closeErr = ctx.Err()
			}
		case <-time.After(5 * time.Second):
		}
	})
	return closeErr
}

func (s *antigravityStreamSession) readLoop() {
	defer close(s.readDone)

	reader := bufio.NewReaderSize(s.stdoutR, defaultStreamJSONReaderBuf)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				s.handleNDJSONLine(trimmed)
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, os.ErrClosed) {
				s.mu.Lock()
				closing := s.closing
				s.mu.Unlock()
				if !closing {
					s.emit(contracts.CanonicalEvent{
						Kind:            contracts.CanonicalEventSystemNotice,
						NoticeLevel:     "error",
						NoticeCode:      "stream_json_read_error",
						NoticeMessage:   fmt.Sprintf("stream-json read error: %v", err),
						TimestampUnixMs: time.Now().UnixMilli(),
					})
				}
			}
			return
		}
	}
}

func (s *antigravityStreamSession) watchProcess() {
	defer close(s.watchDone)

	var waitErr error
	if s.proc != nil {
		waitErr = s.proc.Wait()
	}

	// Ensure stdout reader drains all buffered NDJSON frames before settling on exit.
	<-s.readDone

	s.mu.Lock()
	s.exited = true
	s.exitErr = waitErr
	closing := s.closing
	turn := s.activeTurn
	s.mu.Unlock()

	if !closing && turn != nil {
		if turn.interrupted {
			s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_ABORTED, "", nil)
		} else {
			tail := strings.TrimSpace(s.stderrBuf.String())
			msg := "antigravity stream-json process exited unexpectedly"
			if waitErr != nil {
				msg = fmt.Sprintf("antigravity stream-json exited with error: %v", waitErr)
			}
			if tail != "" {
				msg = fmt.Sprintf("%s; stderr: %s", msg, tail)
			}
			s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, msg, nil)
		}
	}

	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	close(s.eventsClosed)
	close(s.events)
}

func (s *antigravityStreamSession) settleTurn(turn *activeTurnState, status corev1.TurnStatus, errMsg string, usage *contracts.UsageTotals) {
	if turn == nil {
		return
	}
	turn.settledOnce.Do(func() {
		s.emit(contracts.CanonicalEvent{
			Kind:              contracts.CanonicalEventTurnSettled,
			TurnID:            turn.id,
			TurnStatus:        status,
			ErrorMessage:      errMsg,
			Usage:             usage,
			ExternalSessionID: s.ExternalSessionID(),
			TimestampUnixMs:   time.Now().UnixMilli(),
		})
		s.clearTurn(turn)
	})
}

func (s *antigravityStreamSession) emit(ev contracts.CanonicalEvent) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if ev.TurnID == "" && s.activeTurn != nil {
		ev.TurnID = s.activeTurn.id
	}
	if ev.ExternalSessionID == "" {
		ev.ExternalSessionID = s.externalSessionID
	}
	if ev.TimestampUnixMs == 0 {
		ev.TimestampUnixMs = time.Now().UnixMilli()
	}
	s.mu.Unlock()

	select {
	case s.events <- ev:
	case <-s.eventsClosed:
	}
}

func (s *antigravityStreamSession) updateExternalSessionID(id string) {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return
	}
	s.mu.Lock()
	s.externalSessionID = trimmed
	s.mu.Unlock()
}

type streamJSONEnvelope struct {
	Type           string          `json:"type"`
	Subtype        string          `json:"subtype,omitempty"`
	Status         string          `json:"status,omitempty"`
	SessionID      string          `json:"session_id,omitempty"`
	ConversationID string          `json:"conversation_id,omitempty"`
	Text           string          `json:"text,omitempty"`
	Delta          json.RawMessage `json:"delta,omitempty"`
	Content        json.RawMessage `json:"content,omitempty"`
	Event          json.RawMessage `json:"event,omitempty"`
	Message        json.RawMessage `json:"message,omitempty"`
	ToolCallID     string          `json:"tool_call_id,omitempty"`
	ToolUseID      string          `json:"tool_use_id,omitempty"`
	ID             string          `json:"id,omitempty"`
	ToolName       string          `json:"tool_name,omitempty"`
	Name           string          `json:"name,omitempty"`
	Input          json.RawMessage `json:"input,omitempty"`
	Output         json.RawMessage `json:"output,omitempty"`
	Result         string          `json:"result,omitempty"`
	Error          string          `json:"error,omitempty"`
	IsError        bool            `json:"is_error,omitempty"`
	Usage          *streamUsage    `json:"usage,omitempty"`
	CostUSD        float64         `json:"cost_usd,omitempty"`
	TotalCostUSD   float64         `json:"total_cost_usd,omitempty"`
}

type streamUsage struct {
	InputTokens              uint64  `json:"input_tokens,omitempty"`
	OutputTokens             uint64  `json:"output_tokens,omitempty"`
	CacheReadInputTokens     uint64  `json:"cache_read_input_tokens,omitempty"`
	CacheReadTokens          uint64  `json:"cache_read_tokens,omitempty"`
	CacheCreationInputTokens uint64  `json:"cache_creation_input_tokens,omitempty"`
	CacheWriteTokens         uint64  `json:"cache_write_tokens,omitempty"`
	CostUSD                  float64 `json:"cost_usd,omitempty"`
}

func (s *antigravityStreamSession) handleNDJSONLine(line []byte) {
	var env streamJSONEnvelope
	if err := json.Unmarshal(line, &env); err != nil {
		return
	}

	if id := firstNonEmpty(env.SessionID, env.ConversationID); id != "" {
		s.updateExternalSessionID(id)
	}
	nowMs := time.Now().UnixMilli()

	switch strings.ToLower(strings.TrimSpace(env.Type)) {
	case "system", "init":
		msg := firstNonEmpty(env.Subtype, env.Text, "session initialized")
		s.emit(contracts.CanonicalEvent{
			Kind:              contracts.CanonicalEventSystemNotice,
			NoticeLevel:       "info",
			NoticeCode:        "stream_json_init",
			NoticeMessage:     msg,
			ExternalSessionID: s.ExternalSessionID(),
			TimestampUnixMs:   nowMs,
		})

	case "stream_event":
		s.handleStreamEventPayload(env.Event, nowMs)

	case "content_block_delta":
		s.handleDeltaPayload(env.Delta, nowMs)

	case "text", "text_delta":
		text := firstNonEmpty(env.Text, extractStringFromRaw(env.Delta))
		if text != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventTextDelta,
				TextDelta:       text,
				TimestampUnixMs: nowMs,
			})
		}

	case "thinking", "thinking_delta":
		thinking := firstNonEmpty(env.Text, extractStringFromRaw(env.Delta))
		if thinking != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventThinkingDelta,
				ThinkingDelta:   thinking,
				TimestampUnixMs: nowMs,
			})
		}

	case "assistant", "message":
		s.handleAssistantMessage(env, nowMs)

	case "tool_use", "tool_call":
		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallStarted,
			ToolCallID:      firstNonEmpty(env.ToolCallID, env.ToolUseID, env.ID),
			ToolName:        firstNonEmpty(env.ToolName, env.Name),
			InputJSON:       rawJSONToString(env.Input),
			TimestampUnixMs: nowMs,
		})

	case "tool_result":
		output := firstNonEmpty(extractStringFromRaw(env.Output), extractStringFromRaw(env.Content), env.Result)
		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallCompleted,
			ToolCallID:      firstNonEmpty(env.ToolCallID, env.ToolUseID, env.ID),
			ToolName:        firstNonEmpty(env.ToolName, env.Name),
			Output:          output,
			IsError:         env.IsError,
			TimestampUnixMs: nowMs,
		})

	case "result":
		var usage *contracts.UsageTotals
		if env.Usage != nil || env.CostUSD > 0 || env.TotalCostUSD > 0 {
			usage = streamUsageToTotals(env.Usage, env.CostUSD, env.TotalCostUSD)
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventUsageUpdated,
				Usage:           usage,
				TimestampUnixMs: nowMs,
			})
		}

		s.mu.Lock()
		turn := s.activeTurn
		interrupted := turn != nil && turn.interrupted
		s.mu.Unlock()

		status := corev1.TurnStatus_TURN_STATUS_COMPLETED
		errMsg := ""
		sub := strings.ToLower(firstNonEmpty(env.Subtype, env.Status))
		switch {
		case interrupted || sub == "interrupted" || sub == "aborted" || sub == "cancelled" || sub == "canceled":
			status = corev1.TurnStatus_TURN_STATUS_ABORTED
		case env.IsError || sub == "error" || sub == "failed":
			status = corev1.TurnStatus_TURN_STATUS_FAILED
			errMsg = firstNonEmpty(env.Error, env.Result, "stream-json turn failed")
		}
		if turn != nil {
			s.settleTurn(turn, status, errMsg, usage)
		}

	case "error":
		errMsg := firstNonEmpty(env.Error, env.Text, "stream-json error")
		s.mu.Lock()
		turn := s.activeTurn
		s.mu.Unlock()
		if turn != nil {
			s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, errMsg, nil)
		} else {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventSystemNotice,
				NoticeLevel:     "error",
				NoticeCode:      "stream_json_error",
				NoticeMessage:   errMsg,
				TimestampUnixMs: nowMs,
			})
		}
	}
}

func (s *antigravityStreamSession) handleStreamEventPayload(raw json.RawMessage, nowMs int64) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return
	}
	var inner struct {
		Type  string          `json:"type"`
		Delta json.RawMessage `json:"delta,omitempty"`
	}
	if err := json.Unmarshal(raw, &inner); err != nil {
		return
	}
	if inner.Type == "content_block_delta" {
		s.handleDeltaPayload(inner.Delta, nowMs)
	}
}

func (s *antigravityStreamSession) handleDeltaPayload(raw json.RawMessage, nowMs int64) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return
	}
	var d struct {
		Type     string `json:"type"`
		Text     string `json:"text,omitempty"`
		Thinking string `json:"thinking,omitempty"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return
	}
	switch d.Type {
	case "text_delta":
		if d.Text != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventTextDelta,
				TextDelta:       d.Text,
				TimestampUnixMs: nowMs,
			})
		}
	case "thinking_delta":
		if d.Thinking != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventThinkingDelta,
				ThinkingDelta:   d.Thinking,
				TimestampUnixMs: nowMs,
			})
		}
	}
}

func (s *antigravityStreamSession) handleAssistantMessage(env streamJSONEnvelope, nowMs int64) {
	if env.Text != "" {
		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTextDelta,
			TextDelta:       env.Text,
			TimestampUnixMs: nowMs,
		})
	}
	if len(bytes.TrimSpace(env.Message)) == 0 {
		return
	}
	var msg struct {
		Content []struct {
			Type     string          `json:"type"`
			Text     string          `json:"text,omitempty"`
			Thinking string          `json:"thinking,omitempty"`
			ID       string          `json:"id,omitempty"`
			Name     string          `json:"name,omitempty"`
			Input    json.RawMessage `json:"input,omitempty"`
		} `json:"content"`
		Usage *streamUsage `json:"usage,omitempty"`
	}
	if err := json.Unmarshal(env.Message, &msg); err != nil {
		return
	}
	for _, blk := range msg.Content {
		switch blk.Type {
		case "text":
			if blk.Text != "" {
				s.emit(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventTextDelta,
					TextDelta:       blk.Text,
					TimestampUnixMs: nowMs,
				})
			}
		case "thinking":
			if blk.Thinking != "" {
				s.emit(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventThinkingDelta,
					ThinkingDelta:   blk.Thinking,
					TimestampUnixMs: nowMs,
				})
			}
		case "tool_use":
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallStarted,
				ToolCallID:      blk.ID,
				ToolName:        blk.Name,
				InputJSON:       rawJSONToString(blk.Input),
				TimestampUnixMs: nowMs,
			})
		}
	}
	if msg.Usage != nil {
		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventUsageUpdated,
			Usage:           streamUsageToTotals(msg.Usage, 0, 0),
			TimestampUnixMs: nowMs,
		})
	}
}

func streamUsageToTotals(u *streamUsage, costUSD, totalCostUSD float64) *contracts.UsageTotals {
	totals := &contracts.UsageTotals{}
	if u != nil {
		totals.InputTokens = u.InputTokens
		totals.OutputTokens = u.OutputTokens
		totals.CacheReadTokens = u.CacheReadTokens
		if totals.CacheReadTokens == 0 {
			totals.CacheReadTokens = u.CacheReadInputTokens
		}
		totals.CacheWriteTokens = u.CacheWriteTokens
		if totals.CacheWriteTokens == 0 {
			totals.CacheWriteTokens = u.CacheCreationInputTokens
		}
		totals.CostUSD = u.CostUSD
	}
	if totalCostUSD > 0 {
		totals.CostUSD = totalCostUSD
	} else if costUSD > 0 {
		totals.CostUSD = costUSD
	}
	return totals
}

func extractStringFromRaw(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		return s
	}
	return string(trimmed)
}
