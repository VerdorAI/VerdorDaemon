package external

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
)

const (
	// EnvACPCommand overrides the default ACP agent executable when settings.json
	// does not configure harnesses.acp.binary_path or harnesses.acp.options.command.
	EnvACPCommand = "ZEPHYR_ACP_COMMAND"

	defaultStderrTailBytes  = 16 * 1024
	defaultACPInterruptWait = 3 * time.Second
	defaultACPCloseRPCWait  = 500 * time.Millisecond
	defaultEventBufSize     = 256
)

var (
	_ harness.Driver           = (*ACPDriver)(nil)
	_ contracts.HarnessSession = (*acpSession)(nil)
	_ acp.Client               = (*acpClientHandler)(nil)
)

// ACPDriver implements harness.Driver for arbitrary ACP v2 compatible agents
// launched over stdio JSON-RPC 2.0 via github.com/coder/acp-go-sdk.
type ACPDriver struct{}

// NewACPDriver creates a new generic ACP harness driver.
func NewACPDriver() *ACPDriver {
	return &ACPDriver{}
}

// Kind returns HARNESS_KIND_ACP.
func (d *ACPDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ACP
}

// Probe checks whether a valid ACP agent command is configured and executable.
func (d *ACPDriver) Probe(_ context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	info := &corev1.HarnessInfo{
		Kind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		Id:           "acp",
		DisplayName:  "ACP (Agent Client Protocol)",
		Protocol:     "acp",
		Capabilities: defaultACPCapabilities(true),
	}
	if cfg != nil && !cfg.Enabled {
		info.Available = false
		info.UnavailableReason = "disabled in daemon settings"
		return info
	}

	rawCmd := resolveACPCommand(cfg, nil)
	if rawCmd == "" {
		info.Available = false
		info.UnavailableReason = fmt.Sprintf(
			"no ACP agent command configured (set harnesses.acp.binary_path, harnesses.acp.options.command, or %s)",
			EnvACPCommand,
		)
		return info
	}

	resolved, err := resolveExecutable(rawCmd)
	if err != nil {
		info.Available = false
		info.UnavailableReason = fmt.Sprintf("ACP executable %q not found: %v", rawCmd, err)
		return info
	}

	info.Available = true
	info.Version = fmt.Sprintf("acp-v%d (%s)", acp.ProtocolVersionNumber, filepath.Base(resolved))
	return info
}

// Open starts the configured ACP agent subprocess under ProcessSupervisor and
// performs the ACP initialize + session/new (or session/load / session/resume) handshake.
func (d *ACPDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if cfg != nil && !cfg.Enabled {
		return nil, fmt.Errorf("%w: acp harness is disabled in settings", contracts.ErrPreconditionFailed)
	}

	rawCmd := resolveACPCommand(cfg, opts.HarnessOptions)
	if rawCmd == "" {
		return nil, fmt.Errorf("%w: no ACP command configured", contracts.ErrPreconditionFailed)
	}
	binPath, err := resolveExecutable(rawCmd)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve ACP command %q: %v", contracts.ErrPreconditionFailed, rawCmd, err)
	}

	args := parseArgsOption(firstNonEmpty(optionValue(opts.HarnessOptions, "args"), configOption(cfg, "args")))
	env := buildProcessEnv(cfg, opts.HarnessOptions)

	launchCfg := ACPLaunchConfig{
		Kind:              corev1.HarnessKind_HARNESS_KIND_ACP,
		Command:           binPath,
		Args:              args,
		Env:               env,
		SessionID:         opts.SessionID,
		WorkspaceRoot:     opts.WorkspaceRoot,
		EffectiveCWD:      opts.EffectiveCWD,
		ExternalSessionID: opts.ExternalSessionID,
		Label:             "acp",
		Protocol:          "acp",
		Mode:              firstNonEmpty(optionValue(opts.HarnessOptions, "mode"), configPermissionMode(cfg)),
		Model:             firstNonEmpty(optionValue(opts.HarnessOptions, "model"), opts.ModelID),
		Effort:            firstNonEmpty(optionValue(opts.HarnessOptions, "effort"), configOption(cfg, "effort")),
		AdditionalDirs:    parseListOption(firstNonEmpty(optionValue(opts.HarnessOptions, "add_dir"), optionValue(opts.HarnessOptions, "add_dirs"), configOption(cfg, "add_dir"), configOption(cfg, "add_dirs"))),
		SystemPrompt:      opts.Instruction.Content,
	}
	return OpenACPSession(ctx, launchCfg, deps)
}

// ACPLaunchConfig describes how to spawn and initialize an ACP stdio subprocess.
// Exported so same-package adapters (e.g. AntigravityDriver) can reuse the
// complete ACP lifecycle, permission bridge, and workspace confinement.
type ACPLaunchConfig struct {
	Kind              corev1.HarnessKind
	Command           string
	Args              []string
	Env               []string
	SessionID         string
	WorkspaceRoot     string
	EffectiveCWD      string
	ExternalSessionID string
	Label             string
	Protocol          string
	Mode              string
	Model             string
	Effort            string
	AdditionalDirs    []string
	SystemPrompt      string
	ClientName        string
	ClientVersion     string
}

type trackedToolCall struct {
	Name      string
	StartedAt time.Time
}

type activeTurnState struct {
	id          string
	cancel      context.CancelFunc
	cancelCh    chan struct{}
	interrupted bool
	settledOnce sync.Once
	done        chan struct{}
}

type pendingApproval struct {
	ch       chan contracts.ApprovalDecision
	cancelCh chan struct{}
}

type acpSession struct {
	kind              corev1.HarnessKind
	workspaceRoot     string
	effectiveCWD      string
	externalSessionID string
	caps              *corev1.HarnessCapabilities
	supportsClose     bool

	proc      *supervisor.ManagedProcess
	stdinW    *os.File
	stdoutR   *os.File
	stderrBuf *tailBuffer
	conn      *acp.ClientSideConnection

	events chan contracts.CanonicalEvent

	mu               sync.Mutex
	activeTurn       *activeTurnState
	toolCalls        map[string]*trackedToolCall
	pendingApprovals map[string]*pendingApproval
	closing          bool
	closed           bool
	exitErr          error
	exited           bool

	closedCh     chan struct{}
	eventsClosed chan struct{}
	procWaitDone chan struct{}
	watchDone    chan struct{}
	closeOnce    sync.Once
}

// OpenACPSession spawns an ACP stdio agent under ProcessSupervisor isolation,
// completes protocol handshake and session creation/resumption, and returns a
// ready contracts.HarnessSession.
func OpenACPSession(
	ctx context.Context,
	cfg ACPLaunchConfig,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if strings.TrimSpace(cfg.Command) == "" {
		return nil, fmt.Errorf("%w: ACP command is required", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	workspaceRoot := strings.TrimSpace(cfg.WorkspaceRoot)
	effectiveCWD := strings.TrimSpace(cfg.EffectiveCWD)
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
	label := cfg.Label
	if label == "" {
		label = "acp"
	}

	// Launch child with context.Background() so short OpenSession RPC contexts
	// do not prematurely kill long-lived sessions; Close() / ProcessSupervisor owns teardown.
	mp, err := sup.StartCommand(context.Background(), supervisor.ProcessSpec{
		Name:      cfg.Command,
		Args:      cfg.Args,
		Dir:       effectiveCWD,
		Env:       cfg.Env,
		Stdin:     stdinR,
		Stdout:    stdoutW,
		Stderr:    stderrBuf,
		Scope:     "harness",
		SessionID: cfg.SessionID,
		Label:     label,
	})
	// Close parent copies of child endpoints immediately so EOF propagates properly.
	_ = stdinR.Close()
	_ = stdoutW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		return nil, fmt.Errorf("start ACP process %q: %w", cfg.Command, err)
	}

	kind := cfg.Kind
	if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		kind = corev1.HarnessKind_HARNESS_KIND_ACP
	}

	sess := &acpSession{
		kind:             kind,
		workspaceRoot:    workspaceRoot,
		effectiveCWD:     effectiveCWD,
		caps:             defaultACPCapabilities(false),
		proc:             mp,
		stdinW:           stdinW,
		stdoutR:          stdoutR,
		stderrBuf:        stderrBuf,
		events:           make(chan contracts.CanonicalEvent, defaultEventBufSize),
		toolCalls:        make(map[string]*trackedToolCall),
		pendingApprovals: make(map[string]*pendingApproval),
		closedCh:         make(chan struct{}),
		eventsClosed:     make(chan struct{}),
		procWaitDone:     make(chan struct{}),
		watchDone:        make(chan struct{}),
	}

	clientHandler := &acpClientHandler{sess: sess}
	conn := acp.NewClientSideConnection(clientHandler, stdinW, stdoutR)
	conn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	sess.conn = conn

	// Start watching child exit right away so any handshake crash is observed.
	go sess.watchProcess()

	cleanupOnErr := func(cause error) (contracts.HarnessSession, error) {
		_ = sess.Close(context.Background())
		tail := strings.TrimSpace(stderrBuf.String())
		if tail != "" {
			return nil, fmt.Errorf("%w (stderr: %s)", cause, tail)
		}
		return nil, cause
	}

	clientName := cfg.ClientName
	if clientName == "" {
		clientName = "zephyr-daemon"
	}
	clientVersion := cfg.ClientVersion
	if clientVersion == "" {
		clientVersion = "0.1.0"
	}

	initResp, err := conn.Initialize(ctx, acp.InitializeRequest{
		ProtocolVersion: acp.ProtocolVersionNumber,
		ClientCapabilities: acp.ClientCapabilities{
			Fs: acp.FileSystemCapabilities{
				ReadTextFile:  true,
				WriteTextFile: true,
			},
			Terminal: false,
		},
		ClientInfo: &acp.Implementation{
			Name:    clientName,
			Version: clientVersion,
		},
	})
	if err != nil {
		return cleanupOnErr(fmt.Errorf("acp initialize failed: %w", err))
	}

	canResume := initResp.AgentCapabilities.LoadSession || initResp.AgentCapabilities.SessionCapabilities.Resume != nil
	sess.caps = defaultACPCapabilities(canResume)
	sess.supportsClose = initResp.AgentCapabilities.SessionCapabilities.Close != nil

	var addDirs []string
	if len(cfg.AdditionalDirs) > 0 && initResp.AgentCapabilities.SessionCapabilities.AdditionalDirectories != nil {
		for _, dir := range cfg.AdditionalDirs {
			if abs, absErr := filepath.Abs(dir); absErr == nil {
				addDirs = append(addDirs, abs)
			}
		}
	}

	var sysPrompt *acp.SystemPrompt
	if strings.TrimSpace(cfg.SystemPrompt) != "" && initResp.AgentCapabilities.SessionCapabilities.SystemPrompt != nil {
		sysPrompt = &acp.SystemPrompt{
			Mode:    acp.SystemPromptModeAppend,
			Content: []acp.ContentBlock{acp.TextBlock(cfg.SystemPrompt)},
		}
	}

	var (
		acpSessID     acp.SessionId
		configOptions []acp.SessionConfigOption
	)

	resumed := false
	if extID := strings.TrimSpace(cfg.ExternalSessionID); extID != "" {
		switch {
		case initResp.AgentCapabilities.SessionCapabilities.Resume != nil:
			resResp, resErr := conn.ResumeSession(ctx, acp.ResumeSessionRequest{
				SessionId:             acp.SessionId(extID),
				Cwd:                   effectiveCWD,
				McpServers:            []acp.McpServer{},
				AdditionalDirectories: addDirs,
				SystemPrompt:          sysPrompt,
			})
			if resErr == nil {
				acpSessID = acp.SessionId(extID)
				configOptions = resResp.ConfigOptions
				resumed = true
			}
		case initResp.AgentCapabilities.LoadSession:
			loadResp, loadErr := conn.LoadSession(ctx, acp.LoadSessionRequest{
				SessionId:             acp.SessionId(extID),
				Cwd:                   effectiveCWD,
				McpServers:            []acp.McpServer{},
				AdditionalDirectories: addDirs,
				SystemPrompt:          sysPrompt,
			})
			if loadErr == nil {
				acpSessID = acp.SessionId(extID)
				configOptions = loadResp.ConfigOptions
				resumed = true
			}
		}
	}

	if !resumed {
		newResp, newErr := conn.NewSession(ctx, acp.NewSessionRequest{
			Cwd:                   effectiveCWD,
			McpServers:            []acp.McpServer{},
			AdditionalDirectories: addDirs,
			SystemPrompt:          sysPrompt,
		})
		if newErr != nil {
			return cleanupOnErr(fmt.Errorf("acp session/new failed: %w", newErr))
		}
		acpSessID = newResp.SessionId
		configOptions = newResp.ConfigOptions
	}

	sess.mu.Lock()
	sess.externalSessionID = string(acpSessID)
	sess.mu.Unlock()

	// Apply optional session mode / model / effort via ACP protocol calls (best-effort
	// because not every ACP agent implements mode or config option selectors).
	sess.applyInitialSessionOptions(ctx, acpSessID, cfg, configOptions)

	return sess, nil
}

func (s *acpSession) applyInitialSessionOptions(
	ctx context.Context,
	sessionID acp.SessionId,
	cfg ACPLaunchConfig,
	configOptions []acp.SessionConfigOption,
) {
	if mode := strings.TrimSpace(cfg.Mode); mode != "" {
		if _, err := s.conn.SetSessionMode(ctx, acp.SetSessionModeRequest{
			SessionId: sessionID,
			ModeId:    acp.SessionModeId(mode),
		}); err != nil {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventSystemNotice,
				NoticeLevel:     "warn",
				NoticeCode:      "acp_set_mode_skipped",
				NoticeMessage:   fmt.Sprintf("ACP agent did not apply mode %q: %v", mode, err),
				TimestampUnixMs: time.Now().UnixMilli(),
			})
		}
	}

	if model := strings.TrimSpace(cfg.Model); model != "" {
		configID := findConfigOptionID(configOptions, "model", acp.SessionConfigOptionCategoryModel)
		if configID != "" {
			_, _ = s.conn.SetSessionConfigOption(ctx, acp.SetSessionConfigOptionRequest{
				ValueId: &acp.SetSessionConfigOptionValueId{
					SessionId: sessionID,
					ConfigId:  configID,
					Value:     acp.SessionConfigValueId(model),
				},
			})
		}
	}

	if effort := strings.TrimSpace(cfg.Effort); effort != "" {
		configID := findConfigOptionID(configOptions, "effort", acp.SessionConfigOptionCategoryThoughtLevel)
		if configID == "" {
			configID = findConfigOptionID(configOptions, "reasoning_effort", "")
		}
		if configID != "" {
			_, _ = s.conn.SetSessionConfigOption(ctx, acp.SetSessionConfigOptionRequest{
				ValueId: &acp.SetSessionConfigOptionValueId{
					SessionId: sessionID,
					ConfigId:  configID,
					Value:     acp.SessionConfigValueId(effort),
				},
			})
		}
	}
}

func findConfigOptionID(
	options []acp.SessionConfigOption,
	targetID string,
	targetCategory acp.SessionConfigOptionCategory,
) acp.SessionConfigId {
	for _, opt := range options {
		if opt.Select == nil {
			continue
		}
		if strings.EqualFold(string(opt.Select.Id), targetID) {
			return opt.Select.Id
		}
		if targetCategory != "" && opt.Select.Category != nil && *opt.Select.Category == targetCategory {
			return opt.Select.Id
		}
	}
	return ""
}

func (s *acpSession) Kind() corev1.HarnessKind {
	return s.kind
}

func (s *acpSession) Capabilities() *corev1.HarnessCapabilities {
	if s.caps == nil {
		return &corev1.HarnessCapabilities{}
	}
	return proto.Clone(s.caps).(*corev1.HarnessCapabilities)
}

func (s *acpSession) ExternalSessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.externalSessionID
}

// PGID returns the isolated OS process group ID for diagnostics and tests.
func (s *acpSession) PGID() int {
	if s.proc == nil {
		return 0
	}
	return s.proc.Record.PGID
}

func (s *acpSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}

func (s *acpSession) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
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
		return contracts.TurnHandle{}, fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}
	if s.activeTurn != nil {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: turn %s is already active", contracts.ErrPreconditionFailed, s.activeTurn.id)
	}
	extID := s.externalSessionID
	turnCtx, turnCancel := context.WithCancel(context.Background())
	turn := &activeTurnState{
		id:       turnID,
		cancel:   turnCancel,
		cancelCh: make(chan struct{}),
		done:     make(chan struct{}),
	}
	s.activeTurn = turn
	s.mu.Unlock()

	blocks := buildACPPromptBlocks(input)

	go s.runTurn(turnCtx, turn, acp.SessionId(extID), blocks)

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: extID,
	}, nil
}

func (s *acpSession) runTurn(
	turnCtx context.Context,
	turn *activeTurnState,
	sessionID acp.SessionId,
	blocks []acp.ContentBlock,
) {
	defer close(turn.done)
	defer turn.cancel()
	defer func() {
		s.mu.Lock()
		if s.activeTurn == turn {
			s.activeTurn = nil
		}
		s.mu.Unlock()
	}()

	resp, err := s.conn.Prompt(turnCtx, acp.PromptRequest{
		SessionId: sessionID,
		Prompt:    blocks,
	})

	var usage *contracts.UsageTotals
	if resp.Usage != nil {
		usage = acpUsageToTotals(resp.Usage)
		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventUsageUpdated,
			TurnID:          turn.id,
			Usage:           usage,
			TimestampUnixMs: time.Now().UnixMilli(),
		})
	}

	s.mu.Lock()
	interrupted := turn.interrupted
	exited := s.exited
	exitErr := s.exitErr
	s.mu.Unlock()

	status := corev1.TurnStatus_TURN_STATUS_COMPLETED
	errMsg := ""

	switch {
	case err != nil:
		if interrupted {
			status = corev1.TurnStatus_TURN_STATUS_ABORTED
		} else {
			status = corev1.TurnStatus_TURN_STATUS_FAILED
			// If the peer disconnected, wait briefly for mp.Wait() so exec.Cmd finishes
			// draining child stderr into stderrBuf and records the exact exit error.
			select {
			case <-s.conn.Done():
				select {
				case <-s.procWaitDone:
				case <-time.After(500 * time.Millisecond):
				}
			default:
			}
			s.mu.Lock()
			exited = s.exited
			exitErr = s.exitErr
			s.mu.Unlock()

			errMsg = err.Error()
			if exitErr != nil {
				errMsg = fmt.Sprintf("%s (exit: %v)", errMsg, exitErr)
			}
			if tail := strings.TrimSpace(s.stderrBuf.String()); tail != "" {
				errMsg = fmt.Sprintf("%s; stderr: %s", errMsg, tail)
			} else if exited && exitErr == nil {
				errMsg = fmt.Sprintf("%s (process exited)", errMsg)
			}
		}
	case resp.StopReason == acp.StopReasonCancelled || interrupted:
		status = corev1.TurnStatus_TURN_STATUS_ABORTED
	}

	s.settleTurn(turn, status, errMsg, usage)
}

func (s *acpSession) settleTurn(turn *activeTurnState, status corev1.TurnStatus, errMsg string, usage *contracts.UsageTotals) {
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
	})
}

func (s *acpSession) Steer(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}

func (s *acpSession) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}

func (s *acpSession) Interrupt(ctx context.Context, turnID string, _ string) error {
	s.mu.Lock()
	turn := s.activeTurn
	extID := s.externalSessionID
	if turn == nil {
		s.mu.Unlock()
		return nil
	}
	if turnID != "" && turn.id != turnID {
		s.mu.Unlock()
		return nil
	}
	if !turn.interrupted {
		turn.interrupted = true
		close(turn.cancelCh)
	}
	s.mu.Unlock()

	// Per ACP spec, respond cancelled to all pending permission requests when cancelling a turn.
	s.cancelAllPendingApprovals()

	if ctx == nil {
		ctx = context.Background()
	}
	cancelErr := s.conn.Cancel(ctx, acp.CancelNotification{
		SessionId: acp.SessionId(extID),
	})

	// Fallback: if the ACP agent does not honor session/cancel within grace window,
	// cancel the in-flight Prompt context so the turn settles cleanly as ABORTED.
	go func() {
		timer := time.NewTimer(defaultACPInterruptWait)
		defer timer.Stop()
		select {
		case <-turn.done:
		case <-s.closedCh:
		case <-timer.C:
			turn.cancel()
		}
	}()

	return cancelErr
}

func (s *acpSession) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	s.mu.Lock()
	pending, ok := s.pendingApprovals[approvalID]
	if ok {
		delete(s.pendingApprovals, approvalID)
	}
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: approval %q not pending", contracts.ErrNotFound, approvalID)
	}
	select {
	case pending.ch <- decision:
	default:
	}
	return nil
}

func (s *acpSession) Close(ctx context.Context) error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		extID := s.externalSessionID
		turn := s.activeTurn
		if turn != nil && !turn.interrupted {
			turn.interrupted = true
			close(turn.cancelCh)
		}
		s.mu.Unlock()

		close(s.closedCh)
		s.cancelAllPendingApprovals()

		// Best-effort session/close if advertised by the agent.
		if s.supportsClose && extID != "" && s.conn != nil {
			rpcCtx, cancel := context.WithTimeout(context.Background(), defaultACPCloseRPCWait)
			_, _ = s.conn.CloseSession(rpcCtx, acp.CloseSessionRequest{
				SessionId: acp.SessionId(extID),
			})
			cancel()
		}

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

func (s *acpSession) watchProcess() {
	defer close(s.watchDone)

	var waitErr error
	if s.proc != nil {
		waitErr = s.proc.Wait()
	}

	s.mu.Lock()
	s.exited = true
	s.exitErr = waitErr
	closing := s.closing
	turn := s.activeTurn
	s.mu.Unlock()
	close(s.procWaitDone)

	s.cancelAllPendingApprovals()

	if !closing {
		tail := strings.TrimSpace(s.stderrBuf.String())
		exitDesc := "process exited unexpectedly"
		if waitErr != nil {
			exitDesc = fmt.Sprintf("process exited with error: %v", waitErr)
		}
		if tail != "" {
			exitDesc = fmt.Sprintf("%s; stderr: %s", exitDesc, tail)
		}

		if turn != nil {
			if turn.interrupted {
				s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_ABORTED, "", nil)
			} else {
				s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, exitDesc, nil)
			}
		} else if waitErr != nil {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventSystemNotice,
				NoticeLevel:     "error",
				NoticeCode:      "process_exited",
				NoticeMessage:   exitDesc,
				TimestampUnixMs: time.Now().UnixMilli(),
			})
		}
	}

	if turn != nil {
		turn.cancel()
		select {
		case <-turn.done:
		case <-time.After(2 * time.Second):
		}
	}

	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	close(s.eventsClosed)
	close(s.events)
}

func (s *acpSession) cancelAllPendingApprovals() {
	s.mu.Lock()
	pending := s.pendingApprovals
	s.pendingApprovals = make(map[string]*pendingApproval)
	s.mu.Unlock()

	for _, p := range pending {
		select {
		case <-p.cancelCh:
		default:
			close(p.cancelCh)
		}
	}
}

func (s *acpSession) emit(ev contracts.CanonicalEvent) {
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

func (s *acpSession) currentTurnCancelCh() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeTurn != nil {
		return s.activeTurn.cancelCh
	}
	return nil
}

// acpClientHandler implements acp.Client callbacks for acpSession.
type acpClientHandler struct {
	sess *acpSession
}

func (h *acpClientHandler) SessionUpdate(_ context.Context, params acp.SessionNotification) error {
	u := params.Update
	nowMs := time.Now().UnixMilli()

	switch {
	case u.AgentMessageChunk != nil:
		if text := extractACPContentText(u.AgentMessageChunk.Content); text != "" {
			var itemID string
			if u.AgentMessageChunk.MessageId != nil {
				itemID = string(*u.AgentMessageChunk.MessageId)
			}
			h.sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventTextDelta,
				ItemID:          itemID,
				TextDelta:       text,
				TimestampUnixMs: nowMs,
			})
		}

	case u.AgentThoughtChunk != nil:
		if text := extractACPContentText(u.AgentThoughtChunk.Content); text != "" {
			var itemID string
			if u.AgentThoughtChunk.MessageId != nil {
				itemID = string(*u.AgentThoughtChunk.MessageId)
			}
			h.sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventThinkingDelta,
				ItemID:          itemID,
				ThinkingDelta:   text,
				TimestampUnixMs: nowMs,
			})
		}

	case u.ToolCall != nil:
		tc := u.ToolCall
		tcID := string(tc.ToolCallId)
		toolName := tc.Title
		if tc.Name != nil && strings.TrimSpace(*tc.Name) != "" {
			toolName = strings.TrimSpace(*tc.Name)
		}
		if toolName == "" {
			toolName = string(tc.Kind)
		}
		h.sess.mu.Lock()
		h.sess.toolCalls[tcID] = &trackedToolCall{
			Name:      toolName,
			StartedAt: time.Now(),
		}
		h.sess.mu.Unlock()

		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallStarted,
			ToolCallID:      tcID,
			ToolName:        toolName,
			InputJSON:       rawJSONToString(tc.RawInput),
			TimestampUnixMs: nowMs,
		})

		if tc.Status == acp.ToolCallStatusCompleted || tc.Status == acp.ToolCallStatusFailed {
			out := extractToolCallOutput(tc.Content, tc.RawOutput)
			h.sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallCompleted,
				ToolCallID:      tcID,
				ToolName:        toolName,
				Output:          out,
				IsError:         tc.Status == acp.ToolCallStatusFailed,
				TimestampUnixMs: nowMs,
			})
		}

	case u.ToolCallUpdate != nil:
		upd := u.ToolCallUpdate
		tcID := string(upd.ToolCallId)

		h.sess.mu.Lock()
		tracked := h.sess.toolCalls[tcID]
		toolName := ""
		var startedAt time.Time
		if tracked != nil {
			toolName = tracked.Name
			startedAt = tracked.StartedAt
		}
		if n, ok := upd.Name.Value(); ok && strings.TrimSpace(n) != "" {
			toolName = strings.TrimSpace(n)
		} else if t, ok := upd.Title.Value(); ok && toolName == "" && strings.TrimSpace(t) != "" {
			toolName = strings.TrimSpace(t)
		}
		if tracked == nil {
			tracked = &trackedToolCall{Name: toolName, StartedAt: time.Now()}
			h.sess.toolCalls[tcID] = tracked
			startedAt = tracked.StartedAt
		} else if toolName != "" {
			tracked.Name = toolName
		}
		h.sess.mu.Unlock()

		content, _ := upd.Content.Value()
		rawOut, _ := upd.RawOutput.Value()
		outText := extractToolCallOutput(content, rawOut)
		status, hasStatus := upd.Status.Value()

		if hasStatus && (status == acp.ToolCallStatusCompleted || status == acp.ToolCallStatusFailed) {
			var durMs int64
			if !startedAt.IsZero() {
				durMs = time.Since(startedAt).Milliseconds()
			}
			h.sess.mu.Lock()
			delete(h.sess.toolCalls, tcID)
			h.sess.mu.Unlock()

			h.sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallCompleted,
				ToolCallID:      tcID,
				ToolName:        toolName,
				Output:          outText,
				IsError:         status == acp.ToolCallStatusFailed,
				DurationMs:      durMs,
				TimestampUnixMs: nowMs,
			})
		} else if outText != "" {
			h.sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallDelta,
				ToolCallID:      tcID,
				ToolName:        toolName,
				OutputDelta:     outText,
				TimestampUnixMs: nowMs,
			})
		}

	case u.Plan != nil:
		var lines []string
		for _, entry := range u.Plan.Entries {
			lines = append(lines, fmt.Sprintf("[%s] %s", entry.Status, entry.Content))
		}
		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventSystemNotice,
			NoticeLevel:     "info",
			NoticeCode:      "plan_update",
			NoticeMessage:   strings.Join(lines, "\n"),
			TimestampUnixMs: nowMs,
		})

	case u.CurrentModeUpdate != nil:
		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventSystemNotice,
			NoticeLevel:     "info",
			NoticeCode:      "mode_changed",
			NoticeMessage:   fmt.Sprintf("mode switched to %s", u.CurrentModeUpdate.CurrentModeId),
			TimestampUnixMs: nowMs,
		})

	case u.UsageUpdate != nil:
		totals := &contracts.UsageTotals{}
		if u.UsageUpdate.Used > 0 {
			totals.InputTokens = uint64(u.UsageUpdate.Used)
		}
		if u.UsageUpdate.Cost != nil {
			totals.CostUSD = u.UsageUpdate.Cost.Amount
		}
		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventUsageUpdated,
			Usage:           totals,
			TimestampUnixMs: nowMs,
		})

	case u.Notice != nil:
		msg := u.Notice.Title
		if u.Notice.Description != nil && strings.TrimSpace(*u.Notice.Description) != "" {
			msg = msg + ": " + strings.TrimSpace(*u.Notice.Description)
		}
		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventSystemNotice,
			NoticeLevel:     string(u.Notice.Severity),
			NoticeCode:      "agent_notice",
			NoticeMessage:   msg,
			TimestampUnixMs: nowMs,
		})
	}

	return nil
}

func (h *acpClientHandler) RequestPermission(ctx context.Context, req acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
	approvalID := "apr_" + uuid.NewString()
	pending := &pendingApproval{
		ch:       make(chan contracts.ApprovalDecision, 1),
		cancelCh: make(chan struct{}),
	}

	tcID := string(req.ToolCall.ToolCallId)
	toolName := ""
	if n, ok := req.ToolCall.Name.Value(); ok && strings.TrimSpace(n) != "" {
		toolName = strings.TrimSpace(n)
	} else if t, ok := req.ToolCall.Title.Value(); ok && strings.TrimSpace(t) != "" {
		toolName = strings.TrimSpace(t)
	}
	if toolName == "" {
		h.sess.mu.Lock()
		if tracked := h.sess.toolCalls[tcID]; tracked != nil {
			toolName = tracked.Name
		}
		h.sess.mu.Unlock()
	}
	if toolName == "" {
		toolName = "acp_tool"
	}

	rawInput, _ := req.ToolCall.RawInput.Value()
	reason := ""
	if t, ok := req.ToolCall.Title.Value(); ok && strings.TrimSpace(t) != "" {
		reason = strings.TrimSpace(t)
	}
	if reason == "" {
		reason = fmt.Sprintf("ACP agent requests permission for %s", toolName)
	}

	h.sess.mu.Lock()
	if h.sess.closing || h.sess.closed {
		h.sess.mu.Unlock()
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	}
	h.sess.pendingApprovals[approvalID] = pending
	h.sess.mu.Unlock()

	defer func() {
		h.sess.mu.Lock()
		delete(h.sess.pendingApprovals, approvalID)
		h.sess.mu.Unlock()
	}()

	h.sess.emit(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventApprovalRequested,
		ApprovalID:      approvalID,
		ToolCallID:      tcID,
		ToolName:        toolName,
		InputJSON:       rawJSONToString(rawInput),
		ApprovalReason:  reason,
		SupportsRewrite: false,
		TimestampUnixMs: time.Now().UnixMilli(),
	})

	turnCancelCh := h.sess.currentTurnCancelCh()

	select {
	case dec := <-pending.ch:
		return acp.RequestPermissionResponse{
			Outcome: mapApprovalDecisionToACP(dec.Kind, req.Options),
		}, nil
	case <-pending.cancelCh:
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	case <-turnCancelCh:
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	case <-h.sess.closedCh:
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	case <-ctx.Done():
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	}
}

func (h *acpClientHandler) ReadTextFile(_ context.Context, req acp.ReadTextFileRequest) (acp.ReadTextFileResponse, error) {
	resolved, err := validateWorkspacePath(h.sess.workspaceRoot, req.Path)
	if err != nil {
		return acp.ReadTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": err.Error()})
	}
	data, err := os.ReadFile(resolved)
	if err != nil {
		return acp.ReadTextFileResponse{}, err
	}
	content := string(data)
	if req.Line != nil || req.Limit != nil {
		lines := strings.Split(content, "\n")
		start := 0
		if req.Line != nil && *req.Line > 1 {
			start = int(*req.Line - 1)
			if start > len(lines) {
				start = len(lines)
			}
		}
		end := len(lines)
		if req.Limit != nil && *req.Limit > 0 {
			if candidate := start + int(*req.Limit); candidate < end {
				end = candidate
			}
		}
		content = strings.Join(lines[start:end], "\n")
	}
	return acp.ReadTextFileResponse{Content: content}, nil
}

func (h *acpClientHandler) WriteTextFile(_ context.Context, req acp.WriteTextFileRequest) (acp.WriteTextFileResponse, error) {
	resolved, err := validateWorkspacePath(h.sess.workspaceRoot, req.Path)
	if err != nil {
		return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": err.Error()})
	}
	if dir := filepath.Dir(resolved); dir != "" {
		if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
			return acp.WriteTextFileResponse{}, mkErr
		}
	}
	if err := os.WriteFile(resolved, []byte(req.Content), 0o644); err != nil {
		return acp.WriteTextFileResponse{}, err
	}
	return acp.WriteTextFileResponse{}, nil
}

func (h *acpClientHandler) CreateTerminal(_ context.Context, _ acp.CreateTerminalRequest) (acp.CreateTerminalResponse, error) {
	return acp.CreateTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalCreate)
}

func (h *acpClientHandler) KillTerminal(_ context.Context, _ acp.KillTerminalRequest) (acp.KillTerminalResponse, error) {
	return acp.KillTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalKill)
}

func (h *acpClientHandler) ReleaseTerminal(_ context.Context, _ acp.ReleaseTerminalRequest) (acp.ReleaseTerminalResponse, error) {
	return acp.ReleaseTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalRelease)
}

func (h *acpClientHandler) TerminalOutput(_ context.Context, _ acp.TerminalOutputRequest) (acp.TerminalOutputResponse, error) {
	return acp.TerminalOutputResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalOutput)
}

func (h *acpClientHandler) WaitForTerminalExit(_ context.Context, _ acp.WaitForTerminalExitRequest) (acp.WaitForTerminalExitResponse, error) {
	return acp.WaitForTerminalExitResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalWaitForExit)
}

func (h *acpClientHandler) CreateElicitation(_ context.Context, _ acp.CreateElicitationRequest) (acp.CreateElicitationResponse, error) {
	return acp.CreateElicitationResponse{}, acp.NewMethodNotFound(acp.ClientMethodElicitationCreate)
}

func (h *acpClientHandler) CompleteElicitation(_ context.Context, _ acp.CompleteElicitationNotification) error {
	return nil
}

// --- Workspace confinement & shared helpers ---

// validateWorkspacePath ensures targetPath resolves strictly within workspaceRoot
// after symlink evaluation (including non-existent leaf targets and parent directories).
func validateWorkspacePath(workspaceRoot, targetPath string) (string, error) {
	if strings.TrimSpace(workspaceRoot) == "" {
		return "", errors.New("workspace root is empty")
	}
	if strings.TrimSpace(targetPath) == "" {
		return "", errors.New("path is empty")
	}

	rootAbs, err := filepath.Abs(workspaceRoot)
	if err != nil {
		return "", fmt.Errorf("resolve workspace root: %w", err)
	}
	rootReal, err := evalSymlinksAllowMissing(rootAbs)
	if err != nil {
		return "", fmt.Errorf("evaluate workspace root symlinks: %w", err)
	}

	candidate := targetPath
	if !filepath.IsAbs(candidate) {
		candidate = filepath.Join(rootReal, candidate)
	}
	candidate = filepath.Clean(candidate)

	resolved, err := evalSymlinksAllowMissing(candidate)
	if err != nil {
		return "", fmt.Errorf("evaluate target path symlinks: %w", err)
	}

	rel, err := filepath.Rel(rootReal, resolved)
	if err != nil {
		return "", fmt.Errorf("compute relative workspace path: %w", err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("path %q escapes workspace root %q", targetPath, workspaceRoot)
	}
	return resolved, nil
}

// evalSymlinksAllowMissing resolves symlinks for the deepest existing prefix of p
// and re-attaches any non-existent trailing path segments.
func evalSymlinksAllowMissing(p string) (string, error) {
	cleaned := filepath.Clean(p)
	var suffix []string
	cur := cleaned
	for {
		realPath, err := filepath.EvalSymlinks(cur)
		if err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				realPath = filepath.Join(realPath, suffix[i])
			}
			return filepath.Clean(realPath), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cleaned, nil
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}

func mapApprovalDecisionToACP(kind corev1.ApprovalDecisionKind, options []acp.PermissionOption) acp.RequestPermissionOutcome {
	findKind := func(targets ...acp.PermissionOptionKind) (acp.PermissionOptionId, bool) {
		for _, target := range targets {
			for _, opt := range options {
				if opt.Kind == target {
					return opt.OptionId, true
				}
			}
		}
		return "", false
	}

	switch kind {
	case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS:
		if id, ok := findKind(acp.PermissionOptionKindAllowAlways, acp.PermissionOptionKindAllowOnce); ok {
			return acp.NewRequestPermissionOutcomeSelected(id)
		}
	case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW:
		if id, ok := findKind(acp.PermissionOptionKindAllowOnce, acp.PermissionOptionKindAllowAlways); ok {
			return acp.NewRequestPermissionOutcomeSelected(id)
		}
	case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY:
		if id, ok := findKind(acp.PermissionOptionKindRejectOnce, acp.PermissionOptionKindRejectAlways); ok {
			return acp.NewRequestPermissionOutcomeSelected(id)
		}
		return acp.NewRequestPermissionOutcomeCancelled()
	default:
		return acp.NewRequestPermissionOutcomeCancelled()
	}

	if len(options) > 0 && kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY {
		return acp.NewRequestPermissionOutcomeSelected(options[0].OptionId)
	}
	return acp.NewRequestPermissionOutcomeCancelled()
}

func buildACPPromptBlocks(input contracts.TurnInput) []acp.ContentBlock {
	blocks := make([]acp.ContentBlock, 0, 1+len(input.Mentions))
	blocks = append(blocks, acp.TextBlock(input.Prompt))
	for _, m := range input.Mentions {
		trimmed := strings.TrimSpace(m)
		if trimmed == "" {
			continue
		}
		uri := trimmed
		if !strings.Contains(uri, "://") {
			uri = "file://" + trimmed
		}
		blocks = append(blocks, acp.ResourceLinkBlock(filepath.Base(trimmed), uri))
	}
	return blocks
}

func extractACPContentText(block acp.ContentBlock) string {
	switch {
	case block.Text != nil:
		return block.Text.Text
	case block.Resource != nil && block.Resource.Resource.TextResourceContents != nil:
		return block.Resource.Resource.TextResourceContents.Text
	case block.ResourceLink != nil:
		return block.ResourceLink.Uri
	default:
		return ""
	}
}

func extractToolCallOutput(content []acp.ToolCallContent, rawOutput json.RawMessage) string {
	var parts []string
	for _, item := range content {
		switch {
		case item.Content != nil:
			if t := extractACPContentText(item.Content.Content); t != "" {
				parts = append(parts, t)
			}
		case item.Diff != nil:
			parts = append(parts, fmt.Sprintf("diff %s\n%s", item.Diff.Path, item.Diff.NewText))
		case item.Terminal != nil:
			parts = append(parts, fmt.Sprintf("[terminal:%s]", item.Terminal.TerminalId))
		}
	}
	if len(parts) > 0 {
		return strings.Join(parts, "\n")
	}
	return rawJSONToString(rawOutput)
}

func rawJSONToString(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	return string(trimmed)
}

func acpUsageToTotals(u *acp.Usage) *contracts.UsageTotals {
	if u == nil {
		return nil
	}
	totals := &contracts.UsageTotals{}
	if u.InputTokens > 0 {
		totals.InputTokens = uint64(u.InputTokens)
	}
	if u.OutputTokens > 0 {
		totals.OutputTokens = uint64(u.OutputTokens)
	}
	if u.CachedReadTokens != nil && *u.CachedReadTokens > 0 {
		totals.CacheReadTokens = uint64(*u.CachedReadTokens)
	}
	if u.CachedWriteTokens != nil && *u.CachedWriteTokens > 0 {
		totals.CacheWriteTokens = uint64(*u.CachedWriteTokens)
	}
	return totals
}

func defaultACPCapabilities(supportsResume bool) *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		SupportsSteer:           false,
		SupportsFollowUp:        false,
		SupportsApprovalRewrite: false,
		SupportsCheckpointUndo:  false,
		UsesCoreModelCatalog:    false,
		SupportsSessionResume:   supportsResume,
		SupportsStreaming:       true,
		SupportsToolApproval:    true,
	}
}

func resolveACPCommand(cfg *contracts.HarnessConfigEntry, opts map[string]string) string {
	if v := optionValue(opts, "command"); v != "" {
		return v
	}
	if v := optionValue(opts, "binary_path"); v != "" {
		return v
	}
	if cfg != nil {
		if v := strings.TrimSpace(cfg.BinaryPath); v != "" {
			return v
		}
		if v := configOption(cfg, "command"); v != "" {
			return v
		}
	}
	return strings.TrimSpace(os.Getenv(EnvACPCommand))
}

func resolveExecutable(cmd string) (string, error) {
	trimmed := strings.TrimSpace(cmd)
	if trimmed == "" {
		return "", errors.New("empty command")
	}
	if strings.ContainsRune(trimmed, os.PathSeparator) || filepath.IsAbs(trimmed) {
		info, err := os.Stat(trimmed)
		if err != nil {
			return "", err
		}
		if info.IsDir() {
			return "", fmt.Errorf("%q is a directory", trimmed)
		}
		if info.Mode()&0o111 == 0 {
			return "", fmt.Errorf("%q is not executable", trimmed)
		}
		return filepath.Abs(trimmed)
	}
	return exec.LookPath(trimmed)
}

func parseArgsOption(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []string
		if err := json.Unmarshal([]byte(trimmed), &list); err == nil {
			return list
		}
	}
	return strings.Fields(trimmed)
}

func parseListOption(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []string
		if err := json.Unmarshal([]byte(trimmed), &list); err == nil {
			out := make([]string, 0, len(list))
			for _, item := range list {
				if s := strings.TrimSpace(item); s != "" {
					out = append(out, s)
				}
			}
			return out
		}
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func buildProcessEnv(cfg *contracts.HarnessConfigEntry, opts map[string]string) []string {
	extra := make(map[string]string)
	addEnvMap := func(m map[string]string) {
		for k, v := range m {
			if strings.HasPrefix(k, "env.") {
				key := strings.TrimSpace(strings.TrimPrefix(k, "env."))
				if key != "" {
					extra[key] = v
				}
			} else if strings.HasPrefix(k, "env_") {
				key := strings.TrimSpace(strings.TrimPrefix(k, "env_"))
				if key != "" {
					extra[key] = v
				}
			}
		}
		if rawJSON := strings.TrimSpace(m["env"]); rawJSON != "" && strings.HasPrefix(rawJSON, "{") {
			var parsed map[string]string
			if err := json.Unmarshal([]byte(rawJSON), &parsed); err == nil {
				for k, v := range parsed {
					if strings.TrimSpace(k) != "" {
						extra[k] = v
					}
				}
			}
		}
	}
	if cfg != nil && len(cfg.Options) > 0 {
		addEnvMap(cfg.Options)
	}
	if len(opts) > 0 {
		addEnvMap(opts)
	}
	if len(extra) == 0 {
		return nil
	}

	base := os.Environ()
	merged := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		if _, overridden := extra[k]; overridden {
			continue
		}
		merged = append(merged, kv)
	}
	for k, v := range extra {
		merged = append(merged, k+"="+v)
	}
	return merged
}

func optionValue(m map[string]string, key string) string {
	if len(m) == 0 {
		return ""
	}
	return strings.TrimSpace(m[key])
}

func configOption(cfg *contracts.HarnessConfigEntry, key string) string {
	if cfg == nil {
		return ""
	}
	return optionValue(cfg.Options, key)
}

func configPermissionMode(cfg *contracts.HarnessConfigEntry) string {
	if cfg == nil {
		return ""
	}
	return strings.TrimSpace(cfg.DefaultPermissionMode)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func isTruthyOption(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// tailBuffer is a bounded concurrency-safe ring-like buffer that keeps the last
// maxBytes written to it (used for child stderr diagnostics).
type tailBuffer struct {
	mu       sync.Mutex
	maxBytes int
	buf      []byte
}

func newTailBuffer(maxBytes int) *tailBuffer {
	if maxBytes <= 0 {
		maxBytes = defaultStderrTailBytes
	}
	return &tailBuffer{maxBytes: maxBytes}
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(p) >= b.maxBytes {
		b.buf = append(b.buf[:0], p[len(p)-b.maxBytes:]...)
		return len(p), nil
	}
	total := len(b.buf) + len(p)
	if total > b.maxBytes {
		drop := total - b.maxBytes
		copy(b.buf, b.buf[drop:])
		b.buf = b.buf[:len(b.buf)-drop]
	}
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}
