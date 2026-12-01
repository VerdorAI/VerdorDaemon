package external

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
)

const (
	piProtocolName          = "pi-jsonl-rpc"
	piStdoutReaderBufSize   = 64 * 1024
	piStderrTailCap         = 8 * 1024
	piEventChannelBufSize   = 256
	piProbeTimeout          = 5 * time.Second
	piInitStateTimeout      = 20 * time.Second
	piGracefulCloseTimeout  = 500 * time.Millisecond
	piAgentEndFallbackDelay = 60 * time.Millisecond
)

var (
	_ harness.Driver           = (*PiDriver)(nil)
	_ contracts.HarnessSession = (*piSession)(nil)
)

// PiDriver integrates the external Pi coding agent via `pi --mode rpc`.
type PiDriver struct{}

// NewPiDriver constructs a Pi external harness driver.
func NewPiDriver() *PiDriver {
	return &PiDriver{}
}

// Kind returns HARNESS_KIND_PI.
func (d *PiDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_PI
}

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
	}
}

// Probe locates the Pi executable and inspects its version via `pi --version`.
// It never silently falls back to another harness when the binary is missing.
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

// Open launches an isolated `pi --mode rpc --session-dir <isolated>` subprocess
// under ProcessSupervisor isolation and establishes the bidirectional JSONL session.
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

	// Pass nil context to StartCommand so the subprocess lifecycle is governed by
	// Close() and ProcessSupervisor rather than the caller's Open RPC context.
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
		externalSessionID: opts.ExternalSessionID,
		modelProvider:     opts.ModelProvider,
		modelID:           opts.ModelID,
	}

	stdoutDone := make(chan struct{})
	stderrDone := make(chan struct{})

	go func() {
		defer close(stderrDone)
		sess.readStderrLoop()
	}()
	go func() {
		defer close(stdoutDone)
		sess.readStdoutLoop()
	}()
	go func() {
		defer close(sess.cmdWaitDone)
		err := mp.Wait()
		sess.exitMu.Lock()
		sess.exitErr = err
		sess.exitMu.Unlock()
	}()
	go sess.waitLoop(stdoutDone, stderrDone)

	// Probe initial state via read-only get_state to capture external session ID
	// and verify the RPC loop is responsive without touching user sessions.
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
		return filepath.Join(home, ".zephyr", "daemon")
	}
	return filepath.Join(os.TempDir(), "zephyr-daemon")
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
	// Never pass CLI `@file` arguments to `pi --mode rpc`.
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
	isolate := piOptionBool("isolate_agent_dir", opts, cfg) || (cfg != nil && cfg.InjectZephyrAPI)
	if isolate {
		agentDir := filepath.Join(daemonDir, "harnesses", "pi", "agent")
		if err := os.MkdirAll(agentDir, 0o700); err != nil {
			return nil, fmt.Errorf("create isolated agent dir %q: %w", agentDir, err)
		}
		env = setPiEnvVar(env, "PI_CODING_AGENT_DIR", agentDir)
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
	if len(mentions) == 0 {
		return input.Prompt
	}

	var b strings.Builder
	b.WriteString("Referenced files:\n")
	for _, m := range mentions {
		b.WriteString("- ")
		b.WriteString(m)
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
	b.WriteString(input.Prompt)
	return b.String()
}

// piTailBuffer is a thread-safe fixed-capacity ring buffer capturing the last N bytes of stderr.
type piTailBuffer struct {
	mu   sync.Mutex
	cap  int
	buf  []byte
	head int
	full bool
}

func newPiTailBuffer(capacity int) *piTailBuffer {
	if capacity <= 0 {
		capacity = piStderrTailCap
	}
	return &piTailBuffer{
		cap: capacity,
		buf: make([]byte, capacity),
	}
}

func (b *piTailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(p)
	if n == 0 {
		return 0, nil
	}
	if n >= b.cap {
		copy(b.buf, p[n-b.cap:])
		b.head = 0
		b.full = true
		return n, nil
	}
	remain := b.cap - b.head
	if n <= remain {
		copy(b.buf[b.head:], p)
		b.head += n
		if b.head == b.cap {
			b.head = 0
			b.full = true
		}
	} else {
		copy(b.buf[b.head:], p[:remain])
		copy(b.buf[0:], p[remain:])
		b.head = n - remain
		b.full = true
	}
	return n, nil
}

func (b *piTailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.full {
		return string(b.buf[:b.head])
	}
	out := make([]byte, b.cap)
	copy(out, b.buf[b.head:])
	copy(out[b.cap-b.head:], b.buf[:b.head])
	return string(out)
}

type piRPCRequest struct {
	ID       string `json:"id,omitempty"`
	Type     string `json:"type"`
	Message  string `json:"message,omitempty"`
	Provider string `json:"provider,omitempty"`
	ModelID  string `json:"modelId,omitempty"`
}

type piRPCResponse struct {
	ID      string          `json:"id,omitempty"`
	Type    string          `json:"type"`
	Command string          `json:"command"`
	Success bool            `json:"success"`
	Error   string          `json:"error,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type piExtensionUIResponse struct {
	Type      string `json:"type"`
	ID        string `json:"id"`
	Value     string `json:"value,omitempty"`
	Confirmed *bool  `json:"confirmed,omitempty"`
	Cancelled bool   `json:"cancelled,omitempty"`
}

type piUsageCost struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cacheRead"`
	CacheWrite float64 `json:"cacheWrite"`
	Total      float64 `json:"total"`
}

func (c *piUsageCost) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '{' {
		type alias piUsageCost
		var a alias
		if err := json.Unmarshal(trimmed, &a); err != nil {
			return err
		}
		*c = piUsageCost(a)
		return nil
	}
	var f float64
	if err := json.Unmarshal(trimmed, &f); err != nil {
		return err
	}
	c.Total = f
	return nil
}

type piUsage struct {
	Input       uint64      `json:"input"`
	Output      uint64      `json:"output"`
	CacheRead   uint64      `json:"cacheRead"`
	CacheWrite  uint64      `json:"cacheWrite"`
	TotalTokens uint64      `json:"totalTokens"`
	Cost        piUsageCost `json:"cost"`
}

func (u *piUsage) isZero() bool {
	if u == nil {
		return true
	}
	return u.Input == 0 && u.Output == 0 && u.CacheRead == 0 && u.CacheWrite == 0 && u.Cost.Total == 0
}

func (u *piUsage) toContracts() contracts.UsageTotals {
	if u == nil {
		return contracts.UsageTotals{}
	}
	return contracts.UsageTotals{
		InputTokens:      u.Input,
		OutputTokens:     u.Output,
		CacheReadTokens:  u.CacheRead,
		CacheWriteTokens: u.CacheWrite,
		CostUSD:          u.Cost.Total,
	}
}

type piAssistantMessageEvent struct {
	Type         string          `json:"type"`
	ContentIndex int             `json:"contentIndex"`
	Delta        string          `json:"delta"`
	Content      string          `json:"content"`
	ID           string          `json:"id"`
	ToolName     string          `json:"toolName"`
	Reason       string          `json:"reason"`
	Error        json.RawMessage `json:"error"`
}

type piMessagePayload struct {
	Role         string   `json:"role"`
	StopReason   string   `json:"stopReason"`
	ErrorMessage string   `json:"errorMessage"`
	Usage        *piUsage `json:"usage"`
}

type piEventEnvelope struct {
	Type                  string                   `json:"type"`
	ID                    string                   `json:"id,omitempty"`
	Command               string                   `json:"command,omitempty"`
	Success               bool                     `json:"success,omitempty"`
	Error                 string                   `json:"error,omitempty"`
	Data                  json.RawMessage          `json:"data,omitempty"`
	Usage                 *piUsage                 `json:"usage,omitempty"`
	AssistantMessageEvent *piAssistantMessageEvent `json:"assistantMessageEvent,omitempty"`
	Message               json.RawMessage          `json:"message,omitempty"`
	ToolCallID            string                   `json:"toolCallId,omitempty"`
	ToolName              string                   `json:"toolName,omitempty"`
	Args                  json.RawMessage          `json:"args,omitempty"`
	PartialResult         json.RawMessage          `json:"partialResult,omitempty"`
	Result                json.RawMessage          `json:"result,omitempty"`
	Delta                 string                   `json:"delta,omitempty"`
	IsError               bool                     `json:"isError,omitempty"`
	DurationMs            int64                    `json:"durationMs,omitempty"`
	Aborted               bool                     `json:"aborted,omitempty"`
	WillRetry             bool                     `json:"willRetry,omitempty"`
	Method                string                   `json:"method,omitempty"`
	Title                 string                   `json:"title,omitempty"`
	Options               []string                 `json:"options,omitempty"`
	Placeholder           string                   `json:"placeholder,omitempty"`
	Prefill               string                   `json:"prefill,omitempty"`
	Timeout               int64                    `json:"timeout,omitempty"`
	NotifyType            string                   `json:"notifyType,omitempty"`
	ExtensionPath         string                   `json:"extensionPath,omitempty"`
	Event                 string                   `json:"event,omitempty"`
	FinalError            string                   `json:"finalError,omitempty"`
	ErrorMessage          string                   `json:"errorMessage,omitempty"`
	Reason                string                   `json:"reason,omitempty"`
}

type piPendingApproval struct {
	ID      string
	Method  string
	Options []string
	Prefill string
}

type piSession struct {
	supervisor *supervisor.ProcessSupervisor
	proc       *supervisor.ManagedProcess
	pgid       int

	stdin  *os.File
	stdout *os.File
	stderr *os.File

	writeMu     sync.Mutex
	stdinClosed bool

	stderrTail *piTailBuffer

	eventsMu     sync.RWMutex
	eventsClosed bool
	events       chan contracts.CanonicalEvent
	stopEmitCh   chan struct{}
	stopEmitOnce sync.Once

	cmdMu       sync.Mutex
	cmdSeq      atomic.Uint64
	pendingCmds map[string]chan piRPCResponse

	stateMu           sync.Mutex
	externalSessionID string
	modelProvider     string
	modelID           string
	activeTurnID      string
	turnSettled       bool
	abortRequested    bool
	sawAborted        bool
	lastError         string
	closing           bool
	pendingMsgUsage   *contracts.UsageTotals
	turnUsage         contracts.UsageTotals
	hasTurnUsage      bool
	agentEndTimer     *time.Timer
	pendingApprovals  map[string]piPendingApproval
	toolStartTimes    map[string]time.Time
	toolPartialOutput map[string]string

	exitMu      sync.Mutex
	exitErr     error
	cmdWaitDone chan struct{}
	doneCh      chan struct{}
	closeOnce   sync.Once
}

func (s *piSession) processGroupID() int {
	return s.pgid
}

func (s *piSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_PI
}

func (s *piSession) Capabilities() *corev1.HarnessCapabilities {
	return piCapabilities()
}

func (s *piSession) ExternalSessionID() string {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.externalSessionID
}

func (s *piSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}

func (s *piSession) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(input.Prompt) == "" {
		return contracts.TurnHandle{}, fmt.Errorf("%w: prompt is required", contracts.ErrInvalidArgument)
	}
	if s.isDone() {
		return contracts.TurnHandle{}, errors.New("pi session is closed")
	}

	turnID := strings.TrimSpace(input.TurnID)
	if turnID == "" {
		turnID = "turn_" + uuid.NewString()
	}

	// Switch model only when explicitly changed relative to the session's active model.
	s.stateMu.Lock()
	needModelSwitch := input.ModelProvider != "" && input.ModelID != "" &&
		(input.ModelProvider != s.modelProvider || input.ModelID != s.modelID)
	s.stateMu.Unlock()

	if needModelSwitch {
		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type:     "set_model",
			Provider: input.ModelProvider,
			ModelID:  input.ModelID,
		})
		if err != nil {
			return contracts.TurnHandle{}, fmt.Errorf("pi set_model: %w", err)
		}
		if !resp.Success {
			return contracts.TurnHandle{}, fmt.Errorf("pi set_model rejected: %s", resp.Error)
		}
		s.stateMu.Lock()
		s.modelProvider = input.ModelProvider
		s.modelID = input.ModelID
		s.stateMu.Unlock()
	}

	s.stateMu.Lock()
	if s.agentEndTimer != nil {
		s.agentEndTimer.Stop()
		s.agentEndTimer = nil
	}
	s.activeTurnID = turnID
	s.turnSettled = false
	s.abortRequested = false
	s.sawAborted = false
	s.lastError = ""
	s.pendingMsgUsage = nil
	s.turnUsage = contracts.UsageTotals{}
	s.hasTurnUsage = false
	s.stateMu.Unlock()

	msg := formatPiTurnMessage(input)
	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:    "prompt",
		Message: msg,
	})
	if err != nil {
		return contracts.TurnHandle{}, fmt.Errorf("pi prompt: %w", err)
	}
	if !resp.Success {
		errMsg := resp.Error
		if errMsg == "" {
			errMsg = "prompt rejected by pi"
		}
		s.stateMu.Lock()
		if s.activeTurnID == turnID {
			s.turnSettled = true
			s.activeTurnID = ""
		}
		s.stateMu.Unlock()
		return contracts.TurnHandle{}, errors.New(errMsg)
	}

	var promptData struct {
		Disposition string `json:"disposition"`
	}
	if len(resp.Data) > 0 {
		_ = json.Unmarshal(resp.Data, &promptData)
	}
	if promptData.Disposition == "handled" {
		// Extension command or input handler consumed the prompt synchronously; no agent_settled will follow.
		s.settleTurn(turnID, corev1.TurnStatus_TURN_STATUS_COMPLETED, "")
	}

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: s.ExternalSessionID(),
	}, nil
}

func (s *piSession) Steer(ctx context.Context, text string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(text) == "" {
		return fmt.Errorf("%w: steer text is required", contracts.ErrInvalidArgument)
	}
	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:    "steer",
		Message: text,
	})
	if err != nil {
		return fmt.Errorf("pi steer: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("pi steer rejected: %s", resp.Error)
	}
	return nil
}

func (s *piSession) FollowUp(ctx context.Context, text string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(text) == "" {
		return fmt.Errorf("%w: follow_up text is required", contracts.ErrInvalidArgument)
	}
	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:    "follow_up",
		Message: text,
	})
	if err != nil {
		return fmt.Errorf("pi follow_up: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("pi follow_up rejected: %s", resp.Error)
	}
	return nil
}

func (s *piSession) Interrupt(ctx context.Context, _ string, _ string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.stateMu.Lock()
	s.abortRequested = true
	s.stateMu.Unlock()

	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type: "abort",
	})
	if err != nil {
		return fmt.Errorf("pi abort: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("pi abort rejected: %s", resp.Error)
	}
	return nil
}

func (s *piSession) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	if strings.TrimSpace(approvalID) == "" {
		return fmt.Errorf("%w: approval_id is required", contracts.ErrInvalidArgument)
	}
	if decision.UpdatedInputJSON != "" {
		return fmt.Errorf("%w: pi does not support approval input rewrite", contracts.ErrUnsupported)
	}

	s.stateMu.Lock()
	pending, ok := s.pendingApprovals[approvalID]
	if ok {
		delete(s.pendingApprovals, approvalID)
	}
	s.stateMu.Unlock()
	if !ok {
		return fmt.Errorf("%w: unknown pi approval %q", contracts.ErrNotFound, approvalID)
	}

	allow := decision.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW ||
		decision.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS

	reply := piExtensionUIResponse{
		Type: "extension_ui_response",
		ID:   pending.ID,
	}

	switch pending.Method {
	case "confirm":
		reply.Confirmed = &allow
	case "select":
		if allow {
			reply.Value = pickPiAllowOption(pending.Options)
		} else {
			reply.Cancelled = true
		}
	case "input", "editor":
		if allow {
			val := strings.TrimSpace(decision.Reason)
			if val == "" {
				val = pending.Prefill
			}
			reply.Value = val
		} else {
			reply.Cancelled = true
		}
	default:
		if allow {
			reply.Confirmed = &allow
		} else {
			reply.Cancelled = true
		}
	}

	if err := s.writeJSONLine(reply); err != nil {
		return fmt.Errorf("pi extension_ui_response: %w", err)
	}
	return nil
}

func pickPiAllowOption(options []string) string {
	for _, opt := range options {
		low := strings.ToLower(strings.TrimSpace(opt))
		if strings.Contains(low, "allow") || strings.Contains(low, "yes") ||
			strings.Contains(low, "approve") || strings.Contains(low, "confirm") ||
			strings.Contains(low, "ok") {
			return opt
		}
	}
	if len(options) > 0 {
		return options[0]
	}
	return "Allow"
}

// Close closes stdin to invite an orderly shutdown, waits briefly, and then
// kills the entire isolated process group (-pgid) to guarantee zero leaked descendants.
func (s *piSession) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	var closeErr error
	s.closeOnce.Do(func() {
		s.stateMu.Lock()
		s.closing = true
		if s.agentEndTimer != nil {
			s.agentEndTimer.Stop()
			s.agentEndTimer = nil
		}
		s.stateMu.Unlock()

		// Close stdin to initiate Pi's orderly shutdown path.
		s.writeMu.Lock()
		if !s.stdinClosed && s.stdin != nil {
			s.stdinClosed = true
			_ = s.stdin.Close()
		}
		s.writeMu.Unlock()

		// Wait briefly for graceful main-process exit before sweeping the process group.
		grace := piGracefulCloseTimeout
		if dl, ok := ctx.Deadline(); ok {
			if rem := time.Until(dl); rem > 0 && rem < grace {
				grace = rem
			}
		}
		timer := time.NewTimer(grace)
		select {
		case <-s.cmdWaitDone:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()

		// Always sweep the whole process group (-pgid) so any grandchild process
		// forked by Pi or its tools is reaped cleanly even if the main process exited.
		if s.supervisor != nil && s.pgid > 0 {
			if err := s.supervisor.KillGroup(s.pgid); err != nil {
				closeErr = err
			}
		} else if s.proc != nil {
			if err := s.proc.Kill(); err != nil {
				closeErr = err
			}
		}

		// Ensure reader goroutines and waitLoop finish cleanly.
		select {
		case <-s.doneCh:
		case <-ctx.Done():
			_ = s.stdout.Close()
			_ = s.stderr.Close()
			<-s.doneCh
		}
	})

	return closeErr
}

func (s *piSession) isDone() bool {
	select {
	case <-s.doneCh:
		return true
	default:
		return false
	}
}

func (s *piSession) writeJSONLine(v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.stdinClosed || s.stdin == nil {
		return errors.New("pi stdin closed")
	}
	_, err = s.stdin.Write(raw)
	return err
}

func (s *piSession) sendCommand(ctx context.Context, req piRPCRequest) (piRPCResponse, error) {
	if req.ID == "" {
		req.ID = fmt.Sprintf("pi-%d", s.cmdSeq.Add(1))
	}
	respCh := make(chan piRPCResponse, 1)

	s.cmdMu.Lock()
	if s.pendingCmds == nil {
		s.cmdMu.Unlock()
		return piRPCResponse{}, errors.New("pi session already terminated")
	}
	s.pendingCmds[req.ID] = respCh
	s.cmdMu.Unlock()

	cleanup := func() {
		s.cmdMu.Lock()
		if s.pendingCmds != nil {
			delete(s.pendingCmds, req.ID)
		}
		s.cmdMu.Unlock()
	}

	if err := s.writeJSONLine(req); err != nil {
		cleanup()
		return piRPCResponse{}, err
	}

	select {
	case resp, ok := <-respCh:
		if !ok {
			return piRPCResponse{}, errors.New("pi process exited before responding")
		}
		return resp, nil
	case <-s.doneCh:
		cleanup()
		return piRPCResponse{}, errors.New("pi process exited before responding")
	case <-ctx.Done():
		cleanup()
		return piRPCResponse{}, ctx.Err()
	}
}

func (s *piSession) failAllPendingCommands() {
	s.cmdMu.Lock()
	pending := s.pendingCmds
	s.pendingCmds = nil
	s.cmdMu.Unlock()
	for _, ch := range pending {
		close(ch)
	}
}

func (s *piSession) readStderrLoop() {
	defer func() { _ = s.stderr.Close() }()
	buf := make([]byte, 4096)
	for {
		n, err := s.stderr.Read(buf)
		if n > 0 {
			_, _ = s.stderrTail.Write(buf[:n])
		}
		if err != nil {
			return
		}
	}
}

// readStdoutLoop reads arbitrarily long LF-delimited JSONL records using
// bufio.NewReaderSize + ReadBytes('\n') (never bufio.Scanner) so large tool
// outputs (> 256 KiB) are never truncated.
func (s *piSession) readStdoutLoop() {
	defer func() { _ = s.stdout.Close() }()
	reader := bufio.NewReaderSize(s.stdout, piStdoutReaderBufSize)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			s.handleStdoutLine(line)
		}
		if err != nil {
			return
		}
	}
}

func (s *piSession) handleStdoutLine(raw []byte) {
	// Strip trailing LF and optional CR per Pi JSONL framing spec.
	line := bytes.TrimSuffix(raw, []byte{'\n'})
	line = bytes.TrimSuffix(line, []byte{'\r'})
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return
	}
	// Safely ignore non-JSON diagnostic prefix lines (e.g. extension startup logs).
	if trimmed[0] != '{' {
		return
	}

	var env piEventEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		return
	}

	switch env.Type {
	case "response":
		s.handleResponse(env)
	case "session":
		if env.ID != "" {
			s.setExternalSessionID(env.ID)
		}
	case "agent_start":
		s.stateMu.Lock()
		if s.agentEndTimer != nil {
			s.agentEndTimer.Stop()
			s.agentEndTimer = nil
		}
		s.stateMu.Unlock()
	case "message_update":
		s.handleMessageUpdate(env)
	case "message_end":
		s.handleMessageEnd(env)
	case "tool_execution_start":
		s.handleToolExecutionStart(env)
	case "tool_execution_update":
		s.handleToolExecutionUpdate(env)
	case "tool_execution_end":
		s.handleToolExecutionEnd(env)
	case "bash_execution_update":
		if env.Delta != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:        contracts.CanonicalEventToolCallDelta,
				TurnID:      s.currentTurnID(),
				ToolCallID:  env.ID,
				ToolName:    "bash",
				OutputDelta: env.Delta,
			})
		}
	case "extension_ui_request":
		s.handleExtensionUIRequest(env)
	case "extension_error":
		msg := env.Error
		if env.ExtensionPath != "" {
			msg = fmt.Sprintf("%s (%s): %s", env.ExtensionPath, env.Event, env.Error)
		}
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "error",
			NoticeCode:    "pi_extension_error",
			NoticeMessage: msg,
		})
	case "compaction_start":
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "info",
			NoticeCode:    "pi_compaction_start",
			NoticeMessage: fmt.Sprintf("compaction started (%s)", env.Reason),
		})
	case "compaction_end":
		if env.ErrorMessage != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventSystemNotice,
				TurnID:        s.currentTurnID(),
				NoticeLevel:   "warning",
				NoticeCode:    "pi_compaction_failed",
				NoticeMessage: env.ErrorMessage,
			})
		}
	case "auto_retry_start":
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "warning",
			NoticeCode:    "pi_auto_retry",
			NoticeMessage: env.ErrorMessage,
		})
	case "auto_retry_end":
		if !env.Success && env.FinalError != "" {
			s.stateMu.Lock()
			s.lastError = env.FinalError
			s.stateMu.Unlock()
		}
	case "turn_end":
		s.flushPendingMessageUsage()
	case "agent_end":
		s.handleAgentEnd(env)
	case "agent_settled":
		s.handleAgentSettled(env)
	}
}

func (s *piSession) handleResponse(env piEventEnvelope) {
	resp := piRPCResponse{
		ID:      env.ID,
		Type:    env.Type,
		Command: env.Command,
		Success: env.Success,
		Error:   env.Error,
		Data:    env.Data,
	}

	if resp.Success && (resp.Command == "get_state" || resp.Command == "get_session_stats") {
		s.applyStateResponse(resp.Data)
	}

	if resp.ID != "" {
		s.cmdMu.Lock()
		ch, ok := s.pendingCmds[resp.ID]
		if ok {
			delete(s.pendingCmds, resp.ID)
		}
		s.cmdMu.Unlock()
		if ok {
			ch <- resp
			close(ch)
			return
		}
	}

	if !resp.Success {
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   "error",
			NoticeCode:    "pi_rpc_error",
			NoticeMessage: fmt.Sprintf("pi command %q failed: %s", resp.Command, resp.Error),
		})
	}
}

func (s *piSession) applyStateResponse(data json.RawMessage) {
	if len(data) == 0 {
		return
	}
	var st struct {
		SessionID   string `json:"sessionId"`
		SessionFile string `json:"sessionFile"`
		Model       *struct {
			Provider string `json:"provider"`
			ID       string `json:"id"`
		} `json:"model"`
	}
	if err := json.Unmarshal(data, &st); err != nil {
		return
	}
	extID := strings.TrimSpace(st.SessionID)
	if extID == "" {
		extID = strings.TrimSpace(st.SessionFile)
	}
	s.stateMu.Lock()
	if extID != "" {
		s.externalSessionID = extID
	}
	if st.Model != nil {
		if st.Model.Provider != "" {
			s.modelProvider = st.Model.Provider
		}
		if st.Model.ID != "" {
			s.modelID = st.Model.ID
		}
	}
	s.stateMu.Unlock()
}

func (s *piSession) setExternalSessionID(id string) {
	s.stateMu.Lock()
	s.externalSessionID = id
	s.stateMu.Unlock()
}

func (s *piSession) handleMessageUpdate(env piEventEnvelope) {
	if !env.Usage.isZero() {
		u := env.Usage.toContracts()
		s.stateMu.Lock()
		s.pendingMsgUsage = &u
		s.stateMu.Unlock()
	}

	ev := env.AssistantMessageEvent
	if ev == nil {
		return
	}
	turnID := s.currentTurnID()

	switch ev.Type {
	case "text_delta":
		if ev.Delta != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:      contracts.CanonicalEventTextDelta,
				TurnID:    turnID,
				ItemID:    "text-" + strconv.Itoa(ev.ContentIndex),
				TextDelta: ev.Delta,
			})
		}
	case "thinking_delta":
		if ev.Delta != "" {
			s.emit(contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventThinkingDelta,
				TurnID:        turnID,
				ItemID:        "thinking-" + strconv.Itoa(ev.ContentIndex),
				ThinkingDelta: ev.Delta,
			})
		}
	case "error":
		errMsg := extractPiErrorMessage(ev.Error)
		if errMsg == "" {
			errMsg = ev.Reason
		}
		s.stateMu.Lock()
		if ev.Reason == "aborted" {
			s.sawAborted = true
		} else if errMsg != "" {
			s.lastError = errMsg
		}
		s.stateMu.Unlock()
	}
}

func (s *piSession) handleMessageEnd(env piEventEnvelope) {
	if len(env.Message) == 0 {
		return
	}
	var msg piMessagePayload
	if err := json.Unmarshal(env.Message, &msg); err != nil {
		return
	}
	if msg.Role != "assistant" {
		return
	}

	var finalUsage *contracts.UsageTotals
	if !msg.Usage.isZero() {
		u := msg.Usage.toContracts()
		finalUsage = &u
	}

	s.stateMu.Lock()
	if finalUsage == nil && s.pendingMsgUsage != nil {
		u := *s.pendingMsgUsage
		finalUsage = &u
	}
	s.pendingMsgUsage = nil
	if finalUsage != nil {
		s.turnUsage.InputTokens += finalUsage.InputTokens
		s.turnUsage.OutputTokens += finalUsage.OutputTokens
		s.turnUsage.CacheReadTokens += finalUsage.CacheReadTokens
		s.turnUsage.CacheWriteTokens += finalUsage.CacheWriteTokens
		s.turnUsage.CostUSD += finalUsage.CostUSD
		s.hasTurnUsage = true
	}
	if msg.StopReason == "aborted" {
		s.sawAborted = true
	} else if msg.StopReason == "error" && msg.ErrorMessage != "" {
		s.lastError = msg.ErrorMessage
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	if finalUsage != nil {
		s.emit(contracts.CanonicalEvent{
			Kind:   contracts.CanonicalEventUsageUpdated,
			TurnID: turnID,
			Usage:  finalUsage,
		})
	}
}

func (s *piSession) flushPendingMessageUsage() {
	s.stateMu.Lock()
	pending := s.pendingMsgUsage
	s.pendingMsgUsage = nil
	if pending != nil {
		s.turnUsage.InputTokens += pending.InputTokens
		s.turnUsage.OutputTokens += pending.OutputTokens
		s.turnUsage.CacheReadTokens += pending.CacheReadTokens
		s.turnUsage.CacheWriteTokens += pending.CacheWriteTokens
		s.turnUsage.CostUSD += pending.CostUSD
		s.hasTurnUsage = true
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	if pending != nil {
		s.emit(contracts.CanonicalEvent{
			Kind:   contracts.CanonicalEventUsageUpdated,
			TurnID: turnID,
			Usage:  pending,
		})
	}
}

func (s *piSession) handleToolExecutionStart(env piEventEnvelope) {
	inputJSON := "{}"
	if trimmed := bytes.TrimSpace(env.Args); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		inputJSON = string(trimmed)
	}
	s.stateMu.Lock()
	if env.ToolCallID != "" {
		s.toolStartTimes[env.ToolCallID] = time.Now()
		delete(s.toolPartialOutput, env.ToolCallID)
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		TurnID:     turnID,
		ToolCallID: env.ToolCallID,
		ToolName:   env.ToolName,
		InputJSON:  inputJSON,
	})
}

func (s *piSession) handleToolExecutionUpdate(env piEventEnvelope) {
	text := env.Delta
	if text == "" {
		text = extractPiToolText(env.PartialResult)
	}
	if text == "" {
		return
	}

	delta := text
	s.stateMu.Lock()
	if env.ToolCallID != "" && env.Delta == "" {
		prev := s.toolPartialOutput[env.ToolCallID]
		if prev != "" && strings.HasPrefix(text, prev) {
			delta = text[len(prev):]
		}
		s.toolPartialOutput[env.ToolCallID] = text
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	if delta == "" {
		return
	}
	s.emit(contracts.CanonicalEvent{
		Kind:        contracts.CanonicalEventToolCallDelta,
		TurnID:      turnID,
		ToolCallID:  env.ToolCallID,
		ToolName:    env.ToolName,
		OutputDelta: delta,
	})
}

func (s *piSession) handleToolExecutionEnd(env piEventEnvelope) {
	output := extractPiToolText(env.Result)
	durationMs := env.DurationMs

	s.stateMu.Lock()
	if env.ToolCallID != "" {
		if durationMs <= 0 {
			if start, ok := s.toolStartTimes[env.ToolCallID]; ok {
				durationMs = time.Since(start).Milliseconds()
			}
		}
		delete(s.toolStartTimes, env.ToolCallID)
		delete(s.toolPartialOutput, env.ToolCallID)
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		TurnID:     turnID,
		ToolCallID: env.ToolCallID,
		ToolName:   env.ToolName,
		Output:     output,
		IsError:    env.IsError,
		DurationMs: durationMs,
	})
}

func (s *piSession) handleExtensionUIRequest(env piEventEnvelope) {
	method := strings.TrimSpace(env.Method)
	switch method {
	case "confirm", "select", "input", "editor":
		reqID := strings.TrimSpace(env.ID)
		if reqID == "" {
			return
		}
		msgText := extractPiStringJSON(env.Message)
		inputPayload := map[string]any{
			"method": method,
		}
		if env.Title != "" {
			inputPayload["title"] = env.Title
		}
		if msgText != "" {
			inputPayload["message"] = msgText
		}
		if len(env.Options) > 0 {
			inputPayload["options"] = env.Options
		}
		if env.Placeholder != "" {
			inputPayload["placeholder"] = env.Placeholder
		}
		if env.Prefill != "" {
			inputPayload["prefill"] = env.Prefill
		}
		if env.Timeout > 0 {
			inputPayload["timeout"] = env.Timeout
		}
		rawInput, _ := json.Marshal(inputPayload)

		reason := env.Title
		if msgText != "" {
			if reason != "" {
				reason = reason + ": " + msgText
			} else {
				reason = msgText
			}
		}

		s.stateMu.Lock()
		s.pendingApprovals[reqID] = piPendingApproval{
			ID:      reqID,
			Method:  method,
			Options: append([]string(nil), env.Options...),
			Prefill: env.Prefill,
		}
		turnID := s.activeTurnID
		s.stateMu.Unlock()

		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventApprovalRequested,
			TurnID:          turnID,
			ApprovalID:      reqID,
			ToolCallID:      reqID,
			ToolName:        "pi_extension_ui:" + method,
			InputJSON:       string(rawInput),
			ApprovalReason:  reason,
			SupportsRewrite: false,
		})

	case "notify":
		level := strings.TrimSpace(env.NotifyType)
		if level == "" {
			level = "info"
		}
		s.emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventSystemNotice,
			TurnID:        s.currentTurnID(),
			NoticeLevel:   level,
			NoticeCode:    "pi_extension_notify",
			NoticeMessage: extractPiStringJSON(env.Message),
		})

	default:
		// Fire-and-forget TUI widget/status/title requests and unknown non-interactive
		// extension UI methods are safely ignored so headless RPC never stalls.
	}
}

func (s *piSession) handleAgentEnd(env piEventEnvelope) {
	s.flushPendingMessageUsage()
	if env.WillRetry {
		return
	}

	// Pi 1.7+ emits agent_settled immediately after agent_end when no further automatic
	// work remains. Arm a short fallback timer for older Pi releases that omit agent_settled.
	s.stateMu.Lock()
	turnID := s.activeTurnID
	if turnID == "" || s.turnSettled {
		s.stateMu.Unlock()
		return
	}
	if s.agentEndTimer != nil {
		s.agentEndTimer.Stop()
	}
	s.agentEndTimer = time.AfterFunc(piAgentEndFallbackDelay, func() {
		s.settleFromTrackedState(turnID, false)
	})
	s.stateMu.Unlock()
}

func (s *piSession) handleAgentSettled(env piEventEnvelope) {
	s.flushPendingMessageUsage()
	s.stateMu.Lock()
	if s.agentEndTimer != nil {
		s.agentEndTimer.Stop()
		s.agentEndTimer = nil
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	if turnID == "" {
		return
	}
	s.settleFromTrackedState(turnID, env.Aborted)
}

func (s *piSession) settleFromTrackedState(turnID string, aborted bool) {
	s.stateMu.Lock()
	if s.activeTurnID != turnID || s.turnSettled {
		s.stateMu.Unlock()
		return
	}
	isAborted := aborted || s.sawAborted || s.abortRequested
	errMsg := s.lastError
	s.stateMu.Unlock()

	status := corev1.TurnStatus_TURN_STATUS_COMPLETED
	if isAborted {
		status = corev1.TurnStatus_TURN_STATUS_ABORTED
		errMsg = ""
	} else if errMsg != "" {
		status = corev1.TurnStatus_TURN_STATUS_FAILED
	}
	s.settleTurn(turnID, status, errMsg)
}

func (s *piSession) settleTurn(turnID string, status corev1.TurnStatus, errMsg string) {
	s.stateMu.Lock()
	if s.turnSettled || (s.activeTurnID != "" && s.activeTurnID != turnID) {
		s.stateMu.Unlock()
		return
	}
	if s.agentEndTimer != nil {
		s.agentEndTimer.Stop()
		s.agentEndTimer = nil
	}
	s.turnSettled = true
	if turnID == "" {
		turnID = s.activeTurnID
	}
	s.activeTurnID = ""
	var usageCopy *contracts.UsageTotals
	if s.hasTurnUsage {
		u := s.turnUsage
		usageCopy = &u
	}
	s.stateMu.Unlock()

	s.emit(contracts.CanonicalEvent{
		Kind:         contracts.CanonicalEventTurnSettled,
		TurnID:       turnID,
		TurnStatus:   status,
		ErrorMessage: errMsg,
		Usage:        usageCopy,
	})
}

func (s *piSession) waitLoop(stdoutDone, stderrDone <-chan struct{}) {
	defer close(s.doneCh)

	<-stdoutDone
	<-stderrDone
	<-s.cmdWaitDone

	s.exitMu.Lock()
	exitErr := s.exitErr
	s.exitMu.Unlock()

	s.failAllPendingCommands()

	s.stateMu.Lock()
	closing := s.closing
	activeTurn := s.activeTurnID
	settled := s.turnSettled
	if s.agentEndTimer != nil {
		s.agentEndTimer.Stop()
		s.agentEndTimer = nil
	}
	s.stateMu.Unlock()

	if !closing && (exitErr != nil || (activeTurn != "" && !settled)) {
		tail := strings.TrimSpace(s.stderrTail.String())
		var msg string
		switch {
		case exitErr != nil && tail != "":
			msg = fmt.Sprintf("pi subprocess exited unexpectedly: %v; stderr: %s", exitErr, tail)
		case exitErr != nil:
			msg = fmt.Sprintf("pi subprocess exited unexpectedly: %v", exitErr)
		case tail != "":
			msg = fmt.Sprintf("pi subprocess terminated before turn settled; stderr: %s", tail)
		default:
			msg = "pi subprocess terminated before turn settled"
		}
		s.settleTurn(activeTurn, corev1.TurnStatus_TURN_STATUS_FAILED, msg)
	}

	s.closeEvents()
}

func (s *piSession) currentTurnID() string {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.activeTurnID
}

func (s *piSession) emit(ev contracts.CanonicalEvent) {
	if ev.TimestampUnixMs == 0 {
		ev.TimestampUnixMs = time.Now().UnixMilli()
	}
	if ev.ExternalSessionID == "" {
		ev.ExternalSessionID = s.ExternalSessionID()
	}

	s.eventsMu.RLock()
	if s.eventsClosed {
		s.eventsMu.RUnlock()
		return
	}
	select {
	case s.events <- ev:
	case <-s.stopEmitCh:
	}
	s.eventsMu.RUnlock()
}

func (s *piSession) closeEvents() {
	s.stopEmitOnce.Do(func() {
		close(s.stopEmitCh)
	})
	s.eventsMu.Lock()
	if !s.eventsClosed {
		s.eventsClosed = true
		close(s.events)
	}
	s.eventsMu.Unlock()
}

func extractPiStringJSON(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	return ""
}

func extractPiErrorMessage(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	var obj struct {
		ErrorMessage string `json:"errorMessage"`
		Message      string `json:"message"`
	}
	if err := json.Unmarshal(trimmed, &obj); err == nil {
		if obj.ErrorMessage != "" {
			return obj.ErrorMessage
		}
		if obj.Message != "" {
			return obj.Message
		}
	}
	return string(trimmed)
}

func extractPiToolText(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	var obj struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Text   string `json:"text"`
		Output string `json:"output"`
	}
	if err := json.Unmarshal(trimmed, &obj); err == nil {
		if len(obj.Content) > 0 {
			var b strings.Builder
			for _, part := range obj.Content {
				if part.Text != "" {
					b.WriteString(part.Text)
				}
			}
			if b.Len() > 0 {
				return b.String()
			}
		}
		if obj.Text != "" {
			return obj.Text
		}
		if obj.Output != "" {
			return obj.Output
		}
	}
	return string(trimmed)
}
