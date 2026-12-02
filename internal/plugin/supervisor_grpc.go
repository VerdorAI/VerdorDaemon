package plugin

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	defaultGrpcHandshakeTimeout = 10 * time.Second
	defaultGrpcIdleTimeout      = 10 * time.Minute
	defaultCrashWindow          = 60 * time.Second
	defaultCrashTripThreshold   = 3
)

// GrpcSupervisorConfig tunes timeouts and circuit-breaker behavior (overridable in tests).
type GrpcSupervisorConfig struct {
	HostVersion        string
	SocketDir          string
	HandshakeTimeout   time.Duration
	IdleTimeout        time.Duration
	CrashWindow        time.Duration
	CrashTripThreshold int
	OnCircuitTrip      func(pluginID, workspaceRoot, reason string)
}

type managedGrpcProcess struct {
	mu sync.Mutex

	key           string
	pluginID      string
	workspaceRoot string
	manifest      *Manifest
	entrypoint    string
	dataDir       string
	auth          *PluginSessionAuth

	cmd          *exec.Cmd
	conn         *grpc.ClientConn
	client       pluginv1.VerdorPluginServiceClient
	token        string
	handshake    *pluginv1.HandshakeResponse
	lastUsed     time.Time
	running      bool
	exitedCh     chan struct{}
	stopping     bool
	crashTimes   []time.Time
	tripped      bool
	trippedCause string
}

// GrpcSupervisor manages on-demand go-grpc-plugins subprocesses over local UDS/TCP,
// enforcing handshake negotiation, idle reclamation, and 3-in-60s crash circuit breaking.
type GrpcSupervisor struct {
	cfg      GrpcSupervisorConfig
	callback *HostCallbackHub

	mu    sync.Mutex
	procs map[string]*managedGrpcProcess

	stopReaper chan struct{}
	stopOnce   sync.Once
}

// NewGrpcSupervisor constructs a GrpcSupervisor and launches its background idle reaper.
func NewGrpcSupervisor(callback *HostCallbackHub, cfg GrpcSupervisorConfig) *GrpcSupervisor {
	if cfg.HostVersion == "" {
		cfg.HostVersion = "0.1.0-dev"
	}
	if cfg.HandshakeTimeout <= 0 {
		cfg.HandshakeTimeout = defaultGrpcHandshakeTimeout
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = defaultGrpcIdleTimeout
	}
	if cfg.CrashWindow <= 0 {
		cfg.CrashWindow = defaultCrashWindow
	}
	if cfg.CrashTripThreshold <= 0 {
		cfg.CrashTripThreshold = defaultCrashTripThreshold
	}
	if cfg.SocketDir == "" {
		cfg.SocketDir = os.TempDir()
	}

	s := &GrpcSupervisor{
		cfg:        cfg,
		callback:   callback,
		procs:      make(map[string]*managedGrpcProcess),
		stopReaper: make(chan struct{}),
	}
	go s.reapIdleLoop()
	return s
}

func procKey(workspaceRoot, pluginID string) string {
	return strings.TrimSpace(workspaceRoot) + "\x00" + strings.TrimSpace(pluginID)
}

// IsTripped reports whether the plugin has tripped the crash circuit breaker.
func (s *GrpcSupervisor) IsTripped(workspaceRoot, pluginID string) (bool, string) {
	s.mu.Lock()
	p := s.procs[procKey(workspaceRoot, pluginID)]
	s.mu.Unlock()
	if p == nil {
		return false, ""
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tripped, p.trippedCause
}

// ResetCircuit clears a tripped circuit breaker (e.g. when user manually re-enables the plugin).
func (s *GrpcSupervisor) ResetCircuit(workspaceRoot, pluginID string) {
	s.mu.Lock()
	p := s.procs[procKey(workspaceRoot, pluginID)]
	s.mu.Unlock()
	if p == nil {
		return
	}
	p.mu.Lock()
	p.tripped = false
	p.trippedCause = ""
	p.crashTimes = nil
	p.mu.Unlock()
}

// EnsureClient returns a connected VerdorPluginServiceClient, launching and handshaking
// the subprocess on demand if not already running.
func (s *GrpcSupervisor) EnsureClient(
	ctx context.Context,
	auth *PluginSessionAuth,
	entrypoint string,
) (pluginv1.VerdorPluginServiceClient, *pluginv1.HandshakeResponse, error) {
	if auth == nil || auth.Manifest == nil {
		return nil, nil, errors.New("grpc plugin auth is nil")
	}
	key := procKey(auth.WorkspaceRoot, auth.PluginID)

	s.mu.Lock()
	p, exists := s.procs[key]
	if !exists {
		p = &managedGrpcProcess{
			key:           key,
			pluginID:      auth.PluginID,
			workspaceRoot: auth.WorkspaceRoot,
		}
		s.procs[key] = p
	}
	s.mu.Unlock()

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.tripped {
		return nil, nil, fmt.Errorf("plugin %q disabled by crash circuit breaker: %s", auth.PluginID, p.trippedCause)
	}

	if p.running && p.client != nil && p.entrypoint == entrypoint {
		p.lastUsed = time.Now()
		return p.client, p.handshake, nil
	}

	if err := s.startLocked(ctx, p, auth, entrypoint); err != nil {
		return nil, nil, err
	}
	return p.client, p.handshake, nil
}

func (s *GrpcSupervisor) startLocked(
	ctx context.Context,
	p *managedGrpcProcess,
	auth *PluginSessionAuth,
	entrypoint string,
) error {
	s.stopProcessLocked(p)

	if err := os.MkdirAll(auth.DataDir, 0o700); err != nil {
		return fmt.Errorf("create plugin data dir: %w", err)
	}
	if err := os.MkdirAll(s.cfg.SocketDir, 0o700); err != nil {
		return fmt.Errorf("create plugin socket dir: %w", err)
	}

	var (
		callbackEndpoint string
		token            string
		err              error
	)
	if s.callback != nil {
		callbackEndpoint = s.callback.Endpoint()
		if callbackEndpoint == "" {
			callbackEndpoint, err = s.callback.Start(s.cfg.SocketDir)
			if err != nil {
				return fmt.Errorf("start host callback hub: %w", err)
			}
		}
		token, err = s.callback.IssueToken(auth)
		if err != nil {
			return fmt.Errorf("issue plugin callback token: %w", err)
		}
	}

	cmd := exec.Command(entrypoint)
	cmd.Dir = auth.DataDir
	cmd.Env = append(os.Environ(),
		fmt.Sprintf("%s=%s", pluginsdk.EnvMagicCookie, pluginsdk.DefaultMagicCookieValue),
		fmt.Sprintf("%s=%d", pluginsdk.EnvProtocolVersion, pluginsdk.ProtocolVersion),
		fmt.Sprintf("%s=%s", pluginsdk.EnvDataDir, auth.DataDir),
		fmt.Sprintf("%s=%s", pluginsdk.EnvSocketDir, s.cfg.SocketDir),
	)

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		s.revokeToken(token)
		return fmt.Errorf("stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		s.revokeToken(token)
		return fmt.Errorf("stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		s.revokeToken(token)
		return fmt.Errorf("start grpc plugin %q: %w", auth.PluginID, err)
	}

	// Drain stderr continuously so the child never blocks on pipe writes.
	go func() {
		_, _ = io.Copy(io.Discard, stderrPipe)
	}()

	lineCh := make(chan string, 1)
	errCh := make(chan error, 1)
	reader := bufio.NewReader(stdoutPipe)
	go func() {
		line, rerr := reader.ReadString('\n')
		if rerr != nil && strings.TrimSpace(line) == "" {
			errCh <- rerr
			return
		}
		lineCh <- strings.TrimSpace(line)
		// Continue draining remaining stdout lines into discard/log stream.
		_, _ = io.Copy(io.Discard, reader)
	}()

	hsCtx, cancel := context.WithTimeout(ctx, s.cfg.HandshakeTimeout)
	defer cancel()

	var hsLine string
	select {
	case hsLine = <-lineCh:
	case rerr := <-errCh:
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		s.recordCrashLocked(p, fmt.Sprintf("exited before handshake: %v", rerr))
		return fmt.Errorf("plugin %q exited before emitting handshake: %w", auth.PluginID, rerr)
	case <-hsCtx.Done():
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		s.recordCrashLocked(p, "handshake stdout timeout")
		return fmt.Errorf("plugin %q handshake timed out", auth.PluginID)
	}

	protoVer, transportKind, endpoint, err := pluginsdk.ParseHandshakeLine(hsLine)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		s.recordCrashLocked(p, err.Error())
		return err
	}
	if protoVer != pluginsdk.ProtocolVersion {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		return fmt.Errorf("plugin %q protocol version %d unsupported (expected %d)", auth.PluginID, protoVer, pluginsdk.ProtocolVersion)
	}

	conn, err := dialPluginEndpoint(transportKind, endpoint)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		s.recordCrashLocked(p, err.Error())
		return fmt.Errorf("dial plugin %q (%s %s): %w", auth.PluginID, transportKind, endpoint, err)
	}

	client := pluginv1.NewVerdorPluginServiceClient(conn)
	hsResp, err := client.Handshake(hsCtx, &pluginv1.HandshakeRequest{
		HostProtocolVersion:  pluginsdk.ProtocolVersion,
		HostVersion:          s.cfg.HostVersion,
		PluginId:             auth.PluginID,
		DataDir:              auth.DataDir,
		HostAbilities:        HostSupportedAbilities,
		HostCallbackEndpoint: callbackEndpoint,
		PluginToken:          token,
	})
	if err != nil {
		_ = conn.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		s.recordCrashLocked(p, err.Error())
		return fmt.Errorf("plugin %q Handshake RPC failed: %w", auth.PluginID, err)
	}
	if !hsResp.GetCompatible() {
		_ = conn.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		reason := hsResp.GetIncompatibilityReason()
		if reason == "" {
			reason = "incompatible protocol version; please upgrade plugin SDK or VerdorDaemon"
		}
		return errors.New(reason)
	}

	exitedCh := make(chan struct{})
	p.manifest = auth.Manifest
	p.entrypoint = entrypoint
	p.dataDir = auth.DataDir
	p.auth = auth
	p.cmd = cmd
	p.conn = conn
	p.client = client
	p.token = token
	p.handshake = hsResp
	p.lastUsed = time.Now()
	p.running = true
	p.stopping = false
	p.exitedCh = exitedCh

	go s.watchExit(p, cmd, exitedCh)
	return nil
}

func (s *GrpcSupervisor) watchExit(p *managedGrpcProcess, cmd *exec.Cmd, exitedCh chan struct{}) {
	err := cmd.Wait()
	close(exitedCh)

	var (
		trippedNow bool
		cause      string
		pluginID   string
		wsRoot     string
	)

	p.mu.Lock()
	// Ignore if superseded by a newer process instance.
	if p.cmd == cmd {
		wasStopping := p.stopping
		p.running = false
		if p.conn != nil {
			_ = p.conn.Close()
			p.conn = nil
		}
		p.client = nil
		s.revokeToken(p.token)
		p.token = ""
		p.cmd = nil
		if !wasStopping {
			reason := "unexpected process exit"
			if err != nil {
				reason = fmt.Sprintf("unexpected exit: %v", err)
			}
			prevTripped := p.tripped
			s.recordCrashLocked(p, reason)
			if !prevTripped && p.tripped {
				trippedNow = true
				cause = p.trippedCause
				pluginID = p.pluginID
				wsRoot = p.workspaceRoot
			}
		}
	}
	p.mu.Unlock()

	if trippedNow && s.cfg.OnCircuitTrip != nil {
		s.cfg.OnCircuitTrip(pluginID, wsRoot, cause)
	}
}

func (s *GrpcSupervisor) recordCrashLocked(p *managedGrpcProcess, reason string) {
	now := time.Now()
	cutoff := now.Add(-s.cfg.CrashWindow)
	kept := p.crashTimes[:0]
	for _, ts := range p.crashTimes {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	kept = append(kept, now)
	p.crashTimes = kept
	if len(p.crashTimes) >= s.cfg.CrashTripThreshold {
		p.tripped = true
		p.trippedCause = fmt.Sprintf("%d crashes within %s (last: %s)", len(p.crashTimes), s.cfg.CrashWindow, reason)
	}
}

// StopPlugin gracefully terminates one plugin subprocess if running.
func (s *GrpcSupervisor) StopPlugin(workspaceRoot, pluginID string) {
	s.mu.Lock()
	p := s.procs[procKey(workspaceRoot, pluginID)]
	s.mu.Unlock()
	if p == nil {
		return
	}
	p.mu.Lock()
	s.stopProcessLocked(p)
	p.mu.Unlock()
}

// Close stops the idle reaper and gracefully terminates all running plugin subprocesses.
func (s *GrpcSupervisor) Close() error {
	s.stopOnce.Do(func() { close(s.stopReaper) })
	s.mu.Lock()
	all := make([]*managedGrpcProcess, 0, len(s.procs))
	for _, p := range s.procs {
		all = append(all, p)
	}
	s.mu.Unlock()

	for _, p := range all {
		p.mu.Lock()
		s.stopProcessLocked(p)
		p.mu.Unlock()
	}
	return nil
}

func (s *GrpcSupervisor) stopProcessLocked(p *managedGrpcProcess) {
	if !p.running || p.cmd == nil {
		if p.conn != nil {
			_ = p.conn.Close()
			p.conn = nil
		}
		if p.token != "" {
			s.revokeToken(p.token)
			p.token = ""
		}
		p.client = nil
		p.running = false
		return
	}

	p.stopping = true
	cmd := p.cmd
	exitedCh := p.exitedCh
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
	}
	s.revokeToken(p.token)
	p.token = ""
	p.client = nil
	p.running = false

	if cmd.Process != nil {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		// Release lock briefly while waiting for graceful exit so watchExit can complete.
		p.mu.Unlock()
		select {
		case <-exitedCh:
		case <-time.After(2 * time.Second):
			_ = cmd.Process.Kill()
			select {
			case <-exitedCh:
			case <-time.After(1 * time.Second):
			}
		}
		p.mu.Lock()
	}
}

func (s *GrpcSupervisor) reapIdleLoop() {
	interval := s.cfg.IdleTimeout / 4
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	if interval > 30*time.Second {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopReaper:
			return
		case <-ticker.C:
			s.reapIdleOnce()
		}
	}
}

func (s *GrpcSupervisor) reapIdleOnce() {
	s.mu.Lock()
	procs := make([]*managedGrpcProcess, 0, len(s.procs))
	for _, p := range s.procs {
		procs = append(procs, p)
	}
	s.mu.Unlock()

	now := time.Now()
	for _, p := range procs {
		p.mu.Lock()
		if p.running && p.manifest != nil && !p.manifest.Runtime.KeepAlive {
			if now.Sub(p.lastUsed) >= s.cfg.IdleTimeout {
				s.stopProcessLocked(p)
			}
		}
		p.mu.Unlock()
	}
}

func (s *GrpcSupervisor) revokeToken(tok string) {
	if s.callback != nil && tok != "" {
		s.callback.RevokeToken(tok)
	}
}

func dialPluginEndpoint(transportKind, endpoint string) (*grpc.ClientConn, error) {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(16*1024*1024),
			grpc.MaxCallSendMsgSize(16*1024*1024),
		),
	}
	var target string
	switch transportKind {
	case "unix":
		sock := strings.TrimPrefix(endpoint, "unix://")
		target = "passthrough:///unix"
		opts = append(opts, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "unix", sock)
		}))
	case "tcp":
		target = strings.TrimPrefix(endpoint, "tcp://")
	default:
		return nil, fmt.Errorf("unsupported grpc plugin transport %q", transportKind)
	}
	return grpc.NewClient(target, opts...)
}
