package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/ctxkey"
	"github.com/google/uuid"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/background"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/daemon"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/plugin"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/transport"
)

const (
	pluginKeyRuntimeCore       ctxkey.Key = "zephyr_runtime_core"
	pluginKeyEndpointPublisher ctxkey.Key = "zephyr_endpoint_publisher"
)

// RuntimeDeps provides dependency-injected subsystems for constructing a Runtime.
// All cross-module dependencies are strictly typed via internal/contracts interfaces.
type RuntimeDeps struct {
	Config        contracts.ConfigManager
	Store         contracts.Store
	Workspace     contracts.WorkspaceManager
	Harnesses     contracts.HarnessProvider
	Supervisor    *supervisor.ProcessSupervisor
	Background    *background.BackgroundManager
	DaemonEpoch   string
	DaemonVersion string

	HeartbeatInterval time.Duration
	SubscriberBufSize int

	// Ephemeral enables Electron sidecar isolation mode:
	// skips daemon.lock, skips endpoint.json, forces Direct TLS TCP and HubConnector off,
	// binds exclusively to SocketPath, and watches parent stdin/PID for automatic teardown.
	Ephemeral  bool
	SocketPath string

	// ParentWatchReader overrides os.Stdin as the parent-liveness pipe in --ephemeral mode.
	ParentWatchReader     io.Reader
	DisableParentPIDWatch bool

	// Optional service overrides (when nil, default adapters built on contracts are used).
	WorkspaceServer corev1.WorkspaceServiceServer
	ConfigServer    corev1.ConfigServiceServer
	PluginServer    corev1.PluginServiceServer
}

// Runtime orchestrates ZephyrDaemon over bamboo-base/application/v2.
type Runtime struct {
	deps        RuntimeDeps
	daemonEpoch string
	daemonID    string
	hostname    string
	socketPath  string

	app        *application.App
	supervisor *supervisor.ProcessSupervisor
	background *background.BackgroundManager
	noticeBus    *daemon.NoticeBus
	corePool     *daemon.DaemonCorePool
	pluginBroker *plugin.Broker

	mu         sync.RWMutex
	directAddr string
	hostLock   *HostLock
	readyCh    chan struct{}
	readyOnce  sync.Once
	stopGuard  chan struct{}
	guardOnce  sync.Once
}

// NewRuntime builds a ZephyrDaemon Runtime without performing network I/O or acquiring locks.
func NewRuntime(deps RuntimeDeps) (*Runtime, error) {
	if deps.Config == nil {
		return nil, fmt.Errorf("%w: ConfigManager is required", contracts.ErrConfigInvalid)
	}
	if deps.Ephemeral && deps.SocketPath == "" {
		return nil, fmt.Errorf("%w: --socket is required in --ephemeral mode", contracts.ErrInvalidArgument)
	}

	epoch := deps.DaemonEpoch
	if epoch == "" {
		epoch = "epoch_" + uuid.NewString()
	}
	hostname, _ := os.Hostname()
	daemonVersion := deps.DaemonVersion
	if daemonVersion == "" {
		daemonVersion = "0.1.0-dev"
	}
	deps.DaemonVersion = daemonVersion

	rt := &Runtime{
		deps:        deps,
		daemonEpoch: epoch,
		hostname:    hostname,
		readyCh:     make(chan struct{}),
		stopGuard:   make(chan struct{}),
	}
	return rt, nil
}

// DaemonEpoch returns this runtime's unique per-boot epoch identifier.
func (r *Runtime) DaemonEpoch() string {
	return r.daemonEpoch
}

// Ready returns a channel closed once listeners are bound (and endpoint.json published in persistent mode).
func (r *Runtime) Ready() <-chan struct{} {
	return r.readyCh
}

// SocketPath returns the bound local UDS path once started.
func (r *Runtime) SocketPath() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.socketPath
}

// DirectAddr returns the bound Direct TLS TCP address if enabled and listening.
func (r *Runtime) DirectAddr() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.directAddr
}

// CorePool returns the runtime's DaemonCorePool once initialized.
func (r *Runtime) CorePool() *daemon.DaemonCorePool {
	return r.corePool
}

// Background returns the runtime's BackgroundManager once initialized.
func (r *Runtime) Background() *background.BackgroundManager {
	return r.background
}

// Supervisor returns the runtime's ProcessSupervisor once initialized.
func (r *Runtime) Supervisor() *supervisor.ProcessSupervisor {
	return r.supervisor
}

// Shutdown triggers graceful application shutdown idempotently.
func (r *Runtime) Shutdown() error {
	r.guardOnce.Do(func() { close(r.stopGuard) })
	r.mu.RLock()
	a := r.app
	r.mu.RUnlock()
	if a == nil {
		return nil
	}
	if err := a.Shutdown(); err != nil {
		return err
	}
	return nil
}

// Run executes the full lifecycle of ZephyrDaemon (lock -> app.Run -> cleanup)
// and blocks until ctx is canceled, Shutdown is called, or an OS signal arrives.
func (r *Runtime) Run(ctx context.Context) error {
	paths := r.deps.Config.Paths()

	// 1. Host lock & identity resolution.
	// --ephemeral mode STRICTLY skips daemon.lock and endpoint.json.
	if !r.deps.Ephemeral {
		lock, err := AcquireHostLock(paths.LockFile)
		if err != nil {
			return err
		}
		r.mu.Lock()
		r.hostLock = lock
		r.mu.Unlock()
		defer func() {
			r.mu.Lock()
			hl := r.hostLock
			r.hostLock = nil
			r.mu.Unlock()
			if hl != nil {
				_ = hl.Release()
			}
		}()
	}

	ident, err := r.deps.Config.Identity(ctx)
	if err != nil {
		return fmt.Errorf("app: load host identity: %w", err)
	}
	if ident != nil {
		r.daemonID = ident.DaemonID
		if ident.Hostname != "" {
			r.hostname = ident.Hostname
		}
	}

	settings, err := r.deps.Config.Settings(ctx)
	if err != nil {
		return fmt.Errorf("app: load settings: %w", err)
	}

	// Determine target UDS socket path.
	sockPath := r.deps.SocketPath
	if !r.deps.Ephemeral {
		if sockPath == "" && settings != nil && settings.SocketPath != "" {
			sockPath = settings.SocketPath
		}
		if sockPath == "" {
			sockPath = paths.DefaultSocketPath
		}
	}
	if err := transport.ValidateUnixSocketPath(sockPath); err != nil {
		return err
	}
	r.mu.Lock()
	r.socketPath = sockPath
	r.mu.Unlock()

	// 2. Construct core runtime subsystems.
	stateDir := paths.StateDir
	if r.deps.Ephemeral {
		// Ephemeral sidecar keeps process state isolated and does not rewrite persistent stateDir.
		stateDir = ""
	}
	sup := r.deps.Supervisor
	if sup == nil {
		sup, err = supervisor.NewProcessSupervisor(stateDir, r.daemonEpoch)
		if err != nil {
			return err
		}
	}
	r.supervisor = sup

	r.noticeBus = daemon.NewNoticeBus(r.daemonEpoch, r.deps.HeartbeatInterval)

	bg := r.deps.Background
	if bg == nil {
		bg = background.NewBackgroundManager(background.ManagerConfig{
			Supervisor:        sup,
			Workspace:         r.deps.Workspace,
			NoticePublisher:   r.noticeBus,
			DaemonEpoch:       r.daemonEpoch,
			HeartbeatInterval: r.deps.HeartbeatInterval,
		})
	}
	r.background = bg

	r.corePool = daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:             r.deps.Store,
		Config:            r.deps.Config,
		Workspace:         r.deps.Workspace,
		Harnesses:         r.deps.Harnesses,
		Background:        bg,
		NoticeBus:         r.noticeBus,
		DaemonEpoch:       r.daemonEpoch,
		HeartbeatInterval: r.deps.HeartbeatInterval,
		SubscriberBufSize: r.deps.SubscriberBufSize,
	})

	wsServer := r.deps.WorkspaceServer
	if wsServer == nil {
		wsServer = daemon.NewWorkspaceServer(r.deps.Workspace, r.corePool)
	}
	cfgServer := r.deps.ConfigServer
	if cfgServer == nil {
		cfgServer = daemon.NewConfigServer(r.deps.Config, r.deps.Store)
	}
	pluginServer := r.deps.PluginServer
	if pluginServer == nil {
		broker := plugin.NewBroker(plugin.BrokerConfig{
			ConfigManager: r.deps.Config,
			Store:         r.deps.Store,
			Notices:       r.noticeBus,
			PromptSink:    r.corePool,
			SocketDir:     paths.StateDir,
			HostVersion:   r.deps.DaemonVersion,
		})
		r.pluginBroker = broker
		r.corePool.SetPluginRuntime(broker)
		previewSvc := preview.NewService(preview.WithPluginResolver(broker))
		pluginServer = daemon.NewPluginServerWithRuntime(previewSvc, broker)
	}

	svcs := transport.Services{
		Node: daemon.NewNodeServer(daemon.NodeServerConfig{
			Config:        r.deps.Config,
			Harnesses:     r.deps.Harnesses,
			DaemonID:      r.daemonID,
			DaemonEpoch:   r.daemonEpoch,
			Hostname:      r.hostname,
			DaemonVersion: r.deps.DaemonVersion,
			Ephemeral:     r.deps.Ephemeral,
		}),
		Notice:     daemon.NewNoticeServer(r.noticeBus),
		Session:    daemon.NewSessionServer(r.corePool),
		Background: r.background,
		Workspace:  wsServer,
		Config:     cfgServer,
		Plugin:     pluginServer,
	}

	// 3. Assemble bamboo-base/application/v2 graph.
	baseApp := application.New(
		application.WithStartTimeout(15*time.Second),
		application.WithGraceTimeout(5*time.Second),
		application.WithCleanupTimeout(5*time.Second),
		application.WithShutdownTimeout(15*time.Second),
	)
	r.mu.Lock()
	r.app = baseApp
	r.mu.Unlock()

	if err := baseApp.RegisterTool(application.PluginInfo{
		Key:  pluginKeyRuntimeCore,
		Name: "ZephyrRuntimeCore",
	}, func() application.Plugin {
		return &runtimeCoreTool{rt: r}
	}); err != nil {
		return err
	}

	udsInfo, udsFactory := transport.NewUDSPlugin(transport.UDSPluginConfig{
		Key:              transport.PluginKeyUDS,
		SocketPath:       sockPath,
		UnlinkOwnOnClose: r.deps.Ephemeral, // Persistent sockets obey Orca never-unlink-public invariant; ephemeral cleans its private tmp socket if still owned.
		Services:         svcs,
		Requires:         []ctxkey.Key{pluginKeyRuntimeCore},
	})
	if err := baseApp.RegisterWorker(udsInfo, udsFactory); err != nil {
		return err
	}

	publisherRequires := []ctxkey.Key{transport.PluginKeyUDS}

	// Direct TLS TCP listener: strictly disabled in --ephemeral mode!
	if !r.deps.Ephemeral && settings != nil && settings.Direct != nil && settings.Direct.Enabled && settings.Direct.ListenAddr != "" {
		tlsInfo, tlsFactory := transport.NewDirectTLSPlugin(transport.DirectTLSPluginConfig{
			Key:        transport.PluginKeyDirectTLS,
			ListenAddr: settings.Direct.ListenAddr,
			TLSBundle: func(c context.Context) (*contracts.DirectTLSBundle, error) {
				return r.deps.Config.DirectTLSConfig(c)
			},
			TokenProvider: func(c context.Context) (string, error) {
				authCfg, authErr := r.deps.Config.Auth(c)
				if authErr != nil {
					return "", authErr
				}
				if authCfg == nil || authCfg.Direct == nil {
					return "", nil
				}
				return authCfg.Direct.BearerToken, nil
			},
			Services: svcs,
			Requires: []ctxkey.Key{pluginKeyRuntimeCore},
			OnListen: func(addr net.Addr) {
				r.mu.Lock()
				r.directAddr = addr.String()
				r.mu.Unlock()
			},
		})
		if err := baseApp.RegisterWorker(tlsInfo, tlsFactory); err != nil {
			return err
		}
		publisherRequires = append(publisherRequires, transport.PluginKeyDirectTLS)
	}

	if err := baseApp.RegisterTool(application.PluginInfo{
		Key:      pluginKeyEndpointPublisher,
		Name:     "ZephyrEndpointPublisher",
		Requires: publisherRequires,
	}, func() application.Plugin {
		return &endpointPublisherTool{
			rt:           r,
			endpointPath: paths.EndpointFile,
		}
	}); err != nil {
		return err
	}

	// 4. Hook external context cancellation and --ephemeral parent-exit guard.
	stopCtxWatch := make(chan struct{})
	defer close(stopCtxWatch)
	if ctx != nil {
		go func() {
			select {
			case <-ctx.Done():
				_ = r.Shutdown()
			case <-stopCtxWatch:
			}
		}()
	}

	if r.deps.Ephemeral {
		go r.watchEphemeralParent()
	}

	runErr := baseApp.Run()
	r.guardOnce.Do(func() { close(r.stopGuard) })
	if runErr != nil {
		return runErr
	}
	return nil
}

func (r *Runtime) watchEphemeralParent() {
	reader := r.deps.ParentWatchReader
	if reader == nil {
		reader = os.Stdin
	}

	eofCh := make(chan struct{})
	if reader != nil {
		go func() {
			defer close(eofCh)
			buf := make([]byte, 64)
			for {
				_, err := reader.Read(buf)
				if err != nil {
					return
				}
			}
		}()
	}

	initialPPID := os.Getppid()
	var ticker *time.Ticker
	var tickCh <-chan time.Time
	if !r.deps.DisableParentPIDWatch {
		ticker = time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		tickCh = ticker.C
	}

	for {
		select {
		case <-r.stopGuard:
			return
		case <-eofCh:
			_ = r.Shutdown()
			return
		case <-tickCh:
			cur := os.Getppid()
			if cur == 1 || cur != initialPPID {
				_ = r.Shutdown()
				return
			}
		}
	}
}

type runtimeCoreTool struct {
	rt *Runtime
}

func (t *runtimeCoreTool) Start(_ context.Context) *apperr.Error {
	return nil
}

func (t *runtimeCoreTool) Stop(ctx context.Context) *apperr.Error {
	var errs []error
	if t.rt.pluginBroker != nil {
		if err := t.rt.pluginBroker.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if t.rt.corePool != nil {
		if err := t.rt.corePool.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if t.rt.supervisor != nil {
		if err := t.rt.supervisor.KillAll(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return apperr.From(apperr.FrameworkInternalError, "runtime core shutdown failed", errors.Join(errs...))
	}
	return nil
}

type endpointPublisherTool struct {
	rt           *Runtime
	endpointPath string
}

func (t *endpointPublisherTool) Start(ctx context.Context) *apperr.Error {
	if !t.rt.deps.Ephemeral {
		rec := contracts.EndpointRecord{
			SchemaVersion: 1,
			DaemonID:      t.rt.daemonID,
			DaemonEpoch:   t.rt.daemonEpoch,
			PID:           os.Getpid(),
			Transport:     "unix",
			Address:       t.rt.SocketPath(),
			StartedUnixMs: time.Now().UnixMilli(),
		}
		if err := WriteEndpointAtomic(t.endpointPath, rec); err != nil {
			return apperr.From(apperr.FrameworkInternalError, "publish endpoint.json failed", err)
		}
		if t.rt.supervisor != nil {
			_, _ = t.rt.supervisor.ReapOrphans(ctx, t.rt.daemonEpoch)
		}
	}
	t.rt.readyOnce.Do(func() { close(t.rt.readyCh) })
	return nil
}

func (t *endpointPublisherTool) Stop(_ context.Context) *apperr.Error {
	if !t.rt.deps.Ephemeral {
		if err := RemoveEndpointIfEpoch(t.endpointPath, t.rt.daemonEpoch); err != nil {
			return apperr.From(apperr.FrameworkInternalError, "cleanup endpoint.json failed", err)
		}
	}
	return nil
}
