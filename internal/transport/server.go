package transport

import (
	"context"
	"net"
	"time"

	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/ctxkey"
	xGrpc "github.com/bamboo-services/bamboo-base-go/plugins/grpc/v2"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

const (
	// PluginKeyUDS is the bamboo-base application plugin key for the local UDS gRPC server.
	PluginKeyUDS ctxkey.Key = "zephyr_grpc_uds"
	// PluginKeyDirectTLS is the bamboo-base application plugin key for the optional Direct TLS TCP gRPC server.
	PluginKeyDirectTLS ctxkey.Key = "zephyr_grpc_direct_tls"

	defaultMaxRecvMsgBytes = 16 * 1024 * 1024
	defaultMaxSendMsgBytes = 16 * 1024 * 1024
)

// Services bundles the zephyr.core.v1 gRPC service implementations registered
// identically across local UDS and optional Direct TLS TCP listeners.
type Services struct {
	Node       corev1.NodeServiceServer
	Notice     corev1.NoticeServiceServer
	Session    corev1.SessionServiceServer
	Background corev1.BackgroundServiceServer
	Workspace  corev1.WorkspaceServiceServer
	Config     corev1.ConfigServiceServer
	Plugin     corev1.PluginServiceServer
}

// RegisterAllServices binds all non-nil zephyr.core.v1 service implementations onto s.
func RegisterAllServices(s *grpc.Server, svcs Services) {
	if svcs.Node != nil {
		corev1.RegisterNodeServiceServer(s, svcs.Node)
	}
	if svcs.Notice != nil {
		corev1.RegisterNoticeServiceServer(s, svcs.Notice)
	}
	if svcs.Session != nil {
		corev1.RegisterSessionServiceServer(s, svcs.Session)
	}
	if svcs.Background != nil {
		corev1.RegisterBackgroundServiceServer(s, svcs.Background)
	}
	if svcs.Workspace != nil {
		corev1.RegisterWorkspaceServiceServer(s, svcs.Workspace)
	}
	if svcs.Config != nil {
		corev1.RegisterConfigServiceServer(s, svcs.Config)
	}
	if svcs.Plugin != nil {
		corev1.RegisterPluginServiceServer(s, svcs.Plugin)
	}
}

// DefaultServerOptions returns ZephyrDaemon's standard gRPC server options,
// including keepalive EnforcementPolicy{MinTime: 10s, PermitWithoutStream: true}
// to prevent ENHANCE_YOUR_CALM disconnects across reconnects and NAT/frp hops.
func DefaultServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.MaxRecvMsgSize(defaultMaxRecvMsgBytes),
		grpc.MaxSendMsgSize(defaultMaxSendMsgBytes),
	}
}

// UDSPluginConfig configures the bamboo-base xGrpc Worker bound to an atomic UDS listener.
type UDSPluginConfig struct {
	Key              ctxkey.Key
	SocketPath       string
	UnlinkOwnOnClose bool
	Services         Services
	Requires         []ctxkey.Key
	OnListen         func(addr net.Addr)
}

// NewUDSPlugin builds a bamboo-base xGrpc Worker plugin serving zephyr.core.v1 over local UDS.
func NewUDSPlugin(cfg UDSPluginConfig) (application.PluginInfo, func() application.RunnablePlugin) {
	key := cfg.Key
	if !key.IsValid() {
		key = PluginKeyUDS
	}
	opts := []xGrpc.Option{
		xGrpc.WithKey(key),
		xGrpc.WithName("ZephyrGRPC_UDS"),
		xGrpc.WithReflection(false),
		xGrpc.WithServerOptions(DefaultServerOptions()...),
		xGrpc.WithListenerFactory(func(_ context.Context) (net.Listener, error) {
			ln, err := ListenAtomicUDS(cfg.SocketPath, UDSListenOptions{
				UnlinkOwnOnClose: cfg.UnlinkOwnOnClose,
			})
			if err != nil {
				return nil, err
			}
			if cfg.OnListen != nil {
				cfg.OnListen(ln.Addr())
			}
			return ln, nil
		}),
		xGrpc.WithService(func(_ context.Context, s *grpc.Server) {
			RegisterAllServices(s, cfg.Services)
		}),
	}
	if len(cfg.Requires) > 0 {
		opts = append(opts, xGrpc.WithRequires(cfg.Requires...))
	}
	return xGrpc.New(opts...)
}

// DirectTLSPluginConfig configures the bamboo-base xGrpc Worker bound to mandatory TLS 1.3 TCP
// with constant-time Bearer token authentication.
type DirectTLSPluginConfig struct {
	Key           ctxkey.Key
	ListenAddr    string
	TLSBundle     func(ctx context.Context) (*contracts.DirectTLSBundle, error)
	TokenProvider TokenProvider
	Services      Services
	Requires      []ctxkey.Key
	OnListen      func(addr net.Addr)
}

// NewDirectTLSPlugin builds a bamboo-base xGrpc Worker plugin serving zephyr.core.v1 over
// mandatory TLS 1.3 TCP protected by BearerUnaryInterceptor & BearerStreamInterceptor.
func NewDirectTLSPlugin(cfg DirectTLSPluginConfig) (application.PluginInfo, func() application.RunnablePlugin) {
	key := cfg.Key
	if !key.IsValid() {
		key = PluginKeyDirectTLS
	}
	opts := []xGrpc.Option{
		xGrpc.WithKey(key),
		xGrpc.WithName("ZephyrGRPC_DirectTLS"),
		xGrpc.WithReflection(false),
		xGrpc.WithServerOptions(DefaultServerOptions()...),
		xGrpc.WithUnaryInterceptors(BearerUnaryInterceptor(cfg.TokenProvider)),
		xGrpc.WithStreamInterceptors(BearerStreamInterceptor(cfg.TokenProvider)),
		xGrpc.WithListenerFactory(func(ctx context.Context) (net.Listener, error) {
			var bundle *contracts.DirectTLSBundle
			if cfg.TLSBundle != nil {
				var err error
				bundle, err = cfg.TLSBundle(ctx)
				if err != nil {
					return nil, err
				}
			}
			ln, err := ListenDirectTLS(ctx, cfg.ListenAddr, bundle)
			if err != nil {
				return nil, err
			}
			if cfg.OnListen != nil {
				cfg.OnListen(ln.Addr())
			}
			return ln, nil
		}),
		xGrpc.WithService(func(_ context.Context, s *grpc.Server) {
			RegisterAllServices(s, cfg.Services)
		}),
	}
	if len(cfg.Requires) > 0 {
		opts = append(opts, xGrpc.WithRequires(cfg.Requires...))
	}
	return xGrpc.New(opts...)
}
