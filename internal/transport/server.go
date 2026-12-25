package transport

import (
	"context"
	"log/slog"
	"net"
	"runtime/debug"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/ctxkey"
	xGrpc "github.com/bamboo-services/bamboo-base-go/plugins/grpc/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出常量、配置与插件构造器
// ==============================

// bamboo-base 应用上下文中预置的传输插件注册键。
const (
	PluginKeyUDS       ctxkey.Key = "verdor_grpc_uds"        // 本地 UDS gRPC 服务端插件键
	PluginKeyDirectTLS ctxkey.Key = "verdor_grpc_direct_tls" // 可选 Direct TLS TCP gRPC 服务端插件键
	PluginKeyHubRelay  ctxkey.Key = "verdor_grpc_hub_relay"  // 可选 VerdorHub 零知识中继 gRPC 服务端插件键
)

// Services 汇总待同时注册到本地 UDS 与可选 Direct TLS TCP 监听器上的全套 verdor.core.v1 gRPC 服务实现。
type Services struct {
	Node       corev1.NodeServiceServer       // 节点握手、身份摘要与 Harness 探测服务
	Notice     corev1.NoticeServiceServer     // 守护进程系统通知订阅流服务
	Callback   corev1.CallbackServiceServer   // 守护进程纯内存瞬时回调长连接服务（BUG 0123）
	Session    corev1.SessionServiceServer    // 会话生命周期、实时事件与指令控制服务
	Background corev1.BackgroundServiceServer // 后台进程与终端任务管理服务
	Workspace  corev1.WorkspaceServiceServer  // 工作区校验、Git 状态、Worktree 与技能服务
	Config     corev1.ConfigServiceServer     // 本地配置读取、更新与诊断服务
	Plugin     corev1.PluginServiceServer     // 插件授权与扩展预览调用服务
	Project    corev1.ProjectServiceServer    // 项目库白名单、虚拟项目投影与动态挂载服务
	Usage      corev1.UsageServiceServer      // 已登录智能体实时订阅配额与本地用量台账服务
	Browser    corev1.BrowserServiceServer    // Browser Use 在线桌面端双向控制桥与状态查询服务（design/0061）
	Automation corev1.AutomationServiceServer // 持久化自动化计划管理、预览与立即触发服务（design/0065）
	Artifact   corev1.ArtifactServiceServer   // 产物子系统 CAS、版本、跨机分块同步与统一评论服务（design/0071）
}

// UDSPluginConfig 描述绑定到原子 UDS 监听器的 bamboo-base xGrpc Worker 插件配置。
type UDSPluginConfig struct {
	Key               ctxkey.Key                 // 可选自定义插件键；无效时默认使用 [PluginKeyUDS]
	SocketPath        string                     // 目标 Unix Domain Socket 绝对路径
	UnlinkOwnOnClose  bool                       // 关闭时是否在 inode 仍归属本监听器时删除套接字文件
	Services          Services                   // 待注册的公共 gRPC 服务实现集合
	LocalComputer     corev1.ComputerServiceServer // 仅限本机端点暴露的 ComputerService（严禁加入 Services/RegisterAllServices）
	LocalPeerVerifier      LocalPeerSessionVerifier      // 可选本机对端内核/图形会话校验器（默认 DefaultLocalPeerSessionVerifier）
	SettingsLocaleProvider rpcerr.SettingsLocaleProvider // 可选节点持久化默认语言提供器（design/0080）
	Requires               []ctxkey.Key                  // 前置依赖插件键列表
	OnListen          func(addr net.Addr)        // 监听器绑定成功后的可选回调，接收最终监听地址
}

// DirectTLSPluginConfig 描述绑定到强制 TLS 1.3 TCP 监听器的 bamboo-base xGrpc Worker 插件配置。
type DirectTLSPluginConfig struct {
	Key                    ctxkey.Key                                                    // 可选自定义插件键；无效时默认使用 [PluginKeyDirectTLS]
	ListenAddr             string                                                        // TCP 监听地址（host:port）
	TLSBundle              func(ctx context.Context) (*contracts.DirectTLSBundle, error) // 动态加载或生成 TLS 1.3 证书包的回调
	TokenProvider          TokenProvider                                                 // 存量静态 Bearer 鉴权令牌提供函数（当 AuthValidator 为 nil 时作为回退）
	AuthValidator          DirectAuthValidator                                           // 可选结构化直连 Bearer 鉴权校验器（优先于 TokenProvider）
	AllowPublicWAN         func() bool                                                   // 可选握手前公网源 IP 放行策略回调（默认 false，仅放行私网/Tailscale/回环）
	Services               Services                                                      // 待注册的 gRPC 服务实现集合
	SettingsLocaleProvider rpcerr.SettingsLocaleProvider                                 // 可选节点持久化默认语言提供器（design/0080）
	Requires               []ctxkey.Key                                                  // 前置依赖插件键列表
	OnListen               func(addr net.Addr)                                           // 监听器绑定成功后的可选回调，接收实际 TCP 地址
}

// RegisterAllServices 将 svcs 中所有非 nil 的 verdor.core.v1 服务实现绑定到 s。
func RegisterAllServices(s *grpc.Server, svcs Services) {
	if svcs.Node != nil {
		corev1.RegisterNodeServiceServer(s, svcs.Node)
	}
	if svcs.Notice != nil {
		corev1.RegisterNoticeServiceServer(s, svcs.Notice)
	}
	if svcs.Callback != nil {
		corev1.RegisterCallbackServiceServer(s, svcs.Callback)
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
	if svcs.Project != nil {
		corev1.RegisterProjectServiceServer(s, svcs.Project)
	}
	if svcs.Usage != nil {
		corev1.RegisterUsageServiceServer(s, svcs.Usage)
	}
	if svcs.Browser != nil {
		corev1.RegisterBrowserServiceServer(s, svcs.Browser)
	}
	if svcs.Automation != nil {
		corev1.RegisterAutomationServiceServer(s, svcs.Automation)
	}
	if svcs.Artifact != nil {
		corev1.RegisterArtifactServiceServer(s, svcs.Artifact)
	}
}

// RecoveryUnaryInterceptor 捕获一元 gRPC 处理器中意外抛出的 panic，记录完整堆栈并返回 Internal 错误，
// 防止单次边界异常击穿整个 VerdorDaemon 守护进程（BUG 0099）。
func RecoveryUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				slog.Error("panic recovered in gRPC unary handler",
					"method", info.FullMethod,
					"panic", r,
					"stack", string(debug.Stack()),
				)
				err = status.Errorf(codes.Internal, "internal server error: %v", r)
			}
		}()
		return handler(ctx, req)
	}
}

// RecoveryStreamInterceptor 捕获流式 gRPC 处理器中意外抛出的 panic，记录完整堆栈并返回 Internal 错误（BUG 0099）。
func RecoveryStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if r := recover(); r != nil {
				slog.Error("panic recovered in gRPC stream handler",
					"method", info.FullMethod,
					"panic", r,
					"stack", string(debug.Stack()),
				)
				err = status.Errorf(codes.Internal, "internal server error: %v", r)
			}
		}()
		return handler(srv, ss)
	}
}

// DefaultServerOptions 返回 VerdorDaemon 的标准 gRPC 服务端选项，
// 包含 MinTime 为 10 秒且允许无流保活的 Keepalive 强控策略，以避免跨重连或 NAT/frp 穿透链路时触发 ENHANCE_YOUR_CALM 断连，
// 并将单条消息收发上限设为 64 MiB，避免长会话快照或重工具输出在传输边界触发 RESOURCE_EXHAUSTED。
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

// NewUDSPlugin 构建通过本地原子 UDS 提供 verdor.core.v1 服务的 bamboo-base xGrpc Worker 插件元信息与工厂函数。
// 未显式提供有效的 cfg.Key 时默认回退为 [PluginKeyUDS]，并自动应用 [DefaultServerOptions] 与关闭反射服务。
func NewUDSPlugin(cfg UDSPluginConfig) (application.PluginInfo, func() application.RunnablePlugin) {
	key := cfg.Key
	if !key.IsValid() {
		key = PluginKeyUDS
	}
	opts := []xGrpc.Option{
		xGrpc.WithKey(key),
		xGrpc.WithName("VerdorGRPC_UDS"),
		xGrpc.WithReflection(false),
		xGrpc.WithServerOptions(append(DefaultServerOptions(), grpc.Creds(NewLocalPeerCredentials(cfg.LocalPeerVerifier)))...),
		xGrpc.WithUnaryInterceptors(RecoveryUnaryInterceptor(), OriginUnaryInterceptor(OriginLocalUDS), LocalPeerUnaryInterceptor(), rpcerr.UnaryServerInterceptor(cfg.SettingsLocaleProvider)),
		xGrpc.WithStreamInterceptors(RecoveryStreamInterceptor(), OriginStreamInterceptor(OriginLocalUDS), LocalPeerStreamInterceptor(), rpcerr.StreamServerInterceptor(cfg.SettingsLocaleProvider)),
		xGrpc.WithListenerFactory(func(_ context.Context) (net.Listener, error) {
			ln, err := ListenLocalEndpoint(cfg.SocketPath, UDSListenOptions{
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
			if cfg.LocalComputer != nil {
				corev1.RegisterComputerServiceServer(s, cfg.LocalComputer)
			}
		}),
	}
	if len(cfg.Requires) > 0 {
		opts = append(opts, xGrpc.WithRequires(cfg.Requires...))
	}
	return xGrpc.New(opts...)
}

// NewDirectTLSPlugin 构建通过强制 TLS 1.3 TCP 提供 verdor.core.v1 服务的 bamboo-base xGrpc Worker 插件元信息与工厂函数，
// 并自动挂载 [BearerUnaryInterceptor] 与 [BearerStreamInterceptor] 进行鉴权保护。
// 未显式提供有效的 cfg.Key 时默认回退为 [PluginKeyDirectTLS]。
func NewDirectTLSPlugin(cfg DirectTLSPluginConfig) (application.PluginInfo, func() application.RunnablePlugin) {
	key := cfg.Key
	if !key.IsValid() {
		key = PluginKeyDirectTLS
	}
	validator := cfg.AuthValidator
	if validator == nil && cfg.TokenProvider != nil {
		validator = TokenProviderToDirectAuthValidator(cfg.TokenProvider)
	}
	opts := []xGrpc.Option{
		xGrpc.WithKey(key),
		xGrpc.WithName("VerdorGRPC_DirectTLS"),
		xGrpc.WithReflection(false),
		xGrpc.WithServerOptions(DefaultServerOptions()...),
		xGrpc.WithUnaryInterceptors(
			RecoveryUnaryInterceptor(),
			OriginUnaryInterceptor(OriginDirectTLS),
			DirectAuthUnaryInterceptor(validator),
			rpcerr.UnaryServerInterceptor(cfg.SettingsLocaleProvider),
		),
		xGrpc.WithStreamInterceptors(
			RecoveryStreamInterceptor(),
			OriginStreamInterceptor(OriginDirectTLS),
			DirectAuthStreamInterceptor(validator),
			rpcerr.StreamServerInterceptor(cfg.SettingsLocaleProvider),
		),
		xGrpc.WithListenerFactory(func(ctx context.Context) (net.Listener, error) {
			var bundle *contracts.DirectTLSBundle
			if cfg.TLSBundle != nil {
				var err error
				bundle, err = cfg.TLSBundle(ctx)
				if err != nil {
					return nil, err
				}
			}
			ln, err := ListenDirectTLSWithFilter(ctx, cfg.ListenAddr, bundle, cfg.AllowPublicWAN)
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

// ==============================
// 私有默认参数
// ==============================

// gRPC 默认单消息字节上限（64 MiB）。
const (
	defaultMaxRecvMsgBytes = 64 * 1024 * 1024 // 默认最大接收消息体积（64 MiB）
	defaultMaxSendMsgBytes = 64 * 1024 * 1024 // 默认最大发送消息体积（64 MiB）
)
