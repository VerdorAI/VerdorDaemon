package transport

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出类型、监听器与鉴权拦截器
// ==============================

// TokenProvider 在每次直连 TCP RPC 鉴权时动态返回当前有效的静态 Bearer 令牌。
// 返回错误或空字符串时，拦截器将按未认证状态拒绝请求。
type TokenProvider func(ctx context.Context) (string, error)

// DirectAuthKind 标识直连 TLS 拦截器核验命中的凭据类型。
type DirectAuthKind string

// 支持的直连 Bearer 凭据类型常量。
const (
	DirectAuthKindStatic      DirectAuthKind = "static"       // 存量手工静态 direct.bearer_token
	DirectAuthKindClientToken DirectAuthKind = "client_token" // 每客户端专属 vdir_ 令牌
	DirectAuthKindPairCode    DirectAuthKind = "pair_code"    // 一次性 vpair_ 离线配对码（仅允许 IssueDirectCredential）
)

// DirectAuthResult 封装 [DirectAuthValidator] 核验通过后的凭据身份上下文。
type DirectAuthResult struct {
	Kind         DirectAuthKind // 命中的凭据类别
	CredentialID string         // 当 Kind == DirectAuthKindClientToken 时为凭据槽位 ID
	ClientID     string         // 当 Kind == DirectAuthKindClientToken 时为绑定的客户端 ID
	PairSlotID   string         // 当 Kind == DirectAuthKindPairCode 时为待 CAS 核销的内存槽位 ID
}

// DirectAuthValidator 定义直连 TLS TCP 拦截器的结构化 Bearer 令牌校验接口（design/0085）。
type DirectAuthValidator interface {
	// ValidateDirectBearer 校验直连入站 Bearer token 并返回命中的凭据上下文，未通过认证时返回 gRPC Unauthenticated 错误。
	ValidateDirectBearer(ctx context.Context, token string, fullMethod string, isStream bool) (DirectAuthResult, error)
}

// DirectAuthValidatorFunc 将函数适配为 [DirectAuthValidator]。
type DirectAuthValidatorFunc func(ctx context.Context, token string, fullMethod string, isStream bool) (DirectAuthResult, error)

// ValidateDirectBearer 实现 [DirectAuthValidator]。
func (f DirectAuthValidatorFunc) ValidateDirectBearer(ctx context.Context, token string, fullMethod string, isStream bool) (DirectAuthResult, error) {
	return f(ctx, token, fullMethod, isStream)
}

// TokenProviderToDirectAuthValidator 将存量单静态令牌提供器 [TokenProvider] 适配为 [DirectAuthValidator]。
func TokenProviderToDirectAuthValidator(provider TokenProvider) DirectAuthValidator {
	if provider == nil {
		return nil
	}
	return DirectAuthValidatorFunc(func(ctx context.Context, token string, _ string, _ bool) (DirectAuthResult, error) {
		if strings.HasPrefix(token, contracts.DirectPairCodePrefix) {
			return DirectAuthResult{}, status.Error(codes.Unauthenticated, "direct pair code validator unavailable")
		}
		expected, err := provider(ctx)
		if err != nil || expected == "" {
			return DirectAuthResult{}, status.Error(codes.Unauthenticated, "direct bearer token is not configured")
		}
		if subtle.ConstantTimeCompare([]byte(token), []byte(expected)) != 1 {
			return DirectAuthResult{}, status.Error(codes.Unauthenticated, "invalid bearer token")
		}
		return DirectAuthResult{Kind: DirectAuthKindStatic}, nil
	})
}

// OriginFilterListener 在 TLS 握手前对底层 TCP 入站连接的源 IP 施加硬守卫（design/0085）：
// 当 allowPublicWAN 为 nil 或返回 false 时，仅放行 Loopback、RFC1918、RFC4193 ULA 与 Tailscale 源 IP；
// 一切公网入站连接在进入 tls.NewListener 握手前即刻关闭并继续等待下一连接。
type OriginFilterListener struct {
	net.Listener
	allowPublicWAN func() bool
	onReject       func(remoteAddr net.Addr)
}

// NewOriginFilterListener 构造包裹原始 TCP net.Listener 的 TLS 握手前源 IP 守卫监听器。
func NewOriginFilterListener(raw net.Listener, allowPublicWAN func() bool) *OriginFilterListener {
	return &OriginFilterListener{
		Listener:       raw,
		allowPublicWAN: allowPublicWAN,
	}
}

// WithOnReject 注册拒绝公网入站连接时的可选观测回调并返回自身（供日志与单测断言）。
func (l *OriginFilterListener) WithOnReject(fn func(remoteAddr net.Addr)) *OriginFilterListener {
	l.onReject = fn
	return l
}

// Accept 在返回原始 TCP 连接给上层 tls.Listener 前校验对端源 IP；非私网/Tailscale 的公网源直接关闭并跳过。
func (l *OriginFilterListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if l.allowPublicWAN != nil && l.allowPublicWAN() {
			return conn, nil
		}
		if IsPrivateOrTailscaleIP(extractRemoteIP(conn.RemoteAddr())) {
			return conn, nil
		}
		if l.onReject != nil {
			l.onReject(conn.RemoteAddr())
		}
		_ = conn.Close()
	}
}

// ListenDirectTLS 使用 bundle 中的服务端证书在 listenAddr 上启动强制 TLS 1.3 TCP 监听器，
// 默认在 TLS 握手前拦截非私网/非 Tailscale 的公网源 IP。
func ListenDirectTLS(ctx context.Context, listenAddr string, bundle *contracts.DirectTLSBundle) (net.Listener, error) {
	return ListenDirectTLSWithFilter(ctx, listenAddr, bundle, nil)
}

// ListenDirectTLSWithFilter 在 listenAddr 上启动强制 TLS 1.3 TCP 监听器，并在 tls.NewListener 外层
// 包裹 [OriginFilterListener] 执行握手前源 IP 守卫。
// 若 listenAddr 为空或 bundle.TLSConfig 缺失，返回包裹 [contracts.ErrConfigInvalid] 的错误。
func ListenDirectTLSWithFilter(
	ctx context.Context,
	listenAddr string,
	bundle *contracts.DirectTLSBundle,
	allowPublicWAN func() bool,
) (net.Listener, error) {
	if listenAddr == "" {
		return nil, fmt.Errorf("%w: direct listen_addr is empty", contracts.ErrConfigInvalid)
	}
	if bundle == nil || bundle.TLSConfig == nil {
		return nil, fmt.Errorf("%w: direct TLS configuration is required", contracts.ErrConfigInvalid)
	}

	tlsCfg := bundle.TLSConfig.Clone()
	if tlsCfg.MinVersion < tls.VersionTLS13 {
		tlsCfg.MinVersion = tls.VersionTLS13
	}
	hasH2 := false
	for _, proto := range tlsCfg.NextProtos {
		if proto == "h2" {
			hasH2 = true
			break
		}
	}
	if !hasH2 {
		tlsCfg.NextProtos = append([]string{"h2"}, tlsCfg.NextProtos...)
	}

	var lc net.ListenConfig
	rawLn, err := lc.Listen(ctx, "tcp", listenAddr)
	if err != nil {
		return nil, fmt.Errorf("transport: listen direct tcp %q: %w", listenAddr, err)
	}
	filteredLn := NewOriginFilterListener(rawLn, allowPublicWAN)
	return tls.NewListener(filteredLn, tlsCfg), nil
}

// DirectAuthUnaryInterceptor 为 Direct TLS 一元 RPC 执行结构化 Bearer 令牌鉴权：
// 先解析 Authorization: Bearer 头（不受空静态令牌或空 client_tokens 早退阻塞）；
// 对 vpair_ 令牌严格限定仅放行 NodeService.IssueDirectCredential 并向 ctx 注入待 CAS 核销槽位；
// 对 vdir_ 客户端令牌向 ctx 注入 [contracts.AuthenticatedDirectCredential]。
func DirectAuthUnaryInterceptor(validator DirectAuthValidator) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		token, err := extractIncomingBearerToken(ctx)
		if err != nil {
			return nil, err
		}
		fullMethod := ""
		if info != nil {
			fullMethod = info.FullMethod
		}
		if strings.HasPrefix(token, contracts.DirectPairCodePrefix) &&
			fullMethod != corev1.NodeService_IssueDirectCredential_FullMethodName {
			return nil, status.Error(codes.Unauthenticated, "direct pair code is only permitted for IssueDirectCredential")
		}
		if validator == nil {
			return nil, status.Error(codes.Unauthenticated, "direct bearer token validator unavailable")
		}
		res, err := validator.ValidateDirectBearer(ctx, token, fullMethod, false)
		if err != nil {
			return nil, err
		}
		switch res.Kind {
		case DirectAuthKindClientToken:
			if res.CredentialID == "" || res.ClientID == "" {
				return nil, status.Error(codes.Unauthenticated, "invalid direct client credential context")
			}
			ctx = contracts.WithAuthenticatedDirectCredential(ctx, contracts.AuthenticatedDirectCredential{
				CredentialID: res.CredentialID,
				ClientID:     res.ClientID,
			})
		case DirectAuthKindPairCode:
			if fullMethod != corev1.NodeService_IssueDirectCredential_FullMethodName || res.PairSlotID == "" {
				return nil, status.Error(codes.Unauthenticated, "direct pair code is only permitted for IssueDirectCredential")
			}
			ctx = contracts.WithDirectPairSlot(ctx, contracts.DirectPairSlotHandle{
				SlotID: res.PairSlotID,
			})
		case DirectAuthKindStatic:
			// 存量静态 direct.bearer_token 不注入每端槽位身份，禁止调用 IssueDirectCredential。
		default:
			return nil, status.Error(codes.Unauthenticated, "unsupported direct authentication kind")
		}
		return handler(ctx, req)
	}
}

// DirectAuthStreamInterceptor 为 Direct TLS 流式 RPC 执行结构化 Bearer 令牌鉴权：
// 先解析 Authorization: Bearer 头，所有携带 vpair_ 前缀的流式 RPC 一律立即拒返 Unauthenticated；
// 对 vdir_ 客户端令牌向流上下文注入 [contracts.AuthenticatedDirectCredential]。
func DirectAuthStreamInterceptor(validator DirectAuthValidator) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := ss.Context()
		token, err := extractIncomingBearerToken(ctx)
		if err != nil {
			return err
		}
		if strings.HasPrefix(token, contracts.DirectPairCodePrefix) {
			return status.Error(codes.Unauthenticated, "direct pair code is not permitted on streaming RPCs")
		}
		if validator == nil {
			return status.Error(codes.Unauthenticated, "direct bearer token validator unavailable")
		}
		fullMethod := ""
		if info != nil {
			fullMethod = info.FullMethod
		}
		res, err := validator.ValidateDirectBearer(ctx, token, fullMethod, true)
		if err != nil {
			return err
		}
		switch res.Kind {
		case DirectAuthKindClientToken:
			if res.CredentialID == "" || res.ClientID == "" {
				return status.Error(codes.Unauthenticated, "invalid direct client credential context")
			}
			wrapped := &originServerStream{
				ServerStream: ss,
				ctx: contracts.WithAuthenticatedDirectCredential(ctx, contracts.AuthenticatedDirectCredential{
					CredentialID: res.CredentialID,
					ClientID:     res.ClientID,
				}),
			}
			return handler(srv, wrapped)
		case DirectAuthKindStatic:
			return handler(srv, ss)
		default:
			return status.Error(codes.Unauthenticated, "direct credential kind not permitted on streaming RPCs")
		}
	}
}

// BearerUnaryInterceptor 为 Direct TLS 一元 RPC 强制执行常量时间静态 Bearer 令牌校验（向后兼容旧签名）。
func BearerUnaryInterceptor(provider TokenProvider) grpc.UnaryServerInterceptor {
	return DirectAuthUnaryInterceptor(TokenProviderToDirectAuthValidator(provider))
}

// BearerStreamInterceptor 为 Direct TLS 流式 RPC 强制执行常量时间静态 Bearer 令牌校验（向后兼容旧签名）。
func BearerStreamInterceptor(provider TokenProvider) grpc.StreamServerInterceptor {
	return DirectAuthStreamInterceptor(TokenProviderToDirectAuthValidator(provider))
}

// NewDirectTLSGRPCServer 构造已装配 Recovery、OriginDirectTLS、DirectAuthValidator、结构化错误拦截器
// 以及全部公共 verdor.core.v1 服务的 Direct TLS gRPC 服务端实例（供 DirectTLSController 热启停复用）。
func NewDirectTLSGRPCServer(
	svcs Services,
	validator DirectAuthValidator,
	settingsLocaleProvider rpcerr.SettingsLocaleProvider,
) *grpc.Server {
	opts := append(
		DefaultServerOptions(),
		grpc.ChainUnaryInterceptor(
			RecoveryUnaryInterceptor(),
			OriginUnaryInterceptor(OriginDirectTLS),
			DirectAuthUnaryInterceptor(validator),
			rpcerr.UnaryServerInterceptor(settingsLocaleProvider),
		),
		grpc.ChainStreamInterceptor(
			RecoveryStreamInterceptor(),
			OriginStreamInterceptor(OriginDirectTLS),
			DirectAuthStreamInterceptor(validator),
			rpcerr.StreamServerInterceptor(settingsLocaleProvider),
		),
	)
	srv := grpc.NewServer(opts...)
	RegisterAllServices(srv, svcs)
	return srv
}

// ClientTLSConfigWithPin 构建强制 TLS 1.3 且启用指纹固定的客户端配置，
// 通过 VerifyPeerCertificate 校验服务端叶证书的 SHA-256 摘要是否与 expectedSHA256 一致（支持带冒号分隔的小写或大写十六进制）。
func ClientTLSConfigWithPin(expectedSHA256 string) *tls.Config {
	normalized := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(expectedSHA256), ":", ""))
	return &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // 由下方 VerifyPeerCertificate 显式执行叶证书 SHA-256 指纹固定校验。
		NextProtos:         []string{"h2"},
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return errors.New("transport: server presented no TLS certificates")
			}
			got := utility.SHA256Hex(rawCerts[0])
			if subtle.ConstantTimeCompare([]byte(got), []byte(normalized)) != 1 {
				return fmt.Errorf("transport: TLS certificate fingerprint mismatch: got %s want %s", got, normalized)
			}
			return nil
		},
	}
}

// ==============================
// 私有令牌解析与源 IP 提取辅助
// ==============================

func extractIncomingBearerToken(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", status.Error(codes.Unauthenticated, "missing authorization metadata")
	}
	vals := md.Get(contracts.MetadataAuthorization)
	if len(vals) == 0 {
		return "", status.Error(codes.Unauthenticated, "missing authorization header")
	}
	token := parseBearerHeader(vals[0])
	if token == "" {
		return "", status.Error(codes.Unauthenticated, "invalid authorization scheme, expected Bearer token")
	}
	return token, nil
}

func parseBearerHeader(raw string) string {
	raw = strings.TrimSpace(raw)
	if len(raw) < 7 {
		return ""
	}
	if !strings.EqualFold(raw[:7], "Bearer ") {
		return ""
	}
	return strings.TrimSpace(raw[7:])
}

func extractRemoteIP(addr net.Addr) net.IP {
	if addr == nil {
		return nil
	}
	switch v := addr.(type) {
	case *net.TCPAddr:
		return v.IP
	case *net.UDPAddr:
		return v.IP
	case *net.IPAddr:
		return v.IP
	default:
		host, _, err := net.SplitHostPort(addr.String())
		if err != nil {
			host = addr.String()
		}
		return net.ParseIP(strings.Trim(strings.TrimSpace(host), "[]"))
	}
}
