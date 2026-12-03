package transport

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出类型、监听器与鉴权拦截器
// ==============================

// TokenProvider 在每次直连 TCP RPC 鉴权时动态返回当前有效的 Bearer 令牌。
// 返回错误或空字符串时，拦截器将按未认证状态拒绝请求。
type TokenProvider func(ctx context.Context) (string, error)

// ListenDirectTLS 使用 bundle 中的服务端证书在 listenAddr 上启动强制 TLS 1.3 TCP 监听器。
// 若 listenAddr 为空或 bundle.TLSConfig 缺失，返回包裹 [contracts.ErrConfigInvalid] 的错误。
// 函数会克隆传入的 TLS 配置，将 MinVersion 提升至不低于 TLS 1.3 并确保 NextProtos 包含 "h2"。
func ListenDirectTLS(ctx context.Context, listenAddr string, bundle *contracts.DirectTLSBundle) (net.Listener, error) {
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
	return tls.NewListener(rawLn, tlsCfg), nil
}

// BearerUnaryInterceptor 为 Direct TLS 一元 RPC 强制执行常量时间 Bearer 令牌校验。
// 当 provider 为 nil、令牌未配置、缺少 authorization 元数据或令牌不匹配时，返回 codes.Unauthenticated 状态错误。
func BearerUnaryInterceptor(provider TokenProvider) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := verifyBearerToken(ctx, provider); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// BearerStreamInterceptor 为 Direct TLS 流式 RPC 强制执行常量时间 Bearer 令牌校验。
// 令牌校验语义与 [BearerUnaryInterceptor] 一致，在调用业务流处理器前检查流上下文元数据。
func BearerStreamInterceptor(provider TokenProvider) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := verifyBearerToken(ss.Context(), provider); err != nil {
			return err
		}
		return handler(srv, ss)
	}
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
			sum := sha256.Sum256(rawCerts[0])
			got := hex.EncodeToString(sum[:])
			if subtle.ConstantTimeCompare([]byte(got), []byte(normalized)) != 1 {
				return fmt.Errorf("transport: TLS certificate fingerprint mismatch: got %s want %s", got, normalized)
			}
			return nil
		},
	}
}

// ==============================
// 私有令牌解析与校验辅助
// ==============================

func verifyBearerToken(ctx context.Context, provider TokenProvider) error {
	if provider == nil {
		return status.Error(codes.Unauthenticated, "direct bearer token validator unavailable")
	}
	expected, err := provider(ctx)
	if err != nil || expected == "" {
		return status.Error(codes.Unauthenticated, "direct bearer token is not configured")
	}

	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing authorization metadata")
	}
	vals := md.Get(contracts.MetadataAuthorization)
	if len(vals) == 0 {
		return status.Error(codes.Unauthenticated, "missing authorization header")
	}

	token := parseBearerHeader(vals[0])
	if token == "" {
		return status.Error(codes.Unauthenticated, "invalid authorization scheme, expected Bearer token")
	}
	if subtle.ConstantTimeCompare([]byte(token), []byte(expected)) != 1 {
		return status.Error(codes.Unauthenticated, "invalid bearer token")
	}
	return nil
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
