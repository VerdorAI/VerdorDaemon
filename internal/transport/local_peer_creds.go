package transport

import (
	"context"
	"net"
	"path/filepath"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

// ==============================
// 导出本机内核对端凭据校验器与 gRPC TransportCredentials（C3）
// ==============================

// LocalPeerSessionVerifier 在本地传输握手成功后核验对端进程实例、登录用户、
// 图形登录会话归属与锁屏状态（design/0062），严禁依赖客户端请求头自报身份。
type LocalPeerSessionVerifier interface {
	// VerifyPeer 按内核提取的对端 PID/UID/GID 核验其是否属于当前登录用户的本机活跃图形会话。
	VerifyPeer(ctx context.Context, pid int32, uid, gid uint32) contracts.LocalPeerInfo
}

// LocalPeerSessionVerifierFunc 为 [LocalPeerSessionVerifier] 的函数适配器。
type LocalPeerSessionVerifierFunc func(ctx context.Context, pid int32, uid, gid uint32) contracts.LocalPeerInfo

// VerifyPeer 实现 [LocalPeerSessionVerifier]。
func (f LocalPeerSessionVerifierFunc) VerifyPeer(ctx context.Context, pid int32, uid, gid uint32) contracts.LocalPeerInfo {
	return f(ctx, pid, uid, gid)
}

// LocalPeerAuthInfo 实现 gRPC [credentials.AuthInfo]，在 UDS / Named Pipe 服务端握手后
// 不可篡改地保存从操作系统内核采集到的对端身份证明。
type LocalPeerAuthInfo struct {
	Info contracts.LocalPeerInfo // 内核对端校验结果（含验证状态、PID/UID 与拒绝原因）
}

// AuthType 返回传输认证类型标识。
func (LocalPeerAuthInfo) AuthType() string {
	return "verdor_local_peer"
}

const peerVerifyTimeout = 800 * time.Millisecond

// NewLocalPeerCredentials 构造仅用于本地端点监听器的 gRPC 传输凭据包装器。
// 握手阶段采集内核对端 PID/UID 并调用 verifier；普通 UDS 服务可按需放行，
// 而敏感本机服务（如 ComputerService）严格拒绝未通过验证、远程转发或锁屏态的对端。
func NewLocalPeerCredentials(verifier LocalPeerSessionVerifier) credentials.TransportCredentials {
	if verifier == nil {
		verifier = DefaultLocalPeerSessionVerifier()
	}
	return &localPeerTransportCredentials{verifier: verifier}
}

// DefaultLocalPeerSessionVerifier 返回当前操作系统对应的内核与图形会话核验器（纯 Go，零 CGO）。
func DefaultLocalPeerSessionVerifier() LocalPeerSessionVerifier {
	return LocalPeerSessionVerifierFunc(verifyOSLocalPeer)
}

// LocalPeerUnaryInterceptor 从 gRPC peer AuthInfo 提取本机对端证明并写入请求上下文。
func LocalPeerUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(injectLocalPeerFromContext(ctx), req)
	}
}

// LocalPeerStreamInterceptor 从 gRPC peer AuthInfo 提取本机对端证明并写入流上下文。
func LocalPeerStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		wrapped := &originServerStream{
			ServerStream: ss,
			ctx:          injectLocalPeerFromContext(ss.Context()),
		}
		return handler(srv, wrapped)
	}
}

// ==============================
// 私有 TransportCredentials 实现与进程阻断名单
// ==============================

type localPeerTransportCredentials struct {
	verifier LocalPeerSessionVerifier
}

// ClientHandshake 实现 [credentials.TransportCredentials]，本机客户端侧直接透传原始连接。
func (c *localPeerTransportCredentials) ClientHandshake(_ context.Context, _ string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return rawConn, LocalPeerAuthInfo{}, nil
}

// ServerHandshake 实现 [credentials.TransportCredentials]，在服务端提取内核对端 PID/UID/GID 并生成不可篡改的 [LocalPeerAuthInfo]。
func (c *localPeerTransportCredentials) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), peerVerifyTimeout)
	defer cancel()

	pid, uid, gid, err := extractRawConnPeerIDs(rawConn)
	if err != nil {
		return rawConn, LocalPeerAuthInfo{
			Info: contracts.LocalPeerInfo{
				Verified:     false,
				RejectReason: err.Error(),
			},
		}, nil
	}
	info := c.verifier.VerifyPeer(ctx, pid, uid, gid)
	return rawConn, LocalPeerAuthInfo{Info: info}, nil
}

// Info 实现 [credentials.TransportCredentials]，返回 local-peercred 传输协议描述。
func (c *localPeerTransportCredentials) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{
		SecurityProtocol: "local-peercred",
		SecurityVersion:  "1.0",
	}
}

// Clone 实现 [credentials.TransportCredentials]，返回共享同一 verifier 的凭据副本。
func (c *localPeerTransportCredentials) Clone() credentials.TransportCredentials {
	return &localPeerTransportCredentials{verifier: c.verifier}
}

// OverrideServerName 实现 [credentials.TransportCredentials]，本机内核凭据无需覆写服务端域名。
func (c *localPeerTransportCredentials) OverrideServerName(string) error {
	return nil
}

func injectLocalPeerFromContext(ctx context.Context) context.Context {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.AuthInfo == nil {
		return ctx
	}
	if auth, ok := p.AuthInfo.(LocalPeerAuthInfo); ok {
		return contracts.WithLocalPeerInfo(ctx, auth.Info)
	}
	return ctx
}

// isRelayOrTunnelExecutable 判断进程镜像是否为已知远程登录或端口/套接字转发代理（SSH、socat 等）。
func isRelayOrTunnelExecutable(exePath string) bool {
	base := strings.ToLower(strings.TrimSpace(filepath.Base(exePath)))
	base = strings.TrimSuffix(base, ".exe")
	switch base {
	case "ssh", "sshd", "sshd-session", "socat", "nc", "ncat", "netcat", "stunnel", "autossh", "tmux", "screen":
		return true
	default:
		return false
	}
}
