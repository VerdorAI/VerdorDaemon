package contracts

import "context"

// ==============================
// 导出请求传输来源类型与上下文注入契约
// ==============================

// RequestOrigin 标识入站 RPC 请求经过的传输通道来源，用于区分本机直连与远端连接的安全权限边界。
type RequestOrigin string

// 支持的传输来源枚举值。
const (
	OriginUnknown   RequestOrigin = ""           // 未显式标记来源（如进程内直接函数调用）
	OriginLocalUDS  RequestOrigin = "local_uds"  // 本机 Unix Domain Socket 直连（PluginKeyUDS）
	OriginDirectTLS RequestOrigin = "direct_tls" // 远端直连 TLS 1.3 TCP 监听（PluginKeyDirectTLS）
	OriginHubRelay  RequestOrigin = "hub_relay"  // 远端 VerdorHub E2EE 中继或 Connect HTTP/1.1 桥接（PluginKeyHubRelay）
)

type requestOriginContextKey struct{}

// WithRequestOrigin 向 ctx 注入入站请求传输来源标记，供下游 RPC 处理器执行本机/远端权限隔离。
func WithRequestOrigin(ctx context.Context, origin RequestOrigin) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, requestOriginContextKey{}, origin)
}

// RequestOriginFromContext 从 ctx 提取传输来源标记；若未注入则返回 [OriginUnknown]。
func RequestOriginFromContext(ctx context.Context) RequestOrigin {
	if ctx == nil {
		return OriginUnknown
	}
	if v, ok := ctx.Value(requestOriginContextKey{}).(RequestOrigin); ok {
		return v
	}
	return OriginUnknown
}

// IsRemoteOrigin 判断入站请求 ctx 是否来自远端传输通道（Direct TLS 或 VerdorHub 中继）。
//
// 本机 UDS（[OriginLocalUDS]）及未注入来源的进程内调用返回 false。
func IsRemoteOrigin(ctx context.Context) bool {
	switch RequestOriginFromContext(ctx) {
	case OriginDirectTLS, OriginHubRelay:
		return true
	default:
		return false
	}
}

// ==============================
// 本机连接对端内核凭据与图形登录会话校验上下文（C3）
// ==============================

// LocalPeerInfo 记录在本地监听握手期从操作系统内核及活动登录会话提取的对端进程归属证明。
// 必须严格由底层监听器注入，绝不信任对端请求头或客户端自报。
type LocalPeerInfo struct {
	Verified                 bool   // 是否已通过当前内核 UID/PID 归属校验
	PID                      int32  // 对端操作系统进程 ID
	UID                      uint32 // 对端有效用户 ID（Unix）
	GID                      uint32 // 对端有效主组 ID（Unix）
	Username                 string // 对端用户名或 SID
	ExecutablePath           string // 从 OS 内核查询到的对端可执行文件路径（非 argv[0]）
	ProcessCommand           string // 辅助诊断进程名/命令行（禁止打印凭据）
	GraphicalSessionVerified bool   // 是否已核实对端处于本机非远程的活动图形登录会话中
	SessionType              string // "macos_aqua" | "windows_console" | "linux_x11" | "linux_wayland" | ""
	ScreenLocked             bool   // 校验瞬间当前图形桌面是否处于锁屏态
	RejectReason             string // 验证失败时记录的结构化拒绝原因
}

type localPeerInfoContextKey struct{}

// WithLocalPeerInfo 向 ctx 注入在本地传输握手阶段采集的 [LocalPeerInfo]。
func WithLocalPeerInfo(ctx context.Context, info LocalPeerInfo) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, localPeerInfoContextKey{}, info)
}

// LocalPeerInfoFromContext 从 ctx 提取本机对端核验信息；未经过本地凭据握手时返回零值与 false。
func LocalPeerInfoFromContext(ctx context.Context) (LocalPeerInfo, bool) {
	if ctx == nil {
		return LocalPeerInfo{}, false
	}
	v, ok := ctx.Value(localPeerInfoContextKey{}).(LocalPeerInfo)
	if !ok {
		return LocalPeerInfo{}, false
	}
	return v, true
}

// ==============================
// Direct TLS 客户端凭据与一次性配对槽上下文（design/0082）
// ==============================

// AuthenticatedDirectCredential 记录经 Direct TLS 拦截器核验通过的客户端 `vdir_` 凭据槽位身份。
// 必须严格由传输层鉴权拦截器注入，供 NodeService 校验自续期与列表作用域隔离。
type AuthenticatedDirectCredential struct {
	CredentialID string // 已核验凭据的唯一槽位 ID
	ClientID     string // 已核验凭据绑定的客户端实例 ID
}

type authenticatedDirectCredContextKey struct{}

// WithAuthenticatedDirectCredential 向 ctx 注入经 Direct TLS 鉴权核验通过的客户端凭据身份。
func WithAuthenticatedDirectCredential(ctx context.Context, cred AuthenticatedDirectCredential) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, authenticatedDirectCredContextKey{}, cred)
}

// AuthenticatedDirectCredentialFromContext 从 ctx 提取经 Direct TLS 鉴权核验的客户端凭据身份。
func AuthenticatedDirectCredentialFromContext(ctx context.Context) (AuthenticatedDirectCredential, bool) {
	if ctx == nil {
		return AuthenticatedDirectCredential{}, false
	}
	v, ok := ctx.Value(authenticatedDirectCredContextKey{}).(AuthenticatedDirectCredential)
	if !ok || v.CredentialID == "" {
		return AuthenticatedDirectCredential{}, false
	}
	return v, true
}

// DirectPairSlotHandle 记录经 Direct TLS 拦截器校验通过的一次性 `vpair_` 离线配对槽位句柄，
// 供 NodeService.IssueDirectCredential 执行原子 CAS 核销。
type DirectPairSlotHandle struct {
	SlotID string // 内存配对槽位唯一标识
}

type directPairSlotContextKey struct{}

// WithDirectPairSlot 向 ctx 注入待 CAS 核销的一次性离线配对槽句柄。
func WithDirectPairSlot(ctx context.Context, slot DirectPairSlotHandle) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, directPairSlotContextKey{}, slot)
}

// DirectPairSlotFromContext 从 ctx 提取待 CAS 核销的一次性离线配对槽句柄。
func DirectPairSlotFromContext(ctx context.Context) (DirectPairSlotHandle, bool) {
	if ctx == nil {
		return DirectPairSlotHandle{}, false
	}
	v, ok := ctx.Value(directPairSlotContextKey{}).(DirectPairSlotHandle)
	if !ok || v.SlotID == "" {
		return DirectPairSlotHandle{}, false
	}
	return v, true
}
