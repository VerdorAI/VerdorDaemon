package netproxy

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出作用域、配置文件与只读快照类型
// ==============================

// HTTPProfile 标识调用方在 Daemon 内部归属的 HTTP/WSS 代理策略通道。
type HTTPProfile string

const (
	// ProfileApp 用于 Daemon 本体、插件、市场、预览、更新与 VerdorHub 中继连接（随总模式生效）。
	ProfileApp HTTPProfile = "app"
	// ProfileHarness 用于内生 Bamboo、PlatformAI 及外部引擎安装/认证/配额查询（受 apply_to_harnesses 控制）。
	ProfileHarness HTTPProfile = "harness"
	// ProfileTerminal 用于终端及远端 Git HTTP 交互（受 apply_to_terminal 控制）。
	ProfileTerminal HTTPProfile = "terminal"
)

// EnvScope 标识外部子进程归属的环境变量注入作用域。
type EnvScope string

const (
	// ScopeApp 用于具名外部插件（授予 network:* 权限）、外置 MCP 与技能 Git 导入。
	ScopeApp EnvScope = "app"
	// ScopeHarness 用于外部 Harness 子进程、托管安装与认证流程。
	ScopeHarness EnvScope = "harness"
	// ScopeTerminal 用于用户/智能体 PTY 终端、ACP 托管命令与远端 HTTP/HTTPS Git 命令。
	ScopeTerminal EnvScope = "terminal"
)

// Endpoint 表示规范化后的单条代理服务器地址（不含凭据）。
type Endpoint struct {
	Protocol string // "http" | "https" | "socks5"
	Host     string // 主机名或 IP
	Port     uint16 // 1..65535
}

// Valid 报告端点是否包含合法协议、非空主机与非零端口。
func (e *Endpoint) Valid() bool {
	if e == nil {
		return false
	}
	if strings.TrimSpace(e.Host) == "" || e.Port == 0 {
		return false
	}
	_, ok := contracts.NormalizeProxyProtocol(e.Protocol)
	return ok
}

// RedactedURL 返回不含凭据的可读代理地址（如 "http://127.0.0.1:7890"）。
func (e *Endpoint) RedactedURL() string {
	if !e.Valid() {
		return ""
	}
	proto, _ := contracts.NormalizeProxyProtocol(e.Protocol)
	host := strings.TrimSpace(e.Host)
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") {
		host = "[" + host + "]"
	}
	return fmt.Sprintf("%s://%s:%d", proto, host, e.Port)
}

// ToURL 构造用于底层拨号的代理 *url.URL（按需附带可选认证凭据）。
func (e *Endpoint) ToURL(username, password string) *url.URL {
	if !e.Valid() {
		return nil
	}
	proto, _ := contracts.NormalizeProxyProtocol(e.Protocol)
	host := strings.TrimSpace(e.Host)
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") {
		host = "[" + host + "]"
	}
	u := &url.URL{
		Scheme: proto,
		Host:   fmt.Sprintf("%s:%d", host, e.Port),
	}
	if username != "" || password != "" {
		u.User = url.UserPassword(username, password)
	}
	return u
}

// ToProto 将端点转换为 Protobuf 结构；无效端点返回 nil。
func (e *Endpoint) ToProto() *corev1.ProxyEndpoint {
	if !e.Valid() {
		return nil
	}
	proto, _ := contracts.NormalizeProxyProtocol(e.Protocol)
	return &corev1.ProxyEndpoint{
		Protocol: proto,
		Host:     strings.TrimSpace(e.Host),
		Port:     uint32(e.Port),
	}
}

// EndpointFromConfig 从持久化配置构造规范化端点；无效时返回 nil。
func EndpointFromConfig(cfg *contracts.ProxyEndpointConfig) *Endpoint {
	if cfg == nil {
		return nil
	}
	proto, ok := contracts.NormalizeProxyProtocol(cfg.Protocol)
	if !ok {
		return nil
	}
	host := strings.TrimSpace(cfg.Host)
	if host == "" || cfg.Port == 0 {
		return nil
	}
	return &Endpoint{
		Protocol: proto,
		Host:     host,
		Port:     cfg.Port,
	}
}

// DetectedSystemProxy 描述宿主机当前检测到的操作系统或初始环境变量代理状态。
type DetectedSystemProxy struct {
	Source         string    // "none" | "env" | "macos_scutil" | "windows_registry" | "linux_gsettings" | "linux_kde"
	Active         bool      // 是否检测到至少一个可用静态代理地址
	HTTP           *Endpoint // 系统 HTTP 代理
	HTTPS          *Endpoint // 系统 HTTPS 代理
	SOCKS5         *Endpoint // 系统 SOCKS5 代理
	BypassEntries  []string  // 系统级绕过名单条目
	PACDetected    bool      // 是否检测到自动代理配置脚本（PAC）
	PACURLRedacted string    // 脱敏后的 PAC 地址
	DetectedAt     time.Time // 本次探测完成时间

	// 仅内存态保留的进程启动环境变量代理凭据（绝不序列化、不进入 ToProto 或日志）。
	envUsername string
	envPassword string
	envHasAuth  bool
}

// ToProto 将系统代理快照转换为线协议 [corev1.DetectedSystemProxySnapshot]。
func (d DetectedSystemProxy) ToProto() *corev1.DetectedSystemProxySnapshot {
	src := d.Source
	if src == "" {
		src = "none"
	}
	var ts int64
	if !d.DetectedAt.IsZero() {
		ts = d.DetectedAt.UnixMilli()
	}
	return &corev1.DetectedSystemProxySnapshot{
		Source:           src,
		Active:           d.Active,
		Http:             d.HTTP.ToProto(),
		Https:            d.HTTPS.ToProto(),
		Socks5:           d.SOCKS5.ToProto(),
		BypassEntries:    append([]string(nil), d.BypassEntries...),
		PacDetected:      d.PACDetected,
		PacUrlRedacted:   d.PACURLRedacted,
		DetectedAtUnixMs: ts,
	}
}

// ResolvedProxy 是当前生效的不可变代理路由快照，供 HTTP 传输层、本地桥接器与环境变量注入共享读取。
type ResolvedProxy struct {
	Generation          uint64              // 单调递增的代理配置代际号，供传输层懒重建连接池
	Mode                string              // 生效代理模式（"system" | "manual" | "direct"）
	HTTP                *Endpoint           // 生效 HTTP 上游代理端点（未配置时为 nil）
	HTTPS               *Endpoint           // 生效 HTTPS 上游代理端点（未配置时为 nil）
	SOCKS5              *Endpoint           // 生效 SOCKS5 上游代理端点（未配置时为 nil）
	Username            string              // 已展开环境变量的认证用户名（仅内存态）
	Password            string              // 已展开环境变量的认证密码（仅内存态，绝不入日志）
	HasAuth             bool                // 是否持有有效上游代理认证凭据
	BypassPrivateRanges bool                // 是否默认绕过 RFC1918 / Link-Local / Tailscale 等私网段
	BypassEntries       []string            // 合并系统与用户自定义后的绕过规则原文切片
	Matcher             *BypassMatcher      // 预编译的不可变绕过匹配器（始终锁定本机回环直连）
	ApplyToHarnesses    bool                // 是否将代理策略应用于智能体引擎通道与子进程
	ApplyToTerminal     bool                // 是否将代理策略应用于终端、后台命令与远端 HTTP(S) Git
	DetectedSystem      DetectedSystemProxy // 最近一次跨平台系统代理探测快照
}

// HasAnyProxy 报告当前快照是否具备至少一个生效的上游代理端点（且非 direct 模式）。
func (r *ResolvedProxy) HasAnyProxy() bool {
	if r == nil || r.Mode == contracts.ProxyModeDirect {
		return false
	}
	return r.HTTP.Valid() || r.HTTPS.Valid() || r.SOCKS5.Valid()
}

// NeedsLocalBridge 报告当前快照是否需要按需拉起 LocalProxyBridge（认证隔离或纯 SOCKS5 透明翻译）。
func (r *ResolvedProxy) NeedsLocalBridge() bool {
	if !r.HasAnyProxy() {
		return false
	}
	if r.HasAuth {
		return true
	}
	// 仅存在 SOCKS5 而无 HTTP/HTTPS 代理时，自动拉起桥接以透明兼容 Node.js / npm 等工具。
	return !r.HTTP.Valid() && !r.HTTPS.Valid() && r.SOCKS5.Valid()
}

// EffectiveForProfile 报告指定内部通道当前是否启用代理（未启用时退回直连）。
func (r *ResolvedProxy) EffectiveForProfile(profile HTTPProfile) bool {
	if !r.HasAnyProxy() {
		return false
	}
	switch profile {
	case ProfileHarness:
		return r.ApplyToHarnesses
	case ProfileTerminal:
		return r.ApplyToTerminal
	default:
		return true
	}
}

// EffectiveForScope 报告指定子进程作用域当前是否应注入代理（false 仅说明不开启本作用域代理；direct 模式会显式清理环境变量）。
func (r *ResolvedProxy) EffectiveForScope(scope EnvScope) bool {
	if !r.HasAnyProxy() {
		return false
	}
	switch scope {
	case ScopeHarness:
		return r.ApplyToHarnesses
	case ScopeTerminal:
		return r.ApplyToTerminal
	default:
		return true
	}
}

// SelectEndpointForScheme 为给定目标协议（http/https/ws/wss）选择生效上游代理端点。
// HTTPS / WSS 优先使用 HTTPS，其次 HTTP，最后 SOCKS5；HTTP / WS 优先 HTTP，最后 SOCKS5。
func (r *ResolvedProxy) SelectEndpointForScheme(targetScheme string) *Endpoint {
	if !r.HasAnyProxy() {
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(targetScheme)) {
	case "https", "wss":
		if r.HTTPS.Valid() {
			return r.HTTPS
		}
		if r.HTTP.Valid() {
			return r.HTTP
		}
		if r.SOCKS5.Valid() {
			return r.SOCKS5
		}
	default:
		if r.HTTP.Valid() {
			return r.HTTP
		}
		if r.HTTPS.Valid() {
			return r.HTTPS
		}
		if r.SOCKS5.Valid() {
			return r.SOCKS5
		}
	}
	return nil
}

// RouteFingerprint 生成不含明文密码的路由指纹，用于判定重连/热切是否真正改变有效出口。
func (r *ResolvedProxy) RouteFingerprint(profile HTTPProfile) string {
	if r == nil {
		return "nil"
	}
	if !r.EffectiveForProfile(profile) {
		return "direct|" + r.Mode
	}
	return fmt.Sprintf("%s|http=%s|https=%s|socks=%s|auth=%t|priv=%t|bypass=%s",
		r.Mode,
		r.HTTP.RedactedURL(),
		r.HTTPS.RedactedURL(),
		r.SOCKS5.RedactedURL(),
		r.HasAuth,
		r.BypassPrivateRanges,
		strings.Join(r.BypassEntries, ","),
	)
}
