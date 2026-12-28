package transport

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/ctxkey"
	xGrpc "github.com/bamboo-services/bamboo-base-go/plugins/grpc/v2"
	"github.com/coder/websocket"
	"google.golang.org/grpc"
)

// ==============================
// 导出常量、状态枚举与配置结构
// ==============================

// 冻结的 VerdorHub 控制面与数据面路径、帧类型及吊销原因常量。
const (
	// HubDaemonControlWSPath 锁定 Daemon 外拨常驻控制连接的固定路径。
	HubDaemonControlWSPath = "/bridge/v1/relay/daemon/control"
	// HubDaemonDataWSPath 锁定 Daemon 反向拨入数据盲转发通道的默认路径。
	HubDaemonDataWSPath = "/bridge/v1/relay/daemon/data"

	hubFrameRegisterControl  = "register_control"
	hubFrameRegisterAck      = "register_ack"
	hubFrameConnectRequest   = "connect_request"
	hubFrameEndpointsUpdated = "endpoints_updated"
	hubFramePing             = "ping"
	hubFramePong             = "pong"
	hubFrameRevokeNotice     = "revoke_notice"

	hubRevokeReasonTokenRevoked            = "token_revoked"
	hubRevokeReasonNodeRemoved             = "node_removed"
	hubRevokeReasonReplacedByNewConn       = "replaced_by_new_connection"
	hubMaxControlFrameBytes          int64 = 64 * 1024
)

// HubConnectorState 描述 [HubConnector] 控制连接器的当前运行状态。
type HubConnectorState string

// [HubConnector] 状态枚举常量。
const (
	HubStateDisconnected HubConnectorState = "disconnected" // 尚未连接或处于重连退避等待中
	HubStateConnecting   HubConnectorState = "connecting"   // 正在外拨控制 WebSocket 并完成注册握手
	HubStateConnected    HubConnectorState = "connected"    // 已收到 register_ack，控制通道在线活跃
	HubStateRevoked      HubConnectorState = "revoked"      // 因 401/403 或 token_revoked/node_removed 永久止连
	HubStateStopped      HubConnectorState = "stopped"      // 已主动停机关闭
)

// IdentityProvider 动态提供宿主机持久化静态身份与 X25519 密钥对。
type IdentityProvider func(ctx context.Context) (*contracts.HostIdentity, error)

// DirectMetaProvider 动态返回已签名的直连候选端点与叶证书指纹快照（未开启直连或禁止向 Hub 上报时返回 nil）。
type DirectMetaProvider func(ctx context.Context) *contracts.SignedDirectMetadata

// HubEndpointsPusher 是支持向在线 VerdorHub 控制通道非阻塞推送 endpoints_updated 帧的可选扩展接口（design/0085）。
type HubEndpointsPusher interface {
	// PushEndpointsUpdated 以非阻塞最新覆盖方式投递待推送的已签名直连元数据快照。
	PushEndpointsUpdated(meta *contracts.SignedDirectMetadata)
}

// HubProxyNotifier 是支持响应网络代理配置变更并触发控制通道平滑重拨的可选扩展接口（design/0089 §4.1）。
type HubProxyNotifier interface {
	// OnNetworkProxyChanged 在目标 Hub 端点的有效出口代理路由发生变化时唤醒退避并平滑重连，返回是否实际触发重拨。
	OnNetworkProxyChanged(ctx context.Context) bool
}

// HubConnectorConfig 描述构造 [HubConnector] 所需的端点、身份、凭据、虚拟监听器与超时参数。
type HubConnectorConfig struct {
	Endpoint           string                                       // VerdorHub 服务基础地址（http(s):// 或 ws(s)://）
	IdentityProvider   IdentityProvider                             // 必填，读取宿主机 daemon_id、hostname 与 X25519 密钥对
	TokenProvider      TokenProvider                                // 必填，读取 auth.Relay.NodeCredential（支持原样、env:VAR 与 ${VAR}）
	Listener           *HubVirtualListener                          // 必填，接收解密后 yamux 逻辑流的虚拟监听器
	HTTPClient         *http.Client                                 // 可选自定义 HTTP 客户端
	NetworkProxy       *netproxy.Manager                            // 可选全链路网络代理中枢（ProfileApp；未传 HTTPClient 时自动创建动态客户端）
	Logger             *slog.Logger                                 // 可选结构化日志器；为空时回落至 slog.Default()
	DialTimeout        time.Duration                                // 可选控制/数据 WS 拨号超时（默认 10s）
	HandshakeTimeout   time.Duration                                // 可选 Noise NK 握手超时（默认 15s）
	InitialBackoff     time.Duration                                // 可选初始指数退避时长（默认 1s）
	MaxBackoff         time.Duration                                // 可选最大指数退避时长（默认 30s）
	DirectMetaProvider DirectMetaProvider                           // 可选：在 register_control 握手时附带已签名的候选直连元数据
	OnStateChange      func(state HubConnectorState, reason string) // 可选状态变更观测回调
}

// HubRelayPluginConfig 描述将 VerdorHub 零知识中继接入装配为 bamboo-base xGrpc Worker 插件的配置。
type HubRelayPluginConfig struct {
	Key                    ctxkey.Key                                   // 可选自定义插件键；无效时默认使用 [PluginKeyHubRelay]
	Endpoint               string                                       // VerdorHub 服务基础地址
	IdentityProvider       IdentityProvider                             // 读取宿主机静态身份回调
	TokenProvider          TokenProvider                                // 读取 Relay 节点凭据回调
	Services               Services                                     // 暴露给中继客户端的全套 verdor.core.v1 服务实现
	Requires               []ctxkey.Key                                 // 前置依赖插件键列表
	HTTPClient             *http.Client                                 // 可选自定义 HTTP 客户端
	NetworkProxy           *netproxy.Manager                            // 可选全链路网络代理中枢（ProfileApp）
	Logger                 *slog.Logger                                 // 可选结构化日志器
	DialTimeout            time.Duration                                // 可选拨号超时
	HandshakeTimeout       time.Duration                                // 可选 Noise 握手超时
	InitialBackoff         time.Duration                                // 可选初始重连退避时长
	MaxBackoff             time.Duration                                // 可选最大重连退避时长
	DisableHTTP1Connect    bool                                         // 可选回滚开关：为 true 时禁用 HTTP/1.1 Connect JSON Bridge，仅保留 HTTP/2 gRPC 分流
	SettingsLocaleProvider rpcerr.SettingsLocaleProvider                // 可选节点持久化默认语言提供器（design/0080）
	DirectMetaProvider     DirectMetaProvider                           // 可选：在 register_control 握手时附带已签名的候选直连元数据
	OnStateChange          func(state HubConnectorState, reason string) // 可选状态变更观测回调
}

// ==============================
// 导出 URL 派生、凭据解析与插件构造器
// ==============================

// DeriveHubWSBaseURL 将 VerdorHub 端点地址规范化为无尾部斜杠的 WebSocket 基础地址：
// `https://` 转换为 `wss://`，`http://` 转换为 `ws://`，已为 `ws://` 或 `wss://` 时原样保留。
func DeriveHubWSBaseURL(endpoint string) (string, error) {
	raw := strings.TrimSpace(endpoint)
	if raw == "" {
		return "", fmt.Errorf("%w: hub endpoint is empty", contracts.ErrConfigInvalid)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("%w: parse hub endpoint %q: %v", contracts.ErrConfigInvalid, raw, err)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	case "wss", "ws":
		u.Scheme = strings.ToLower(u.Scheme)
	default:
		return "", fmt.Errorf("%w: unsupported hub endpoint scheme %q", contracts.ErrConfigInvalid, u.Scheme)
	}
	if strings.TrimSpace(u.Host) == "" {
		return "", fmt.Errorf("%w: hub endpoint host is empty", contracts.ErrConfigInvalid)
	}
	u.RawQuery = ""
	u.Fragment = ""
	return strings.TrimRight(u.String(), "/"), nil
}

// ResolveRelayCredential 解析 `auth.Relay.NodeCredential` 中的节点凭据：
//   - 支持 `env:VAR_NAME` 前缀按环境变量读取；
//   - 支持 `${VAR_NAME}` 占位符展开（与 `internal/config` 凭据语法一致）；
//   - 其余非空字符串按原样去空白返回，严禁 `!command` 命令执行语法。
func ResolveRelayCredential(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: relay node credential is empty", contracts.ErrConfigInvalid)
	}
	if strings.HasPrefix(trimmed, "!") {
		return "", fmt.Errorf("%w: shell command credentials (!command) are forbidden", contracts.ErrConfigInvalid)
	}
	if strings.HasPrefix(trimmed, "env:") {
		envName := strings.TrimSpace(strings.TrimPrefix(trimmed, "env:"))
		if envName == "" {
			return "", fmt.Errorf("%w: empty env: variable name in relay credential", contracts.ErrConfigInvalid)
		}
		val, ok := os.LookupEnv(envName)
		val = strings.TrimSpace(val)
		if !ok || val == "" {
			return "", fmt.Errorf("%w: relay credential env %q is not set or empty", contracts.ErrConfigInvalid, envName)
		}
		if strings.HasPrefix(val, "!") {
			return "", fmt.Errorf("%w: resolved relay credential must not start with !command", contracts.ErrConfigInvalid)
		}
		return val, nil
	}

	var resolveErr error
	expanded := relayEnvVarRegex.ReplaceAllStringFunc(trimmed, func(match string) string {
		if resolveErr != nil {
			return match
		}
		sub := relayEnvVarRegex.FindStringSubmatch(match)
		if len(sub) != 2 {
			return match
		}
		envName := sub[1]
		val, ok := os.LookupEnv(envName)
		if !ok || strings.TrimSpace(val) == "" {
			resolveErr = fmt.Errorf("%w: referenced environment variable %q is not set or empty", contracts.ErrConfigInvalid, envName)
			return match
		}
		return val
	})
	if resolveErr != nil {
		return "", resolveErr
	}
	expanded = strings.TrimSpace(expanded)
	if expanded == "" {
		return "", fmt.Errorf("%w: resolved relay credential is empty", contracts.ErrConfigInvalid)
	}
	if strings.HasPrefix(expanded, "!") {
		return "", fmt.Errorf("%w: resolved relay credential must not start with !command", contracts.ErrConfigInvalid)
	}
	return expanded, nil
}

// HubConnector 维护 Daemon 到 VerdorHub 的常驻控制 WebSocket 连接、指数退避重连与反向数据隧道调度。
//
// 所有网络拨号与重连均在后台协程中异步执行，绝不阻塞调用方或影响本机 UDS 服务可用性；
// 遇到 HTTP 401/403 或 `revoke_notice(token_revoked|node_removed)` 时永久止连并切断既有隧道，
// 遇到 `replaced_by_new_connection` 或网络中断时按 `1s → 2s → 4s → ... → 30s` 指数退避重试。
type HubConnector struct {
	wsBaseURL          string
	controlURL         string
	identityProvider   IdentityProvider
	tokenProvider      TokenProvider
	listener           *HubVirtualListener
	httpClient         *http.Client
	proxyMgr           *netproxy.Manager
	lastProxyRoute     string
	logger             *slog.Logger
	dialTimeout        time.Duration
	handshakeTimeout   time.Duration
	initialBackoff     time.Duration
	maxBackoff         time.Duration
	directMetaProvider DirectMetaProvider
	onStateChange      func(state HubConnectorState, reason string)

	endpointsUpdateCh chan *contracts.SignedDirectMetadata
	proxyWakeCh       chan struct{}

	stateMu sync.RWMutex
	state   HubConnectorState

	runMu            sync.Mutex
	started          bool
	ctrlStopped      bool
	stopped          bool
	ctrlCtx          context.Context
	ctrlCancel       context.CancelFunc
	dataCtx          context.Context
	dataCancel       context.CancelFunc
	activeCtrl       *websocket.Conn
	activeDialCancel context.CancelFunc
	ctrlWG           sync.WaitGroup
	dataWG           sync.WaitGroup
}

// NewHubConnector 校验参数并构造一个尚未开始网络拨号的 [HubConnector] 实例。
func NewHubConnector(cfg HubConnectorConfig) (*HubConnector, error) {
	wsBase, err := DeriveHubWSBaseURL(cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	if cfg.IdentityProvider == nil {
		return nil, fmt.Errorf("%w: IdentityProvider is required", contracts.ErrInvalidArgument)
	}
	if cfg.TokenProvider == nil {
		return nil, fmt.Errorf("%w: TokenProvider is required", contracts.ErrInvalidArgument)
	}
	if cfg.Listener == nil {
		return nil, fmt.Errorf("%w: HubVirtualListener is required", contracts.ErrInvalidArgument)
	}

	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultHubDialTimeout
	}
	handshakeTimeout := cfg.HandshakeTimeout
	if handshakeTimeout <= 0 {
		handshakeTimeout = defaultHubHandshakeTimeout
	}
	initialBackoff := cfg.InitialBackoff
	if initialBackoff <= 0 {
		initialBackoff = defaultHubInitialBackoff
	}
	maxBackoff := cfg.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultHubMaxBackoff
	}
	if maxBackoff < initialBackoff {
		maxBackoff = initialBackoff
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	controlURL := wsBase + HubDaemonControlWSPath
	httpClient := cfg.HTTPClient
	if httpClient == nil && cfg.NetworkProxy != nil {
		httpClient = cfg.NetworkProxy.HTTPClient(netproxy.ProfileApp, 0)
	}
	var lastRoute string
	if cfg.NetworkProxy != nil {
		lastRoute = effectiveHubRouteFingerprint(cfg.NetworkProxy.Snapshot(), controlURL)
	}

	return &HubConnector{
		wsBaseURL:          wsBase,
		controlURL:         controlURL,
		identityProvider:   cfg.IdentityProvider,
		tokenProvider:      cfg.TokenProvider,
		listener:           cfg.Listener,
		httpClient:         httpClient,
		proxyMgr:           cfg.NetworkProxy,
		lastProxyRoute:     lastRoute,
		logger:             logger,
		dialTimeout:        dialTimeout,
		handshakeTimeout:   handshakeTimeout,
		initialBackoff:     initialBackoff,
		maxBackoff:         maxBackoff,
		directMetaProvider: cfg.DirectMetaProvider,
		onStateChange:      cfg.OnStateChange,
		endpointsUpdateCh:  make(chan *contracts.SignedDirectMetadata, 1),
		proxyWakeCh:        make(chan struct{}, 1),
		state:              HubStateDisconnected,
	}, nil
}

// Start 在独立后台协程中启动控制通道外拨与指数退避循环，调用立即返回且零阻塞。
// 重复调用具备幂等性。
func (c *HubConnector) Start(parentCtx context.Context) error {
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	c.runMu.Lock()
	if c.stopped {
		c.runMu.Unlock()
		return errors.New("transport: hub connector already stopped")
	}
	if c.started {
		c.runMu.Unlock()
		return nil
	}
	c.started = true
	c.ctrlCtx, c.ctrlCancel = context.WithCancel(parentCtx)
	c.dataCtx, c.dataCancel = context.WithCancel(parentCtx)
	c.ctrlWG.Add(1)
	c.runMu.Unlock()

	go func() {
		defer c.ctrlWG.Done()
		c.controlLoop()
	}()
	return nil
}

// State 返回连接器当前的最新运行状态（并发安全）。
func (c *HubConnector) State() HubConnectorState {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.state
}

// SetNetworkProxy 动态注入或更新控制/数据 WebSocket 使用的全链路网络代理中枢（ProfileApp）；
// 若连接器已启动且目标 Hub 端点的有效出口路由发生变化，将自动触发平滑重拨。
func (c *HubConnector) SetNetworkProxy(mgr *netproxy.Manager) {
	if c == nil {
		return
	}
	var cli *http.Client
	if mgr != nil {
		cli = mgr.HTTPClient(netproxy.ProfileApp, 0)
	}
	c.runMu.Lock()
	c.proxyMgr = mgr
	c.httpClient = cli
	started := c.started && !c.stopped && !c.ctrlStopped
	c.runMu.Unlock()
	if started {
		c.NotifyProxyChanged()
	}
}

// OnNetworkProxyChanged 响应网络代理配置热变更，在当前 Hub 端点有效代理路由变更时
// 唤醒退避等待并平滑断开旧控制连接以立即重拨（design/0089 §4.1）。
func (c *HubConnector) OnNetworkProxyChanged(_ context.Context) bool {
	return c.NotifyProxyChanged()
}

// NotifyProxyChanged 检查当前 Hub 端点的有效代理出口是否变化（未绑定 proxyMgr 时无条件触发），
// 并在连接器处于活跃或退避态时立即唤醒重连与平滑断开旧控制通道；已吊销或已停机时安全忽略。
func (c *HubConnector) NotifyProxyChanged() bool {
	if c == nil {
		return false
	}
	if state := c.State(); state == HubStateRevoked || state == HubStateStopped {
		return false
	}

	c.runMu.Lock()
	if !c.started || c.stopped || c.ctrlStopped {
		c.runMu.Unlock()
		return false
	}
	if c.proxyMgr != nil {
		newRoute := effectiveHubRouteFingerprint(c.proxyMgr.Snapshot(), c.controlURL)
		if newRoute == c.lastProxyRoute {
			c.runMu.Unlock()
			return false
		}
		c.lastProxyRoute = newRoute
	}
	ws := c.activeCtrl
	dialCancel := c.activeDialCancel
	cli := c.httpClient
	c.runMu.Unlock()

	if cli != nil {
		cli.CloseIdleConnections()
	}
	select {
	case c.proxyWakeCh <- struct{}{}:
	default:
	}
	if dialCancel != nil {
		dialCancel()
	}
	if ws != nil {
		_ = ws.Close(websocket.StatusGoingAway, "network proxy changed")
		_ = ws.CloseNow()
	}
	return true
}

// PushEndpointsUpdated 以非阻塞方式向当前活跃的 VerdorHub 控制通道推送 endpoints_updated 帧（最新值覆盖合并）。
// 当控制通道尚未上线时安全静默跳过，待重连后由 register_control 携带最新签名元数据。
func (c *HubConnector) PushEndpointsUpdated(meta *contracts.SignedDirectMetadata) {
	if c == nil || c.endpointsUpdateCh == nil {
		return
	}
	cloned := cloneSignedDirectMetadata(meta)
	// 仅保留最新一份待推送快照，绝不阻塞调用方。
	select {
	case <-c.endpointsUpdateCh:
	default:
	}
	select {
	case c.endpointsUpdateCh <- cloned:
	default:
	}
}

// StopControl 停止控制通道连接与后台退避重连循环，使节点不再接纳新的 `connect_request`，
// 但不主动关闭 [HubVirtualListener]，供优雅停机或排空阶段先行收口控制面。
func (c *HubConnector) StopControl() {
	c.runMu.Lock()
	if c.ctrlStopped {
		c.runMu.Unlock()
		return
	}
	c.ctrlStopped = true
	cancel := c.ctrlCancel
	ws := c.activeCtrl
	c.runMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if ws != nil {
		_ = ws.Close(websocket.StatusGoingAway, "daemon shutting down")
		_ = ws.CloseNow()
	}
}

// Stop 彻底停止控制循环、中止全部在途数据拨号/握手与既有加密隧道，
// 并在 ctx 预算内等待全部后台协程退出。重复调用具备幂等性。
func (c *HubConnector) Stop(ctx context.Context) error {
	c.StopControl()

	c.runMu.Lock()
	c.stopped = true
	dataCancel := c.dataCancel
	c.runMu.Unlock()

	if dataCancel != nil {
		dataCancel()
	}
	c.listener.CloseActiveSessions()
	c.setState(HubStateStopped, "stopped")

	done := make(chan struct{})
	go func() {
		c.ctrlWG.Wait()
		c.dataWG.Wait()
		close(done)
	}()

	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// NewHubRelayPlugin 构建基于 [HubVirtualListener] 与 [HubConnector] 的 bamboo-base Worker 插件元信息与工厂函数，
// 复用 `xGrpc.New(...)` + [RegisterAllServices] + [DefaultServerOptions] 暴露全套 `verdor.core.v1` 服务。
//
// 该插件在 [Start] 阶段绝不执行同步外拨，保障 Hub 不可达或凭证吊销时本机 UDS 与所有本地功能 100% 自治可用。
func NewHubRelayPlugin(cfg HubRelayPluginConfig) (application.PluginInfo, func() application.RunnablePlugin) {
	key := cfg.Key
	if !key.IsValid() {
		key = PluginKeyHubRelay
	}

	info := application.PluginInfo{
		Key:      key,
		Name:     "VerdorGRPC_HubRelay",
		Mode:     application.ModeWorker,
		Requires: append([]ctxkey.Key(nil), cfg.Requires...),
	}

	cfgSnapshot := cfg
	cfgSnapshot.Key = key
	cfgSnapshot.Requires = append([]ctxkey.Key(nil), cfg.Requires...)

	factory := func() application.RunnablePlugin {
		return &hubRelayPlugin{
			cfg: cfgSnapshot,
		}
	}
	return info, factory
}

// ==============================
// 私有控制循环、数据隧道调度与插件包装器
// ==============================

const (
	defaultHubDialTimeout           = 10 * time.Second // 默认 WebSocket 拨号超时
	defaultHubHandshakeTimeout      = 15 * time.Second // 默认 Noise NK 握手超时
	defaultHubControlWriteWait      = 10 * time.Second // 默认控制帧写超时
	defaultHubInitialBackoff        = 1 * time.Second  // 默认重连初始退避时长
	defaultHubMaxBackoff            = 30 * time.Second // 默认重连最大退避时长
	defaultHubHTTPReadHeaderTimeout = 10 * time.Second // 默认 HTTP/1.1 Connect 请求头读超时
)

var relayEnvVarRegex = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

type hubControlEnvelope struct {
	Type string `json:"type"`
}

type hubDirectEndpointHint struct {
	Kind string `json:"kind"`
	Addr string `json:"addr"`
}

type hubRegisterControlFrame struct {
	Type               string                  `json:"type"`
	DaemonID           string                  `json:"daemon_id"`
	Hostname           string                  `json:"hostname"`
	OSArch             string                  `json:"os_arch"`
	DaemonStaticPubKey string                  `json:"daemon_static_pubkey"`
	DirectEndpoints    []hubDirectEndpointHint `json:"direct_endpoints,omitempty"`
	DirectCertSHA256   string                  `json:"direct_cert_sha256,omitempty"`
	DirectMetaTsMs     int64                   `json:"direct_meta_ts_ms,omitempty"`
	DirectMetaSig      string                  `json:"direct_meta_sig,omitempty"`
}

type hubEndpointsUpdatedFrame struct {
	Type             string                  `json:"type"`
	DirectEndpoints  []hubDirectEndpointHint `json:"direct_endpoints,omitempty"`
	DirectCertSHA256 string                  `json:"direct_cert_sha256,omitempty"`
	DirectMetaTsMs   int64                   `json:"direct_meta_ts_ms,omitempty"`
	DirectMetaSig    string                  `json:"direct_meta_sig,omitempty"`
}

type hubRegisterAckFrame struct {
	Type                 string `json:"type"`
	ConnGen              uint64 `json:"conn_gen"`
	HeartbeatIntervalSec int64  `json:"heartbeat_interval_sec"`
}

type hubConnectRequestFrame struct {
	Type            string `json:"type"`
	SessionID       string `json:"session_id"`
	DaemonTicket    string `json:"daemon_ticket"`
	RelayWSPath     string `json:"relay_ws_path"`
	ExpiresAtUnixMs int64  `json:"expires_at_unix_ms"`
}

type hubPingFrame struct {
	Type string `json:"type"`
	TsMs int64  `json:"ts_ms"`
}

type hubPongFrame struct {
	Type string `json:"type"`
	TsMs int64  `json:"ts_ms"`
}

type hubRevokeNoticeFrame struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

type controlRunOutcome struct {
	permanentStop bool   // 标识是否因 401/403 或 token_revoked/node_removed 需要永久止连
	registered    bool   // 标识本轮连接是否已成功收到 register_ack
	reason        string // 结束原因摘要
}

func (c *HubConnector) setState(state HubConnectorState, reason string) {
	c.stateMu.Lock()
	prev := c.state
	c.state = state
	c.stateMu.Unlock()

	if prev != state && c.onStateChange != nil {
		c.onStateChange(state, reason)
	}
}

func (c *HubConnector) controlLoop() {
	backoff := c.initialBackoff
	wasReplaced := false

	for {
		if c.ctrlCtx.Err() != nil {
			return
		}
		// 新一轮拨号开始前排空残留唤醒信号，确保本轮使用最新动态代理传输层。
		select {
		case <-c.proxyWakeCh:
		default:
		}

		outcome := c.runSingleControlSession()
		if c.ctrlCtx.Err() != nil {
			return
		}
		if outcome.permanentStop {
			c.runMu.Lock()
			if c.dataCancel != nil {
				c.dataCancel()
			}
			c.runMu.Unlock()
			c.listener.CloseActiveSessions()
			c.setState(HubStateRevoked, outcome.reason)
			c.logger.Warn("hub relay permanently stopped reconnecting",
				"reason", outcome.reason, "control_url", c.controlURL)
			return
		}

		if outcome.reason == hubRevokeReasonReplacedByNewConn {
			if !wasReplaced {
				backoff = c.initialBackoff
				wasReplaced = true
			}
		} else {
			wasReplaced = false
			if outcome.registered {
				backoff = c.initialBackoff
			}
		}
		c.setState(HubStateDisconnected, outcome.reason)

		timer := time.NewTimer(backoff)
		select {
		case <-c.ctrlCtx.Done():
			timer.Stop()
			return
		case <-c.proxyWakeCh:
			timer.Stop()
			backoff = c.initialBackoff
			wasReplaced = false
			continue
		case <-timer.C:
		}

		backoff *= 2
		if backoff > c.maxBackoff {
			backoff = c.maxBackoff
		}
	}
}

func (c *HubConnector) runSingleControlSession() controlRunOutcome {
	c.setState(HubStateConnecting, "dialing")

	ident, err := c.identityProvider(c.ctrlCtx)
	if err != nil || ident == nil {
		return controlRunOutcome{reason: fmt.Sprintf("load identity failed: %v", err)}
	}
	privKey, pubKey, err := decodeHostStaticKeypair(ident)
	if err != nil {
		return controlRunOutcome{reason: fmt.Sprintf("decode static keypair failed: %v", err)}
	}

	rawCred, err := c.tokenProvider(c.ctrlCtx)
	if err != nil {
		return controlRunOutcome{reason: fmt.Sprintf("load relay credential failed: %v", err)}
	}
	token, err := ResolveRelayCredential(rawCred)
	if err != nil {
		return controlRunOutcome{reason: fmt.Sprintf("resolve relay credential failed: %v", err)}
	}

	dialCtx, dialCancel := context.WithTimeout(c.ctrlCtx, c.dialTimeout)
	c.setActiveDialCancel(dialCancel)
	wsConn, resp, dialErr := websocket.Dial(dialCtx, c.controlURL, &websocket.DialOptions{
		HTTPHeader: http.Header{
			"Authorization": []string{"Bearer " + token},
		},
		HTTPClient: c.currentHTTPClient(),
	})
	c.clearActiveDialCancel(dialCancel)
	dialCancel()
	if dialErr != nil {
		if resp != nil && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
			if c.isProxiedPlainWSForbidden(resp) {
				return controlRunOutcome{
					permanentStop: false,
					reason:        "proxied_ws_http_403",
				}
			}
			return controlRunOutcome{
				permanentStop: true,
				reason:        fmt.Sprintf("http_%d", resp.StatusCode),
			}
		}
		return controlRunOutcome{reason: fmt.Sprintf("control dial failed: %v", dialErr)}
	}

	c.setActiveControl(wsConn)
	defer func() {
		c.clearActiveControl(wsConn)
		_ = wsConn.CloseNow()
	}()

	wsConn.SetReadLimit(hubMaxControlFrameBytes)

	var writeMu sync.Mutex
	writeJSON := func(frame any) error {
		payload, mErr := json.Marshal(frame)
		if mErr != nil {
			return mErr
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		wCtx, wCancel := context.WithTimeout(c.ctrlCtx, defaultHubControlWriteWait)
		defer wCancel()
		return wsConn.Write(wCtx, websocket.MessageText, payload)
	}

	hostname := strings.TrimSpace(ident.Hostname)
	if hostname == "" {
		hostname, _ = os.Hostname()
	}
	regFrame := hubRegisterControlFrame{
		Type:               hubFrameRegisterControl,
		DaemonID:           ident.DaemonID,
		Hostname:           hostname,
		OSArch:             runtime.GOOS + "/" + runtime.GOARCH,
		DaemonStaticPubKey: base64.StdEncoding.EncodeToString(pubKey),
	}
	if c.directMetaProvider != nil {
		if meta := c.directMetaProvider(c.ctrlCtx); meta != nil {
			regFrame.DirectEndpoints = toHubDirectEndpointHints(meta.Endpoints)
			regFrame.DirectCertSHA256 = strings.ToLower(strings.TrimSpace(meta.CertSHA256))
			regFrame.DirectMetaTsMs = meta.TsMs
			if len(meta.Sig) > 0 {
				regFrame.DirectMetaSig = base64.StdEncoding.EncodeToString(meta.Sig)
			}
		}
	}
	if err := writeJSON(regFrame); err != nil {
		return controlRunOutcome{reason: fmt.Sprintf("write register_control failed: %v", err)}
	}

	registered := false
	// 首包等待 register_ack 阶段同样施加有限超时，防止半开连接或静默反代导致控制循环永久挂死。
	readTimeout := c.handshakeTimeout
	if readTimeout <= 0 {
		readTimeout = defaultHubHandshakeTimeout
	}

	var lastRecvUnixNano atomic.Int64
	lastRecvUnixNano.Store(time.Now().UnixNano())
	ctrlSessionCtx, ctrlSessionCancel := context.WithCancel(c.ctrlCtx)
	var probeWG sync.WaitGroup
	var probeStarted bool
	var endpointsPumpStarted bool
	defer func() {
		ctrlSessionCancel()
		probeWG.Wait()
	}()

	startEndpointsUpdatePump := func() {
		if endpointsPumpStarted || c.endpointsUpdateCh == nil {
			return
		}
		endpointsPumpStarted = true
		probeWG.Add(1)
		go func() {
			defer probeWG.Done()
			for {
				select {
				case <-ctrlSessionCtx.Done():
					return
				case meta := <-c.endpointsUpdateCh:
					frame := hubEndpointsUpdatedFrame{
						Type: hubFrameEndpointsUpdated,
					}
					if meta != nil {
						frame.DirectEndpoints = toHubDirectEndpointHints(meta.Endpoints)
						frame.DirectCertSHA256 = strings.ToLower(strings.TrimSpace(meta.CertSHA256))
						frame.DirectMetaTsMs = meta.TsMs
						if len(meta.Sig) > 0 {
							frame.DirectMetaSig = base64.StdEncoding.EncodeToString(meta.Sig)
						}
					}
					if wErr := writeJSON(frame); wErr != nil && ctrlSessionCtx.Err() == nil {
						c.logger.Debug("hub relay write endpoints_updated failed", "error", wErr)
					}
				}
			}
		}()
	}

	startIdlePingProbe := func(hbInterval time.Duration) {
		if probeStarted || hbInterval <= 0 {
			return
		}
		probeStarted = true
		probeWG.Add(1)
		go func() {
			defer probeWG.Done()
			ticker := time.NewTicker(hbInterval)
			defer ticker.Stop()
			pingWait := hbInterval / 2
			if pingWait < 5*time.Second {
				pingWait = 5 * time.Second
			}
			if pingWait > 15*time.Second {
				pingWait = 15 * time.Second
			}
			for {
				select {
				case <-ctrlSessionCtx.Done():
					return
				case <-ticker.C:
					if time.Since(time.Unix(0, lastRecvUnixNano.Load())) < hbInterval {
						continue
					}
					pCtx, pCancel := context.WithTimeout(ctrlSessionCtx, pingWait)
					pErr := wsConn.Ping(pCtx)
					pCancel()
					if pErr != nil && ctrlSessionCtx.Err() == nil {
						c.logger.Warn("hub relay control idle ping failed", "error", pErr)
						_ = wsConn.CloseNow()
						return
					}
					lastRecvUnixNano.Store(time.Now().UnixNano())
				}
			}
		}()
	}

	for {
		var (
			rCtx    = ctrlSessionCtx
			rCancel context.CancelFunc
		)
		if readTimeout > 0 {
			rCtx, rCancel = context.WithTimeout(ctrlSessionCtx, readTimeout)
		}
		typ, raw, readErr := wsConn.Read(rCtx)
		if rCancel != nil {
			rCancel()
		}
		if readErr != nil {
			return controlRunOutcome{
				registered: registered,
				reason:     fmt.Sprintf("control read closed: %v", readErr),
			}
		}
		lastRecvUnixNano.Store(time.Now().UnixNano())
		if typ != websocket.MessageText {
			continue
		}

		var env hubControlEnvelope
		if err := json.Unmarshal(raw, &env); err != nil {
			continue
		}

		switch strings.TrimSpace(env.Type) {
		case hubFrameRegisterAck:
			var ack hubRegisterAckFrame
			if json.Unmarshal(raw, &ack) == nil {
				registered = true
				rt := 60 * time.Second
				hbInterval := 30 * time.Second
				if ack.HeartbeatIntervalSec > 0 {
					hbInterval = time.Duration(ack.HeartbeatIntervalSec) * time.Second
					if candidate := hbInterval * 3; candidate > rt {
						rt = candidate
					}
				}
				readTimeout = rt
				startIdlePingProbe(hbInterval)
				startEndpointsUpdatePump()
				c.setState(HubStateConnected, fmt.Sprintf("conn_gen=%d", ack.ConnGen))
			}

		case hubFramePing:
			var ping hubPingFrame
			_ = json.Unmarshal(raw, &ping)
			ts := ping.TsMs
			if ts == 0 {
				ts = time.Now().UTC().UnixMilli()
			}
			if err := writeJSON(hubPongFrame{
				Type: hubFramePong,
				TsMs: ts,
			}); err != nil {
				return controlRunOutcome{
					registered: registered,
					reason:     fmt.Sprintf("write pong failed: %v", err),
				}
			}

		case hubFrameConnectRequest:
			var req hubConnectRequestFrame
			if json.Unmarshal(raw, &req) != nil || strings.TrimSpace(req.DaemonTicket) == "" {
				continue
			}
			c.spawnDataTunnel(req, privKey, pubKey)

		case hubFrameRevokeNotice:
			var notice hubRevokeNoticeFrame
			_ = json.Unmarshal(raw, &notice)
			reason := strings.TrimSpace(notice.Reason)
			switch reason {
			case hubRevokeReasonTokenRevoked, hubRevokeReasonNodeRemoved:
				return controlRunOutcome{
					permanentStop: true,
					registered:    registered,
					reason:        reason,
				}
			case hubRevokeReasonReplacedByNewConn:
				return controlRunOutcome{
					permanentStop: false,
					registered:    false, // 被替换后从初始退避开始重试，避免与另一连接热循环碰撞
					reason:        reason,
				}
			default:
				return controlRunOutcome{
					permanentStop: false,
					registered:    registered,
					reason:        "revoke_notice:" + reason,
				}
			}
		}
	}
}

func (c *HubConnector) spawnDataTunnel(req hubConnectRequestFrame, privKey, pubKey []byte) {
	c.runMu.Lock()
	if c.stopped || c.dataCtx == nil || c.dataCtx.Err() != nil {
		c.runMu.Unlock()
		return
	}
	c.dataWG.Add(1)
	dataCtx := c.dataCtx
	c.runMu.Unlock()

	privCopy := append([]byte(nil), privKey...)
	pubCopy := append([]byte(nil), pubKey...)

	go func() {
		defer c.dataWG.Done()
		c.serveDataTunnel(dataCtx, req, privCopy, pubCopy)
	}()
}

func (c *HubConnector) serveDataTunnel(ctx context.Context, req hubConnectRequestFrame, privKey, pubKey []byte) {
	dataURL := c.buildDataURL(req.RelayWSPath, req.DaemonTicket)

	dialCtx, dialCancel := context.WithTimeout(ctx, c.dialTimeout)
	wsConn, _, err := websocket.Dial(dialCtx, dataURL, &websocket.DialOptions{
		HTTPClient: c.currentHTTPClient(),
	})
	dialCancel()
	if err != nil {
		// 剥离 *url.Error 中包含 ?ticket=... 的完整 URL，严禁将一次性票据明文写入日志。
		safeErr := err
		var urlErr *url.Error
		if errors.As(err, &urlErr) && urlErr.Err != nil {
			safeErr = urlErr.Err
		}
		c.logger.Debug("hub relay data dial failed",
			"session_id", req.SessionID, "error", safeErr)
		return
	}

	hsCtx, hsCancel := context.WithTimeout(ctx, c.handshakeTimeout)
	noiseConn, err := HandshakeNoiseNKResponder(hsCtx, wsConn, privKey, pubKey)
	hsCancel()
	if err != nil {
		_ = wsConn.CloseNow()
		c.logger.Debug("hub relay noise nk handshake failed",
			"session_id", req.SessionID, "error", err)
		return
	}

	if serveErr := c.listener.ServeEncryptedConn(ctx, noiseConn); serveErr != nil &&
		ctx.Err() == nil &&
		!errors.Is(serveErr, io.EOF) &&
		!errors.Is(serveErr, net.ErrClosed) {
		c.logger.Warn("hub relay data tunnel closed with error",
			"session_id", req.SessionID, "error", serveErr)
	}
}

func (c *HubConnector) buildDataURL(relayWSPath, daemonTicket string) string {
	path := strings.TrimSpace(relayWSPath)
	if path == "" {
		path = HubDaemonDataWSPath
	} else if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	return c.wsBaseURL + path + sep + "ticket=" + url.QueryEscape(strings.TrimSpace(daemonTicket))
}

func (c *HubConnector) currentHTTPClient() *http.Client {
	c.runMu.Lock()
	cli := c.httpClient
	c.runMu.Unlock()
	return cli
}

// isProxiedPlainWSForbidden 判定控制通道收到的 HTTP 403 是否属于明文 ws:// 经由 HTTP 代理转发被代理拒收的场景：
// 此类 403 并非 Hub 吊销节点凭据，应按可恢复连接错误走退避重连，避免误入永久 HubStateRevoked 锁死。
func (c *HubConnector) isProxiedPlainWSForbidden(resp *http.Response) bool {
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		return false
	}
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(c.controlURL)), "ws://") {
		return false
	}
	if c.isControlRoutedViaProxy() {
		return true
	}
	return hasProxyResponseHeader(resp.Header)
}

func (c *HubConnector) isControlRoutedViaProxy() bool {
	c.runMu.Lock()
	mgr := c.proxyMgr
	cli := c.httpClient
	c.runMu.Unlock()
	if mgr != nil {
		route := effectiveHubRouteFingerprint(mgr.Snapshot(), c.controlURL)
		return strings.HasPrefix(route, "proxy|")
	}
	if cli != nil {
		if tr, ok := cli.Transport.(*http.Transport); ok && tr.Proxy != nil {
			if u, err := url.Parse(c.controlURL); err == nil && u != nil {
				probeURL := *u
				probeURL.Scheme = "http"
				if pu, perr := tr.Proxy(&http.Request{Method: http.MethodGet, URL: &probeURL, Host: probeURL.Host}); perr == nil && pu != nil {
					return true
				}
			}
		}
	}
	return false
}

func hasProxyResponseHeader(h http.Header) bool {
	if h == nil {
		return false
	}
	for _, key := range []string{"Via", "X-Squid-Error", "Proxy-Agent", "Proxy-Connection", "X-Proxy-Error"} {
		if strings.TrimSpace(h.Get(key)) != "" {
			return true
		}
	}
	return false
}

func (c *HubConnector) setActiveDialCancel(fn context.CancelFunc) {
	c.runMu.Lock()
	c.activeDialCancel = fn
	c.runMu.Unlock()
}

func (c *HubConnector) clearActiveDialCancel(fn context.CancelFunc) {
	c.runMu.Lock()
	if c.activeDialCancel != nil {
		c.activeDialCancel = nil
	}
	c.runMu.Unlock()
	_ = fn
}

func effectiveHubRouteFingerprint(snap *netproxy.ResolvedProxy, controlURL string) string {
	if snap == nil || !snap.EffectiveForProfile(netproxy.ProfileApp) {
		return "direct"
	}
	u, err := url.Parse(controlURL)
	if err != nil || u == nil {
		return snap.RouteFingerprint(netproxy.ProfileApp)
	}
	if snap.Matcher != nil && snap.Matcher.ShouldBypass(u.Host) {
		return "direct"
	}
	ep := snap.SelectEndpointForScheme(u.Scheme)
	if !ep.Valid() {
		return "direct"
	}
	authDigest := ""
	if snap.HasAuth {
		sum := sha256.Sum256([]byte(snap.Username + "\x00" + snap.Password))
		authDigest = hex.EncodeToString(sum[:8])
	}
	return fmt.Sprintf("proxy|%s|auth=%t|%s", ep.RedactedURL(), snap.HasAuth, authDigest)
}

func (c *HubConnector) setActiveControl(ws *websocket.Conn) {
	c.runMu.Lock()
	c.activeCtrl = ws
	c.runMu.Unlock()
}

func (c *HubConnector) clearActiveControl(ws *websocket.Conn) {
	c.runMu.Lock()
	if c.activeCtrl == ws {
		c.activeCtrl = nil
	}
	c.runMu.Unlock()
}

func decodeHostStaticKeypair(ident *contracts.HostIdentity) ([]byte, []byte, error) {
	if ident == nil {
		return nil, nil, fmt.Errorf("%w: host identity is nil", contracts.ErrConfigInvalid)
	}
	if strings.TrimSpace(ident.DaemonID) == "" {
		return nil, nil, fmt.Errorf("%w: host identity daemon_id is empty", contracts.ErrConfigInvalid)
	}
	privBytes, err := hex.DecodeString(strings.TrimSpace(ident.StaticPrivateKeyHex))
	if err != nil || len(privBytes) != NoiseStaticKeyLen {
		return nil, nil, fmt.Errorf("%w: invalid static_private_key_hex length", contracts.ErrConfigInvalid)
	}
	pubBytes, err := hex.DecodeString(strings.TrimSpace(ident.StaticPublicKeyHex))
	if err != nil || len(pubBytes) != NoiseStaticKeyLen {
		return nil, nil, fmt.Errorf("%w: invalid static_public_key_hex length", contracts.ErrConfigInvalid)
	}
	return privBytes, pubBytes, nil
}

// hubRelayPlugin 将 [HubVirtualListener]、[HubConnector]、[ConnectHTTP1Handler] 与 bamboo-base `xGrpc` 插件组合为单一 Worker 插件。
type hubRelayPlugin struct {
	cfg           HubRelayPluginConfig
	mu            sync.Mutex
	listener      *HubVirtualListener
	connector     *HubConnector
	innerGRPC     application.RunnablePlugin
	httpSrv       *http.Server
	httpCtxCancel context.CancelFunc
	httpDone      chan struct{}
}

var (
	_ application.RunnablePlugin = (*hubRelayPlugin)(nil)
	_ application.Quiescer       = (*hubRelayPlugin)(nil)
	_ HubEndpointsPusher         = (*hubRelayPlugin)(nil)
	_ HubProxyNotifier           = (*hubRelayPlugin)(nil)
)

// OnNetworkProxyChanged 实现 [HubProxyNotifier]，将代理热变更通知转发至底层活跃 [HubConnector]。
func (p *hubRelayPlugin) OnNetworkProxyChanged(ctx context.Context) bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	conn := p.connector
	p.mu.Unlock()
	if conn != nil {
		return conn.OnNetworkProxyChanged(ctx)
	}
	return false
}

// NotifyProxyChanged 以默认背景上下文触发代理变更平滑重拨。
func (p *hubRelayPlugin) NotifyProxyChanged() bool {
	return p.OnNetworkProxyChanged(context.Background())
}

// PushEndpointsUpdated 实现 [HubEndpointsPusher]，向底层 [HubConnector] 非阻塞推送最新签名直连元数据。
func (p *hubRelayPlugin) PushEndpointsUpdated(meta *contracts.SignedDirectMetadata) {
	if p == nil {
		return
	}
	p.mu.Lock()
	conn := p.connector
	p.mu.Unlock()
	if conn != nil {
		conn.PushEndpointsUpdated(meta)
	}
}

func cloneSignedDirectMetadata(meta *contracts.SignedDirectMetadata) *contracts.SignedDirectMetadata {
	if meta == nil {
		return nil
	}
	out := &contracts.SignedDirectMetadata{
		CertSHA256: strings.ToLower(strings.TrimSpace(meta.CertSHA256)),
		TsMs:       meta.TsMs,
	}
	if len(meta.Endpoints) > 0 {
		out.Endpoints = append([]contracts.DirectEndpoint(nil), meta.Endpoints...)
	}
	if len(meta.Sig) > 0 {
		out.Sig = append([]byte(nil), meta.Sig...)
	}
	return out
}

func toHubDirectEndpointHints(endpoints []contracts.DirectEndpoint) []hubDirectEndpointHint {
	if len(endpoints) == 0 {
		return nil
	}
	limit := min(len(endpoints), MaxDirectEndpoints)
	out := make([]hubDirectEndpointHint, 0, limit)
	for i := 0; i < limit; i++ {
		out = append(out, hubDirectEndpointHint{
			Kind: strings.TrimSpace(endpoints[i].Kind),
			Addr: strings.TrimSpace(endpoints[i].Addr),
		})
	}
	return out
}

// Start 实现 [application.RunnablePlugin]，初始化虚拟监听器、内部 gRPC 服务、HTTP/1.1 Connect 桥接并异步启动 [HubConnector]。
func (p *hubRelayPlugin) Start(ctx context.Context) *apperr.Error {
	logger := p.cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	ln := NewHubVirtualListenerWithOptions(HubVirtualListenerOptions{
		DisableHTTP1: p.cfg.DisableHTTP1Connect,
		Logger:       logger,
	})

	opts := []xGrpc.Option{
		xGrpc.WithKey(p.cfg.Key),
		xGrpc.WithName("VerdorGRPC_HubRelay"),
		xGrpc.WithReflection(false),
		xGrpc.WithServerOptions(DefaultServerOptions()...),
		xGrpc.WithUnaryInterceptors(
			RecoveryUnaryInterceptor(),
			OriginUnaryInterceptor(OriginHubRelay),
			rpcerr.UnaryServerInterceptor(p.cfg.SettingsLocaleProvider),
		),
		xGrpc.WithStreamInterceptors(
			RecoveryStreamInterceptor(),
			OriginStreamInterceptor(OriginHubRelay),
			rpcerr.StreamServerInterceptor(p.cfg.SettingsLocaleProvider),
		),
		xGrpc.WithListenerFactory(func(_ context.Context) (net.Listener, error) {
			return ln, nil
		}),
		xGrpc.WithService(func(_ context.Context, s *grpc.Server) {
			RegisterAllServices(s, p.cfg.Services)
		}),
	}
	if len(p.cfg.Requires) > 0 {
		opts = append(opts, xGrpc.WithRequires(p.cfg.Requires...))
	}

	_, grpcFactory := xGrpc.New(opts...)
	inner := grpcFactory()
	if err := inner.Start(ctx); err != nil {
		_ = ln.Close()
		return err
	}

	// 启动伴随的 HTTP/1.1 Connect JSON 服务，与既有 HTTP/2 gRPC 共享同一份 Services 实例。
	var (
		httpSrv       *http.Server
		httpCtxCancel context.CancelFunc
		httpDone      chan struct{}
	)
	if !p.cfg.DisableHTTP1Connect {
		var httpCtx context.Context
		httpCtx, httpCtxCancel = context.WithCancel(context.Background())
		httpSrv = &http.Server{
			Handler: NewConnectHTTP1HandlerWithOptions(p.cfg.Services, ConnectHTTP1Options{
				Logger:                 logger,
				Origin:                 OriginHubRelay,
				SettingsLocaleProvider: p.cfg.SettingsLocaleProvider,
			}),
			ReadHeaderTimeout: defaultHubHTTPReadHeaderTimeout,
			BaseContext: func(net.Listener) context.Context {
				return WithRequestOrigin(httpCtx, OriginHubRelay)
			},
		}
		httpDone = make(chan struct{})
		httpLn := ln.HTTP1Listener()
		go func() {
			defer close(httpDone)
			if serveErr := httpSrv.Serve(httpLn); serveErr != nil &&
				!errors.Is(serveErr, http.ErrServerClosed) &&
				!errors.Is(serveErr, net.ErrClosed) {
				logger.Warn("hub relay http1 connect server stopped with error", "error", serveErr)
			}
		}()
	}

	// 严守本地自治红线：即便 Hub 端点配置有误或远端不可达，也绝不阻断 Start 或影响本机 UDS 启动。
	var conn *HubConnector
	if c, cErr := NewHubConnector(HubConnectorConfig{
		Endpoint:           p.cfg.Endpoint,
		IdentityProvider:   p.cfg.IdentityProvider,
		TokenProvider:      p.cfg.TokenProvider,
		Listener:           ln,
		HTTPClient:         p.cfg.HTTPClient,
		NetworkProxy:       p.cfg.NetworkProxy,
		Logger:             logger,
		DialTimeout:        p.cfg.DialTimeout,
		HandshakeTimeout:   p.cfg.HandshakeTimeout,
		InitialBackoff:     p.cfg.InitialBackoff,
		MaxBackoff:         p.cfg.MaxBackoff,
		DirectMetaProvider: p.cfg.DirectMetaProvider,
		OnStateChange:      p.cfg.OnStateChange,
	}); cErr != nil {
		logger.Warn("hub relay connector disabled due to invalid configuration", "error", cErr)
	} else {
		// 传入独立后台上下文而非启动期带超时的 startCtx，生命周期由 Stop 显式回收。
		_ = c.Start(context.Background())
		conn = c
	}

	p.mu.Lock()
	p.listener = ln
	p.connector = conn
	p.innerGRPC = inner
	p.httpSrv = httpSrv
	p.httpCtxCancel = httpCtxCancel
	p.httpDone = httpDone
	p.mu.Unlock()

	return nil
}

// Run 实现 [application.RunnablePlugin]，阻塞运行内部 gRPC Worker 插件直至生命周期结束。
func (p *hubRelayPlugin) Run(lifetimeCtx context.Context) *apperr.Error {
	p.mu.Lock()
	inner := p.innerGRPC
	p.mu.Unlock()
	if inner == nil {
		return nil
	}
	return inner.Run(lifetimeCtx)
}

// Quiesce 实现 [application.Quiescer]，优先停止控制通道接单并通知内部 gRPC 服务进入排空态。
func (p *hubRelayPlugin) Quiesce(ctx context.Context) *apperr.Error {
	p.mu.Lock()
	conn := p.connector
	inner := p.innerGRPC
	p.mu.Unlock()

	if conn != nil {
		conn.StopControl()
	}
	if q, ok := inner.(application.Quiescer); ok {
		return q.Quiesce(ctx)
	}
	return nil
}

// Stop 实现 [application.RunnablePlugin]，按「控制面 → HTTP/1.1 Connect → gRPC → 数据隧道与虚拟监听器」顺序优雅收口全部资源。
func (p *hubRelayPlugin) Stop(ctx context.Context) *apperr.Error {
	p.mu.Lock()
	conn := p.connector
	inner := p.innerGRPC
	ln := p.listener
	httpSrv := p.httpSrv
	httpCancel := p.httpCtxCancel
	httpDone := p.httpDone
	p.mu.Unlock()

	// 1. 先收口控制面连接，阻止继续接受新的 connect_request。
	if conn != nil {
		conn.StopControl()
	}

	// 2. 取消在途 HTTP/1.1 长流并优雅关闭 Connect HTTP/1.1 服务端，等待协程干净退出。
	if httpCancel != nil {
		httpCancel()
	}
	if httpSrv != nil {
		shutdownCtx := ctx
		var fallbackCancel context.CancelFunc
		if shutdownCtx == nil {
			shutdownCtx, fallbackCancel = context.WithTimeout(context.Background(), 2*time.Second)
		}
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			_ = httpSrv.Close()
		}
		if fallbackCancel != nil {
			fallbackCancel()
		}
		if httpDone != nil {
			<-httpDone
		}
	}

	// 3. 触发 gRPC GracefulStop/Stop（内部会关闭 HubVirtualListener 并使 Run 干净返回 nil）。
	var grpcErr *apperr.Error
	if inner != nil {
		grpcErr = inner.Stop(ctx)
	} else if ln != nil {
		_ = ln.Close()
	}

	// 4. 彻底取消在途数据拨号/握手并等待 HubConnector 全部后台协程退出。
	if conn != nil {
		_ = conn.Stop(ctx)
	}
	if ln != nil {
		_ = ln.Close()
	}
	return grpcErr
}
