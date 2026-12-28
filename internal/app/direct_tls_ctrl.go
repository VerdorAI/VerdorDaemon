package app

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/ctxkey"
	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 运行期直连 TLS 热启停控制器与 15s 网卡巡检（design/0085）
// ==============================

const (
	pluginKeyDirectTLSCtrl ctxkey.Key = "verdor_direct_tls_controller"

	defaultDirectEndpointsPollInterval = 15 * time.Second
	directAutoPortMin                  = 49152
	directAutoPortMax                  = 65535
	directAutoPortMaxRetries           = 8
	directStopGraceTimeout             = 2 * time.Second
)

var (
	_ daemon.DirectRuntimeController = (*DirectTLSController)(nil)
	_ transport.DirectAuthValidator  = (*DirectTLSController)(nil)
)

// DirectTLSController 管理 VerdorDaemon 运行期间 Direct TLS 1.3 TCP 监听器的按需热启停、
// 持久化高位端口分配、15s 网卡变更巡检、ECDSA P-256 元数据签名广播及一次性配对槽位。
//
// 架构红线：
//   - 彻底脱离 publisherRequires，绑定失败时仅记录告警并降级为 Relay-only，绝不阻塞本机 UDS 与 endpoint.json 发布；
//   - 在 --ephemeral 临时边车模式下恒定保持关闭；
//   - 所有 NoticeBus 广播与 Hub endpoints_updated 推送归口本控制器，保持 internal/transport 与 internal/config 零反向依赖。
type DirectTLSController struct {
	cfgMgr        contracts.ConfigManager
	daemonID      string
	ephemeral     bool
	noticeBus     *daemon.NoticeBus
	hubCtrl       *hubRelayController
	logger        *slog.Logger
	pollInterval  time.Duration
	now           func() time.Time
	discoverFn    func(listenPort int, advertiseAddrs []string) []contracts.DirectEndpoint
	onListen      func(addr string)
	pairStore     *directPairCodeStore
	allowPublic   atomic.Bool
	reloadPending atomic.Bool

	reloadMu sync.Mutex

	mu                sync.RWMutex
	svcsReady         bool
	svcs              transport.Services
	running           bool
	stopped           bool
	listenSpec        string
	effectiveAddr     string
	listenPort        int
	server            *grpc.Server
	listener          net.Listener
	serveDone         chan struct{}
	pollCancel        context.CancelFunc
	pollDone          chan struct{}
	pairHoldUntil     time.Time
	lastSnapshotKey   string
	lastAdvertisedHub bool
	lastCertSHA256    string
	lastCertSPKIDER   []byte
	lastEndpoints     []contracts.DirectEndpoint
	lastSignedMeta    *contracts.SignedDirectMetadata
}

// directTLSControllerConfig 汇总构造 [DirectTLSController] 所需的运行时协作句柄。
type directTLSControllerConfig struct {
	Config       contracts.ConfigManager
	DaemonID     string
	Ephemeral    bool
	NoticeBus    *daemon.NoticeBus
	HubCtrl      *hubRelayController
	Logger       *slog.Logger
	PollInterval time.Duration
	Now          func() time.Time
	DiscoverFn   func(listenPort int, advertiseAddrs []string) []contracts.DirectEndpoint
	OnListen     func(addr string)
}

func newDirectTLSController(cfg directTLSControllerConfig) *DirectTLSController {
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultDirectEndpointsPollInterval
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	discoverFn := cfg.DiscoverFn
	if discoverFn == nil {
		discoverFn = transport.DiscoverDirectEndpoints
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &DirectTLSController{
		cfgMgr:       cfg.Config,
		daemonID:     strings.TrimSpace(cfg.DaemonID),
		ephemeral:    cfg.Ephemeral,
		noticeBus:    cfg.NoticeBus,
		hubCtrl:      cfg.HubCtrl,
		logger:       logger,
		pollInterval: pollInterval,
		now:          nowFn,
		discoverFn:   discoverFn,
		onListen:     cfg.OnListen,
		pairStore:    newDirectPairCodeStore(),
	}
}

// SetServices 注入待暴露在 Direct TLS gRPC 服务端上的全部公共服务实现。
func (c *DirectTLSController) SetServices(svcs transport.Services) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.svcs = svcs
	c.svcsReady = true
	c.mu.Unlock()
}

// EffectiveListenAddr 返回当前 Direct TLS 监听器的实际绑定地址；未监听时返回空字符串。
func (c *DirectTLSController) EffectiveListenAddr() string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.effectiveAddr
}

// NotifyHubStateChanged 在任一 VerdorHub 连接器状态进入 revoked 等终态时触发非阻塞异步重评估。
func (c *DirectTLSController) NotifyHubStateChanged() {
	if c == nil || c.ephemeral {
		return
	}
	if !c.reloadPending.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer c.reloadPending.Store(false)
		_ = c.Reload(context.Background())
	}()
}

// Reload 按最新磁盘设置、Hub 绑定态与活跃配对窗口执行零重启热启停或配置同步。
func (c *DirectTLSController) Reload(ctx context.Context) error {
	if c == nil || c.ephemeral || c.cfgMgr == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()

	return c.reloadLocked(ctx)
}

func (c *DirectTLSController) reloadLocked(ctx context.Context) error {
	c.mu.RLock()
	stopped := c.stopped
	ready := c.svcsReady
	svcs := c.svcs
	running := c.running
	currentSpec := c.listenSpec
	pairHoldUntil := c.pairHoldUntil
	c.mu.RUnlock()

	if stopped {
		return nil
	}

	settings, err := c.cfgMgr.Settings(ctx)
	if err != nil {
		return err
	}
	authCfg, _ := c.cfgMgr.Auth(ctx)

	c.allowPublic.Store(settings.Direct.DirectAllowPublicWAN())

	now := c.now()
	hasActiveHub := c.hasActiveHubRelay(settings, authCfg)
	if !hasActiveHub {
		// 全部 Hub 解绑或吊销后自动吊销/冻结经 Hub 签发的 vdir_ 凭据，不影响 local_uds 与 direct_pair。
		if tokenStore, ok := c.cfgMgr.(contracts.DirectClientTokenStore); ok && tokenStore != nil {
			if revokedCount, rErr := tokenStore.RevokeDirectClientTokensByOrigin(ctx, contracts.DirectTokenOriginHubRelay); rErr != nil {
				c.logger.Warn("direct tls failed to revoke hub-issued client credentials", "error", rErr)
			} else if revokedCount > 0 {
				c.logger.Info("revoked hub-issued direct client credentials after all hubs disconnected/revoked", "count", revokedCount)
			}
		}
	}

	directEnabled := settings != nil && settings.Direct != nil && settings.Direct.Enabled
	directAutoEnabled := settings.Direct.DirectAutoEnabled()
	hasActivePair := c.pairStore.HasActive(now) || now.Before(pairHoldUntil)
	wantRun := ready && (directEnabled || (directAutoEnabled && (hasActiveHub || hasActivePair)))

	desiredSpec := ""
	if settings != nil && settings.Direct != nil {
		desiredSpec = strings.TrimSpace(settings.Direct.ListenAddr)
	}

	if !wantRun {
		if running {
			c.stopRunningLocked()
		}
		return nil
	}

	if running && currentSpec == desiredSpec {
		// 监听地址未变，零重启刷新端点快照与 Hub 广播开关。
		c.refreshEndpointsAndBroadcast(ctx, settings, false)
		return nil
	}

	if running {
		c.stopRunningLocked()
	}

	return c.startListenerLocked(ctx, settings, desiredSpec, svcs)
}

// EnsureStartedForPairing 实现 [daemon.DirectRuntimeController]，在调用 CreateDirectPairLink 时按需热拉起监听。
func (c *DirectTLSController) EnsureStartedForPairing(ctx context.Context, holdTTL time.Duration) (string, []byte, []contracts.DirectEndpoint, error) {
	if c == nil || c.ephemeral || c.cfgMgr == nil {
		return "", nil, nil, fmt.Errorf("%w: direct TLS is unavailable in ephemeral mode", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if holdTTL <= 0 {
		holdTTL = 10 * time.Minute
	}

	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()

	settings, err := c.cfgMgr.Settings(ctx)
	if err != nil {
		return "", nil, nil, err
	}
	directEnabled := settings != nil && settings.Direct != nil && settings.Direct.Enabled
	if !directEnabled && !settings.Direct.DirectAutoEnabled() {
		return "", nil, nil, fmt.Errorf("%w: direct TLS auto-start is disabled by settings", contracts.ErrPreconditionFailed)
	}

	deadline := c.now().Add(holdTTL)
	c.mu.Lock()
	if deadline.After(c.pairHoldUntil) {
		c.pairHoldUntil = deadline
	}
	c.mu.Unlock()

	if err := c.reloadLocked(ctx); err != nil {
		return "", nil, nil, err
	}

	c.mu.RLock()
	running := c.running
	certSHA := c.lastCertSHA256
	spkiDER := append([]byte(nil), c.lastCertSPKIDER...)
	endpoints := append([]contracts.DirectEndpoint(nil), c.lastEndpoints...)
	c.mu.RUnlock()

	if !running {
		return "", nil, nil, fmt.Errorf("%w: direct TLS listener failed to start", contracts.ErrPreconditionFailed)
	}
	return certSHA, spkiDER, endpoints, nil
}

// CurrentDirectInfo 实现 [daemon.DirectRuntimeController]，返回当前权威证书指纹、P-256 SPKI DER 与候选端点。
func (c *DirectTLSController) CurrentDirectInfo(ctx context.Context) (string, []byte, []contracts.DirectEndpoint, error) {
	if c == nil || c.cfgMgr == nil {
		return "", nil, nil, fmt.Errorf("%w: direct TLS controller unavailable", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	settings, _ := c.cfgMgr.Settings(ctx)
	var advertiseAddrs []string
	if settings != nil && settings.Direct != nil {
		advertiseAddrs = settings.Direct.AdvertiseAddrs
	}

	c.mu.RLock()
	running := c.running
	port := c.listenPort
	certSHA := c.lastCertSHA256
	spkiDER := append([]byte(nil), c.lastCertSPKIDER...)
	cachedEndpoints := append([]contracts.DirectEndpoint(nil), c.lastEndpoints...)
	c.mu.RUnlock()

	if certSHA == "" || len(spkiDER) == 0 {
		bundle, err := c.cfgMgr.DirectTLSConfig(ctx)
		if err != nil {
			return "", nil, nil, err
		}
		certSHA = bundle.CertSHA256
		spkiDER = append([]byte(nil), bundle.CertSPKIDER...)
	}

	if running && port > 0 {
		if fresh := c.discoverFn(port, advertiseAddrs); len(fresh) > 0 {
			return certSHA, spkiDER, fresh, nil
		}
		return certSHA, spkiDER, cachedEndpoints, nil
	}
	return certSHA, spkiDER, c.discoverFn(0, advertiseAddrs), nil
}

// RegisterPairCode 实现 [daemon.DirectRuntimeController]，在内存单次配对槽中登记 vpair_ 哈希。
func (c *DirectTLSController) RegisterPairCode(codeHashSHA256 string, expiresAt time.Time) string {
	if c == nil || c.pairStore == nil {
		return ""
	}
	return c.pairStore.Register(codeHashSHA256, expiresAt, c.now())
}

// ConsumePairSlot 实现 [daemon.DirectRuntimeController]，对一次性配对槽位执行原子 CAS 核销。
func (c *DirectTLSController) ConsumePairSlot(slotID string) bool {
	if c == nil || c.pairStore == nil {
		return false
	}
	return c.pairStore.Consume(slotID, c.now())
}

// SignedMetadata 返回供 HubConnector 在 register_control 握手时上报的已签名直连元数据快照；
// 若未在监听或用户关闭了 direct.advertise_endpoints_to_hub，返回 nil。
func (c *DirectTLSController) SignedMetadata(ctx context.Context) *contracts.SignedDirectMetadata {
	if c == nil || c.ephemeral || c.cfgMgr == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	settings, err := c.cfgMgr.Settings(ctx)
	if err != nil || !settings.Direct.DirectAdvertiseEndpointsToHub() {
		return nil
	}

	c.mu.RLock()
	running := c.running
	port := c.listenPort
	c.mu.RUnlock()
	if !running || port <= 0 {
		return nil
	}

	var advertiseAddrs []string
	if settings != nil && settings.Direct != nil {
		advertiseAddrs = settings.Direct.AdvertiseAddrs
	}
	endpoints := c.discoverFn(port, advertiseAddrs)
	bundle, err := c.cfgMgr.DirectTLSConfig(ctx)
	if err != nil || bundle == nil {
		return nil
	}
	privKey, err := bundle.ECDSAPrivateKey()
	if err != nil {
		return nil
	}
	daemonID := c.resolveDaemonID(ctx)
	if daemonID == "" {
		return nil
	}
	tsMs := c.now().UnixMilli()
	sig, err := config.SignDirectMetadata(privKey, daemonID, tsMs, bundle.CertSHA256, endpoints)
	if err != nil {
		return nil
	}
	return &contracts.SignedDirectMetadata{
		Endpoints:  endpoints,
		CertSHA256: strings.ToLower(strings.TrimSpace(bundle.CertSHA256)),
		TsMs:       tsMs,
		Sig:        sig,
	}
}

// ValidateDirectBearer 实现 [transport.DirectAuthValidator]：
//   - 先按令牌前缀精确分流，绝不因新机 bearer_token == "" 或 client_tokens 为空而阻塞 vpair_ 离线配对；
//   - vpair_ 仅在 Unary NodeService.IssueDirectCredential 校验活跃配对槽哈希并返回待 CAS 核销槽 ID；
//   - vdir_ 走常量时间 SHA-256 比对与 30 天滑动 TTL 校验，命中后返回 AuthenticatedDirectCredential 所需槽位信息；
//   - 兜底兼容存量手动 direct.bearer_token（标记为 DirectAuthKindStatic）。
func (c *DirectTLSController) ValidateDirectBearer(ctx context.Context, token string, fullMethod string, isStream bool) (transport.DirectAuthResult, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return transport.DirectAuthResult{}, status.Error(codes.Unauthenticated, "missing bearer token")
	}

	// 1. 一次性离线配对码 vpair_：严格限定仅 Unary IssueDirectCredential 放行。
	if strings.HasPrefix(token, contracts.DirectPairCodePrefix) {
		if isStream || fullMethod != corev1.NodeService_IssueDirectCredential_FullMethodName {
			return transport.DirectAuthResult{}, status.Error(codes.Unauthenticated, "direct pair code is only permitted for IssueDirectCredential")
		}
		codeHash := utility.SHA256Hex([]byte(token))
		slotID, ok := c.pairStore.MatchActive(codeHash, c.now())
		if !ok {
			return transport.DirectAuthResult{}, directCtrlUnauthenticatedReason(ctx, contracts.ReasonDirectPairCodeInvalid, "direct pair code is invalid, expired, or already used")
		}
		return transport.DirectAuthResult{
			Kind:       transport.DirectAuthKindPairCode,
			PairSlotID: slotID,
		}, nil
	}

	// 2. 每客户端专属直连令牌 vdir_：常量时间 SHA-256 比对 + 30 天滑动 TTL。
	if strings.HasPrefix(token, contracts.DirectClientTokenPrefix) {
		if tokenStore, ok := c.cfgMgr.(contracts.DirectClientTokenStore); ok && tokenStore != nil {
			rec, err := tokenStore.MatchDirectClientToken(ctx, token)
			if err != nil {
				reason, _ := rpcerr.ExtractErrorReason(err)
				if reason == contracts.ReasonDirectCredentialExpired {
					return transport.DirectAuthResult{}, directCtrlUnauthenticatedReason(ctx, contracts.ReasonDirectCredentialExpired, "direct client credential expired")
				}
				return transport.DirectAuthResult{}, status.Error(codes.Unauthenticated, "direct client token validation failed")
			}
			if rec != nil {
				return transport.DirectAuthResult{
					Kind:         transport.DirectAuthKindClientToken,
					CredentialID: rec.CredentialID,
					ClientID:     rec.ClientID,
				}, nil
			}
		}
	}

	// 3. 兜底兼容存量手动配置的静态 direct.bearer_token。
	if c.cfgMgr != nil {
		authCfg, err := c.cfgMgr.Auth(ctx)
		if err == nil && authCfg != nil && authCfg.Direct != nil {
			expected := strings.TrimSpace(authCfg.Direct.BearerToken)
			if expected != "" && subtle.ConstantTimeCompare([]byte(token), []byte(expected)) == 1 {
				return transport.DirectAuthResult{Kind: transport.DirectAuthKindStatic}, nil
			}
		}
	}

	return transport.DirectAuthResult{}, status.Error(codes.Unauthenticated, "invalid bearer token")
}

// Stop 在守护进程停机时优雅释放 Direct TLS 监听器、gRPC 服务端与 15s 网卡巡检协程。
func (c *DirectTLSController) Stop(_ context.Context) *apperr.Error {
	if c == nil {
		return nil
	}
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()

	c.mu.Lock()
	c.stopped = true
	c.mu.Unlock()

	c.stopRunningLocked()
	return nil
}

// ==============================
// 私有监听启停、持久化端口分配、15s 巡检与生命周期工具适配
// ==============================

func (c *DirectTLSController) startListenerLocked(
	ctx context.Context,
	settings *contracts.SettingsConfig,
	listenSpec string,
	svcs transport.Services,
) error {
	bundle, err := c.cfgMgr.DirectTLSConfig(ctx)
	if err != nil {
		return fmt.Errorf("load direct TLS bundle: %w", err)
	}

	ln, err := c.listenWithPersistentPort(ctx, listenSpec, bundle)
	if err != nil {
		return err
	}

	actualAddr := ln.Addr().String()
	actualPort := 0
	if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok && tcpAddr != nil {
		actualPort = tcpAddr.Port
	}

	srv := transport.NewDirectTLSGRPCServer(svcs, c, func(cctx context.Context) string {
		return readSettingsLocaleFromConfig(cctx, c.cfgMgr)
	})
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) && !errors.Is(serveErr, net.ErrClosed) {
			c.logger.Debug("direct tls grpc server exited", "error", serveErr)
		}
	}()

	pollCtx, pollCancel := context.WithCancel(context.Background())
	pollDone := make(chan struct{})

	c.mu.Lock()
	c.running = true
	c.listenSpec = listenSpec
	c.effectiveAddr = actualAddr
	c.listenPort = actualPort
	c.server = srv
	c.listener = ln
	c.serveDone = serveDone
	c.pollCancel = pollCancel
	c.pollDone = pollDone
	c.lastCertSHA256 = strings.ToLower(strings.TrimSpace(bundle.CertSHA256))
	c.lastCertSPKIDER = append([]byte(nil), bundle.CertSPKIDER...)
	c.lastSnapshotKey = ""
	c.mu.Unlock()

	if c.onListen != nil {
		c.onListen(actualAddr)
	}

	c.refreshEndpointsAndBroadcast(ctx, settings, true)

	go func() {
		defer close(pollDone)
		c.pollLoop(pollCtx)
	}()

	return nil
}

func (c *DirectTLSController) stopRunningLocked() {
	c.mu.Lock()
	if !c.running {
		c.mu.Unlock()
		return
	}
	srv := c.server
	ln := c.listener
	serveDone := c.serveDone
	pollCancel := c.pollCancel
	pollDone := c.pollDone
	wasAdvertising := c.lastAdvertisedHub

	c.running = false
	c.listenSpec = ""
	c.effectiveAddr = ""
	c.listenPort = 0
	c.server = nil
	c.listener = nil
	c.serveDone = nil
	c.pollCancel = nil
	c.pollDone = nil
	c.lastSnapshotKey = ""
	c.lastAdvertisedHub = false
	c.lastEndpoints = nil
	c.lastSignedMeta = nil
	c.mu.Unlock()

	if pollCancel != nil {
		pollCancel()
	}
	if pollDone != nil {
		<-pollDone
	}

	if srv != nil {
		stoppedCh := make(chan struct{})
		go func() {
			srv.GracefulStop()
			close(stoppedCh)
		}()
		select {
		case <-stoppedCh:
		case <-time.After(directStopGraceTimeout):
			srv.Stop()
			<-stoppedCh
		}
	}
	if ln != nil {
		_ = ln.Close()
	}
	if serveDone != nil {
		<-serveDone
	}

	if c.onListen != nil {
		c.onListen("")
	}
	if wasAdvertising && c.hubCtrl != nil {
		c.hubCtrl.PushEndpointsUpdated(nil)
	}
}

func (c *DirectTLSController) listenWithPersistentPort(
	ctx context.Context,
	explicitListenAddr string,
	bundle *contracts.DirectTLSBundle,
) (net.Listener, error) {
	allowWAN := func() bool { return c.allowPublic.Load() }

	if explicitListenAddr != "" {
		return transport.ListenDirectTLSWithFilter(ctx, explicitListenAddr, bundle, allowWAN)
	}

	stateFile := c.cfgMgr.Paths().DirectStateFile
	if stateFile != "" {
		if saved, err := config.ReadDirectState(stateFile); err == nil && saved.AutoListenPort >= 1024 && saved.AutoListenPort <= 65535 {
			if ln, lErr := transport.ListenDirectTLSWithFilter(ctx, fmt.Sprintf(":%d", saved.AutoListenPort), bundle, allowWAN); lErr == nil {
				return ln, nil
			}
		}
	}

	var ln net.Listener
	var lastErr error
	portSpan := big.NewInt(directAutoPortMax - directAutoPortMin + 1)
	for range directAutoPortMaxRetries {
		n, rErr := rand.Int(rand.Reader, portSpan)
		if rErr != nil {
			break
		}
		candidatePort := directAutoPortMin + int(n.Int64())
		ln, lastErr = transport.ListenDirectTLSWithFilter(ctx, fmt.Sprintf(":%d", candidatePort), bundle, allowWAN)
		if lastErr == nil {
			break
		}
	}
	if ln == nil {
		ln, lastErr = transport.ListenDirectTLSWithFilter(ctx, ":0", bundle, allowWAN)
		if lastErr != nil {
			return nil, lastErr
		}
	}

	if stateFile != "" {
		if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok && tcpAddr != nil && tcpAddr.Port > 0 {
			if wErr := config.WriteDirectState(stateFile, contracts.DirectStateRecord{AutoListenPort: tcpAddr.Port}); wErr != nil {
				c.logger.Warn("persist direct_state.json failed; continuing with allocated port", "port", tcpAddr.Port, "error", wErr)
			}
		}
	}
	return ln, nil
}

func (c *DirectTLSController) pollLoop(ctx context.Context) {
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			settings, err := c.cfgMgr.Settings(ctx)
			if err != nil {
				continue
			}
			c.refreshEndpointsAndBroadcast(ctx, settings, false)

			// 若仅由临时配对窗口拉起且窗口已自然到期，触发异步热停机。
			if c.shouldAutoStopAfterPairingExpired(ctx, settings) {
				c.NotifyHubStateChanged()
			}
		}
	}
}

func (c *DirectTLSController) shouldAutoStopAfterPairingExpired(ctx context.Context, settings *contracts.SettingsConfig) bool {
	if settings != nil && settings.Direct != nil && settings.Direct.Enabled {
		return false
	}
	now := c.now()
	c.mu.RLock()
	holdUntil := c.pairHoldUntil
	running := c.running
	c.mu.RUnlock()
	if !running || holdUntil.IsZero() || now.Before(holdUntil) || c.pairStore.HasActive(now) {
		return false
	}
	authCfg, _ := c.cfgMgr.Auth(ctx)
	return !c.hasActiveHubRelay(settings, authCfg)
}

func (c *DirectTLSController) refreshEndpointsAndBroadcast(ctx context.Context, settings *contracts.SettingsConfig, initial bool) {
	c.mu.RLock()
	running := c.running
	port := c.listenPort
	prevKey := c.lastSnapshotKey
	prevAdv := c.lastAdvertisedHub
	c.mu.RUnlock()
	if !running || port <= 0 {
		return
	}

	var advertiseAddrs []string
	if settings != nil && settings.Direct != nil {
		advertiseAddrs = settings.Direct.AdvertiseAddrs
	}
	advertiseToHub := settings.Direct.DirectAdvertiseEndpointsToHub()
	endpoints := c.discoverFn(port, advertiseAddrs)

	bundle, err := c.cfgMgr.DirectTLSConfig(ctx)
	if err != nil || bundle == nil {
		return
	}
	certSHA := strings.ToLower(strings.TrimSpace(bundle.CertSHA256))
	snapKey := buildDirectSnapshotKey(certSHA, endpoints)

	changed := snapKey != prevKey
	advChanged := advertiseToHub != prevAdv
	if !changed && !advChanged && !initial {
		return
	}

	nowMs := c.now().UnixMilli()
	var signedMeta *contracts.SignedDirectMetadata
	if privKey, kErr := bundle.ECDSAPrivateKey(); kErr == nil {
		if daemonID := c.resolveDaemonID(ctx); daemonID != "" {
			if sig, sErr := config.SignDirectMetadata(privKey, daemonID, nowMs, certSHA, endpoints); sErr == nil {
				signedMeta = &contracts.SignedDirectMetadata{
					Endpoints:  append([]contracts.DirectEndpoint(nil), endpoints...),
					CertSHA256: certSHA,
					TsMs:       nowMs,
					Sig:        sig,
				}
			}
		}
	}

	c.mu.Lock()
	if !c.running || c.listenPort != port {
		c.mu.Unlock()
		return
	}
	c.lastSnapshotKey = snapKey
	c.lastAdvertisedHub = advertiseToHub
	c.lastCertSHA256 = certSHA
	c.lastCertSPKIDER = append([]byte(nil), bundle.CertSPKIDER...)
	c.lastEndpoints = append([]contracts.DirectEndpoint(nil), endpoints...)
	c.lastSignedMeta = signedMeta
	c.mu.Unlock()

	if changed && c.noticeBus != nil {
		protoEndpoints := make([]*corev1.DirectEndpointInfo, 0, len(endpoints))
		for _, ep := range endpoints {
			protoEndpoints = append(protoEndpoints, &corev1.DirectEndpointInfo{
				Kind: ep.Kind,
				Addr: ep.Addr,
			})
		}
		c.noticeBus.PublishDirectEndpointsChanged(&corev1.DirectEndpointsChangedNotice{
			DirectEndpoints: protoEndpoints,
			CertSha256:      certSHA,
			UpdatedUnixMs:   nowMs,
		})
	}

	if c.hubCtrl != nil {
		if advertiseToHub {
			if signedMeta != nil && (changed || advChanged || initial) {
				c.hubCtrl.PushEndpointsUpdated(signedMeta)
			}
		} else if prevAdv {
			// 关闭 Hub 端点上报时显式推送空元数据，清空 Hub 内存态候选地址。
			c.hubCtrl.PushEndpointsUpdated(nil)
		}
	}
}

func (c *DirectTLSController) hasActiveHubRelay(settings *contracts.SettingsConfig, authCfg *contracts.AuthConfig) bool {
	relays := config.ResolveConfiguredHubRelays(settings, authCfg)
	configured := make([]string, 0, len(relays))
	for _, r := range relays {
		if r.Configured && strings.TrimSpace(r.Endpoint) != "" {
			configured = append(configured, r.Endpoint)
		}
	}
	if len(configured) == 0 {
		return false
	}
	if c.hubCtrl == nil {
		return true
	}
	states := c.hubCtrl.HubRelayStates()
	if len(states) == 0 {
		return true
	}
	for _, ep := range configured {
		st, ok := states[ep]
		if !ok || st.State != string(transport.HubStateRevoked) {
			return true
		}
	}
	return false
}

func (c *DirectTLSController) resolveDaemonID(ctx context.Context) string {
	if c.daemonID != "" {
		return c.daemonID
	}
	if c.cfgMgr != nil {
		if ident, err := c.cfgMgr.Identity(ctx); err == nil && ident != nil {
			return strings.TrimSpace(ident.DaemonID)
		}
	}
	return ""
}

func buildDirectSnapshotKey(certSHA256 string, endpoints []contracts.DirectEndpoint) string {
	lines := make([]string, 0, len(endpoints))
	for _, ep := range endpoints {
		lines = append(lines, strings.TrimSpace(ep.Kind)+"|"+strings.TrimSpace(ep.Addr))
	}
	sort.Strings(lines)
	return strings.ToLower(strings.TrimSpace(certSHA256)) + "\n" + strings.Join(lines, "\n")
}

func directCtrlUnauthenticatedReason(ctx context.Context, reason contracts.ErrorReason, fallback string) error {
	st := status.New(codes.Unauthenticated, fallback)
	if detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: string(reason),
		Domain: contracts.ErrorDomainVerdor,
	}); err == nil {
		st = detailed
	}
	return rpcerr.EnrichStatus(ctx, st.Err())
}

// ==============================
// 内存单次 CAS 离线配对码槽位存储
// ==============================

type directPairSlot struct {
	slotID         string
	codeHashSHA256 string
	expiresAt      time.Time
	consumed       bool
}

type directPairCodeStore struct {
	mu    sync.Mutex
	slots map[string]*directPairSlot
}

func newDirectPairCodeStore() *directPairCodeStore {
	return &directPairCodeStore{
		slots: make(map[string]*directPairSlot),
	}
}

// Register 清理过期槽位后登记新的一次性配对码 SHA-256 哈希与过期时间，返回分配的槽位 ID。
func (s *directPairCodeStore) Register(codeHashSHA256 string, expiresAt time.Time, now time.Time) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(now)
	slotID := "dpair_" + uuid.NewString()
	s.slots[slotID] = &directPairSlot{
		slotID:         slotID,
		codeHashSHA256: strings.ToLower(strings.TrimSpace(codeHashSHA256)),
		expiresAt:      expiresAt,
	}
	return slotID
}

// MatchActive 以常量时间比对明文配对码的 64 位 SHA-256 哈希是否命中未消费且未过期的配对槽位。
func (s *directPairCodeStore) MatchActive(codeHashSHA256 string, now time.Time) (string, bool) {
	want := strings.ToLower(strings.TrimSpace(codeHashSHA256))
	if len(want) != 64 {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(now)
	matchedID := ""
	for _, slot := range s.slots {
		if slot.consumed || !now.Before(slot.expiresAt) {
			continue
		}
		if len(slot.codeHashSHA256) == len(want) &&
			subtle.ConstantTimeCompare([]byte(want), []byte(slot.codeHashSHA256)) == 1 {
			matchedID = slot.slotID
		}
	}
	return matchedID, matchedID != ""
}

// Consume 对目标配对槽位执行原子一次性核销并从内存表摘除；若已消费、已过期或不存在则返回 false。
func (s *directPairCodeStore) Consume(slotID string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(now)
	slot, ok := s.slots[slotID]
	if !ok || slot.consumed || !now.Before(slot.expiresAt) {
		return false
	}
	slot.consumed = true
	delete(s.slots, slotID)
	return true
}

// HasActive 清理过期槽位并报告当前内存中是否仍有未消费的活跃配对槽位。
func (s *directPairCodeStore) HasActive(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(now)
	return len(s.slots) > 0
}

func (s *directPairCodeStore) pruneLocked(now time.Time) {
	for id, slot := range s.slots {
		if slot == nil || slot.consumed || !now.Before(slot.expiresAt) {
			delete(s.slots, id)
		}
	}
}

// ==============================
// bamboo-base 生命周期工具适配器（永不阻塞 UDS 与 endpoint.json）
// ==============================

type directTLSLifecycleTool struct {
	ctrl *DirectTLSController
}

// Start 实现 bamboo-base 工具插件启动接口，触发 Direct TLS 初始按需加载；绑定失败仅记录告警并降级 Relay-only。
func (t *directTLSLifecycleTool) Start(ctx context.Context) *apperr.Error {
	if t.ctrl == nil {
		return nil
	}
	if err := t.ctrl.Reload(ctx); err != nil {
		// 严守本地自治与非阻塞启动红线：Direct TLS 绑定失败仅记录结构化告警并降级 Relay-only，绝不拖死本机 UDS。
		t.ctrl.logger.Warn("direct tls listener failed on startup; degrading to relay-only", "error", err)
	}
	return nil
}

// Stop 实现 bamboo-base 工具插件停止接口，优雅停机 Direct TLS 监听器与 15 秒网卡巡检协程。
func (t *directTLSLifecycleTool) Stop(ctx context.Context) *apperr.Error {
	if t.ctrl == nil {
		return nil
	}
	return t.ctrl.Stop(ctx)
}
