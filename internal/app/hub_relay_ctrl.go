package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/ctxkey"
)

// ==============================
// 内部多 Hub 增量热重载控制器
// ==============================

const pluginKeyHubRelayCtrl ctxkey.Key = "verdor_hub_relay_controller"

var _ config.HubRelayMultiRuntimeHook = (*hubRelayController)(nil)

type activeHubRelayInstance struct {
	plugin    application.RunnablePlugin
	runCancel context.CancelFunc
	runDone   chan struct{}
}

type managedHubRelay struct {
	endpoint   string
	credHash   string
	gen        uint64
	instance   *activeHubRelayInstance
	state      string
	lastReason string
}

// hubRelayController 管理 VerdorDaemon 运行期间多 VerdorHub 连接器的增量热重载与生命周期。
type hubRelayController struct {
	cfgMgr    contracts.ConfigManager
	ephemeral bool

	reloadMu           sync.Mutex
	mu                 sync.Mutex
	svcsReady          bool
	svcs               transport.Services
	proxyMgr           *netproxy.Manager
	directMetaProvider transport.DirectMetaProvider
	onStateChanged     func()
	instances          map[string]*managedHubRelay
	nextGen            uint64
}

func newHubRelayController(cfgMgr contracts.ConfigManager, ephemeral bool) *hubRelayController {
	return &hubRelayController{
		cfgMgr:    cfgMgr,
		ephemeral: ephemeral,
		instances: make(map[string]*managedHubRelay),
	}
}

// SetServices 注入核心 gRPC 服务集合并标记服务就绪，供各 VerdorHub 中继连接器复用处理入站调用。
func (c *hubRelayController) SetServices(svcs transport.Services) {
	c.mu.Lock()
	c.svcs = svcs
	c.svcsReady = true
	c.mu.Unlock()
}

// SetDirectMetaProvider 注册供各 HubConnector 在 register_control 握手时附带的签名直连元数据提供器。
func (c *hubRelayController) SetDirectMetaProvider(fn transport.DirectMetaProvider) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.directMetaProvider = fn
	c.mu.Unlock()
}

// SetNetworkProxy 注入全链路网络代理中枢，用于新建 HubConnector 与热切换重拨（design/0089）。
func (c *hubRelayController) SetNetworkProxy(mgr *netproxy.Manager) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.proxyMgr = mgr
	c.mu.Unlock()
}

// OnNetworkProxyChanged 通知所有活跃 VerdorHub 中继连接器按最新代理快照评估路由变化并按需平滑重拨。
func (c *hubRelayController) OnNetworkProxyChanged(ctx context.Context) {
	if c == nil {
		return
	}
	c.mu.Lock()
	notifiers := make([]transport.HubProxyNotifier, 0, len(c.instances))
	for _, m := range c.instances {
		if m == nil || m.instance == nil || m.instance.plugin == nil {
			continue
		}
		if n, ok := m.instance.plugin.(transport.HubProxyNotifier); ok {
			notifiers = append(notifiers, n)
		}
	}
	c.mu.Unlock()
	for _, n := range notifiers {
		n.OnNetworkProxyChanged(ctx)
	}
}

// SetOnHubStateChanged 注册连接器状态切换（如进入 HubStateRevoked）时的无锁异步通知回调。
func (c *hubRelayController) SetOnHubStateChanged(fn func()) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.onStateChanged = fn
	c.mu.Unlock()
}

// PushEndpointsUpdated 向当前所有活跃的 VerdorHub 控制通道非阻塞扇出 endpoints_updated 帧。
func (c *hubRelayController) PushEndpointsUpdated(meta *contracts.SignedDirectMetadata) {
	if c == nil {
		return
	}
	c.mu.Lock()
	pushers := make([]transport.HubEndpointsPusher, 0, len(c.instances))
	for _, m := range c.instances {
		if m == nil || m.instance == nil || m.instance.plugin == nil {
			continue
		}
		if p, ok := m.instance.plugin.(transport.HubEndpointsPusher); ok {
			pushers = append(pushers, p)
		}
	}
	c.mu.Unlock()
	for _, p := range pushers {
		p.PushEndpointsUpdated(meta)
	}
}

// ReloadHubRelay 按最新磁盘配置执行无抖动增量 Diff：保留凭据未变且活跃的既有连接，停掉已移除或被吊销连接并拉起新增/更新的 Hub。
func (c *hubRelayController) ReloadHubRelay(ctx context.Context) error {
	if c == nil || c.ephemeral || c.cfgMgr == nil {
		return nil
	}

	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()

	settings, sErr := c.cfgMgr.Settings(ctx)
	if sErr != nil {
		return sErr
	}
	authCfg, aErr := c.cfgMgr.Auth(ctx)
	if aErr != nil {
		return aErr
	}

	type desiredTarget struct {
		endpoint string
		credHash string
	}

	resolved := config.ResolveConfiguredHubRelays(settings, authCfg)
	desiredList := make([]desiredTarget, 0, len(resolved))
	desiredMap := make(map[string]desiredTarget, len(resolved))
	for _, r := range resolved {
		cred := strings.TrimSpace(r.Credential)
		if r.Endpoint == "" || cred == "" {
			continue
		}
		dt := desiredTarget{
			endpoint: r.Endpoint,
			credHash: hashHubCredential(cred),
		}
		desiredList = append(desiredList, dt)
		desiredMap[r.Endpoint] = dt
	}

	c.mu.Lock()
	ready := c.svcsReady
	svcs := c.svcs
	proxyMgr := c.proxyMgr
	directMetaProvider := c.directMetaProvider
	if !ready {
		desiredList = nil
		desiredMap = nil
	}

	var toStop []*activeHubRelayInstance
	for ep, managed := range c.instances {
		dt, want := desiredMap[ep]
		needsStop := !want ||
			managed.credHash != dt.credHash ||
			managed.instance == nil ||
			managed.state == string(transport.HubStateRevoked) ||
			managed.state == string(transport.HubStateStopped)
		if needsStop {
			if managed.instance != nil {
				toStop = append(toStop, managed.instance)
			}
			delete(c.instances, ep)
		}
	}
	c.mu.Unlock()

	// 在无锁状态下停掉被移除或需要重建的旧实例，避免触发 OnStateChange 时死锁。
	for _, inst := range toStop {
		_ = stopActiveHubRelayInstance(inst)
	}

	if !ready || len(desiredList) == 0 {
		return nil
	}

	for _, target := range desiredList {
		c.mu.Lock()
		if _, exists := c.instances[target.endpoint]; exists {
			c.mu.Unlock()
			continue
		}
		c.nextGen++
		myGen := c.nextGen
		managed := &managedHubRelay{
			endpoint:   target.endpoint,
			credHash:   target.credHash,
			gen:        myGen,
			state:      string(transport.HubStateConnecting),
			lastReason: "configured",
		}
		c.instances[target.endpoint] = managed
		c.mu.Unlock()

		targetEndpoint := target.endpoint
		_, factory := transport.NewHubRelayPlugin(transport.HubRelayPluginConfig{
			Key:          hubRelayPluginKey(targetEndpoint),
			Endpoint:     targetEndpoint,
			NetworkProxy: proxyMgr,
			IdentityProvider: func(cctx context.Context) (*contracts.HostIdentity, error) {
				return c.cfgMgr.Identity(cctx)
			},
			TokenProvider: func(cctx context.Context) (string, error) {
				sCfg, err := c.cfgMgr.Settings(cctx)
				if err != nil {
					return "", err
				}
				ac, err := c.cfgMgr.Auth(cctx)
				if err != nil {
					return "", err
				}
				for _, r := range config.ResolveConfiguredHubRelays(sCfg, ac) {
					if r.Endpoint == targetEndpoint {
						return r.Credential, nil
					}
				}
				if ac != nil && ac.Relay != nil {
					if v, ok := ac.Relay.Nodes[targetEndpoint]; ok && strings.TrimSpace(v) != "" {
						return strings.TrimSpace(v), nil
					}
				}
				return "", nil
			},
			Services: svcs,
			SettingsLocaleProvider: func(cctx context.Context) string {
				return readSettingsLocaleFromConfig(cctx, c.cfgMgr)
			},
			DirectMetaProvider: directMetaProvider,
			OnStateChange: func(st transport.HubConnectorState, reason string) {
				c.mu.Lock()
				cur := c.instances[targetEndpoint]
				var cb func()
				if cur != nil && cur.gen == myGen {
					cur.state = string(st)
					cur.lastReason = reason
					if st == transport.HubStateRevoked {
						cb = c.onStateChanged
					}
				}
				c.mu.Unlock()
				if cb != nil {
					cb()
				}
			},
		})

		nextPlugin := factory()
		if startErr := nextPlugin.Start(context.Background()); startErr != nil {
			// 严守本地自治与多 Hub 隔离红线：单个 Hub 启动失败只标记该节点为 disconnected，绝不影响其余 Hub 或本机 UDS。
			c.mu.Lock()
			if cur := c.instances[targetEndpoint]; cur != nil && cur.gen == myGen {
				cur.state = string(transport.HubStateDisconnected)
				cur.lastReason = startErr.Error()
			}
			c.mu.Unlock()
			continue
		}

		runCtx, runCancel := context.WithCancel(context.Background())
		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			_ = nextPlugin.Run(runCtx)
		}()

		c.mu.Lock()
		if cur := c.instances[targetEndpoint]; cur != nil && cur.gen == myGen {
			cur.instance = &activeHubRelayInstance{
				plugin:    nextPlugin,
				runCancel: runCancel,
				runDone:   runDone,
			}
		} else {
			c.mu.Unlock()
			_ = stopActiveHubRelayInstance(&activeHubRelayInstance{
				plugin:    nextPlugin,
				runCancel: runCancel,
				runDone:   runDone,
			})
			continue
		}
		c.mu.Unlock()
	}

	return nil
}

// Stop 在守护进程关停时优雅释放全部活跃的 HubRelayPlugin 实例。
func (c *hubRelayController) Stop(_ context.Context) *apperr.Error {
	if c == nil {
		return nil
	}

	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()

	c.mu.Lock()
	toStop := make([]*activeHubRelayInstance, 0, len(c.instances))
	for _, m := range c.instances {
		if m != nil && m.instance != nil {
			toStop = append(toStop, m.instance)
		}
	}
	c.instances = make(map[string]*managedHubRelay)
	c.mu.Unlock()

	var firstErr *apperr.Error
	for _, inst := range toStop {
		if err := stopActiveHubRelayInstance(inst); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func stopActiveHubRelayInstance(inst *activeHubRelayInstance) *apperr.Error {
	if inst == nil {
		return nil
	}
	if inst.runCancel != nil {
		inst.runCancel()
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	stopErr := inst.plugin.Stop(stopCtx)
	cancel()
	if inst.runDone != nil {
		<-inst.runDone
	}
	return stopErr
}

// HubRelayStates 返回按规范化 hub_endpoint 索引的各中继连接器实时状态快照。
func (c *hubRelayController) HubRelayStates() map[string]config.HubRelayRuntimeState {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.instances) == 0 {
		return nil
	}
	out := make(map[string]config.HubRelayRuntimeState, len(c.instances))
	for ep, m := range c.instances {
		if m == nil {
			continue
		}
		out[ep] = config.HubRelayRuntimeState{
			State:      m.state,
			LastReason: m.lastReason,
		}
	}
	return out
}

// HubRelayState 返回聚合后的代表中继连接状态与最近原因（优先顺序 connected > connecting > disconnected > revoked > stopped）。
func (c *hubRelayController) HubRelayState() (string, string) {
	if c == nil {
		return string(transport.HubStateStopped), ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.instances) == 0 {
		return string(transport.HubStateStopped), ""
	}
	endpoints := make([]string, 0, len(c.instances))
	for ep := range c.instances {
		endpoints = append(endpoints, ep)
	}
	sort.Strings(endpoints)

	var best *managedHubRelay
	bestPri := -1
	for _, ep := range endpoints {
		m := c.instances[ep]
		if m == nil {
			continue
		}
		pri := hubCtrlStatePriority(m.state)
		if pri > bestPri {
			best = m
			bestPri = pri
		}
	}
	if best == nil {
		return string(transport.HubStateStopped), ""
	}
	if best.state == "" {
		return string(transport.HubStateStopped), best.lastReason
	}
	return best.state, best.lastReason
}

// ==============================
// 私有状态优先级、哈希与生命周期适配器
// ==============================

func hubCtrlStatePriority(state string) int {
	switch state {
	case string(transport.HubStateConnected):
		return 5
	case string(transport.HubStateConnecting):
		return 4
	case string(transport.HubStateDisconnected):
		return 3
	case string(transport.HubStateRevoked):
		return 2
	case string(transport.HubStateStopped):
		return 1
	default:
		return 0
	}
}

func hashHubCredential(cred string) string {
	return utility.SHA256Hex([]byte(cred))
}

func hubRelayPluginKey(endpoint string) ctxkey.Key {
	sum := sha256.Sum256([]byte(endpoint))
	return ctxkey.Key("verdor_grpc_hub_relay:" + hex.EncodeToString(sum[:8]))
}

type hubRelayLifecycleTool struct {
	ctrl *hubRelayController
}

// Start 实现 bamboo-base 工具插件启动接口，非阻塞触发多 VerdorHub 中继连接器初始装载。
func (t *hubRelayLifecycleTool) Start(ctx context.Context) *apperr.Error {
	if t.ctrl == nil {
		return nil
	}
	// 严格遵循本地自治约束：Hub 启动失败绝不阻塞本地 UDS 服务上线。
	_ = t.ctrl.ReloadHubRelay(ctx)
	return nil
}

// Stop 实现 bamboo-base 工具插件停止接口，优雅关闭全部活跃 VerdorHub 中继连接器。
func (t *hubRelayLifecycleTool) Stop(ctx context.Context) *apperr.Error {
	if t.ctrl == nil {
		return nil
	}
	return t.ctrl.Stop(ctx)
}
