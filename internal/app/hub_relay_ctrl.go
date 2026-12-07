package app

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/ctxkey"
)

const pluginKeyHubRelayCtrl ctxkey.Key = "verdor_hub_relay_controller"

type activeHubRelayInstance struct {
	plugin    application.RunnablePlugin
	runCancel context.CancelFunc
	runDone   chan struct{}
}

// hubRelayController 管理 VerdorDaemon 运行期间动态启停与热重载的 HubRelayPlugin 生命周期。
type hubRelayController struct {
	cfgMgr    contracts.ConfigManager
	ephemeral bool

	mu         sync.Mutex
	svcsReady  bool
	svcs       transport.Services
	active     *activeHubRelayInstance
	state      string
	lastReason string
}

func newHubRelayController(cfgMgr contracts.ConfigManager, ephemeral bool) *hubRelayController {
	return &hubRelayController{
		cfgMgr:    cfgMgr,
		ephemeral: ephemeral,
		state:     string(transport.HubStateStopped),
	}
}

func (c *hubRelayController) SetServices(svcs transport.Services) {
	c.mu.Lock()
	c.svcs = svcs
	c.svcsReady = true
	c.mu.Unlock()
}

// ReloadHubRelay 按最新磁盘配置停止旧连接并按需启动新的 VerdorHub 中继连接器。
func (c *hubRelayController) ReloadHubRelay(ctx context.Context) error {
	if c == nil || c.ephemeral || c.cfgMgr == nil {
		return nil
	}

	settings, sErr := c.cfgMgr.Settings(ctx)
	if sErr != nil {
		return sErr
	}
	authCfg, aErr := c.cfgMgr.Auth(ctx)
	if aErr != nil {
		return aErr
	}

	var endpoint, cred string
	if settings != nil && settings.Hub != nil {
		endpoint = strings.TrimSpace(settings.Hub.Endpoint)
	}
	if authCfg != nil && authCfg.Relay != nil {
		cred = strings.TrimSpace(authCfg.Relay.NodeCredential)
	}

	c.mu.Lock()
	prev := c.active
	c.active = nil
	svcs := c.svcs
	ready := c.svcsReady
	c.mu.Unlock()

	if prev != nil {
		_ = stopActiveHubRelayInstance(prev)
	}

	if !ready || endpoint == "" || cred == "" {
		c.setState(string(transport.HubStateStopped), "")
		return nil
	}

	c.setState(string(transport.HubStateConnecting), "configured")
	_, factory := transport.NewHubRelayPlugin(transport.HubRelayPluginConfig{
		Key:      transport.PluginKeyHubRelay,
		Endpoint: endpoint,
		IdentityProvider: func(cctx context.Context) (*contracts.HostIdentity, error) {
			return c.cfgMgr.Identity(cctx)
		},
		TokenProvider: func(cctx context.Context) (string, error) {
			ac, err := c.cfgMgr.Auth(cctx)
			if err != nil {
				return "", err
			}
			if ac == nil || ac.Relay == nil {
				return "", nil
			}
			return ac.Relay.NodeCredential, nil
		},
		Services: svcs,
		OnStateChange: func(st transport.HubConnectorState, reason string) {
			c.setState(string(st), reason)
		},
	})

	nextPlugin := factory()
	if startErr := nextPlugin.Start(context.Background()); startErr != nil {
		c.setState(string(transport.HubStateDisconnected), startErr.Error())
		return nil
	}

	runCtx, runCancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		_ = nextPlugin.Run(runCtx)
	}()

	c.mu.Lock()
	c.active = &activeHubRelayInstance{
		plugin:    nextPlugin,
		runCancel: runCancel,
		runDone:   runDone,
	}
	c.mu.Unlock()
	return nil
}

// Stop 在守护进程关停时优雅释放当前活跃的 HubRelayPlugin。
func (c *hubRelayController) Stop(_ context.Context) *apperr.Error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	prev := c.active
	c.active = nil
	c.mu.Unlock()

	c.setState(string(transport.HubStateStopped), "")
	if prev != nil {
		return stopActiveHubRelayInstance(prev)
	}
	return nil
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

// HubRelayState 返回当前线程安全观测到的中继连接状态与原因。
func (c *hubRelayController) HubRelayState() (string, string) {
	if c == nil {
		return string(transport.HubStateStopped), ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state, c.lastReason
}

func (c *hubRelayController) setState(state, reason string) {
	c.mu.Lock()
	c.state = state
	c.lastReason = reason
	c.mu.Unlock()
}

type hubRelayLifecycleTool struct {
	ctrl *hubRelayController
}

func (t *hubRelayLifecycleTool) Start(ctx context.Context) *apperr.Error {
	if t.ctrl == nil {
		return nil
	}
	// 严格遵循本地自治约束：Hub 启动失败绝不阻塞本地 UDS 服务上线。
	_ = t.ctrl.ReloadHubRelay(ctx)
	return nil
}

func (t *hubRelayLifecycleTool) Stop(ctx context.Context) *apperr.Error {
	if t.ctrl == nil {
		return nil
	}
	return t.ctrl.Stop(ctx)
}
