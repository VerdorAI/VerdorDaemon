package app

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/automation"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/ctxkey"
)

// ==============================
// bamboo-base 应用装配与生命周期工具插件
// ==============================

// bamboo-base 运行时内部工具插件注册键。
const (
	pluginKeyRuntimeCore       ctxkey.Key = "verdor_runtime_core"       // 核心会话池、插件与进程监管生命周期工具键
	pluginKeyEndpointPublisher ctxkey.Key = "verdor_endpoint_publisher" // 监听器就绪后负责发布与按代际清理端点的工具键
)

func (r *Runtime) assembleBaseApp(svcs transport.Services, sockPath string, settings *contracts.SettingsConfig, authCfg *contracts.AuthConfig, endpointPath string) (*application.App, error) {
	baseApp := application.New(
		application.WithStartTimeout(15*time.Second),
		application.WithGraceTimeout(5*time.Second),
		application.WithCleanupTimeout(5*time.Second),
		application.WithShutdownTimeout(15*time.Second),
	)
	r.mu.Lock()
	r.app = baseApp
	r.mu.Unlock()

	if err := baseApp.RegisterTool(application.PluginInfo{
		Key:  pluginKeyRuntimeCore,
		Name: "VerdorRuntimeCore",
	}, func() application.Plugin {
		return &runtimeCoreTool{rt: r}
	}); err != nil {
		return nil, err
	}

	settingsLocaleProvider := func(ctx context.Context) string {
		return readSettingsLocaleFromConfig(ctx, r.deps.Config)
	}

	udsInfo, udsFactory := transport.NewUDSPlugin(transport.UDSPluginConfig{
		Key:        transport.PluginKeyUDS,
		SocketPath: sockPath,
		// 常驻套接字遵守绝不盲删公共路径约束；临时边车仅在设备号与 inode 仍归属自身时清理临时套接字。
		UnlinkOwnOnClose:       r.deps.Ephemeral,
		Services:               svcs,
		LocalComputer:          r.localComputerServer(),
		SettingsLocaleProvider: settingsLocaleProvider,
		Requires:               []ctxkey.Key{pluginKeyRuntimeCore},
	})
	if err := baseApp.RegisterWorker(udsInfo, udsFactory); err != nil {
		return nil, err
	}

	publisherRequires := []ctxkey.Key{transport.PluginKeyUDS}

	// Direct TLS TCP 热启停控制器（design/0085）：
	// 仅在非 --ephemeral 模式下挂接，彻底移出 publisherRequires；监听失败仅告警降级 Relay-only，绝不阻塞本机 UDS 与 endpoint.json 发布。
	if !r.deps.Ephemeral && r.directCtrl != nil {
		if err := baseApp.RegisterTool(application.PluginInfo{
			Key:      pluginKeyDirectTLSCtrl,
			Name:     "VerdorDirectTLSController",
			Requires: []ctxkey.Key{pluginKeyRuntimeCore},
		}, func() application.Plugin {
			return &directTLSLifecycleTool{ctrl: r.directCtrl}
		}); err != nil {
			return nil, err
		}
	}

	// VerdorHub 零知识中继接入：仅在非 --ephemeral 模式下挂接可热重载控制器；
	// 严禁加入 publisherRequires，确保 Hub 不可达或未配置时绝不阻塞本机 endpoint.json 发布与 Ready()。
	if !r.deps.Ephemeral && r.hubCtrl != nil {
		if err := baseApp.RegisterTool(application.PluginInfo{
			Key:      pluginKeyHubRelayCtrl,
			Name:     "VerdorHubRelayController",
			Requires: []ctxkey.Key{pluginKeyRuntimeCore},
		}, func() application.Plugin {
			return &hubRelayLifecycleTool{ctrl: r.hubCtrl}
		}); err != nil {
			return nil, err
		}
	}

	// 周期核对自动化调度器：常驻后台服务与桌面端随应用启停的 --ephemeral 模式均注册单一 Worker
	// 与唯一 scheduled_turn Component；严禁加入 publisherRequires，确保绝不阻塞本地就绪。
	if r.automationSvc != nil {
		if _, err := automation.RegisterWithApp(baseApp, r.automationSvc, []ctxkey.Key{pluginKeyRuntimeCore}); err != nil {
			return nil, err
		}
	}

	if err := baseApp.RegisterTool(application.PluginInfo{
		Key:      pluginKeyEndpointPublisher,
		Name:     "VerdorEndpointPublisher",
		Requires: publisherRequires,
	}, func() application.Plugin {
		return &endpointPublisherTool{
			rt:           r,
			endpointPath: endpointPath,
		}
	}); err != nil {
		return nil, err
	}

	return baseApp, nil
}

type runtimeCoreTool struct {
	rt         *Runtime      // 关联的运行时实例，用于在 Stop 阶段按序释放核心资源
	reapStopCh chan struct{} // 控制外部 MCP 闲置回收定时协程退出
	reapDoneCh chan struct{} // 标识外部 MCP 闲置回收协程已退出
}

const defaultExternalMCPReapInterval = 2 * time.Minute

// Start 实现 bamboo-base 工具插件启动接口，按序启动 MCP Bridge 网关、外部 MCP 闲置回收协程、Git 触发器与 Webhook 监听器。
func (t *runtimeCoreTool) Start(ctx context.Context) *apperr.Error {
	if t.rt.mcpBridge != nil && t.rt.mcpBridge.EndpointURL() == "" {
		if err := t.rt.mcpBridge.Start(ctx); err != nil {
			return apperr.From(apperr.FrameworkInternalError, "start verdor-mcp-bridge failed", err)
		}
	}
	if t.rt.externalMCPPool != nil {
		t.reapStopCh = make(chan struct{})
		t.reapDoneCh = make(chan struct{})
		pool := t.rt.externalMCPPool
		stopCh := t.reapStopCh
		doneCh := t.reapDoneCh
		guardCh := t.rt.stopGuard
		go func() {
			defer close(doneCh)
			ticker := time.NewTicker(defaultExternalMCPReapInterval)
			defer ticker.Stop()
			for {
				select {
				case <-stopCh:
					return
				case <-guardCh:
					return
				case <-ticker.C:
					pool.ReapIdle(context.Background())
				}
			}
		}()
	}
	if t.rt.gitTrigger != nil {
		if err := t.rt.gitTrigger.Start(context.Background()); err != nil {
			slog.Warn("start automation git watcher failed; continuing without live git watch", "error", err)
		}
	}
	if t.rt.webhookCtrl != nil {
		if err := t.rt.reconcileWebhookServer(ctx); err != nil {
			slog.Warn("start automation webhook listener failed; continuing without webhook server", "error", err)
		}
	}
	return nil
}

// Stop 实现 bamboo-base 工具插件停止接口，逆序优雅关闭 Webhook、Git 触发器、插件经纪人、核心会话池、引擎连接池、MCP 网关与进程监管器。
func (t *runtimeCoreTool) Stop(ctx context.Context) *apperr.Error {
	if t.reapStopCh != nil {
		close(t.reapStopCh)
		<-t.reapDoneCh
		t.reapStopCh = nil
	}
	var errs []error
	if t.rt.webhookCtrl != nil {
		if err := t.rt.webhookCtrl.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if t.rt.gitTrigger != nil {
		t.rt.gitTrigger.Stop()
	}
	if t.rt.pluginBroker != nil {
		if err := t.rt.pluginBroker.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if t.rt.corePool != nil {
		if err := t.rt.corePool.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if ctrl, ok := t.rt.deps.Harnesses.(contracts.HarnessPoolController); ok && ctrl != nil {
		if err := ctrl.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if t.rt.mcpBridge != nil {
		if err := t.rt.mcpBridge.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if t.rt.externalMCPPool != nil {
		if err := t.rt.externalMCPPool.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if t.rt.supervisor != nil {
		if err := t.rt.supervisor.KillAll(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return apperr.From(apperr.FrameworkInternalError, "runtime core shutdown failed", errors.Join(errs...))
	}
	return nil
}

type endpointPublisherTool struct {
	rt           *Runtime // 关联的运行时实例，用于读取代际与就绪信号状态
	endpointPath string   // endpoint.json 的落盘路径
}

// Start 实现 bamboo-base 工具插件启动接口，在常驻模式下原子发布 endpoint.json、清扫历史孤儿进程并关闭 Ready 通道。
func (t *endpointPublisherTool) Start(ctx context.Context) *apperr.Error {
	if !t.rt.deps.Ephemeral {
		rec := contracts.EndpointRecord{
			SchemaVersion: 1,
			DaemonID:      t.rt.daemonID,
			DaemonEpoch:   t.rt.daemonEpoch,
			PID:           os.Getpid(),
			Transport:     transport.LocalTransportName(),
			Address:       t.rt.SocketPath(),
			StartedUnixMs: time.Now().UnixMilli(),
		}
		if err := WriteEndpointAtomic(t.endpointPath, rec); err != nil {
			return apperr.From(apperr.FrameworkInternalError, "publish endpoint.json failed", err)
		}
		if t.rt.supervisor != nil {
			_, _ = t.rt.supervisor.ReapOrphans(ctx, t.rt.daemonEpoch)
		}
	}
	t.rt.readyOnce.Do(func() { close(t.rt.readyCh) })
	return nil
}

// Stop 实现 bamboo-base 工具插件停止接口，在常驻模式下按当前 daemon_epoch 校验并安全移除 endpoint.json。
func (t *endpointPublisherTool) Stop(_ context.Context) *apperr.Error {
	if !t.rt.deps.Ephemeral {
		if err := RemoveEndpointIfEpoch(t.endpointPath, t.rt.daemonEpoch); err != nil {
			return apperr.From(apperr.FrameworkInternalError, "cleanup endpoint.json failed", err)
		}
	}
	return nil
}

type cachedSettingsLocaleProvider interface {
	CurrentLocale() string
}

func readSettingsLocaleFromConfig(ctx context.Context, cfg contracts.ConfigManager) string {
	if cfg == nil {
		return ""
	}
	if cached, ok := cfg.(cachedSettingsLocaleProvider); ok {
		return cached.CurrentLocale()
	}
	if s, err := cfg.Settings(ctx); err == nil && s != nil {
		return s.Locale
	}
	return ""
}
