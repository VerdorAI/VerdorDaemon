package app

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"time"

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

	udsInfo, udsFactory := transport.NewUDSPlugin(transport.UDSPluginConfig{
		Key:        transport.PluginKeyUDS,
		SocketPath: sockPath,
		// 常驻套接字遵守绝不盲删公共路径约束；临时边车仅在设备号与 inode 仍归属自身时清理临时套接字。
		UnlinkOwnOnClose: r.deps.Ephemeral,
		Services:         svcs,
		Requires:         []ctxkey.Key{pluginKeyRuntimeCore},
	})
	if err := baseApp.RegisterWorker(udsInfo, udsFactory); err != nil {
		return nil, err
	}

	publisherRequires := []ctxkey.Key{transport.PluginKeyUDS}

	// Direct TLS TCP 监听器在 --ephemeral 模式下严格保持关闭。
	if !r.deps.Ephemeral && settings != nil && settings.Direct != nil && settings.Direct.Enabled && settings.Direct.ListenAddr != "" {
		tlsInfo, tlsFactory := transport.NewDirectTLSPlugin(transport.DirectTLSPluginConfig{
			Key:        transport.PluginKeyDirectTLS,
			ListenAddr: settings.Direct.ListenAddr,
			TLSBundle: func(c context.Context) (*contracts.DirectTLSBundle, error) {
				return r.deps.Config.DirectTLSConfig(c)
			},
			TokenProvider: func(c context.Context) (string, error) {
				authCfg, authErr := r.deps.Config.Auth(c)
				if authErr != nil {
					return "", authErr
				}
				if authCfg == nil || authCfg.Direct == nil {
					return "", nil
				}
				return authCfg.Direct.BearerToken, nil
			},
			Services: svcs,
			Requires: []ctxkey.Key{pluginKeyRuntimeCore},
			OnListen: func(addr net.Addr) {
				r.mu.Lock()
				r.directAddr = addr.String()
				r.mu.Unlock()
			},
		})
		if err := baseApp.RegisterWorker(tlsInfo, tlsFactory); err != nil {
			return nil, err
		}
		publisherRequires = append(publisherRequires, transport.PluginKeyDirectTLS)
	}

	// VerdorHub 零知识中继接入：仅在非 --ephemeral 且已配置端点与节点凭据时启用；
	// 严禁加入 publisherRequires，确保 Hub 不可达时绝不阻塞本机 endpoint.json 发布与 Ready()。
	if !r.deps.Ephemeral &&
		settings != nil && settings.Hub != nil && strings.TrimSpace(settings.Hub.Endpoint) != "" &&
		authCfg != nil && authCfg.Relay != nil && strings.TrimSpace(authCfg.Relay.NodeCredential) != "" {
		hubInfo, hubFactory := transport.NewHubRelayPlugin(transport.HubRelayPluginConfig{
			Key:      transport.PluginKeyHubRelay,
			Endpoint: strings.TrimSpace(settings.Hub.Endpoint),
			IdentityProvider: func(c context.Context) (*contracts.HostIdentity, error) {
				return r.deps.Config.Identity(c)
			},
			TokenProvider: func(c context.Context) (string, error) {
				ac, acErr := r.deps.Config.Auth(c)
				if acErr != nil {
					return "", acErr
				}
				if ac == nil || ac.Relay == nil {
					return "", nil
				}
				return ac.Relay.NodeCredential, nil
			},
			Services: svcs,
			Requires: []ctxkey.Key{pluginKeyRuntimeCore},
		})
		if err := baseApp.RegisterWorker(hubInfo, hubFactory); err != nil {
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
	return nil
}

func (t *runtimeCoreTool) Stop(ctx context.Context) *apperr.Error {
	if t.reapStopCh != nil {
		close(t.reapStopCh)
		<-t.reapDoneCh
		t.reapStopCh = nil
	}
	var errs []error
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

func (t *endpointPublisherTool) Start(ctx context.Context) *apperr.Error {
	if !t.rt.deps.Ephemeral {
		rec := contracts.EndpointRecord{
			SchemaVersion: 1,
			DaemonID:      t.rt.daemonID,
			DaemonEpoch:   t.rt.daemonEpoch,
			PID:           os.Getpid(),
			Transport:     "unix",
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

func (t *endpointPublisherTool) Stop(_ context.Context) *apperr.Error {
	if !t.rt.deps.Ephemeral {
		if err := RemoveEndpointIfEpoch(t.endpointPath, t.rt.daemonEpoch); err != nil {
			return apperr.From(apperr.FrameworkInternalError, "cleanup endpoint.json failed", err)
		}
	}
	return nil
}
