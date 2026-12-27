package pet

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出常量、插件实例与启停生命周期
// ==============================

const (
	// PluginID 为官方内置「幽篁灵」标杆伴生插件的保留标识符（design/0091）。
	PluginID = "verdor-pet"
)

// PluginVersion 由内嵌 manifest.json 单一真源解析（design/0088）。
var PluginVersion = loadEmbeddedPluginVersion()

func loadEmbeddedPluginVersion() string {
	var meta struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(embeddedManifestRaw, &meta); err == nil {
		if v := strings.TrimSpace(meta.Version); v != "" {
			return v
		}
	}
	return "0.1.0"
}

// Plugin 实现官方内置标杆插件 `verdor-pet` 的全部公开 Provider 契约（[pluginsdk.ViewProvider]、
// [pluginsdk.EventSubscriber]、[pluginsdk.DataQueryProvider]），通过双形态独立窗口
// （`mascot` overlay + `wardrobe` panel）零特权验证 `ui.window@v1` 与 `host.window@v1`。
type Plugin struct {
	server  *pluginsdk.Server
	dataRev atomic.Uint64
	jumpSeq atomic.Uint64

	mu                sync.Mutex
	nowFn             func() time.Time
	sessions          map[string]*sessionActivity
	prefs             PetPreferences
	customAppearances []CustomAppearanceMeta
	storageLoaded     bool
	lastReducedKey    string
}

// NewPlugin 构造就绪的官方内置 `verdor-pet` [Plugin] 实例并装配公开 [pluginsdk.Server]。
func NewPlugin() *Plugin {
	p := &Plugin{
		nowFn:    time.Now,
		sessions: make(map[string]*sessionActivity),
		prefs:    defaultPetPreferences(),
	}
	p.dataRev.Store(1)
	p.server = pluginsdk.NewServer(pluginsdk.ServeConfig{
		PluginID: PluginID,
		Version:  PluginVersion,
		ProvidedAbilities: []string{
			pluginsdk.AbilityUIWindow,
			pluginsdk.AbilityUISDUI,
			pluginsdk.AbilityUIIframe,
		},
		UsedAbilities: []string{
			pluginsdk.AbilityHostWindow,
			pluginsdk.AbilityHostEvents,
			pluginsdk.AbilityHostStorage,
			pluginsdk.AbilityHostUiEffect,
		},
		Views:       p,
		Events:      p,
		DataQueries: p,
	})
	return p
}

// Server 返回封装了全部 Provider 契约的 [pluginsdk.Server]。
func (p *Plugin) Server() *pluginsdk.Server {
	return p.server
}

// OnActivate 在插件启用或权限刷新时重置内存运行态、从私有 `host.storage@v1` 水合偏好与外观索引，
// 并向 `host.events@v1` 订阅会话、回合、审批与子会话四类事件域。
func (p *Plugin) OnActivate(ctx context.Context, host *pluginsdk.HostClient) error {
	p.resetRuntimeState()
	if host == nil {
		return nil
	}
	p.ensureStorageHydrated(ctx, host)
	_, err := host.Events().UpdateSubscription(ctx, &pluginv1.UpdateEventSubscriptionRequest{
		Domains: []string{
			"events:session",
			"events:turn",
			"events:approval",
			"events:subsession",
		},
	})
	if err != nil {
		_, _ = host.Storage().EmitLog(ctx, &pluginv1.EmitPluginLogRequest{
			Level:   pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
			Message: "verdor-pet event subscription degraded: " + err.Error(),
		})
	}
	return nil
}

// OnDeactivate 在插件停用、撤权或守护进程退出时清理内存状态表。
func (p *Plugin) OnDeactivate(_ context.Context) error {
	p.resetRuntimeState()
	return nil
}

// ==============================
// 私有运行态重置与时钟辅助
// ==============================

func (p *Plugin) resetRuntimeState() {
	p.mu.Lock()
	p.sessions = make(map[string]*sessionActivity)
	p.prefs = defaultPetPreferences()
	p.customAppearances = nil
	p.storageLoaded = false
	p.lastReducedKey = ""
	p.mu.Unlock()
	p.dataRev.Add(1)
}

func (p *Plugin) currentTime() time.Time {
	p.mu.Lock()
	fn := p.nowFn
	p.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return time.Now()
}
