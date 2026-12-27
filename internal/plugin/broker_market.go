package plugin

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/market"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出多源市场 8 个 PluginService RPC 委托入口
// ==============================

// ListMarketSources 返回全部已配置市场源（含内置官方源与私有源）及其最近同步摘要。
func (b *Broker) ListMarketSources(ctx context.Context, req *corev1.ListMarketSourcesRequest) (*corev1.ListMarketSourcesResponse, error) {
	return b.marketService().ListSources(ctx, req)
}

// UpsertMarketSource 新增或更新市场源订阅；私有源令牌经隔离目录单独持久化，不写入 settings.json。
func (b *Broker) UpsertMarketSource(ctx context.Context, req *corev1.UpsertMarketSourceRequest) (*corev1.UpsertMarketSourceResponse, error) {
	return b.marketService().UpsertSource(ctx, req)
}

// RemoveMarketSource 移除指定的自定义市场源（内置官方源禁止删除）。
func (b *Broker) RemoveMarketSource(ctx context.Context, req *corev1.RemoveMarketSourceRequest) (*corev1.RemoveMarketSourceResponse, error) {
	return b.marketService().RemoveSource(ctx, req)
}

// SearchMarket 聚合检索已启用的全部市场源，离线或超时源记入 warnings 而不阻断其余可用源。
func (b *Broker) SearchMarket(ctx context.Context, req *corev1.SearchMarketRequest) (*corev1.SearchMarketResponse, error) {
	return b.marketService().Search(ctx, req)
}

// GetMarketItem 获取指定市场源条目的完整详情、OVERVIEW.md、权限能力与平台资产表。
func (b *Broker) GetMarketItem(ctx context.Context, req *corev1.GetMarketItemRequest) (*corev1.GetMarketItemResponse, error) {
	return b.marketService().GetItem(ctx, req)
}

// InspectMarketItem 执行安装前预审，解析跨平台匹配资产、静态信任等级（T0–T3）、环境变量与 ID 冲突状态。
func (b *Broker) InspectMarketItem(ctx context.Context, req *corev1.InspectMarketItemRequest) (*corev1.InspectMarketItemResponse, error) {
	return b.marketService().InspectItem(ctx, req)
}

// InstallMarketItem 下载、强校验 SHA-256/Ed25519、安全解压并原子安装市场条目至全局插件目录，
// 同步绑定清单哈希授权（T3 且未批准时 Default-Deny 落盘不启动）、触发宿主刷新并广播状态通知。
func (b *Broker) InstallMarketItem(ctx context.Context, req *corev1.InstallMarketItemRequest) (*corev1.InstallMarketItemResponse, error) {
	if req == nil || strings.TrimSpace(req.GetListingId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "listing_id is required")
	}

	res, err := b.marketService().InstallItem(ctx, req)
	if err != nil {
		return nil, err
	}

	// 若覆盖升级的是已运行 gRPC 插件，先停止旧进程确保热切换生效。
	b.grpcSup.StopPlugin("", res.PluginID)

	// Default-Deny：T3 或需要执行批准的条目，若 approve_execution=false 则以 Trusted=false, Enabled=false 落盘，绝不拉起。
	// 未显式传入 approved_permissions 时仅自动放行非敏感基础权限，所有敏感业务权限严格默认拒绝。
	trusted := !res.RequiresExecutionApproval || req.GetApproveExecution()
	var granted []string
	if trusted {
		if len(req.GetApprovedPermissions()) > 0 {
			granted = filterDeclaredPermissions(res.DeclaredPermissions, req.GetApprovedPermissions())
		} else {
			granted = FilterNonSensitivePermissions(res.DeclaredPermissions)
		}
	}

	now := time.Now().UnixMilli()
	grantRec := &contracts.PluginGrantRecord{
		WorkspaceRoot:      "",
		PluginID:           res.PluginID,
		ManifestHash:       res.ManifestHash,
		GrantedPermissions: granted,
		Trusted:            trusted,
		Enabled:            trusted,
		UpdatedUnixMs:      now,
	}
	if trusted {
		grantRec.TrustedUnixMs = now
	}
	if uErr := b.grants.Upsert(ctx, grantRec); uErr != nil {
		return nil, status.Errorf(codes.Internal, "save market plugin grant: %v", uErr)
	}
	if trusted {
		b.grpcSup.ResetCircuit("", res.PluginID)
	}

	// 触发 Broker 刷新、SkillRegistry 失效与 ExternalMCPPool 热刷新。
	b.notifyPluginsChanged()

	dp, findErr := b.findPlugin(ctx, "", res.PluginID)
	var info *corev1.PluginInfo
	if findErr == nil && dp != nil {
		pluginsEnabled, _ := b.pluginsSettings(ctx)
		info = b.toPluginInfo(ctx, dp, pluginsEnabled)
	}
	if b.cfg.Notices != nil && info != nil {
		b.cfg.Notices.PublishPluginStateChanged(&corev1.PluginStateChangedNotice{
			PluginId:     info.GetPluginId(),
			State:        info.GetState(),
			Trusted:      info.GetTrusted(),
			Enabled:      info.GetEnabled(),
			ManifestHash: info.GetManifestHash(),
			Reason:       "market_installed",
			Severity:     "info",
		})
	}

	return &corev1.InstallMarketItemResponse{
		Plugin:     info,
		Inspection: res.Inspection,
	}, nil
}

// CheckMarketUpdates 扫描已安装的受管市场插件，比对已配置市场源并返回可更新版本与 yanked 安全告警。
func (b *Broker) CheckMarketUpdates(ctx context.Context, req *corev1.CheckMarketUpdatesRequest) (*corev1.CheckMarketUpdatesResponse, error) {
	return b.marketService().CheckUpdates(ctx, req)
}

// ==============================
// 私有市场引擎按需初始化与状态目录解析
// ==============================

func (b *Broker) marketService() *market.Service {
	b.marketMu.Lock()
	defer b.marketMu.Unlock()
	if b.marketSvc != nil {
		return b.marketSvc
	}

	srcMgr := b.cfg.MarketSources
	if srcMgr == nil && b.cfg.ConfigManager != nil {
		if mgr, ok := b.cfg.ConfigManager.(contracts.MarketSourceManager); ok {
			srcMgr = mgr
		}
	}

	svc := market.NewService(market.ServiceConfig{
		Sources:        srcMgr,
		HomeDir:        b.resolveExternalDiscoveryHomeDir(),
		PluginsDir:     b.primaryGlobalPluginDir(),
		PluginDataDir:  b.resolveDataDirRoot(),
		StateDir:       b.resolveMarketStateDir(),
		DaemonVersion:  b.cfg.HostVersion,
		HTTPClient:     b.cfg.MarketHTTPClient,
		DownloadClient: b.cfg.MarketDownloadClient,
		NetworkProxy:   b.currentNetworkProxy(),
		LoadSecrets:    b.loadSecretsByPluginID,
		SaveSecrets:    SavePluginSecrets,
		ValidateStaged: func(stagedDir string) (market.StagedValidationResult, error) {
			m, hash, err := LoadManifest(stagedDir, false)
			if err != nil {
				return market.StagedValidationResult{}, err
			}
			return market.StagedValidationResult{
				ManifestHash:        hash,
				DeclaredPermissions: append([]string(nil), m.Permissions...),
				RuntimeKind:         m.Runtime.Kind,
			}, nil
		},
	})
	svc.SetMarketplaceSettingsProvider(b.ResolveMarketplaceSettings)
	svc.SetExternalOverrideStore(b.effectiveOverrideStore())
	b.marketSvc = svc
	return b.marketSvc
}

func (b *Broker) resolveMarketStateDir() string {
	if b.cfg.ConfigManager != nil {
		if st := strings.TrimSpace(b.cfg.ConfigManager.Paths().StateDir); st != "" {
			return st
		}
	}
	if s := strings.TrimSpace(b.cfg.SocketDir); s != "" {
		return s
	}
	if s := strings.TrimSpace(b.cfg.StagingDir); s != "" {
		return filepath.Dir(s)
	}
	return filepath.Join(os.TempDir(), "verdor-market-state")
}
