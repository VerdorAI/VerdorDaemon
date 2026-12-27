package plugins

import (
	"context"
	"io/fs"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	ghplugin "github.com/VerdorAI/VerdorDaemon/plugins/github"
	petplugin "github.com/VerdorAI/VerdorDaemon/plugins/pet"
)

// ==============================
// 导出内置插件注册规格与聚合入口
// ==============================

// BuiltinSpec 描述一个随 VerdorDaemon 单二进制内置的官方插件规格。
// 本结构仅依赖公开契约类型与标准库，由 `internal/app` 在守护进程启动时装配注册至中央插件经纪人；
// 发布阶段（stage）与默认启用态（defaultEnabled）统一以 ManifestRaw 内嵌 `manifest.json` 的 `builtin` 块为单一真源（design/0088）。
type BuiltinSpec struct {
	ID           string                                                      // 官方保留前缀插件 ID（如 "verdor-github"）
	ManifestRaw  []byte                                                      // 内嵌 manifest.json 原始字节（用于校验、默认态真源与稳定 SHA-256 哈希）
	AssetsFS     fs.FS                                                       // 内嵌只读资产文件系统（含 README.md、可选 ui/ 等）
	Server       pluginv1.VerdorPluginServiceServer                          // 进程内插件服务实例（通常由 pluginsdk.NewServer 构造）
	OnActivate   func(ctx context.Context, host *pluginsdk.HostClient) error // 插件启用或权限刷新后触发的激活钩子
	OnDeactivate func(ctx context.Context) error                             // 插件停用、撤权或 Daemon 退出时触发的清理钩子
}

// BuiltinSpecs 按确定性顺序返回全部随 VerdorDaemon 内置交付的官方插件规格列表。
func BuiltinSpecs() []BuiltinSpec {
	gh := ghplugin.NewPlugin()
	pet := petplugin.NewPlugin()
	return []BuiltinSpec{
		{
			ID:           ghplugin.PluginID,
			ManifestRaw:  ghplugin.ManifestRaw(),
			AssetsFS:     ghplugin.AssetsFS(),
			Server:       gh.Server(),
			OnActivate:   gh.OnActivate,
			OnDeactivate: gh.OnDeactivate,
		},
		{
			ID:           petplugin.PluginID,
			ManifestRaw:  petplugin.ManifestRaw(),
			AssetsFS:     petplugin.AssetsFS(),
			Server:       pet.Server(),
			OnActivate:   pet.OnActivate,
			OnDeactivate: pet.OnDeactivate,
		},
	}
}
