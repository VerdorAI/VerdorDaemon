package skills

import "context"

// ==============================
// 外部依赖注入源类型定义
// ==============================

// MountSource 描述虚拟项目下单个已挂载仓库的物理根信息，供技能扫描器读取。
type MountSource struct {
	RepoID     string // 来源已登记项目库 ID（可为空）
	MountAlias string // 挂载在虚拟项目投影根目录下的别名（可为空）
	RootPath   string // 挂载当前指向的物理仓库根目录绝对路径
	Status     string // 挂载状态；仅 "active" 状态挂载根会被纳入扫描
}

// PluginSkillSource 描述单个已启用插件暴露的只读技能根目录及可选市场来源标识。
type PluginSkillSource struct {
	PluginID  string // 插件唯一标识
	SkillsDir string // 插件包内 skills/ 目录的绝对路径
	MarketID  string // 可选：若插件来自市场安装，记录 "<sourceId>/<listingId>"
}

// MountProvider 按虚拟项目 ID 返回其当前挂载列表。
type MountProvider func(ctx context.Context, projectID string) ([]MountSource, error)

// PluginSkillDirProvider 返回当前所有已启用插件的只读技能目录列表。
type PluginSkillDirProvider func(ctx context.Context) ([]PluginSkillSource, error)

// Options 配置 [NewRegistry] 创建技能注册表所需的目录与外部提供者依赖。
type Options struct {
	DaemonDir      string                 // ~/.verdor/daemon 根目录（用于扫描 <daemonDir>/skills）
	HomeDir        string                 // 可选：用户主目录（非空时同步兼容扫描 ~/.agents/skills，与 ImportSkill 全局落盘路径闭环）
	MountProvider  MountProvider          // 可选：提供虚拟项目挂载源
	PluginProvider PluginSkillDirProvider // 可选：提供已启用插件的 skills/ 目录
}
