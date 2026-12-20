package contracts

import "context"

// PluginGrantRecord 在 SQLite 中持久化工作区插件（.verdor/plugins/）及全局插件的哈希锁定信任授权与权限列表。
type PluginGrantRecord struct {
	WorkspaceRoot      string   // 授权绑定的工作区根路径；空字符串表示全局级授权
	PluginID           string   // 插件清单中声明的唯一标识符
	ManifestHash       string   // 授权时锁定的插件清单摘要哈希（用于防篡改校验）
	GrantedPermissions []string // 用户显式授予该插件的权限集合
	Trusted            bool     // 标识该插件当前清单哈希是否已被用户信任
	Enabled            bool     // 标识该插件在当前作用域是否处于启用状态
	GrantRevision      uint64   // 单调递增授权修订号，每次权限或信任变更时递增用于瞬时撤权
	TrustedUnixMs      int64    // 首次授予信任时的 Unix 毫秒时间戳
	UpdatedUnixMs      int64    // 授权记录最近更新的 Unix 毫秒时间戳
}

// PluginsConfig 控制守护进程全局插件框架开关及单插件禁用列表。
type PluginsConfig struct {
	Enabled         *bool    `json:"enabled,omitempty"`          // 为 nil 时默认启用；显式设为 false 时全局禁用插件框架
	DisabledPlugins []string `json:"disabled_plugins,omitempty"` // 被显式禁用的插件 ID 列表
}

// IsEnabled 返回插件框架是否启用。
// 当接收器 c 为 nil 或 Enabled 字段未显式设置时默认返回 true。
func (c *PluginsConfig) IsEnabled() bool {
	if c == nil || c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

// PluginToolSpec 描述由已授权插件暴露给 AI 调用的单个工具契约（限定名为 plugin__<id>__<tool>）。
type PluginToolSpec struct {
	PluginID         string // 所属插件 ID
	ToolName         string // 插件内部声明的原始工具名
	QualifiedName    string // 全局限定名称，格式为 plugin__<id>__<tool>
	Description      string // 提供给模型理解的工具功能描述
	RequiresApproval bool   // 标识调用该工具前是否必须触发 HITL 审批
	InputSchemaJSON  string // 工具输入参数的 JSON Schema 文本
}

// PluginToolRuntime 使执行引擎驱动与 SessionActor 无需直接导入 internal/plugin 即可发现并执行已授权插件工具。
type PluginToolRuntime interface {
	// ListAITools 列举指定工作区下已授权且可执行插件暴露的全部 AI 工具定义。
	ListAITools(ctx context.Context, workspaceRoot string) ([]PluginToolSpec, error)

	// ExecuteAITool 将限定名称（plugin__<id>__<tool>）的工具调用路由至对应插件运行时执行并返回结果文本或 JSON。
	ExecuteAITool(ctx context.Context, workspaceRoot, sessionID, qualifiedName, inputJSON string) (string, error)
}

// NativeExternalPlugin 描述一个已被 Verdor 信任并启用的完整 Claude Code / Codex 外部插件目录，
// 供原生支持的执行引擎优先完整挂载（同时其余引擎仍可通过 SkillRegistry + ExternalMCPPool 桥接）。
type NativeExternalPlugin struct {
	PluginID  string // Verdor 托管插件 ID
	Version   string // 插件版本号
	Ecosystem string // 生态标识："claude_code" | "codex"
	Dir       string // 完整插件实体目录绝对路径（含 .claude-plugin/ 或 .codex-plugin/）
}

// NativeExternalPluginProvider 是可选扩展接口，供执行引擎会话打开前拉取已授权的原生外部插件目录。
type NativeExternalPluginProvider interface {
	ListEnabledNativeExternalPlugins(ctx context.Context) []NativeExternalPlugin
}
