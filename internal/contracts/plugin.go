package contracts

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 应用市场设置、外部发现生态与裁决状态常量（design/0087）
// ==============================

const (
	DiscoveryTrustModeSafeAuto  = "safe_auto"
	DiscoveryTrustModeManualAll = "manual_all"

	OriginEcosystemVerdor     = "verdor"
	OriginEcosystemAgents     = "agents"
	OriginEcosystemClaudeCode = "claude_code"
	OriginEcosystemCodex      = "codex"
	OriginEcosystemCustom     = "custom"
	OriginEcosystemWorkspace  = "workspace"

	OriginScopeGlobal    = "global"
	OriginScopeWorkspace = "workspace"

	DiscoveryApprovalActive         = "active"
	DiscoveryApprovalNeedsApproval  = "needs_approval"
	DiscoveryApprovalDiscovered     = "discovered"
	DiscoveryApprovalDisabledByUser = "disabled_by_user"

	ExternalCapabilityKindPlugin       = "plugin"
	ExternalCapabilityKindMCP          = "mcp"
	ExternalCapabilityKindSkill        = "skill"
	ExternalCapabilityKindMarketSource = "market_source"

	// 内置插件启停状态归属模式（design/0088）：
	// default 跟随版本清单 defaultEnabled 自动切换；explicit 表示用户显式设定，后续升级绝不覆写。
	PluginEnabledModeDefault  = "default"
	PluginEnabledModeExplicit = "explicit"

	MaxCustomDiscoveryDirs = 16
)

// NormalizePluginEnabledMode 将插件启停归属模式归一化为 "default" 或 "explicit"。
// 空串与未知取值保守归一化为 "explicit"，兼容存量老版本记录。
func NormalizePluginEnabledMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case PluginEnabledModeDefault:
		return PluginEnabledModeDefault
	default:
		return PluginEnabledModeExplicit
	}
}

// NormalizeDiscoveryTrustMode 将全局发现安全确认策略归一化为 "safe_auto" 或 "manual_all"。
func NormalizeDiscoveryTrustMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case DiscoveryTrustModeManualAll:
		return DiscoveryTrustModeManualAll
	default:
		return DiscoveryTrustModeSafeAuto
	}
}

// LocalMarketProvidersConfig 控制本机外部助手市场源分生态只读自动接入开关（nil 均默认 true）。
type LocalMarketProvidersConfig struct {
	ClaudeCode *bool `json:"claude_code,omitempty"`
	Codex      *bool `json:"codex,omitempty"`
}

// EcosystemCapabilityFlags 控制单一外部标准目录的运行期能力自动识别开关（nil 均默认 true）。
type EcosystemCapabilityFlags struct {
	Enabled *bool `json:"enabled,omitempty"`
	Skills  *bool `json:"skills,omitempty"`
	Plugins *bool `json:"plugins,omitempty"`
	Mcp     *bool `json:"mcp,omitempty"`
}

// EcosystemDiscoveryConfig 聚合各外部生态标准文件夹的运行期自动识别配置（Verdor 核心目录恒定开启不落盘）。
type EcosystemDiscoveryConfig struct {
	Agents     *EcosystemCapabilityFlags `json:"agents,omitempty"`
	ClaudeCode *EcosystemCapabilityFlags `json:"claude_code,omitempty"`
	Codex      *EcosystemCapabilityFlags `json:"codex,omitempty"`
}

// PluginGrantRecord 在 SQLite 中持久化工作区插件（.verdor/plugins/）、全局及内置插件的哈希锁定信任授权、
// 权限决策与启停归属模式（design/0088）。
type PluginGrantRecord struct {
	WorkspaceRoot      string   // 授权绑定的工作区根路径；空字符串表示全局/内置级授权
	PluginID           string   // 插件清单中声明的唯一标识符
	ManifestHash       string   // 授权时锁定的插件清单摘要哈希（用于防篡改与跨版本升级识别）
	GrantedPermissions []string // 用户显式授予该插件的权限集合
	DeniedPermissions  []string // 用户针对清单显式取消勾选的权限集合（用于升级无损合并与去重复核）
	Trusted            bool     // 标识该插件当前清单哈希是否已被用户信任
	Enabled            bool     // 当 EnabledMode == "explicit" 时生效的启停状态
	EnabledMode        string   // 启停归属模式："default"（跟随内置版本默认）或 "explicit"（用户手动锁定）
	GrantRevision      uint64   // 单调递增授权修订号，每次权限或信任变更时递增用于瞬时撤权
	TrustedUnixMs      int64    // 首次授予信任时的 Unix 毫秒时间戳
	UpdatedUnixMs      int64    // 授权记录最近更新的 Unix 毫秒时间戳
}

// PluginsConfig 控制守护进程全局插件框架开关、单插件禁用列表及应用市场全局发现治理策略（design/0087）。
// 所有新增布尔开关与自定义目录切片均采用指针语义，防止局部更新其余设置时发生零值覆写（incidents/0008）。
type PluginsConfig struct {
	Enabled               *bool                       `json:"enabled,omitempty"`                 // 为 nil 时默认启用；显式设为 false 时全局禁用插件框架
	DisabledPlugins       []string                    `json:"disabled_plugins,omitempty"`        // 被显式禁用的插件 ID 列表
	AutoUseGlobal         *bool                       `json:"auto_use_global,omitempty"`         // 自动启用全局标准目录发现的技能与只读兼容扩展（nil 默认 true）
	DiscoveryTrustMode    string                      `json:"discovery_trust_mode,omitempty"`    // "safe_auto"（默认）| "manual_all"
	AutoDiscoverWorkspace *bool                       `json:"auto_discover_workspace,omitempty"` // 自动识别项目目录内技能与扩展（nil 默认 true；随仓 MCP/插件恒强制确认）
	BuiltinMarketEnabled  *bool                       `json:"builtin_market_enabled,omitempty"`  // 启用内置官方市场（nil 默认 true）
	AutoLocalMarkets      *bool                       `json:"auto_local_markets,omitempty"`      // 自动接入本机外部助手市场源（nil 默认 true）
	LocalMarketProviders  *LocalMarketProvidersConfig `json:"local_market_providers,omitempty"`  // 分生态本机市场源开关（claude_code / codex）
	AutoCheckUpdates      *bool                       `json:"auto_check_updates,omitempty"`      // 自动检查已安装扩展更新（nil 默认 true）
	Ecosystems            *EcosystemDiscoveryConfig   `json:"ecosystems,omitempty"`              // 标准文件夹自动识别（agents / claude_code / codex）
	CustomDiscoveryDirs   *[]string                   `json:"custom_discovery_dirs,omitempty"`   // 附加只读扫描目录（nil 未配置 / 空切片显式清空）
}

// IsEnabled 返回插件框架是否启用。
// 当接收器 c 为 nil 或 Enabled 字段未显式设置时默认返回 true。
func (c *PluginsConfig) IsEnabled() bool {
	if c == nil || c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

// ResolvedEcosystemFlags 表示归一化后的单生态标准目录开关快照。
type ResolvedEcosystemFlags struct {
	Enabled bool
	Skills  bool
	Plugins bool
	Mcp     bool
}

// ResolvedMarketplaceSettings 表示应用全部缺省值后的权威应用市场设置快照（nil-safe）。
type ResolvedMarketplaceSettings struct {
	PluginsEnabled        bool
	AutoUseGlobal         bool
	DiscoveryTrustMode    string
	AutoDiscoverWorkspace bool
	BuiltinMarketEnabled  bool
	AutoLocalMarkets      bool
	LocalMarketClaudeCode bool
	LocalMarketCodex      bool
	AutoCheckUpdates      bool
	Agents                ResolvedEcosystemFlags
	ClaudeCode            ResolvedEcosystemFlags
	Codex                 ResolvedEcosystemFlags
	CustomDiscoveryDirs   []string
}

func resolveBoolDefault(p *bool, def bool) bool {
	if p == nil {
		return def
	}
	return *p
}

func resolveEcoFlags(cfg *EcosystemCapabilityFlags, defaultMcp bool) ResolvedEcosystemFlags {
	if cfg == nil {
		return ResolvedEcosystemFlags{Enabled: true, Skills: true, Plugins: true, Mcp: defaultMcp}
	}
	return ResolvedEcosystemFlags{
		Enabled: resolveBoolDefault(cfg.Enabled, true),
		Skills:  resolveBoolDefault(cfg.Skills, true),
		Plugins: resolveBoolDefault(cfg.Plugins, true),
		Mcp:     resolveBoolDefault(cfg.Mcp, defaultMcp),
	}
}

// ResolveMarketplaceSettings 将可选 [PluginsConfig] 归一化为完整生效的 [ResolvedMarketplaceSettings]。
func ResolveMarketplaceSettings(cfg *PluginsConfig) ResolvedMarketplaceSettings {
	res := ResolvedMarketplaceSettings{
		PluginsEnabled:        true,
		AutoUseGlobal:         true,
		DiscoveryTrustMode:    DiscoveryTrustModeSafeAuto,
		AutoDiscoverWorkspace: true,
		BuiltinMarketEnabled:  true,
		AutoLocalMarkets:      true,
		LocalMarketClaudeCode: true,
		LocalMarketCodex:      true,
		AutoCheckUpdates:      true,
		Agents:                ResolvedEcosystemFlags{Enabled: true, Skills: true, Plugins: true, Mcp: false},
		ClaudeCode:            ResolvedEcosystemFlags{Enabled: true, Skills: true, Plugins: true, Mcp: true},
		Codex:                 ResolvedEcosystemFlags{Enabled: true, Skills: true, Plugins: true, Mcp: true},
	}
	if cfg == nil {
		return res
	}
	res.PluginsEnabled = cfg.IsEnabled()
	res.AutoUseGlobal = resolveBoolDefault(cfg.AutoUseGlobal, true)
	res.DiscoveryTrustMode = NormalizeDiscoveryTrustMode(cfg.DiscoveryTrustMode)
	res.AutoDiscoverWorkspace = resolveBoolDefault(cfg.AutoDiscoverWorkspace, true)
	res.BuiltinMarketEnabled = resolveBoolDefault(cfg.BuiltinMarketEnabled, true)
	res.AutoLocalMarkets = resolveBoolDefault(cfg.AutoLocalMarkets, true)
	if cfg.LocalMarketProviders != nil {
		res.LocalMarketClaudeCode = resolveBoolDefault(cfg.LocalMarketProviders.ClaudeCode, true)
		res.LocalMarketCodex = resolveBoolDefault(cfg.LocalMarketProviders.Codex, true)
	}
	res.AutoCheckUpdates = resolveBoolDefault(cfg.AutoCheckUpdates, true)
	if cfg.Ecosystems != nil {
		res.Agents = resolveEcoFlags(cfg.Ecosystems.Agents, false)
		res.ClaudeCode = resolveEcoFlags(cfg.Ecosystems.ClaudeCode, true)
		res.Codex = resolveEcoFlags(cfg.Ecosystems.Codex, true)
	}
	if cfg.CustomDiscoveryDirs != nil && len(*cfg.CustomDiscoveryDirs) > 0 {
		res.CustomDiscoveryDirs = append([]string(nil), (*cfg.CustomDiscoveryDirs)...)
	}
	return res
}

// ToProto 将 [ResolvedMarketplaceSettings] 投影为线协议 [*corev1.MarketplaceSettingsSummary]。
func (r ResolvedMarketplaceSettings) ToProto(live *corev1.MarketplaceLiveMetrics) *corev1.MarketplaceSettingsSummary {
	out := &corev1.MarketplaceSettingsSummary{
		PluginsEnabled:        r.PluginsEnabled,
		AutoUseGlobal:         r.AutoUseGlobal,
		DiscoveryTrustMode:    r.DiscoveryTrustMode,
		AutoDiscoverWorkspace: r.AutoDiscoverWorkspace,
		BuiltinMarketEnabled:  r.BuiltinMarketEnabled,
		AutoLocalMarkets:      r.AutoLocalMarkets,
		LocalMarketProviders: &corev1.LocalMarketProvidersSummary{
			ClaudeCode: r.LocalMarketClaudeCode,
			Codex:      r.LocalMarketCodex,
		},
		AutoCheckUpdates: r.AutoCheckUpdates,
		AgentsEcosystem: &corev1.EcosystemDiscoveryFlags{
			Enabled: r.Agents.Enabled,
			Skills:  r.Agents.Skills,
			Plugins: r.Agents.Plugins,
			Mcp:     r.Agents.Mcp,
		},
		ClaudeEcosystem: &corev1.EcosystemDiscoveryFlags{
			Enabled: r.ClaudeCode.Enabled,
			Skills:  r.ClaudeCode.Skills,
			Plugins: r.ClaudeCode.Plugins,
			Mcp:     r.ClaudeCode.Mcp,
		},
		CodexEcosystem: &corev1.EcosystemDiscoveryFlags{
			Enabled: r.Codex.Enabled,
			Skills:  r.Codex.Skills,
			Plugins: r.Codex.Plugins,
			Mcp:     r.Codex.Mcp,
		},
		LiveMetrics: live,
	}
	if len(r.CustomDiscoveryDirs) > 0 {
		out.CustomDiscoveryDirs = append([]string(nil), r.CustomDiscoveryDirs...)
	}
	return out
}

// MarketplaceSettingsPatch 对 settings.json.plugins 执行选择性局部更新（仅非 nil 字段生效）。
type MarketplaceSettingsPatch struct {
	PluginsEnabled        *bool
	AutoUseGlobal         *bool
	DiscoveryTrustMode    *string
	AutoDiscoverWorkspace *bool
	BuiltinMarketEnabled  *bool
	AutoLocalMarkets      *bool
	LocalMarketProviders  *LocalMarketProvidersConfig
	AutoCheckUpdates      *bool
	AgentsEcosystem       *EcosystemCapabilityFlags
	ClaudeEcosystem       *EcosystemCapabilityFlags
	CodexEcosystem        *EcosystemCapabilityFlags
	CustomDiscoveryDirs   *[]string
}

// ExternalDiscoveryOverride 持久化用户在幽篁侧对单条只读外部发现项（或自动发现市场源）的审批与启停决策（SQLite v36）。
type ExternalDiscoveryOverride struct {
	WorkspaceRoot   string // 空串表示全局级，非空表示工作区规范绝对路径
	OriginKey       string // 规范稳定键（如 "plugin:claude_code:superpowers"）
	CapabilityKind  string // "plugin" | "mcp" | "skill" | "market_source"
	OriginEcosystem string // "agents" | "claude_code" | "codex" | "custom" | "workspace"
	SourceSHA256    string // 审批确认时锁定的源指纹（变动则自动失效）
	Approved        bool   // 是否已显式确认（仅当 SourceSHA256 匹配当前指纹时生效）
	Enabled         bool   // false 表示仅在幽篁中停用（fail-closed，不修改原目录文件）
	DecisionRev     uint64 // 单调递增修订号
	UpdatedUnixMs   int64  // 最近更新时间戳（Unix 毫秒）
}

// ExternalDiscoveryOverrideStore 是 [Store] 的可选扩展接口，用于读写 SQLite v36 external_discovery_overrides 表。
type ExternalDiscoveryOverrideStore interface {
	UpsertExternalDiscoveryOverride(ctx context.Context, rec *ExternalDiscoveryOverride) (*ExternalDiscoveryOverride, error)
	GetExternalDiscoveryOverride(ctx context.Context, workspaceRoot, originKey string) (*ExternalDiscoveryOverride, error)
	ListExternalDiscoveryOverrides(ctx context.Context, workspaceRoot string) ([]*ExternalDiscoveryOverride, error)
	DeleteExternalDiscoveryOverride(ctx context.Context, workspaceRoot, originKey string) error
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

// PluginToolApprovalChecker 为 [PluginToolRuntime] 的可选扩展接口，允许宿主针对通用多子命令插件工具
// 按单次入参动态判定是否触发人工审批（YOLO 模式下仍由会话权限策略自动放行）。
type PluginToolApprovalChecker interface {
	// ToolRequiresApproval 返回单次插件工具调用是否需要人工审批。
	ToolRequiresApproval(ctx context.Context, workspaceRoot, qualifiedName, inputJSON string) bool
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
