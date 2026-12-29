package contracts

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 应用市场设置、外部发现生态与裁决状态常量（design/0087）
// ==============================

// 应用市场安全确认策略、外部发现生态、作用域、裁决状态与插件启停归属常量（design/0087 · design/0088）。
const (
	DiscoveryTrustModeSafeAuto  = "safe_auto"  // 全局安全自动启用策略（只读技能/兼容扩展自动放行，随仓 MCP/插件仍强制确认）
	DiscoveryTrustModeManualAll = "manual_all" // 全量人工逐项审批策略

	OriginEcosystemVerdor     = "verdor"      // 幽篁原生插件或内置市场生态
	OriginEcosystemAgents     = "agents"      // 通用 ~/.agents 标准目录生态
	OriginEcosystemClaudeCode = "claude_code" // Claude Code 外部标准目录生态
	OriginEcosystemCodex      = "codex"       // OpenAI Codex 外部标准目录生态
	OriginEcosystemCustom     = "custom"      // 用户附加只读自定义扫描目录生态
	OriginEcosystemWorkspace  = "workspace"   // 项目工作区随仓发现生态

	OriginScopeGlobal    = "global"    // 宿主机全局级发现作用域
	OriginScopeWorkspace = "workspace" // 单个工作区级发现作用域

	DiscoveryApprovalActive         = "active"           // 已获确认或策略放行并处于激活态
	DiscoveryApprovalNeedsApproval  = "needs_approval"   // 等待用户显式确认或指纹变更需复审
	DiscoveryApprovalDiscovered     = "discovered"       // 仅被发现尚未启用的只读能力项
	DiscoveryApprovalDisabledByUser = "disabled_by_user" // 用户在幽篁侧显式停用（fail-closed）

	ExternalCapabilityKindPlugin       = "plugin"        // 外部发现插件能力类别
	ExternalCapabilityKindMCP          = "mcp"           // 外部发现 MCP 服务器能力类别
	ExternalCapabilityKindSkill        = "skill"         // 外部发现技能文档能力类别
	ExternalCapabilityKindMarketSource = "market_source" // 本机自动发现外部市场源类别

	PluginEnabledModeDefault  = "default"  // 内置插件跟随版本清单 defaultEnabled 自动切换（design/0088）
	PluginEnabledModeExplicit = "explicit" // 用户显式手动设定启停，后续版本升级绝不覆写（design/0088）

	MaxCustomDiscoveryDirs = 16 // 允许配置的附加只读自定义扫描目录数量上限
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
	ClaudeCode *bool `json:"claude_code,omitempty"` // 是否自动接入本机 Claude Code 外部市场源
	Codex      *bool `json:"codex,omitempty"`       // 是否自动接入本机 Codex 外部市场源
}

// EcosystemCapabilityFlags 控制单一外部标准目录的运行期能力自动识别开关（nil 均默认 true）。
type EcosystemCapabilityFlags struct {
	Enabled *bool `json:"enabled,omitempty"` // 该外部生态目录自动识别总开关
	Skills  *bool `json:"skills,omitempty"`  // 是否识别该生态下的 SKILL.md 技能
	Plugins *bool `json:"plugins,omitempty"` // 是否识别该生态下的外部插件
	Mcp     *bool `json:"mcp,omitempty"`     // 是否识别该生态下的 MCP 配置
}

// EcosystemDiscoveryConfig 聚合各外部生态标准文件夹的运行期自动识别配置（Verdor 核心目录恒定开启不落盘）。
type EcosystemDiscoveryConfig struct {
	Agents     *EcosystemCapabilityFlags `json:"agents,omitempty"`      // 通用 ~/.agents 与项目 .agents 目录识别开关
	ClaudeCode *EcosystemCapabilityFlags `json:"claude_code,omitempty"` // Claude Code 目录识别开关
	Codex      *EcosystemCapabilityFlags `json:"codex,omitempty"`       // OpenAI Codex 目录识别开关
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
	Enabled bool // 该生态自动发现是否开启
	Skills  bool // 是否自动发现技能
	Plugins bool // 是否自动发现外部插件
	Mcp     bool // 是否自动发现 MCP 配置
}

// ResolvedMarketplaceSettings 表示应用全部缺省值后的权威应用市场设置快照（nil-safe）。
type ResolvedMarketplaceSettings struct {
	PluginsEnabled        bool                   // 节点插件框架全局总开关
	AutoUseGlobal         bool                   // 是否自动启用全局标准目录发现的安全只读能力
	DiscoveryTrustMode    string                 // 归一化后的全局安全确认策略（safe_auto/manual_all）
	AutoDiscoverWorkspace bool                   // 是否自动扫描工作区随仓技能与扩展
	BuiltinMarketEnabled  bool                   // 是否启用官方内置插件市场
	AutoLocalMarkets      bool                   // 是否自动发现本机外部助手市场源
	LocalMarketClaudeCode bool                   // 是否接入 Claude Code 本机市场源
	LocalMarketCodex      bool                   // 是否接入 Codex 本机市场源
	AutoCheckUpdates      bool                   // 是否自动检查已安装扩展更新
	Agents                ResolvedEcosystemFlags // 归一化后的 .agents 生态识别开关
	ClaudeCode            ResolvedEcosystemFlags // 归一化后的 Claude Code 生态识别开关
	Codex                 ResolvedEcosystemFlags // 归一化后的 Codex 生态识别开关
	CustomDiscoveryDirs   []string               // 清洗后的附加只读扫描目录列表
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
	PluginsEnabled        *bool                       // 可选更新插件框架全局总开关
	AutoUseGlobal         *bool                       // 可选更新全局标准目录自动启用开关
	DiscoveryTrustMode    *string                     // 可选更新全局安全确认策略
	AutoDiscoverWorkspace *bool                       // 可选更新工作区自动发现开关
	BuiltinMarketEnabled  *bool                       // 可选更新内置官方市场开关
	AutoLocalMarkets      *bool                       // 可选更新本机外部市场源总开关
	LocalMarketProviders  *LocalMarketProvidersConfig // 可选局部更新分生态本机市场源开关
	AutoCheckUpdates      *bool                       // 可选更新扩展自动检查更新开关
	AgentsEcosystem       *EcosystemCapabilityFlags   // 可选局部更新 .agents 生态识别开关
	ClaudeEcosystem       *EcosystemCapabilityFlags   // 可选局部更新 Claude Code 生态识别开关
	CodexEcosystem        *EcosystemCapabilityFlags   // 可选局部更新 Codex 生态识别开关
	CustomDiscoveryDirs   *[]string                   // 可选整体替换附加自定义只读扫描目录列表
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
	// UpsertExternalDiscoveryOverride 幂等写入或更新单条外部发现项的审批指纹锁与启停覆盖记录。
	UpsertExternalDiscoveryOverride(ctx context.Context, rec *ExternalDiscoveryOverride) (*ExternalDiscoveryOverride, error)
	// GetExternalDiscoveryOverride 按 (workspaceRoot, originKey) 查询外部发现覆盖记录；不存在返回 nil, nil。
	GetExternalDiscoveryOverride(ctx context.Context, workspaceRoot, originKey string) (*ExternalDiscoveryOverride, error)
	// ListExternalDiscoveryOverrides 列出指定工作区（或空串表示全局）下的全部外部发现决策覆盖记录。
	ListExternalDiscoveryOverrides(ctx context.Context, workspaceRoot string) ([]*ExternalDiscoveryOverride, error)
	// DeleteExternalDiscoveryOverride 删除指定外部发现项的覆盖记录以恢复默认发现策略。
	DeleteExternalDiscoveryOverride(ctx context.Context, workspaceRoot, originKey string) error
}

// PluginToolSpec 描述由已授权插件暴露给 AI 调用的单个工具契约（限定名为 plugin__<id>__<tool>）。
type PluginToolSpec struct {
	PluginID             string // 所属插件 ID
	PluginDisplayName    string // 所属插件语言无关展示名（如 "GitHub"，供上下文构成明细使用，design/0095）
	ToolName             string // 插件内部声明的原始工具名
	QualifiedName        string // 全局限定名称，格式为 plugin__<id>__<tool>
	Description          string // 提供给模型理解的工具功能描述
	RequiresApproval     bool   // 标识调用该工具前是否必须触发 HITL 审批
	InputSchemaJSON      string // 工具输入参数的 JSON Schema 文本
	TimelineDefaultTitle string // 可选时间线预投影默认标题（已按 locale 本地化，design/0097）
	TimelineIcon         string // 可选时间线预投影语义图标键（design/0097）
}

// PluginToolExecRequest 封装单次开放插件 AI 工具执行的完整上下文请求（design/0097）。
type PluginToolExecRequest struct {
	WorkspaceRoot string // 关联工作区根目录
	SessionID     string // 关联受管会话 ID
	TurnID        string // 关联活跃回合 ID（供实时进度回调填充）
	ExecutionID   string // 上游 NativeToolChannel 签发的权威执行 ID（与 native_execution_id 同源）
	QualifiedName string // 全局限定工具名（plugin__<id>__<tool>）
	InputJSON     string // 工具入参 JSON
}

// PluginToolExecResult 封装开放插件 AI 工具执行结果与面向人类阅读的时间线卡片投影（design/0097）。
type PluginToolExecResult struct {
	Output          string                   // 返回给模型上下文的 JSON 或文本输出
	TimelineCard    *corev1.PluginToolDetail // 已在插件边界完成动作权限预校验的时间线卡片载荷（待 nativetool 统一清洗裁剪）
	HasLiveProgress bool                     // 标记本次执行期间插件曾成功上报实时进度
}

// PluginToolRuntime 使执行引擎驱动与 SessionActor 无需直接导入 internal/plugin 即可发现并执行已授权插件工具。
type PluginToolRuntime interface {
	// ListAITools 列举指定工作区下已授权且可执行插件暴露的全部 AI 工具定义。
	ListAITools(ctx context.Context, workspaceRoot string) ([]PluginToolSpec, error)

	// ExecuteAITool 将限定名称（plugin__<id>__<tool>）的工具调用路由至对应插件运行时执行并返回结果文本或 JSON。
	ExecuteAITool(ctx context.Context, workspaceRoot, sessionID, qualifiedName, inputJSON string) (string, error)
}

// PluginToolRichRuntime 为 [PluginToolRuntime] 的可选扩展接口，透传 execution_id 并带回强类型时间线动作卡（design/0097）。
type PluginToolRichRuntime interface {
	// ExecuteAIToolRich 执行指定插件 AI 工具并返回模型输出与可选结构化时间线卡片。
	ExecuteAIToolRich(ctx context.Context, req PluginToolExecRequest) (PluginToolExecResult, error)
}

// PluginToolProgressPublisher 抽象纯内存插件工具实时进度广播通道（由 CallbackBus 实现，避免 internal/plugin 反向依赖 internal/daemon）。
type PluginToolProgressPublisher interface {
	// HasPluginToolProgressSubscribers 判断是否存在至少一个匹配的活跃回调流订阅者，供无订阅者零分配短路。
	HasPluginToolProgressSubscribers(sessionID, pluginID string) bool
	// PublishPluginToolProgress 向匹配的活跃回调订阅者扇出一条脱敏后的实时进度帧，返回实际入队的订阅端数。
	PublishPluginToolProgress(sessionID, turnID string, timestampUnixMs int64, cb *corev1.PluginToolProgressCallback) uint32
}

// ToolCallSlotResolver 根据 (sessionID, executionID) 以无阻塞只读方式回查绑定的真实 tool_call_id（design/0097）。
type ToolCallSlotResolver func(sessionID, executionID string) string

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
	// ListEnabledNativeExternalPlugins 返回当前节点已信任且启用的原生外部插件目录列表。
	ListEnabledNativeExternalPlugins(ctx context.Context) []NativeExternalPlugin
}
