package contracts

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 外部执行引擎隔离模式常量与归一化助手
// ==============================

// 外部执行引擎隔离模式取值常量，对应 settings.json 中的 harnesses.<kind>.isolation_mode。
const (
	// HarnessIsolationModeVerdorManaged 默认托管模式：屏蔽外部引擎自带全局 Skill/MCP，统一由 Verdor 托管接管（保留合法登录认证）。
	HarnessIsolationModeVerdorManaged = "verdor_managed"
	// HarnessIsolationModePassthrough 透传兼容模式：保留外部引擎宿主机原有的全局 Skill 与 MCP 配置。
	HarnessIsolationModePassthrough = "passthrough"
)

// NormalizeHarnessIsolationMode 将执行引擎隔离模式配置值归一化为标准常量。
// 空字符串或未识别的值均回退为默认的 [HarnessIsolationModeVerdorManaged]。
func NormalizeHarnessIsolationMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case HarnessIsolationModePassthrough:
		return HarnessIsolationModePassthrough
	default:
		return HarnessIsolationModeVerdorManaged
	}
}

// HarnessIsolationModeToProto 将内部隔离模式字符串映射为线协议 [corev1.HarnessIsolationMode] 枚举。
func HarnessIsolationModeToProto(mode string) corev1.HarnessIsolationMode {
	switch NormalizeHarnessIsolationMode(mode) {
	case HarnessIsolationModePassthrough:
		return corev1.HarnessIsolationMode_HARNESS_ISOLATION_MODE_PASSTHROUGH
	default:
		return corev1.HarnessIsolationMode_HARNESS_ISOLATION_MODE_VERDOR_MANAGED
	}
}

// HarnessIsolationModeFromProto 将线协议 [corev1.HarnessIsolationMode] 枚举映射为内部隔离模式字符串。
// 当传入 UNSPECIFIED 或未定义枚举值时返回空字符串与 false。
func HarnessIsolationModeFromProto(mode corev1.HarnessIsolationMode) (string, bool) {
	switch mode {
	case corev1.HarnessIsolationMode_HARNESS_ISOLATION_MODE_VERDOR_MANAGED:
		return HarnessIsolationModeVerdorManaged, true
	case corev1.HarnessIsolationMode_HARNESS_ISOLATION_MODE_PASSTHROUGH:
		return HarnessIsolationModePassthrough, true
	default:
		return "", false
	}
}

// ==============================
// 语言偏好设置常量与归一化助手（design/0080）
// ==============================

// 守护进程顶层语言偏好与平台 AI 输出语言的受控取值常量。
const (
	SettingsLocaleSystem = "system"    // 跟随操作系统语言或客户端请求头
	SettingsLocaleZhCN   = "zh-CN"     // 简体中文
	SettingsLocaleEnUS   = "en-US"     // 美式英文
	OutputLocaleFollowUI = "follow_ui" // 跟随当前界面/请求语言（默认）
)

// NormalizeSettingsLocale 将 settings.json 顶层 locale 归一化为受控存储值（"" | "system" | "zh-CN" | "en-US"）。
// 空串保持为空串以便 omitempty 兼容旧配置；未知取值安全回落至 [SettingsLocaleSystem]。
func NormalizeSettingsLocale(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	switch strings.ToLower(strings.ReplaceAll(trimmed, "_", "-")) {
	case "system":
		return SettingsLocaleSystem
	case "zh-cn":
		return SettingsLocaleZhCN
	case "en-us":
		return SettingsLocaleEnUS
	default:
		return SettingsLocaleSystem
	}
}

// ResolveSettingsLocale 将可选顶层 locale 解析为生效配置值（空串或未知值返回 "system"）。
func ResolveSettingsLocale(raw string) string {
	norm := NormalizeSettingsLocale(raw)
	if norm == "" {
		return SettingsLocaleSystem
	}
	return norm
}

// NormalizeOutputLocale 将 bamboo_capabilities.output_locale 归一化为受控存储值（"" | "follow_ui" | "zh-CN" | "en-US"）。
// 空串保持为空串以防止局部更新零值覆写；未知取值安全回落至 [OutputLocaleFollowUI]。
func NormalizeOutputLocale(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	switch strings.ToLower(strings.ReplaceAll(trimmed, "_", "-")) {
	case "follow-ui", "follow_ui":
		return OutputLocaleFollowUI
	case "zh-cn":
		return SettingsLocaleZhCN
	case "en-us":
		return SettingsLocaleEnUS
	default:
		return OutputLocaleFollowUI
	}
}

// ResolveOutputLocale 将可选 AI 输出语言配置解析为生效值（空串或未知值返回 "follow_ui"）。
func ResolveOutputLocale(raw string) string {
	norm := NormalizeOutputLocale(raw)
	if norm == "" {
		return OutputLocaleFollowUI
	}
	return norm
}

// SettingsConfig 映射 ~/.verdor/daemon/settings.json 的全局配置结构（严格使用 snake_case 键名且不含明文密钥）。
type SettingsConfig struct {
	Locale                       string  `json:"locale,omitempty"`                          // 节点默认界面与服务语言偏好："" | "system" | "zh-CN" | "en-US"（design/0080）
	MergeSteering                bool    `json:"merge_steering,omitempty"`                  // 合并插队消息；默认逐条处理
	MergeFollowUp                bool    `json:"merge_follow_up,omitempty"`                 // 合并排队消息；默认逐条处理
	AutoArchiveIdleDays          uint32  `json:"auto_archive_idle_days,omitempty"`          // 0 关闭，仅支持 7、14、30 天
	ArchivedWorktreeMaxCount     uint32  `json:"archived_worktree_max_count,omitempty"`     // 0 不限制，不隐式启用回收
	ArchivedWorktreeTTLDays      uint32  `json:"archived_worktree_ttl_days,omitempty"`      // 0 关闭到期回收
	ArchiveSnapshotRetentionDays *uint32 `json:"archive_snapshot_retention_days,omitempty"` // nil 默认 30 天，0 暂不自动释放，允许 0..365（design/0042）

	DefaultProvider      string                           `json:"default_provider,omitempty"`       // 默认选用的模型提供商 ID
	DefaultModel         string                           `json:"default_model,omitempty"`          // 默认选用的模型 ID；设置时须同时配置 DefaultProvider
	DefaultThinkingLevel string                           `json:"default_thinking_level,omitempty"` // 默认思考强度级别名称
	SocketPath           string                           `json:"socket_path,omitempty"`            // 覆盖默认的 Unix 域套接字绝对路径
	Direct               *DirectConfig                    `json:"direct,omitempty"`                 // 直连 TLS TCP 监听配置
	Hub                  *HubConfig                       `json:"hub,omitempty"`                    // 零知识 VerdorHub 中继连接配置（向后兼容首节点镜像）
	Hubs                 []HubConfig                      `json:"hubs,omitempty"`                   // 多 VerdorHub 并行接入端点列表（按配置序排列）
	Harnesses            map[string]HarnessConfigEntry    `json:"harnesses,omitempty"`              // 按 provider_id（兼容旧 snake_case 键名）索引的各执行引擎配置
	CustomACPProviders   map[string]CustomACPProviderSpec `json:"custom_acp_providers,omitempty"`   // 用户自定义的具名外部 ACP 代理声明（键为小写 slug，生成 custom:<slug>）
	McpServers           []McpServerConfig                `json:"mcp_servers,omitempty"`            // 守护进程托管的 MCP 服务器配置列表
	MarketSources        []MarketSourceConfig             `json:"market_sources,omitempty"`         // 已订阅的扩展市场源列表（内置官方源 + 用户自定义私有源，见 design/0037）
	Plugins              *PluginsConfig                   `json:"plugins,omitempty"`                // 插件子系统功能开关与单插件禁用配置
	BambooCapabilities   *BambooCapabilitiesConfig        `json:"bamboo_capabilities,omitempty"`    // 平台内置高阶能力（Bamboo）总开关、轻量默认模型与子能力配置
	HarnessPool          *HarnessPoolConfig               `json:"harness_pool,omitempty"`           // 外部执行引擎懒唤醒、闲置休眠与 ACP 按桶连接池调度参数
	Update               *DaemonUpdateConfig              `json:"update,omitempty"`                 // 守护进程更新追踪频道与远端更新授权开关配置
	Rollback             *RollbackConfig                  `json:"rollback,omitempty"`               // 单会话零损对话回退检查点保留窗口配置（硬上限 50，见 design/0040）
	Browser              *BrowserConfig                   `json:"browser,omitempty"`                // 内置浏览器共享 Cookie 复用开关配置（见 design/0013、design/0015）
	ComputerUse          *ComputerUseConfig               `json:"computer_use,omitempty"`           // 本机单窗口桌面控制与单窗截图开关配置（见 design/0062，默认关闭）
	Automation           *AutomationConfig                `json:"automation,omitempty"`             // 节点级周期核对与自动化运行总控配置（见 design/0065，Webhook 严格默认关闭）
	NetworkProxy         *NetworkProxyConfig              `json:"network_proxy,omitempty"`          // 全链路网络代理配置（见 design/0089，缺省按 system 自动遵循系统）
}

// ==============================
// 全链路网络代理配置（design/0089）
// ==============================

// 网络代理模式、协议与绕过规则上限常量。
const (
	ProxyModeSystem = "system"
	ProxyModeManual = "manual"
	ProxyModeDirect = "direct"

	ProxyProtocolHTTP   = "http"
	ProxyProtocolHTTPS  = "https"
	ProxyProtocolSOCKS5 = "socks5"

	MaxProxyBypassEntries = 128
)

// ProxyEndpointConfig 描述单个非密代理服务器地址（严禁包含 scheme/userinfo/路径）。
type ProxyEndpointConfig struct {
	Protocol string `json:"protocol,omitempty"` // "http" | "https" | "socks5"
	Host     string `json:"host,omitempty"`     // 主机名或 IP
	Port     uint16 `json:"port,omitempty"`     // 1..65535
}

// NetworkProxyConfig 定义 ~/.verdor/daemon/settings.json 中 network_proxy 分区的非密代理配置。
//
// 所有布尔与切片开关均采用指针语义，严格区分「未配置（nil -> 默认值）」与显式值，
// 防止局部更新其余设置时发生零值覆写（参见 incidents/0008）。
type NetworkProxyConfig struct {
	Mode                string               `json:"mode,omitempty"`                  // "" | "system" | "manual" | "direct"
	UsePerProtocol      *bool                `json:"use_per_protocol,omitempty"`      // nil/false 使用 Unified；true 分协议
	Unified             *ProxyEndpointConfig `json:"unified,omitempty"`               // 统一代理地址
	HTTP                *ProxyEndpointConfig `json:"http,omitempty"`                  // 分协议 HTTP 代理
	HTTPS               *ProxyEndpointConfig `json:"https,omitempty"`                 // 分协议 HTTPS 代理
	SOCKS5              *ProxyEndpointConfig `json:"socks5,omitempty"`                // 分协议 SOCKS5 代理
	BypassPrivateRanges *bool                `json:"bypass_private_ranges,omitempty"` // nil -> true
	BypassList          *[]string            `json:"bypass_list,omitempty"`           // nil 未配置 / 空切片显式清空
	ApplyToHarnesses    *bool                `json:"apply_to_harnesses,omitempty"`    // nil -> true
	ApplyToTerminal     *bool                `json:"apply_to_terminal,omitempty"`     // nil -> true
	UpdatedAtUnixMs     int64                `json:"updated_at_unix_ms,omitempty"`    // 双端收敛水位时间戳
}

// ProxyAuthConfig 存储在 ~/.verdor/daemon/auth.json 的代理凭据分区（0600 权限，支持 ${ENV_VAR}）。
// EndpointKey 强绑定规范化代理端点签名，变更协议/主机/端口时严禁跨端点复用旧密码。
type ProxyAuthConfig struct {
	EndpointKey string `json:"endpoint_key,omitempty"` // 绑定的规范化代理端点签名，变更协议/主机/端口后失效
	Username    string `json:"username,omitempty"`     // 代理基础认证用户名（支持 ${ENV_VAR} 引用）
	Password    string `json:"password,omitempty"`     // 代理基础认证密码（支持 ${ENV_VAR} 引用，严禁写日志）
}

// NetworkProxyPatch 对 settings.json.network_proxy 与 auth.json.proxy 执行原子局部更新。
type NetworkProxyPatch struct {
	Mode                *string              // 非 nil 时更新代理模式（system | manual | direct）
	UsePerProtocol      *bool                // 非 nil 时切换统一代理与分协议代理模式
	Unified             *ProxyEndpointConfig // 非 nil 时更新统一代理端点
	HTTP                *ProxyEndpointConfig // 非 nil 时更新分协议 HTTP 代理端点
	HTTPS               *ProxyEndpointConfig // 非 nil 时更新分协议 HTTPS 代理端点
	SOCKS5              *ProxyEndpointConfig // 非 nil 时更新分协议 SOCKS5 代理端点
	Username            *string              // 非 nil 时更新代理认证用户名
	Password            *string              // 非 nil 时更新代理认证密码
	ClearAuth           *bool                // 为 true 时清除已保存的代理认证凭据
	BypassPrivateRanges *bool                // 非 nil 时更新私网与回环地址自动直连开关
	BypassList          *[]string            // 非 nil 时整体替换自定义代理绕过规则列表
	ApplyToHarnesses    *bool                // 非 nil 时更新是否向受管外部引擎子进程注入代理环境变量
	ApplyToTerminal     *bool                // 非 nil 时更新是否向工作区交互终端注入代理环境变量
}

// NormalizeProxyMode 将代理模式字符串归一化为 system | manual | direct；空串默认 system，未知值返回 false。
func NormalizeProxyMode(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", ProxyModeSystem:
		return ProxyModeSystem, true
	case ProxyModeManual:
		return ProxyModeManual, true
	case ProxyModeDirect:
		return ProxyModeDirect, true
	default:
		return "", false
	}
}

// NormalizeProxyProtocol 将代理协议归一化为 http | https | socks5；未知值返回 false。
func NormalizeProxyProtocol(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ProxyProtocolHTTP:
		return ProxyProtocolHTTP, true
	case ProxyProtocolHTTPS:
		return ProxyProtocolHTTPS, true
	case ProxyProtocolSOCKS5, "socks5h":
		return ProxyProtocolSOCKS5, true
	default:
		return "", false
	}
}

// ResolveNetworkProxyMode 解析生效代理模式（缺省返回 "system"）。
func ResolveNetworkProxyMode(cfg *NetworkProxyConfig) string {
	if cfg == nil {
		return ProxyModeSystem
	}
	if mode, ok := NormalizeProxyMode(cfg.Mode); ok {
		return mode
	}
	return ProxyModeSystem
}

// ResolveProxyUsePerProtocol 解析是否启用按协议分别配置（默认 false）。
func ResolveProxyUsePerProtocol(cfg *NetworkProxyConfig) bool {
	if cfg == nil || cfg.UsePerProtocol == nil {
		return false
	}
	return *cfg.UsePerProtocol
}

// ResolveProxyBypassPrivateRanges 解析是否默认绕过局域网与私有网段（默认 true）。
func ResolveProxyBypassPrivateRanges(cfg *NetworkProxyConfig) bool {
	if cfg == nil || cfg.BypassPrivateRanges == nil {
		return true
	}
	return *cfg.BypassPrivateRanges
}

// ResolveProxyApplyToHarnesses 解析是否应用于智能体引擎（默认 true）。
func ResolveProxyApplyToHarnesses(cfg *NetworkProxyConfig) bool {
	if cfg == nil || cfg.ApplyToHarnesses == nil {
		return true
	}
	return *cfg.ApplyToHarnesses
}

// ResolveProxyApplyToTerminal 解析是否应用于终端与后台命令（默认 true）。
func ResolveProxyApplyToTerminal(cfg *NetworkProxyConfig) bool {
	if cfg == nil || cfg.ApplyToTerminal == nil {
		return true
	}
	return *cfg.ApplyToTerminal
}

// BuildProxyEndpointKey 计算规范化端点签名键，供 auth.json 强绑定凭据防止跨主机窃密（design/0089 §5.1）。
func BuildProxyEndpointKey(cfg *NetworkProxyConfig) string {
	if cfg == nil {
		return ""
	}
	fmtEP := func(ep *ProxyEndpointConfig) string {
		if ep == nil {
			return ""
		}
		host := strings.ToLower(strings.Trim(strings.TrimSpace(ep.Host), "[]"))
		if host == "" || ep.Port == 0 {
			return ""
		}
		proto, ok := NormalizeProxyProtocol(ep.Protocol)
		if !ok {
			proto = ProxyProtocolHTTP
		}
		return fmt.Sprintf("%s://%s:%d", proto, host, ep.Port)
	}
	if ResolveProxyUsePerProtocol(cfg) {
		h, hs, s5 := fmtEP(cfg.HTTP), fmtEP(cfg.HTTPS), fmtEP(cfg.SOCKS5)
		if h == "" && hs == "" && s5 == "" {
			return ""
		}
		return fmt.Sprintf("per|http=%s|https=%s|socks5=%s", h, hs, s5)
	}
	u := fmtEP(cfg.Unified)
	if u == "" {
		return ""
	}
	return "unified|" + u
}

// ==============================
// 已归档代码快照保留期配置（design/0042）
// ==============================

// 已归档受管工作树 Git 快照默认与最大保留天数常量（0 表示暂不自动释放）。
const (
	DefaultArchiveSnapshotRetentionDays uint32 = 30  // 默认保留 30 天后自动释放隐藏 Ref 与补丁包，永久保留对话正文
	MaxArchiveSnapshotRetentionDays     uint32 = 365 // 允许配置的最大保留天数上限
)

// ResolveArchiveSnapshotRetentionDays 解析可选的归档快照保留天数；nil 回退默认 30 天，0 表示暂不自动释放。
func ResolveArchiveSnapshotRetentionDays(days *uint32) uint32 {
	if days == nil {
		return DefaultArchiveSnapshotRetentionDays
	}
	if *days > MaxArchiveSnapshotRetentionDays {
		return MaxArchiveSnapshotRetentionDays
	}
	return *days
}

// ValidateArchiveSnapshotRetentionDays 校验可选的归档快照保留天数是否在 [0, 365] 合法区间内。
func ValidateArchiveSnapshotRetentionDays(days *uint32) error {
	if days == nil {
		return nil
	}
	if *days > MaxArchiveSnapshotRetentionDays {
		return NewCodedError(
			ErrConfigInvalid,
			ReasonConfigArchiveRetentionOutOfRange,
			fmt.Sprintf("archive_snapshot_retention_days must be between 0 and %d (got %d)", MaxArchiveSnapshotRetentionDays, *days),
			map[string]string{"limit": strconv.FormatUint(uint64(MaxArchiveSnapshotRetentionDays), 10)},
		).WithViolations(NewFieldViolation(
			"archive_snapshot_retention_days",
			ReasonConfigArchiveRetentionOutOfRange,
			map[string]string{"limit": strconv.FormatUint(uint64(MaxArchiveSnapshotRetentionDays), 10)},
		))
	}
	return nil
}

// ==============================
// 内置浏览器共享 Cookie 复用配置（design/0013 · design/0015）
// ==============================

// DefaultBrowserUseAllowedDomains 定义内置浏览器免域级二次确认的默认信任本地回环主机列表。
var DefaultBrowserUseAllowedDomains = []string{"localhost", "127.0.0.1", "::1"}

// BrowserConfig 定义 ~/.verdor/daemon/settings.json 中 browser 分区的配置（design/0013 · design/0015 · design/0061）。
//
// 所有开关与域名切片均采用指针语义，严格区分「未配置（nil -> 默认值）」与显式值/显式空切片，
// 防止局部更新其余设置时发生零值覆写（参见 incidents/0008）。
type BrowserConfig struct {
	AllowInternalCookies    *bool     `json:"allow_internal_cookies,omitempty"`      // 是否允许网页预览按精确域名复用内置浏览器 Cookie（默认 false）
	BrowserUseEnabled       *bool     `json:"browser_use_enabled,omitempty"`         // 是否允许智能体控制在线桌面端内置浏览器（默认 true）
	EnableFullCDPAccess     *bool     `json:"enable_full_cdp_access,omitempty"`      // 开发者模式：是否开放白名单高级浏览器调试指令（默认 false）
	BrowserUseAllowedDomain *[]string `json:"browser_use_allowed_domains,omitempty"` // 免域级审批的信任主机列表（nil -> 默认本地回环，非 nil 空切片 -> 显式清空）
}

// ResolveAllowBrowserInternalCookies 将可选的 [BrowserConfig] 归一化为生效开关值；缺省严格返回 false。
func ResolveAllowBrowserInternalCookies(cfg *BrowserConfig) bool {
	if cfg == nil || cfg.AllowInternalCookies == nil {
		return false
	}
	return *cfg.AllowInternalCookies
}

// ResolveBrowserUseEnabled 解析 Browser Use 总开关；缺省返回 true。
func ResolveBrowserUseEnabled(cfg *BrowserConfig) bool {
	if cfg == nil || cfg.BrowserUseEnabled == nil {
		return true
	}
	return *cfg.BrowserUseEnabled
}

// ResolveEnableFullCDPAccess 解析开发者模式高级浏览器调试开关；缺省严格返回 false。
func ResolveEnableFullCDPAccess(cfg *BrowserConfig) bool {
	if cfg == nil || cfg.EnableFullCDPAccess == nil {
		return false
	}
	return *cfg.EnableFullCDPAccess
}

// ResolveBrowserUseAllowedDomains 解析免审批信任主机列表；未配置时返回默认本地回环列表的副本，
// 已显式配置（含空切片）时返回清洗后的副本。
func ResolveBrowserUseAllowedDomains(cfg *BrowserConfig) []string {
	if cfg == nil || cfg.BrowserUseAllowedDomain == nil {
		out := make([]string, len(DefaultBrowserUseAllowedDomains))
		copy(out, DefaultBrowserUseAllowedDomains)
		return out
	}
	src := *cfg.BrowserUseAllowedDomain
	out := make([]string, 0, len(src))
	seen := make(map[string]struct{}, len(src))
	for _, raw := range src {
		host := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(raw), "."))
		if host == "" {
			continue
		}
		if _, dup := seen[host]; dup {
			continue
		}
		seen[host] = struct{}{}
		out = append(out, host)
	}
	return out
}

// ==============================
// 对话回退快照窗口配置（design/0040）
// ==============================

// 单会话回退检查点保留上限的默认阈值与不可突破硬上限（参见 design/0040 & BUG 0197）。
const (
	DefaultMaxRollbackCheckpoints          = 20 // 默认每会话最多保留 20 轮零损回退节点（含工作区 Git 文件检查点）
	DefaultHeavyPreForkRollbackCheckpoints = 5  // 重型回合前整库预分叉引擎（如 Antigravity）在未显式配置时的默认对话预分叉窄窗上限
	MaxRollbackCheckpointsLimit            = 50 // 硬上限：任何配置均不允许超过 50 轮，防外部快照磁盘膨胀
)

// HasExplicitMaxRollbackCheckpoints 判断用户或引擎选项是否显式指定了自定义回退检查点上限，
// 用于区分"跟随默认双轨配额（Git 20 轮 / 重型预分叉 5 轮）"与"用户主动锁定自定义轮数"（BUG 0197）。
func HasExplicitMaxRollbackCheckpoints(global *RollbackConfig, harnessOpts map[string]string) bool {
	if global != nil && global.MaxCheckpoints != nil {
		return true
	}
	if len(harnessOpts) > 0 {
		if raw, ok := harnessOpts["max_rollback_checkpoints"]; ok {
			if _, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil {
				return true
			}
		}
	}
	return false
}

// RollbackConfig 定义 ~/.verdor/daemon/settings.json 中 rollback 分区的对话回退配置。
//
// MaxCheckpoints 为指针以严格区分"未配置（nil -> 默认 20）"与"显式关闭（0）"，
// 并防止局部更新其他设置时发生零值覆写（参见 incidents/0008）。
type RollbackConfig struct {
	MaxCheckpoints *int `json:"max_checkpoints,omitempty"` // 单会话最多保留的可回退检查点轮数（0=关闭预分叉，1..50=有效上限，nil=默认 20）
}

// ValidateRollbackConfig 校验可选的 [RollbackConfig] 字段是否在 [0, 50] 合法区间内。
// 超出区间时返回包装了 [ErrConfigInvalid] 的错误。
func ValidateRollbackConfig(cfg *RollbackConfig) error {
	if cfg == nil || cfg.MaxCheckpoints == nil {
		return nil
	}
	v := *cfg.MaxCheckpoints
	if v < 0 || v > MaxRollbackCheckpointsLimit {
		return fmt.Errorf("%w: rollback.max_checkpoints must be between 0 and %d (got %d)", ErrConfigInvalid, MaxRollbackCheckpointsLimit, v)
	}
	return nil
}

// ResolveMaxRollbackCheckpoints 解析全局 [RollbackConfig] 与可选引擎级 options["max_rollback_checkpoints"]，
// 返回严格钳制在 [0, 50] 区间内的生效上限值（缺省返回 [DefaultMaxRollbackCheckpoints]）。
func ResolveMaxRollbackCheckpoints(global *RollbackConfig, harnessOpts map[string]string) int {
	resolved := DefaultMaxRollbackCheckpoints
	if global != nil && global.MaxCheckpoints != nil {
		resolved = *global.MaxCheckpoints
	}
	if len(harnessOpts) > 0 {
		if raw, ok := harnessOpts["max_rollback_checkpoints"]; ok {
			if parsed, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil {
				resolved = parsed
			}
		}
	}
	if resolved < 0 {
		return 0
	}
	if resolved > MaxRollbackCheckpointsLimit {
		return MaxRollbackCheckpointsLimit
	}
	return resolved
}

// ==============================
// 守护进程更新频道与远端更新权限配置
// ==============================

// 守护进程更新频道标准常量。
const (
	DefaultUpdateChannel = "stable"  // 未显式配置时的默认稳定版更新频道
	UpdateChannelStable  = "stable"  // 正式稳定版频道
	UpdateChannelBeta    = "beta"    // 预览版 / RC 频道（入口兼容 preview 与 rc 归一到此值）
	UpdateChannelNightly = "nightly" // 每夜构建频道
)

// DaemonUpdateConfig 定义 ~/.verdor/daemon/settings.json 中 update 分区的更新策略配置。
//
// AllowRemoteUpdate 显式默认 false，仅能通过宿主机本地编辑 settings.json 启用，
// 任何远程 RPC 均无法开启该开关。
type DaemonUpdateConfig struct {
	Channel           string `json:"channel,omitempty"`             // 更新追踪频道：stable（默认）| beta | nightly
	AllowRemoteUpdate bool   `json:"allow_remote_update,omitempty"` // 是否允许经远程通道（Direct TLS / Hub Relay）触发 Daemon 更新与频道变更，默认 false
}

// NormalizeUpdateChannel 将更新频道输入归一化为标准频道名（stable | beta | nightly）。
//
// 空字符串归一化为 "stable"；"preview" 与 "rc" 归一为 "beta"；
// 其余未识别值返回包裹 [ErrConfigInvalid] 的错误。
func NormalizeUpdateChannel(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", UpdateChannelStable:
		return UpdateChannelStable, nil
	case UpdateChannelBeta, "preview", "rc":
		return UpdateChannelBeta, nil
	case UpdateChannelNightly:
		return UpdateChannelNightly, nil
	default:
		return "", fmt.Errorf("%w: invalid update channel %q (expected stable|beta|nightly)", ErrConfigInvalid, raw)
	}
}

// ValidateDaemonUpdateConfig 校验可选的 [DaemonUpdateConfig] 字段合法性。
func ValidateDaemonUpdateConfig(cfg *DaemonUpdateConfig) error {
	if cfg == nil {
		return nil
	}
	_, err := NormalizeUpdateChannel(cfg.Channel)
	return err
}

// ResolveUpdateConfig 将可选的 [DaemonUpdateConfig] 归一化为生效频道与远端更新授权布尔值。
// 当 cfg 为 nil 时返回 ("stable", false)。
func ResolveUpdateConfig(cfg *DaemonUpdateConfig) (channel string, allowRemote bool) {
	if cfg == nil {
		return DefaultUpdateChannel, false
	}
	ch, err := NormalizeUpdateChannel(cfg.Channel)
	if err != nil {
		ch = DefaultUpdateChannel
	}
	return ch, cfg.AllowRemoteUpdate
}

// ==============================
// 外部执行引擎懒唤醒、闲置休眠与 ACP 连接池配置
// ==============================

// 外部执行引擎懒唤醒、闲置休眠与 ACP 按桶连接池的默认调度常量与校验边界。
const (
	DefaultLazyWakeupOnWatch        = true      // 默认开启：仅查看历史会话时不提前拉起外部子进程
	DefaultIdleHarnessTTLSeconds    = 600       // 默认 10 分钟无活跃操作后休眠底层外部 Harness 句柄
	DefaultIdleActorTTLSeconds      = 1800      // 默认 30 分钟无订阅者且已休眠后卸载冷 SessionActor
	DefaultIdleBucketTTLSeconds     = 300       // 默认 5 分钟空置后回收共享 ACP 桶子进程
	DefaultMaxLiveHarnessProcesses  = 8         // 默认触发安全 LRU 闲置淘汰的外部 OS 进程软上限
	DefaultACPMultiplexingEnabled   = true      // 默认允许通过安全与能力门禁的 ACP 引擎按隔离指纹桶复用进程
	DefaultMaxSessionsPerACPProcess = 8         // 默认单个共享 ACP 进程最多并发挂载的逻辑会话数
	DefaultEnableACPElicitation     = false     // 默认关闭：在前端表单与 URL 征询卡片就绪前不向 ACP Agent 声明 Elicitation 能力
	MaxHarnessPoolTTLSeconds        = 7 * 86400 // 允许配置的最大 TTL 上限（7 天），防止错配溢出
	MaxHarnessPoolLiveProcesses     = 256       // 允许配置的最大外部进程软上限
	MaxHarnessPoolSessionsPerProc   = 64        // 允许配置的单共享 ACP 进程最大并发逻辑会话数
)

// HarnessPoolConfig 控制 VerdorDaemon 外部执行引擎的懒唤醒、闲置休眠与 ACP 连接复用上限。
//
// 所有 nil 指针字段在归一化时自动填充安全默认值；TTL 与进程上限字段传入 0 或 -1 表示显式禁用对应自动回收策略。
type HarnessPoolConfig struct {
	LazyWakeupOnWatch        *bool `json:"lazy_wakeup_on_watch,omitempty"`         // 默认 true：仅通过 WatchSession 查看历史时不提前拉起外部子进程
	IdleHarnessTTLSeconds    *int  `json:"idle_harness_ttl_seconds,omitempty"`     // 默认 600 (10m)；0 或 -1 表示禁用闲置休眠
	IdleActorTTLSeconds      *int  `json:"idle_actor_ttl_seconds,omitempty"`       // 默认 1800 (30m)；0 或 -1 表示不自动卸载冷 Actor
	IdleBucketTTLSeconds     *int  `json:"idle_bucket_ttl_seconds,omitempty"`      // 默认 300 (5m)；0 或 -1 表示不按空置时长自动淘汰共享 ACP 空桶
	MaxLiveHarnessProcesses  *int  `json:"max_live_harness_processes,omitempty"`   // 默认 8；触发安全 LRU 闲置淘汰的外部进程软上限（0 或 -1 表示不限制）
	ACPMultiplexingEnabled   *bool `json:"acp_multiplexing_enabled,omitempty"`     // 默认 true：允许符合安全与能力门禁的 ACP 引擎按桶复用进程
	MaxSessionsPerACPProcess *int  `json:"max_sessions_per_acp_process,omitempty"` // 默认 8：单个共享 ACP 进程最多并发挂载的活跃逻辑会话数
	EnableACPElicitation     *bool `json:"enable_acp_elicitation,omitempty"`       // 默认 false：是否在 ACP Initialize 握手时声明 Elicitation 结构化征询能力
}

// ResolvedHarnessPoolConfig 保存已完成默认值填充与边界归一化的 [HarnessPoolConfig] 运行期只读快照。
// 各 TTL 为 0 表示禁用对应定时回收，MaxLiveHarnessProcesses 为 0 表示禁用进程软上限 LRU 淘汰。
type ResolvedHarnessPoolConfig struct {
	LazyWakeupOnWatch        bool          // 查看历史会话时是否保持休眠态不拉起外部进程
	IdleHarnessTTL           time.Duration // 活跃句柄闲置休眠阈值；<=0 表示禁用
	IdleActorTTL             time.Duration // 无订阅者冷 Actor 卸载阈值；<=0 表示禁用
	IdleBucketTTL            time.Duration // 共享 ACP 空桶进程保活阈值；<=0 表示禁用
	MaxLiveHarnessProcesses  int           // 外部 OS 进程软上限；<=0 表示不限制
	ACPMultiplexingEnabled   bool          // 是否允许合格 ACP 引擎按桶连接复用
	MaxSessionsPerACPProcess int           // 单个共享 ACP 进程允许并发挂载的最大逻辑会话数（恒 >= 1）
	EnableACPElicitation     bool          // 是否在 ACP Initialize 握手时向代理声明 Elicitation 能力（默认 false）
}

// ValidateHarnessPoolConfig 校验可选的 [HarnessPoolConfig] 字段取值范围，
// 允许 TTL 与进程软上限使用 0 或 -1 显式关闭，但拒绝小于 -1 或超过合理上限的错配值。
func ValidateHarnessPoolConfig(cfg *HarnessPoolConfig) error {
	if cfg == nil {
		return nil
	}
	checkOptionalDisableInt := func(name string, ptr *int, maxVal int) error {
		if ptr == nil {
			return nil
		}
		if *ptr < -1 {
			return fmt.Errorf("%w: harness_pool.%s must be >= -1 (0 or -1 disables), got %d", ErrConfigInvalid, name, *ptr)
		}
		if *ptr > maxVal {
			return fmt.Errorf("%w: harness_pool.%s exceeds maximum %d, got %d", ErrConfigInvalid, name, maxVal, *ptr)
		}
		return nil
	}
	if err := checkOptionalDisableInt("idle_harness_ttl_seconds", cfg.IdleHarnessTTLSeconds, MaxHarnessPoolTTLSeconds); err != nil {
		return err
	}
	if err := checkOptionalDisableInt("idle_actor_ttl_seconds", cfg.IdleActorTTLSeconds, MaxHarnessPoolTTLSeconds); err != nil {
		return err
	}
	if err := checkOptionalDisableInt("idle_bucket_ttl_seconds", cfg.IdleBucketTTLSeconds, MaxHarnessPoolTTLSeconds); err != nil {
		return err
	}
	if err := checkOptionalDisableInt("max_live_harness_processes", cfg.MaxLiveHarnessProcesses, MaxHarnessPoolLiveProcesses); err != nil {
		return err
	}
	if cfg.MaxSessionsPerACPProcess != nil {
		v := *cfg.MaxSessionsPerACPProcess
		if v < 1 || v > MaxHarnessPoolSessionsPerProc {
			return fmt.Errorf("%w: harness_pool.max_sessions_per_acp_process must be between 1 and %d, got %d", ErrConfigInvalid, MaxHarnessPoolSessionsPerProc, v)
		}
	}
	return nil
}

// ResolveHarnessPoolConfig 将可选的 [HarnessPoolConfig] 归一化为带安全默认值的 [ResolvedHarnessPoolConfig]。
// 当 cfg 为 nil 时返回全量开箱即用默认策略；对非 nil 字段中 <=0 的 TTL 与进程软上限按 0（关闭）处理。
func ResolveHarnessPoolConfig(cfg *HarnessPoolConfig) ResolvedHarnessPoolConfig {
	res := ResolvedHarnessPoolConfig{
		LazyWakeupOnWatch:        DefaultLazyWakeupOnWatch,
		IdleHarnessTTL:           time.Duration(DefaultIdleHarnessTTLSeconds) * time.Second,
		IdleActorTTL:             time.Duration(DefaultIdleActorTTLSeconds) * time.Second,
		IdleBucketTTL:            time.Duration(DefaultIdleBucketTTLSeconds) * time.Second,
		MaxLiveHarnessProcesses:  DefaultMaxLiveHarnessProcesses,
		ACPMultiplexingEnabled:   DefaultACPMultiplexingEnabled,
		MaxSessionsPerACPProcess: DefaultMaxSessionsPerACPProcess,
		EnableACPElicitation:     DefaultEnableACPElicitation,
	}
	if cfg == nil {
		return res
	}
	if cfg.LazyWakeupOnWatch != nil {
		res.LazyWakeupOnWatch = *cfg.LazyWakeupOnWatch
	}
	if cfg.IdleHarnessTTLSeconds != nil {
		if *cfg.IdleHarnessTTLSeconds <= 0 {
			res.IdleHarnessTTL = 0
		} else {
			res.IdleHarnessTTL = time.Duration(*cfg.IdleHarnessTTLSeconds) * time.Second
		}
	}
	if cfg.IdleActorTTLSeconds != nil {
		if *cfg.IdleActorTTLSeconds <= 0 {
			res.IdleActorTTL = 0
		} else {
			res.IdleActorTTL = time.Duration(*cfg.IdleActorTTLSeconds) * time.Second
		}
	}
	if cfg.IdleBucketTTLSeconds != nil {
		if *cfg.IdleBucketTTLSeconds <= 0 {
			res.IdleBucketTTL = 0
		} else {
			res.IdleBucketTTL = time.Duration(*cfg.IdleBucketTTLSeconds) * time.Second
		}
	}
	if cfg.MaxLiveHarnessProcesses != nil {
		if *cfg.MaxLiveHarnessProcesses <= 0 {
			res.MaxLiveHarnessProcesses = 0
		} else {
			res.MaxLiveHarnessProcesses = *cfg.MaxLiveHarnessProcesses
		}
	}
	if cfg.ACPMultiplexingEnabled != nil {
		res.ACPMultiplexingEnabled = *cfg.ACPMultiplexingEnabled
	}
	if cfg.MaxSessionsPerACPProcess != nil && *cfg.MaxSessionsPerACPProcess > 0 {
		res.MaxSessionsPerACPProcess = *cfg.MaxSessionsPerACPProcess
	}
	if cfg.EnableACPElicitation != nil {
		res.EnableACPElicitation = *cfg.EnableACPElicitation
	}
	return res
}

// BambooCapabilitiesConfig 定义平台内置高阶能力（自动标题、打标、摘要等）的启停开关与模型路由配置。
type BambooCapabilitiesConfig struct {
	Enabled       bool            `json:"enabled"`                  // 平台内置高阶能力总开关
	ProviderID    string          `json:"provider_id,omitempty"`    // 高阶能力默认模型提供商 ID（为空时回退至默认对话模型）
	ModelID       string          `json:"model_id,omitempty"`       // 高阶能力默认轻量模型 ID；设置时须同时配置 ProviderID
	ThinkingLevel string          `json:"thinking_level,omitempty"` // 可选默认思考强度（高阶轻任务通常为 "off" 或 "low"）
	Features      map[string]bool `json:"features,omitempty"`       // 按子能力键名索引的细粒度开关（如 auto_title、auto_tag）
	OutputLocale  string          `json:"output_locale,omitempty"`  // 平台内置高阶能力输出语言："" | "follow_ui" | "zh-CN" | "en-US"（design/0080）
}

// DeleteModelProviderResult 描述删除模型提供商及其关联认证与默认引用清理的结果。
type DeleteModelProviderResult struct {
	Deleted                 bool // 目标提供商是否存在并从 models.json 删除
	AuthDeleted             bool // 对应 auth.json models_provider 凭据是否被一并移除
	ClearedDefaultChatModel bool // 是否自动清空了命中该提供商的 default_provider/default_model
	ClearedCapabilityModel  bool // 是否自动清空了命中该提供商的 bamboo_capabilities 模型指针
}

// 直连凭据前缀、来源标识、默认滑动 TTL 与自定义地址边界常量（design/0085）。
const (
	DirectClientTokenPrefix     = "vdir_"
	DirectPairCodePrefix        = "vpair_"
	DirectTokenOriginHubRelay   = "hub_relay"
	DirectTokenOriginLocalUDS   = "local_uds"
	DirectTokenOriginDirectPair = "direct_pair"
	DirectClientTokenSlidingTTL = 30 * 24 * time.Hour
	MaxDirectAdvertiseAddrs     = 8
	MaxDirectAdvertiseAddrBytes = 128
)

// DirectConfig 配置可选的直连 TLS TCP 监听与零配置自动选路参数（design/0085）。
type DirectConfig struct {
	Enabled                 bool     `json:"enabled"`                              // 是否显式启用直连 TLS TCP 监听
	ListenAddr              string   `json:"listen_addr,omitempty"`                // 直连监听器绑定的 host:port 地址（为空时自动分配并持久化高位端口）
	CredentialRef           string   `json:"credential_ref,omitempty"`             // 可选凭据引用标识（非明文令牌）
	AutoEnabled             *bool    `json:"auto_enabled,omitempty"`               // 是否允许按需自动拉起直连监听（有效默认 true）
	AllowPublicWAN          *bool    `json:"allow_public_wan,omitempty"`           // 是否允许非私网/非 Tailscale 公网源 IP 入站直连（有效默认 false）
	AdvertiseEndpointsToHub *bool    `json:"advertise_endpoints_to_hub,omitempty"` // 是否允许经 Hub 零知识通道上报候选直连端点（有效默认 true）
	LANBeaconEnabled        *bool    `json:"lan_beacon_enabled,omitempty"`         // 是否启用可选局域网盲化发现信标（有效默认 false）
	AdvertiseAddrs          []string `json:"advertise_addrs,omitempty"`            // 用户显式声明的额外直连地址列表（最多 8 条）
}

// DirectAutoEnabled 返回按需自动拉起直连监听的生效开关值（未配置时默认 true）。
func (d *DirectConfig) DirectAutoEnabled() bool {
	if d == nil || d.AutoEnabled == nil {
		return true
	}
	return *d.AutoEnabled
}

// DirectAllowPublicWAN 返回是否放行公网源 IP 直连入站的生效开关值（未配置时默认 false）。
func (d *DirectConfig) DirectAllowPublicWAN() bool {
	if d == nil || d.AllowPublicWAN == nil {
		return false
	}
	return *d.AllowPublicWAN
}

// DirectAdvertiseEndpointsToHub 返回是否允许向 VerdorHub 上报直连候选端点的生效开关值（未配置时默认 true）。
func (d *DirectConfig) DirectAdvertiseEndpointsToHub() bool {
	if d == nil || d.AdvertiseEndpointsToHub == nil {
		return true
	}
	return *d.AdvertiseEndpointsToHub
}

// DirectLANBeaconEnabled 返回局域网发现信标的生效开关值（未配置时默认 false）。
func (d *DirectConfig) DirectLANBeaconEnabled() bool {
	if d == nil || d.LANBeaconEnabled == nil {
		return false
	}
	return *d.LANBeaconEnabled
}

// ResolveDirectAutoEnabled 归一化可选 [DirectConfig] 的自动直连开关（默认 true）。
func ResolveDirectAutoEnabled(cfg *DirectConfig) bool { return cfg.DirectAutoEnabled() }

// ResolveDirectAllowPublicWAN 归一化可选 [DirectConfig] 的公网直连放行开关（默认 false）。
func ResolveDirectAllowPublicWAN(cfg *DirectConfig) bool { return cfg.DirectAllowPublicWAN() }

// ResolveDirectAdvertiseEndpointsToHub 归一化可选 [DirectConfig] 的 Hub 端点上报开关（默认 true）。
func ResolveDirectAdvertiseEndpointsToHub(cfg *DirectConfig) bool {
	return cfg.DirectAdvertiseEndpointsToHub()
}

// ResolveDirectLANBeaconEnabled 归一化可选 [DirectConfig] 的局域网发现信标开关（默认 false）。
func ResolveDirectLANBeaconEnabled(cfg *DirectConfig) bool { return cfg.DirectLANBeaconEnabled() }

// HubConfig 配置可选的零知识 VerdorHub 中继服务端接入参数。
type HubConfig struct {
	Endpoint      string `json:"endpoint,omitempty"`       // VerdorHub 中继服务端地址
	CredentialRef string `json:"credential_ref,omitempty"` // 可选节点凭据引用标识（非明文凭据）
}

// HarnessConfigEntry 保存 settings.json 中单个外部或内置执行引擎的配置项。
type HarnessConfigEntry struct {
	Enabled               bool                   `json:"enabled"`                           // 标识该执行引擎是否允许调度使用
	BinaryPath            string                 `json:"binary_path,omitempty"`             // 可选的外部驱动二进制绝对路径覆盖项
	DefaultPermissionMode string                 `json:"default_permission_mode,omitempty"` // 该引擎的默认权限审批模式
	InjectVerdorAPI       bool                   `json:"inject_verdor_api,omitempty"`       // 是否向引擎注入 Verdor 托管模型与 API 配置
	Options               map[string]string      `json:"options,omitempty"`                 // 透传给具体执行引擎驱动的扩展键值对选项
	IsolationMode         string                 `json:"isolation_mode,omitempty"`          // 外部引擎隔离模式（"verdor_managed" 默认或 "passthrough"）
	DefaultAccountID      string                 `json:"default_account_id,omitempty"`      // 新建会话默认选用的账号 ID（空回退 "default"）
	Accounts              []HarnessAccountConfig `json:"accounts,omitempty"`                // 该引擎下配置的多账号清单（design/0068）
}

// CustomACPProviderSpec 描述 settings.json 中 custom_acp_providers.<slug> 声明的用户自定义具名外部 ACP 代理。
type CustomACPProviderSpec struct {
	DisplayName       string            `json:"display_name"`                 // 面向界面的友好展示名
	Command           string            `json:"command"`                      // 启动外部 ACP 代理的可执行程序路径或命令名
	Args              []string          `json:"args,omitempty"`               // 启动参数列表
	Env               map[string]string `json:"env,omitempty"`                // 注入子进程的环境变量键值对（严禁经 RPC 回传明文值）
	AllowMultiplexing bool              `json:"allow_multiplexing,omitempty"` // 是否允许符合能力门禁时加入按桶进程复用池
	Enabled           bool              `json:"enabled"`                      // 是否启用该自定义外部代理
}

// CustomACPProviderUpsert 描述对单个用户自定义 ACP 代理的增量增改请求（未传入的既有 env 键保持原值）。
type CustomACPProviderUpsert struct {
	Slug              string            // 小写短标识（^[a-z0-9][a-z0-9_-]{0,47}$）
	DisplayName       string            // 展示名
	Command           string            // 可执行命令
	Args              []string          // 参数切片
	Env               map[string]string // 新增或覆写的环境变量键值
	UnsetEnvKeys      []string          // 显式移除的环境变量键名
	AllowMultiplexing bool              // 是否允许按桶复用
	Enabled           bool              // 是否启用
}

// ProviderConfigManager 是可选扩展接口，供支持按任意 provider_id 更新引擎配置与管理自定义 ACP 代理的 ConfigManager 实现（design/0046）。
type ProviderConfigManager interface {
	// UpdateHarnessConfigByProvider 按 provider_id 优先（为空回退 kind）更新 settings.json 中 harnesses 条目。
	UpdateHarnessConfigByProvider(ctx context.Context, providerID string, kind corev1.HarnessKind, patch HarnessConfigPatch) (resolvedProviderID string, entry *HarnessConfigEntry, err error)

	// UpsertCustomACPProvider 新增或增量更新 settings.json 中的 custom_acp_providers.<slug> 并返回脱敏摘要。
	UpsertCustomACPProvider(ctx context.Context, req CustomACPProviderUpsert) (*corev1.CustomAcpProviderSummary, error)

	// DeleteCustomACPProvider 移除 settings.json 中指定 custom:<slug> 自定义代理（及对应 harnesses 条目）。
	DeleteCustomACPProvider(ctx context.Context, providerID string) (deleted bool, resolvedProviderID string, err error)
}

// McpServerConfig 描述全局配置或已信任插件中声明的一个外部 MCP 服务器连接条目。
type McpServerConfig struct {
	Name                  string            `json:"name"`                              // MCP 服务器在配置中的逻辑名称
	Transport             string            `json:"transport"`                         // 传输方式，支持 "stdio"、"sse" 或 "http"
	Command               string            `json:"command,omitempty"`                 // stdio 传输模式下启动的可执行命令
	Args                  []string          `json:"args,omitempty"`                    // stdio 传输模式下的命令行参数列表
	Cwd                   string            `json:"cwd,omitempty"`                     // stdio 传输模式下子进程的工作目录（为空时继承 Daemon）
	URL                   string            `json:"url,omitempty"`                     // sse 或 http 传输模式下的远端服务 URL
	Headers               map[string]string `json:"headers,omitempty"`                 // http/sse 传输模式下附加的自定义请求头
	Env                   map[string]string `json:"env,omitempty"`                     // 启动 MCP 进程时注入的环境变量键值对
	StartupTimeoutSec     int               `json:"startup_timeout_sec,omitempty"`     // 可选：服务器初始化握手超时时间（秒）
	ToolTimeoutSec        int               `json:"tool_timeout_sec,omitempty"`        // 可选：单次工具调用超时时间（秒）
	ToolApprovalOverrides map[string]string `json:"tool_approval_overrides,omitempty"` // 可选：按工具名称覆盖审批策略（"prompt" / "approve"）
	Enabled               bool              `json:"enabled"`                           // 标识该 MCP 服务器是否处于启用状态

	// 以下为仅驻留内存的发现与治理元数据，绝不写入 settings.json（design/0087）。
	OriginKind         string   `json:"-"` // "settings" | "plugin" | "external"
	OriginEcosystem    string   `json:"-"` // "verdor" | "agents" | "claude_code" | "codex" | "custom" | "workspace"
	OriginScope        string   `json:"-"` // "global" | "workspace"
	ReadonlyExternal   bool     `json:"-"` // 标记外部标准目录只读自动发现项
	ApprovalState      string   `json:"-"` // "active" | "needs_approval" | "discovered" | "disabled_by_user"
	OriginKey          string   `json:"-"` // SQLite external_discovery_overrides 稳定主键
	SourceSHA256       string   `json:"-"` // 源配置文件指纹 SHA-256
	ShadowedEcosystems []string `json:"-"` // 被本条目按优先级覆盖去重的低优先级生态列表
	SensitiveEnvKeys   []string `json:"-"` // 随仓 .mcp.json 声明引用但未展开的环境变量键名
}

// McpToolInfo 描述 MCP 服务器暴露的单个工具摘要，供市场详情与运行态快照复用。
type McpToolInfo struct {
	Name        string // MCP 原始工具名
	Description string // 工具功能简介
}

// McpServerRuntimeSnapshot 描述单台外部 MCP 服务器在 ExternalMCPPool 中的实时运行状态。
type McpServerRuntimeSnapshot struct {
	Name      string        // MCP 逻辑服务名
	Status    string        // "connected" | "connecting" | "disconnected" | "error" | "disabled"
	Connected bool          // 当前是否已建立有效连接
	ToolCount uint32        // 已发现的可用工具数量
	LastError string        // 最近一次连接或探测错误摘要
	Tools     []McpToolInfo // 已发现的工具摘要列表
}

// McpServerUpsert 描述通过 ConfigService 新增或局部更新 settings.json 中手工 MCP 服务器的请求。
type McpServerUpsert struct {
	Name              string            // 逻辑服务名
	Transport         string            // "stdio" | "http" | "sse"
	Command           string            // stdio 可执行命令
	Args              []string          // stdio 命令行参数
	Cwd               string            // 可选工作目录
	URL               string            // http/sse 远端 URL
	Headers           map[string]string // 新增或覆盖的 HTTP 请求头
	Env               map[string]string // 新增或覆盖的环境变量
	UnsetEnvKeys      []string          // 显式删除的环境变量键
	UnsetHeaderKeys   []string          // 显式删除的请求头键
	StartupTimeoutSec int               // 可选握手超时（秒）
	ToolTimeoutSec    int               // 可选单次调用超时（秒）
	Enabled           bool              // 是否启用
}

// McpConfigManager 是可选扩展接口，供支持对 settings.json 中手工 MCP 服务器执行增删改启停的 ConfigManager 实现。
type McpConfigManager interface {
	// UpsertMcpServer 新增或局部更新指定手工 MCP 服务器配置并原子落盘，同时处理 Env/Headers 键删除。
	UpsertMcpServer(ctx context.Context, req McpServerUpsert) (*McpServerConfig, error)
	// DeleteMcpServer 按名称删除指定手工 MCP 服务器配置；返回该条目原先是否存在。
	DeleteMcpServer(ctx context.Context, name string) (bool, error)
	// SetMcpServerEnabled 切换指定手工 MCP 服务器的启用状态并返回更新后的配置副本。
	SetMcpServerEnabled(ctx context.Context, name string, enabled bool) (*McpServerConfig, error)
}

// MarketSourceConfig 描述 ~/.verdor/daemon/settings.json 中持久化的一条市场源订阅配置（design/0037）。
type MarketSourceConfig struct {
	ID             string   `json:"id"`                        // 唯一源标识（官方内置源固定为 "official"）
	Name           string   `json:"name"`                      // 面向界面的友好源名称
	Kind           string   `json:"kind"`                      // 源协议形态："http_api" | "static_index" | "agent_marketplace_git" | "agent_marketplace_url" | "agent_marketplace_local"
	URL            string   `json:"url"`                       // API 根地址、静态索引地址、Git 仓库或本地目录路径
	Enabled        bool     `json:"enabled"`                   // 是否参与聚合搜索与更新检查
	Builtin        bool     `json:"builtin,omitempty"`         // 是否为官方内置源（不可删除）
	AutoDiscovered bool     `json:"-"`                         // 仅内存标识：自动从本机 ~/.claude / ~/.codex 发现的只读市场源
	Ecosystem      string   `json:"ecosystem,omitempty"`       // 可选生态提示："verdor" | "claude_code" | "codex" | "mixed"
	PinnedPubkeys  []string `json:"pinned_pubkeys,omitempty"`  // 可选：钉扎的 Ed25519 公钥列表
	AuthSecretRef  string   `json:"auth_secret_ref,omitempty"` // 可选：私有源凭据隔离引用键（绝不写明文令牌）
	Scope          string   `json:"scope,omitempty"`           // 所属能力体系："verdor_plugin" | "agent_plugin" | "agent_hub" | "hybrid"（缺省按 "hybrid" 处理）
}

// 市场源能力体系枚举常量（design/0037 v2/v3 双市场架构）。
const (
	MarketSourceScopeVerdorPlugin = "verdor_plugin" // Verdor 插件市场源
	MarketSourceScopeAgentPlugin  = "agent_plugin"  // Claude Code / Codex Agent 插件市场源
	MarketSourceScopeAgentHub     = "agent_hub"     // 兼容旧值：Agent MCP & 技能生态源
	MarketSourceScopeHybrid       = "hybrid"        // 双区聚合源
)

// NormalizeMarketSourceScope 归一化市场源能力体系标识，缺省或未知值回退为 [MarketSourceScopeHybrid]。
func NormalizeMarketSourceScope(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case MarketSourceScopeVerdorPlugin, "plugins", "plugin":
		return MarketSourceScopeVerdorPlugin
	case MarketSourceScopeAgentPlugin, "agent_plugins", "claude_codex", "claude", "codex":
		return MarketSourceScopeAgentPlugin
	case MarketSourceScopeAgentHub, "mcp_skills", "agent", "mcp":
		return MarketSourceScopeAgentHub
	default:
		return MarketSourceScopeHybrid
	}
}

// MarketSourceManager 是可选扩展接口，供支持维护 settings.json 中 market_sources[] 的 ConfigManager 实现。
type MarketSourceManager interface {
	// ListMarketSources 返回 settings.json 中持久化的全部市场源配置副本（含内置官方源）。
	ListMarketSources(ctx context.Context) ([]MarketSourceConfig, error)
	// UpsertMarketSource 新增或更新单条市场源订阅配置并原子写回 settings.json。
	UpsertMarketSource(ctx context.Context, src MarketSourceConfig) (*MarketSourceConfig, error)
	// RemoveMarketSource 按 ID 移除自定义市场源（禁止删除官方内置源）；返回是否实际删除。
	RemoveMarketSource(ctx context.Context, id string) (bool, error)
}

// ModelCatalogBindingManager 是可选扩展接口，供支持读写 models.json 顶层 model_catalog_bindings 的 ConfigManager 实现（design/0069）。
type ModelCatalogBindingManager interface {
	// UpsertModelCatalogBinding 新增或更新一条模型上下文/清单映射登记，原子落盘至 models.json 顶层 model_catalog_bindings。
	UpsertModelCatalogBinding(ctx context.Context, binding ModelCatalogBinding) (*ModelCatalogBinding, error)
	// DeleteModelCatalogBinding 按 binding_id 移除一条模型上下文/清单映射登记；无匹配时返回 false。
	DeleteModelCatalogBinding(ctx context.Context, bindingID string) (bool, error)
}

// ModelCatalogBinding 定义保存在 ~/.verdor/daemon/models.json 顶层 model_catalog_bindings 中的跨引擎模型映射与上下文配置（design/0069）。
type ModelCatalogBinding struct {
	BindingID           string `json:"binding_id"`                      // Daemon 生成的稳定主键（如 bnd_<hex>）
	ScopeProviderID     string `json:"scope_provider_id,omitempty"`     // 空串表示全引擎通用；非空为引擎 ID（codex/claude-code/pi）或 Bamboo 服务商 ID
	AccountID           string `json:"account_id,omitempty"`            // 空串表示该引擎全账号通用；非空限定 design/0068 指定账号
	ModelID             string `json:"model_id"`                        // 真实模型 ID（原样发送至上游接口，绝不篡改）
	DisplayName         string `json:"display_name,omitempty"`          // 可选用户自定义可读显示名称
	CatalogRef          string `json:"catalog_ref,omitempty"`           // 映射的标准目录模型引用（格式 <provider>/<model_id>）
	ContextWindow       uint64 `json:"context_window,omitempty"`        // 用户显式填写的上下文上限 Token 数（>0 时优先于 catalog_ref）
	CachedContextWindow uint64 `json:"cached_context_window,omitempty"` // 绑定 catalog_ref 时同步写入的只读离线兜底上下文快照
	CachedMaxTokens     uint64 `json:"cached_max_tokens,omitempty"`     // 绑定 catalog_ref 时同步写入的只读离线兜底最大输出快照
	CachedDisplayName   string `json:"cached_display_name,omitempty"`   // 绑定 catalog_ref 时同步写入的只读离线兜底展示名快照
	UpdatedUnixMs       int64  `json:"updated_unix_ms,omitempty"`       // 最近一次写入时间（Unix 毫秒）
}

// ModelsConfig 映射 ~/.verdor/daemon/models.json 的模型提供商目录配置（采用 snake_case 键名）。
type ModelsConfig struct {
	Providers            map[string]ModelProviderConfig `json:"providers"`                        // 按 provider_id 索引的模型提供商配置映射
	ModelCatalogBindings []ModelCatalogBinding          `json:"model_catalog_bindings,omitempty"` // 跨引擎模型目录映射与手动上下文配置台账（design/0069）
}

// ModelProviderConfig 定义单个模型提供商及其下属模型列表，并保留未知扩展字段以支持无损往返写回。
type ModelProviderConfig struct {
	DisplayName    string                    `json:"display_name,omitempty"`    // 面向界面展示的友好名称（缺省回退 provider_id）
	PresetID       string                    `json:"preset_id,omitempty"`       // 创建时选用的预置模板标识（如 openai、anthropic、ollama）
	AuthOptional   bool                      `json:"auth_optional,omitempty"`   // 标记本地免鉴权端点（如 Ollama），无凭据亦可视为就绪
	BaseURL        string                    `json:"base_url,omitempty"`        // 提供商 API 基础请求地址
	API            string                    `json:"api,omitempty"`             // 协议方言标识（如 openai-completions 或 anthropic-messages）
	APIKey         string                    `json:"api_key,omitempty"`         // 提供商级别内联或环境变量引用格式的回退密钥
	AuthHeader     bool                      `json:"auth_header,omitempty"`     // 指示是否显式附加标准授权请求头
	Headers        map[string]string         `json:"headers,omitempty"`         // 原样透传的自定义 HTTP 请求头（保留原始大小写）
	Models         []ModelEntryConfig        `json:"models,omitempty"`          // 该提供商暴露的模型目录条目列表
	ModelOverrides map[string]map[string]any `json:"model_overrides,omitempty"` // 按模型 ID 覆盖的扩展参数配置
	Extra          map[string]any            `json:"-"`                         // 反序列化时捕获并在写回时原样保留的未知提供商级字段
}

// ModelEntryConfig 定义单个模型提供商目录中的具体模型元数据与成本配置。
type ModelEntryConfig struct {
	ID                  string            `json:"id"`                              // 模型在提供商内的唯一标识符
	Name                string            `json:"name,omitempty"`                  // 面向界面的模型可读显示名称
	Reasoning           bool              `json:"reasoning,omitempty"`             // 标识该模型是否支持推理思考输出
	Input               []string          `json:"input,omitempty"`                 // 模型支持的输入模态列表（如 text、image）
	ContextWindow       uint64            `json:"context_window,omitempty"`        // 模型最大上下文窗口 Token 数
	MaxTokens           uint64            `json:"max_tokens,omitempty"`            // 单次响应允许生成的最大输出 Token 数
	Cost                *ModelCostEntry   `json:"cost,omitempty"`                  // 按百万 Token 计费的单价配置
	API                 string            `json:"api,omitempty"`                   // 模型级别覆盖的协议方言标识
	BaseURL             string            `json:"base_url,omitempty"`              // 模型级别覆盖的 API 请求地址
	Headers             map[string]string `json:"headers,omitempty"`               // 模型级别覆盖的自定义 HTTP 请求头
	CatalogRef          string            `json:"catalog_ref,omitempty"`           // 绑定的标准目录模型引用（design/0069）
	CachedContextWindow uint64            `json:"cached_context_window,omitempty"` // 绑定 catalog_ref 时写入的只读离线兜底上下文快照（design/0069）
}

// ModelCostEntry 表示每百万 Token 的美元计费单价。
type ModelCostEntry struct {
	Input      float64 `json:"input"`       // 输入 Token 每百万美元单价
	Output     float64 `json:"output"`      // 输出 Token 每百万美元单价
	CacheRead  float64 `json:"cache_read"`  // 缓存读取 Token 每百万美元单价
	CacheWrite float64 `json:"cache_write"` // 缓存写入 Token 每百万美元单价
}

// AuthConfig 映射 ~/.verdor/daemon/auth.json 的按域分区凭据配置。
type AuthConfig struct {
	Relay           *RelayAuthConfig                               `json:"relay,omitempty"`            // VerdorHub 中继节点凭据分区
	Direct          *DirectAuthConfig                              `json:"direct,omitempty"`           // 直连 TLS TCP 访问令牌分区
	Proxy           *ProxyAuthConfig                               `json:"proxy,omitempty"`            // 网络代理认证凭据分区（强绑定 endpoint_key，design/0089）
	ModelsProvider  map[string]ModelProviderAuthConfig             `json:"models_provider,omitempty"`  // 按 provider_id 分区存储的模型认证凭据
	HarnessAccounts map[string]map[string]HarnessAccountAuthConfig `json:"harness_accounts,omitempty"` // 按 provider_id -> account_id 分区存储的外部引擎 API 凭据（design/0068）
}

// RelayAuthConfig 存储用于连接 VerdorHub 中继的节点凭据。
type RelayAuthConfig struct {
	NodeCredential string            `json:"node_credential,omitempty"` // 节点认证凭据正文或环境变量表达式（向后兼容首节点镜像）
	Nodes          map[string]string `json:"nodes,omitempty"`           // 按规范化 hub_endpoint 索引的长期 vhub_ 节点凭据映射
}

// DirectClientTokenRecord 描述持久化在 auth.json direct.client_tokens 中的单客户端专属直连凭据哈希记录。
// 严禁存储任何明文 vdir_ 令牌。
type DirectClientTokenRecord struct {
	CredentialID    string `json:"credential_id"`         // 凭据唯一槽位 ID
	ClientID        string `json:"client_id"`             // 绑定的客户端实例 ID（按此键单槽覆盖轮换）
	DeviceName      string `json:"device_name,omitempty"` // 客户端设备可读名称
	ClientKind      string `json:"client_kind,omitempty"` // 客户端类型（desktop | mobile | cli）
	TokenPrefix     string `json:"token_prefix"`          // 脱敏前缀（如 vdir_Ab12Cd34）
	TokenHashSHA256 string `json:"token_hash_sha256"`     // 明文 vdir_ 令牌的 64 位小写十六进制 SHA-256 哈希
	OriginKind      string `json:"origin_kind"`           // 签发来源："hub_relay" | "local_uds" | "direct_pair"
	CreatedUnixMs   int64  `json:"created_unix_ms"`       // 首次签发时间（Unix 毫秒）
	LastUsedUnixMs  int64  `json:"last_used_unix_ms"`     // 最近一次鉴权命中时间（Unix 毫秒）
	ExpiresUnixMs   int64  `json:"expires_unix_ms"`       // 滑动过期时间（Unix 毫秒，30 天）
}

// DirectAuthConfig 存储直连 TLS TCP 监听器校验客户端使用的静态 Bearer 令牌及每端独立哈希凭据表。
type DirectAuthConfig struct {
	BearerToken  string                    `json:"bearer_token,omitempty"`  // 存量手工静态 Bearer 访问令牌
	ClientTokens []DirectClientTokenRecord `json:"client_tokens,omitempty"` // 按 client_id 单槽维护的客户端直连凭据哈希表
}

// DirectClientTokenStore 是可选扩展接口，供支持管理 auth.json direct.client_tokens 的 ConfigManager 实现（design/0085）。
type DirectClientTokenStore interface {
	// UpsertDirectClientToken 按 client_id 单槽覆盖写入或续期一条直连凭据哈希记录并原子落盘（0600）。
	UpsertDirectClientToken(ctx context.Context, rec DirectClientTokenRecord) (DirectClientTokenRecord, error)
	// ListDirectClientTokens 返回 auth.json 中全部已登记的客户端直连凭据记录副本。
	ListDirectClientTokens(ctx context.Context) ([]DirectClientTokenRecord, error)
	// RevokeDirectClientToken 按 credential_id 吊销单条客户端直连凭据；返回是否实际存在并被移除。
	RevokeDirectClientToken(ctx context.Context, credentialID string) (bool, error)
	// RevokeDirectClientTokensByOrigin 批量吊销指定签发来源（如 "hub_relay"）的全部直连凭据并返回移除条数。
	RevokeDirectClientTokensByOrigin(ctx context.Context, originKind string) (int, error)
	// MatchDirectClientToken 以常量时间比对明文 vdir_ 令牌的 SHA-256 哈希、核验 30 天滑动 TTL 并节流刷新最近使用时间。
	// 若令牌不存在返回 (nil, nil)；若命中但已过期返回带 [ReasonDirectCredentialExpired] 的错误。
	MatchDirectClientToken(ctx context.Context, rawToken string) (*DirectClientTokenRecord, error)
}

// ModelProviderAuthConfig 存储单个模型提供商的 Pi 风格 API Key 或 OAuth 认证记录。
type ModelProviderAuthConfig struct {
	Type    string            `json:"type"`              // 认证类型，须为 "api_key" 或 "oauth"
	Key     string            `json:"key,omitempty"`     // api_key 类型下的密钥值或 ${ENV_VAR} 引用
	Access  string            `json:"access,omitempty"`  // oauth 类型下的访问令牌或环境变量引用
	Refresh string            `json:"refresh,omitempty"` // oauth 类型下的刷新令牌或环境变量引用
	Expires int64             `json:"expires,omitempty"` // oauth 访问令牌过期时间（Unix 毫秒，0 表示不校验过期）
	Extra   map[string]string `json:"extra,omitempty"`   // 附加的提供商特定认证扩展参数
}

// SettingsPatch 对 settings.json 执行选择性局部更新；仅非 nil 字段会被写入覆盖。
type SettingsPatch struct {
	Locale                        *string                   // 非 nil 时更新顶层语言偏好（"" | "system" | "zh-CN" | "en-US"，未知回落 "system"）
	MergeSteering                 *bool                     // 非 nil 时更新同轮引导消息合并开关（design/0054）
	MergeFollowUp                 *bool                     // 非 nil 时更新追问队列合并开关（design/0054）
	AutoArchiveIdleDays           *uint32                   // 非 nil 时更新闲置会话自动归档天数（0 表示关闭，design/0042）
	ArchivedWorktreeMaxCount      *uint32                   // 非 nil 时更新已归档会话保留受管工作树数量上限（design/0042）
	ArchivedWorktreeTTLDays       *uint32                   // 非 nil 时更新已归档工作树自动回收宽限天数（design/0042）
	ArchiveSnapshotRetentionDays  *uint32                   // 非 nil 时更新归档快照补丁保留天数（design/0042）
	DefaultProvider               *string                   // 非 nil 时更新默认模型提供商 ID
	DefaultModel                  *string                   // 非 nil 时更新默认模型 ID
	DefaultThinkingLevel          *string                   // 非 nil 时更新默认思考级别
	DirectListenAddr              *string                   // 非 nil 时更新直连监听地址
	DirectEnabled                 *bool                     // 非 nil 时更新直连开关状态
	DirectAutoEnabled             *bool                     // 非 nil 时更新直连按需自动拉起开关
	DirectAllowPublicWAN          *bool                     // 非 nil 时更新直连是否放行公网源 IP 开关
	DirectAdvertiseEndpointsToHub *bool                     // 非 nil 时更新直连是否向 Hub 上报候选端点开关
	DirectLANBeaconEnabled        *bool                     // 非 nil 时更新直连局域网盲化发现信标开关
	DirectAdvertiseAddrs          *[]string                 // 非 nil 时整体替换自定义直连宣告地址列表（空切片表示显式清空）
	HubEndpoint                   *string                   // 非 nil 时更新 VerdorHub 中继端点
	SocketPath                    *string                   // 非 nil 时更新自定义 Unix 域套接字路径（空串可清回默认路径）
	BambooCapabilities            *BambooCapabilitiesConfig // 非 nil 时整体更新平台内置高阶能力配置块
	UpdateChannel                 *string                   // 非 nil 时更新更新追踪频道（stable|beta|nightly，兼容 preview/rc 归一为 beta）；不提供 AllowRemoteUpdate 字段以杜绝远程修改
	MaxRollbackCheckpoints        *uint32                   // 非 nil 时更新单会话回退检查点上限（0..50，nil 保持原值防 incidents/0008）
	AllowBrowserInternalCookies   *bool                     // 非 nil 时更新网页预览是否允许按精确域名复用内置浏览器 Cookie（默认 false）
	BrowserUseEnabled             *bool                     // 非 nil 时更新是否允许智能体控制内置浏览器（默认 true）
	EnableFullCDPAccess           *bool                     // 非 nil 时更新开发者模式高级浏览器调试开关（默认 false）
	BrowserUseAllowedDomains      *[]string                 // 非 nil 时整体替换免审批信任主机列表（空切片表示显式清空）
	ComputerUse                   *ComputerUseConfig        // 非 nil 时局部更新本机桌面窗口控制总开关与截图开关（均默认 false）
	AutomationEnabled             *bool                     // 非 nil 时更新节点级自动化总控开关（默认 true）
	AutomationWebhookEnabled      *bool                     // 非 nil 时更新独立通用 Webhook HTTP 接收端点开关（默认 false）
	AutomationWebhookListenAddr   *string                   // 非 nil 时更新独立 Webhook HTTP 监听器绑定地址
	AutomationMaxConcurrentRuns   *uint32                   // 非 nil 时更新节点全局活跃自动化运行数上限（1..16，默认 2）
	Marketplace                   *MarketplaceSettingsPatch // 非 nil 时局部更新应用市场与全局发现设置（design/0087）
	NetworkProxy                  *NetworkProxyPatch        // 非 nil 时原子更新网络代理设置与受保护凭据（design/0089）
}

// HarnessConfigPatch 对 settings.json 中指定执行引擎的配置条目执行选择性局部更新。
type HarnessConfigPatch struct {
	Enabled               *bool             // 非 nil 时更新引擎启用状态
	BinaryPath            *string           // 非 nil 时更新驱动二进制路径
	DefaultPermissionMode *string           // 非 nil 时更新默认权限模式
	InjectVerdorAPI       *bool             // 非 nil 时更新是否注入 Verdor API 配置
	Options               map[string]string // 非 nil 时整体替换该引擎的扩展选项映射
	IsolationMode         *string           // 非 nil 时更新外部引擎隔离模式
}

// ConfigManager 管理 ~/.verdor/daemon/ 下的本地配置目录、宿主机身份、TLS 证书与全局指令解析。
type ConfigManager interface {
	// Paths 返回初始化时解析并冻结的宿主机与配置文件路径布局。
	Paths() Paths

	// Identity 加载或原子生成宿主机静态 X25519 身份文件（identity.json）。
	Identity(ctx context.Context) (*HostIdentity, error)

	// Settings 读取并校验 ~/.verdor/daemon/settings.json（不存在时返回零值配置）。
	Settings(ctx context.Context) (*SettingsConfig, error)

	// Models 读取并校验 ~/.verdor/daemon/models.json，并保留提供商未知扩展字段至 Extra。
	Models(ctx context.Context) (*ModelsConfig, error)

	// Auth 读取并校验 ~/.verdor/daemon/auth.json，强制校验 0600 权限与 snake_case 键名。
	Auth(ctx context.Context) (*AuthConfig, error)

	// ResolveModelAuth 按 auth.json 优先于 models.json 的规则解析 providerID 的运行时可用凭据。
	ResolveModelAuth(ctx context.Context, providerID string) (*ModelProviderAuthConfig, error)

	// DirectTLSConfig 加载或生成有效期内（P-256、TLS 1.3）的自签名直连 TLS 服务端配置束。
	DirectTLSConfig(ctx context.Context) (*DirectTLSBundle, error)

	// ResolveInstruction 按 Verdor -> Claude -> Agents 优先级解析用户级全局指令快照。
	ResolveInstruction(ctx context.Context) (*InstructionSnapshot, error)

	// ConfigSummary 构建严格脱敏后的全局配置摘要，绝不携带明文密钥或指令正文。
	ConfigSummary(ctx context.Context) (*corev1.GetConfigSummaryResponse, error)

	// UpdateSettings 对 settings.json 应用局部字段补丁并原子写回磁盘。
	UpdateSettings(ctx context.Context, patch SettingsPatch) (*SettingsConfig, error)

	// UpsertModelProvider 新增或更新 models.json 中的指定提供商配置，并保留其余提供商与 Extra 字段。
	UpsertModelProvider(ctx context.Context, providerID string, cfg ModelProviderConfig) (*ModelProviderConfig, error)

	// DeleteModelProvider 删除 models.json 中的指定提供商，按需移除对应 auth.json 凭据并自动清空悬空默认引用。
	DeleteModelProvider(ctx context.Context, providerID string, deleteAuth bool) (*DeleteModelProviderResult, error)

	// SetProviderAuth 仅写入或更新 auth.json 中 models_provider 分区下的指定提供商凭据。
	SetProviderAuth(ctx context.Context, providerID string, auth ModelProviderAuthConfig) error

	// DeleteProviderAuth 仅移除 auth.json 中 models_provider 分区下的指定提供商，不影响其他分区。
	DeleteProviderAuth(ctx context.Context, providerID string) (bool, error)

	// UpdateHarnessConfig 按引擎类型更新 settings.json 中对应的执行引擎配置条目。
	UpdateHarnessConfig(ctx context.Context, kind corev1.HarnessKind, patch HarnessConfigPatch) (*HarnessConfigEntry, error)

	// ListMcpServers 返回 settings.json 中配置的所有 MCP 服务器条目副本。
	ListMcpServers(ctx context.Context) ([]McpServerConfig, error)

	// Diagnostics 执行配置、套接字长度预算、模型引用、指令与数据库完整性诊断（零密钥泄漏）。
	Diagnostics(ctx context.Context, store Store) (*corev1.GetDiagnosticsResponse, error)
}

// HubRelayConfigMutation 描述对 VerdorHub 多中继配置的原子增改/替换/移除请求。
type HubRelayConfigMutation struct {
	HubEndpoint        string // 目标 VerdorHub 端点 URL（clear=true 且为空时清空全部）
	RelayToken         string // 长期 vhub_ 节点凭据正文或环境变量表达式
	Clear              bool   // 是否执行清空操作（按 HubEndpoint 单点解绑或全量清空）
	ReplaceHubEndpoint string // 可选被原子替换的旧 VerdorHub 端点 URL
}

// HubRelayConfigurator 是可选的 VerdorHub 中继配置与凭据持久化扩展接口（供 ConfigServiceHandler 按需写入 settings.json 与 auth.json）。
type HubRelayConfigurator interface {
	// ConfigureHubRelay 原子更新 settings.json（hub.endpoint）与 auth.json（relay.node_credential）；clear=true 时清空两者。
	ConfigureHubRelay(ctx context.Context, hubEndpoint, relayToken string, clear bool) error
	// ConfigureHubRelayMutation 原子执行对 VerdorHub 多中继配置的增改、跨端点替换或单点/全量清空。
	ConfigureHubRelayMutation(ctx context.Context, mut HubRelayConfigMutation) error
}
