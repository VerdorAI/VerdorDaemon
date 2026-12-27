package plugin

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出插件安全阈值与开放能力目录
// ==============================

// 插件界面面板比例限制与静态资源、TUI 帧尺寸上限常量。
const (
	MinSheetWidthRatio         = 0.45            // 插件右侧 Sheet 面板允许的最小宽度占比下限
	MaxSheetWidthRatio         = 0.80            // 插件右侧 Sheet 面板允许的最大宽度占比上限
	DefaultSheetWidthRatio     = 0.75            // 未指定或非法比例时使用的默认右侧 Sheet 宽度占比（3/4 视口）
	MaxPluginAssetBytes        = 5 * 1024 * 1024 // 通过 verdor-plugin:// 提供静态资源读取的单文件上限（5 MiB）
	MaxTuiFrameBytes           = 256 * 1024      // 单次 RenderTui 帧允许的最大 ANSI/UTF-8 字节长度（256 KiB）
	MaxRegisteredViews         = 16              // 单个插件 rightSide.views 允许静态声明的最大视图蓝图数量（design/0078 v2）
	MaxOptimisticTemplateBytes = 256             // 乐观展开标题/副标题及链接视图模板允许的最大 UTF-8 字节数（design/0078 v2）
)

// KnownOpenAbilities 枚举 spec/0005 登记的全部 26 项开放能力标识符（首批 11 项 + 第二批域级聚合 12 项 + 产物子系统 2 项 + 插件认证中心 1 项）及其合法声明方向（provides 或 uses）。
var KnownOpenAbilities = map[string]string{
	// 首批 11 项基础 Ability。
	pluginsdk.AbilityAITools:      "provides",
	pluginsdk.AbilityUIRightSide:  "provides",
	pluginsdk.AbilityUISDUI:       "provides",
	pluginsdk.AbilityUIIframe:     "provides",
	pluginsdk.AbilityUITuiCanvas:  "provides",
	pluginsdk.AbilityLinkCard:     "provides",
	pluginsdk.AbilityBoardStatus:  "provides",
	pluginsdk.AbilityHostHTTP:     "uses",
	pluginsdk.AbilityHostSecret:   "uses",
	pluginsdk.AbilityHostSession:  "uses",
	pluginsdk.AbilityHostUiEffect: "uses",

	// 第二批 12 项域级聚合 Ability（spec/0005 §4.2）。
	pluginsdk.AbilityHostStorage:         "uses",
	pluginsdk.AbilityHostSessionRead:     "uses",
	pluginsdk.AbilityHostSessionDelivery: "uses",
	pluginsdk.AbilityHostWorkspace:       "uses",
	pluginsdk.AbilityHostGit:             "uses",
	pluginsdk.AbilityHostProject:         "uses",
	pluginsdk.AbilityHostUsage:           "uses",
	pluginsdk.AbilityHostCatalog:         "uses",
	pluginsdk.AbilityHostEvents:          "uses",
	pluginsdk.AbilityCommandSlash:        "provides",
	pluginsdk.AbilityContextMention:      "provides",
	pluginsdk.AbilityGitCommitMessage:    "provides",

	// 产物子系统 2 项开放 Ability（spec/0005 §4.3 · design/0071）。
	pluginsdk.AbilityArtifactType: "provides",
	pluginsdk.AbilityHostArtifact: "uses",

	// 一等通用插件账号与认证中心开放 Ability（spec/0005 §4.4 · design/0078 v2）。
	pluginsdk.AbilityHostAuth: "uses",
}

// HostSupportedAbilities 列出当前 VerdorDaemon 版本支持并向插件握手返回的全部宿主能力清单。
// 各波次新 Ability 可在此统一灰度开关或按波次独立回滚。
var HostSupportedAbilities = []string{
	pluginsdk.AbilityAITools,
	pluginsdk.AbilityUIRightSide,
	pluginsdk.AbilityUISDUI,
	pluginsdk.AbilityUIIframe,
	pluginsdk.AbilityUITuiCanvas,
	pluginsdk.AbilityLinkCard,
	pluginsdk.AbilityBoardStatus,
	pluginsdk.AbilityHostHTTP,
	pluginsdk.AbilityHostSecret,
	pluginsdk.AbilityHostSession,
	pluginsdk.AbilityHostUiEffect,
	pluginsdk.AbilityHostStorage,
	pluginsdk.AbilityHostSessionRead,
	pluginsdk.AbilityHostProject,
	pluginsdk.AbilityHostWorkspace,
	pluginsdk.AbilityHostGit,
	pluginsdk.AbilityHostUsage,
	pluginsdk.AbilityHostCatalog,
	pluginsdk.AbilityHostEvents,
	pluginsdk.AbilityHostSessionDelivery,
	pluginsdk.AbilityCommandSlash,
	pluginsdk.AbilityContextMention,
	pluginsdk.AbilityGitCommitMessage,
	pluginsdk.AbilityArtifactType,
	pluginsdk.AbilityHostArtifact,
	pluginsdk.AbilityHostAuth,
}

// AllowedArtifactPermissions 枚举 host.artifact@v1 允许声明的细粒度产物权限白名单（spec/0005 §4.3 · design/0071）。
// 严禁通配符 artifact:* 以及任何不可逆硬抹除权限（如 artifact:erase）。
var AllowedArtifactPermissions = map[string]struct{}{
	"artifact:read":    {},
	"artifact:write":   {},
	"artifact:comment": {},
}

// AllowedEventDomains 枚举 host.events@v1 允许显式订阅的 11 个真实业务事件域（全部具备宿主生产者，严禁 events:* 通配符）。
// 说明：用量统计由 host.usage@v1 按需拉取，额度阈值通知归口 events:quota，避免声明无生产者的空壳事件域。
var AllowedEventDomains = map[string]struct{}{
	"events:session":    {},
	"events:runtime":    {},
	"events:turn":       {},
	"events:delivery":   {},
	"events:subsession": {},
	"events:workspace":  {},
	"events:project":    {},
	"events:quota":      {},
	"events:catalog":    {},
	"events:background": {},
	"events:approval":   {},
}

// IsSensitivePermission 报告 perm 是否属于 spec/0005 §6.1、design/0014 §7.1 与 design/0078 v2 规定的敏感业务权限。
// 所有敏感权限（含 artifact:*、auth:account、git:history、ui:navigate）对全局插件与工作区插件统一实行 Default-Deny，必须由用户显式授权。
func IsSensitivePermission(perm string) bool {
	p := strings.ToLower(strings.TrimSpace(perm))
	switch {
	case strings.HasPrefix(p, "workspace:"),
		strings.HasPrefix(p, "git:"),
		strings.HasPrefix(p, "project:"),
		strings.HasPrefix(p, "session:"),
		strings.HasPrefix(p, "subsession:"),
		strings.HasPrefix(p, "usage:"),
		strings.HasPrefix(p, "quota:"),
		strings.HasPrefix(p, "skills:"),
		strings.HasPrefix(p, "mcp:"),
		strings.HasPrefix(p, "background:"),
		strings.HasPrefix(p, "events:"),
		strings.HasPrefix(p, "artifact:"),
		strings.HasPrefix(p, "auth:"),
		p == "ui:navigate":
		return true
	default:
		return false
	}
}

// IsHighRiskPermission 报告 perm 是否属于可产生写副作用或主动投递的高危权限（宿主独立审批屏障保护）。
func IsHighRiskPermission(perm string) bool {
	switch strings.ToLower(strings.TrimSpace(perm)) {
	case "workspace:write", "workspace:create",
		"git:stage", "git:commit", "git:worktree_create",
		"session:deliver", "session:send":
		return true
	default:
		return false
	}
}

// ClassifyPermissionRisk 返回权限的风险等级标签："high_risk"、"sensitive" 或 "standard"。
func ClassifyPermissionRisk(perm string) string {
	if IsHighRiskPermission(perm) {
		return "high_risk"
	}
	if IsSensitivePermission(perm) {
		return "sensitive"
	}
	return "standard"
}

// FilterNonSensitivePermissions 仅保留非敏感基础权限，用于全局插件无显式授权记录时的最小安全基线。
func FilterNonSensitivePermissions(perms []string) []string {
	if len(perms) == 0 {
		return nil
	}
	out := make([]string, 0, len(perms))
	for _, p := range perms {
		if !IsSensitivePermission(p) && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out
}

// FilterSensitivePermissions 提取权限列表中的全部敏感业务权限（去重保序）。
func FilterSensitivePermissions(perms []string) []string {
	if len(perms) == 0 {
		return nil
	}
	out := make([]string, 0, len(perms))
	for _, p := range perms {
		if IsSensitivePermission(p) && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out
}

// ==============================
// 导出清单结构与能力配置类型
// ==============================

const (
	// BuiltinStageStable 表示官方内置插件已处于正式发布阶段（design/0088）。
	BuiltinStageStable = "stable"
	// BuiltinStageBeta 表示官方内置插件处于公测/测试阶段（design/0088）。
	BuiltinStageBeta = "beta"
)

// BuiltinManifestConfig 声明官方内置插件（runtime.kind == "builtin"）的发布阶段与默认启用态（design/0088）。
// 仅允许经官方保留通道注册且 runtime.kind == "builtin" 的插件声明；外部/工作区插件声明将被校验拒绝。
type BuiltinManifestConfig struct {
	Stage          string `json:"stage,omitempty"`          // "stable"（缺省）| "beta"
	DefaultEnabled *bool  `json:"defaultEnabled,omitempty"` // nil 时保守归一化为 false
}

// Manifest 描述插件根目录 manifest.json 的静态声明结构（对应 design/0014、design/0028 与 design/0088）。
type Manifest struct {
	SchemaVersion int                     `json:"schemaVersion"`           // 清单格式版本号（当前仅支持 1）
	ID            string                  `json:"id"`                      // 全局唯一插件标识符（需匹配 ^[a-z][a-z0-9-]{1,47}$）
	DisplayName   string                  `json:"displayName"`             // 展示给用户的插件名称（空时自动回退为 ID）
	Version       string                  `json:"version"`                 // 插件语义化版本号（空时默认 "0.1.0"）
	Description   string                  `json:"description,omitempty"`   // 插件功能简介
	I18n          map[string]ManifestI18n `json:"i18n,omitempty"`          // 可选：按 BCP-47 locale 覆盖插件简介、标题与工具描述
	Icon          string                  `json:"icon,omitempty"`          // 可选：相对插件根目录的图标资源路径（如 assets/logo.png）
	Runtime       RuntimeConfig           `json:"runtime"`                 // 运行时启动与通信模式配置
	Builtin       *BuiltinManifestConfig  `json:"builtin,omitempty"`       // 仅官方内置插件允许声明的发布阶段与默认启用态（design/0088）
	SkillDirs     []string                `json:"skillDirs,omitempty"`     // 可选：相对插件根目录的只读 Skill 扫描路径列表（空时默认 ["skills"]）
	McpServers    []PluginMcpServerConfig `json:"mcpServers,omitempty"`    // 可选：随本插件启停的受管 MCP 服务器列表
	Abilities     AbilitiesConfig         `json:"abilities"`               // 声明提供与使用的开放能力列表
	Permissions   []string                `json:"permissions,omitempty"`   // 申请的细粒度宿主权限列表（如 network:host、secret:key）
	Links         []LinkRuleConfig        `json:"links,omitempty"`         // 声明用于 link.card@v1 匹配的 URL 规则列表
	RightSide     *RightSideConfig        `json:"rightSide,omitempty"`     // 可选的右侧栏页签与视图宿主配置
	Tools         []ToolConfig            `json:"tools,omitempty"`         // 声明暴露给模型调用的静态 AI 工具描述列表
	ArtifactTypes []ArtifactTypeManifest  `json:"artifactTypes,omitempty"` // 声明由 artifact.type@v1 注册的自定义产物类型包列表（统一 camelCase）
}

// BuiltinStage 返回归一化后的内置插件发布阶段（未声明时返回 "stable"）。
func (m *Manifest) BuiltinStage() string {
	if m == nil || m.Builtin == nil {
		return BuiltinStageStable
	}
	switch strings.ToLower(strings.TrimSpace(m.Builtin.Stage)) {
	case BuiltinStageBeta:
		return BuiltinStageBeta
	default:
		return BuiltinStageStable
	}
}

// BuiltinDefaultEnabled 返回内置插件在用户未显式覆写时的默认启用状态；
// 若清单未声明 builtin 块或省略 defaultEnabled 字段，则保守返回 false（fail-closed，design/0088）。
func (m *Manifest) BuiltinDefaultEnabled() bool {
	if m == nil || m.Builtin == nil || m.Builtin.DefaultEnabled == nil {
		return false
	}
	return *m.Builtin.DefaultEnabled
}

// ArtifactTypeManifest 声明由 `artifact.type@v1` 插件提供的自定义产物类型包静态元数据（design/0071 · spec/0005 §4.3）。
type ArtifactTypeManifest struct {
	TypeName      string                    `json:"typeName"`                // 全局唯一自定义产物类型标识（禁止覆盖内置 document/web 或使用保留前缀）
	DisplayName   string                    `json:"displayName,omitempty"`   // 面向用户的产物类型展示名（空时默认回退为 TypeName）
	Description   string                    `json:"description,omitempty"`   // 产物类型简要用途说明
	FormatVersion uint32                    `json:"formatVersion,omitempty"` // 格式版本号（0 时归一化为 1）
	EntryFile     string                    `json:"entryFile,omitempty"`     // 主入口相对文件路径（如 diagram.mmd）
	Guidance      string                    `json:"guidance,omitempty"`      // 静态兜底写作规范 Markdown（插件未实现动态回调时返回）
	References    []ArtifactTypeReference   `json:"references,omitempty"`    // 按需渐进披露的静态参考页目录
	Viewer        *ArtifactTypeViewerConfig `json:"viewer,omitempty"`        // 可选的客户端查看器模式声明
}

// ArtifactTypeReference 描述自定义产物类型清单声明的单条渐进式披露参考页。
type ArtifactTypeReference struct {
	Name    string `json:"name"`              // 参考页唯一标识（供 reference_name 按需拉取）
	Title   string `json:"title,omitempty"`   // 面向用户的参考页标题（空时默认回退为 Name）
	Content string `json:"content,omitempty"` // 可选内联参考页 Markdown 正文
	Path    string `json:"path,omitempty"`    // 可选相对插件根目录的只读参考文档路径
}

// ArtifactTypeViewerConfig 声明自定义产物类型在客户端的查看器渲染模式。
type ArtifactTypeViewerConfig struct {
	Kind string `json:"kind,omitempty"` // 查看器渲染模式："sdui"、"iframe" 或 "fallback"
}

// ManifestI18n 描述插件清单按 BCP-47 语言标签提供的可选本地化展示文本覆盖（保持老格式 100% 兼容）。
type ManifestI18n struct {
	DisplayName    string            `json:"displayName,omitempty"`    // 可选：本地化展示名
	Description    string            `json:"description,omitempty"`    // 可选：本地化功能简介
	RightSideTitle string            `json:"rightSideTitle,omitempty"` // 可选：本地化右侧栏页签标题
	Tools          map[string]string `json:"tools,omitempty"`          // 可选：按工具名映射的本地化工具描述
}

// lookupI18n 按归一化 BCP-47 语言标签在 manifest.i18n 中查找匹配的本地化覆写块。
func (m *Manifest) lookupI18n(locale string) (ManifestI18n, bool) {
	if m == nil || len(m.I18n) == 0 {
		return ManifestI18n{}, false
	}
	norm := pluginsdk.NormalizeLocale(locale)
	if entry, ok := m.I18n[norm]; ok {
		return entry, true
	}
	for k, entry := range m.I18n {
		if pluginsdk.NormalizeLocale(k) == norm {
			return entry, true
		}
	}
	return ManifestI18n{}, false
}

// LocalizedDisplayName 返回按 locale 投影后的插件展示名（未声明覆盖时回落 manifest.DisplayName）。
func (m *Manifest) LocalizedDisplayName(locale string) string {
	if m == nil {
		return ""
	}
	if entry, ok := m.lookupI18n(locale); ok && strings.TrimSpace(entry.DisplayName) != "" {
		return strings.TrimSpace(entry.DisplayName)
	}
	return m.DisplayName
}

// LocalizedDescription 返回按 locale 投影后的插件简介（未声明覆盖时回落 manifest.Description）。
func (m *Manifest) LocalizedDescription(locale string) string {
	if m == nil {
		return ""
	}
	if entry, ok := m.lookupI18n(locale); ok && strings.TrimSpace(entry.Description) != "" {
		return strings.TrimSpace(entry.Description)
	}
	return m.Description
}

// LocalizedRightSideTitle 返回按 locale 投影后的右侧栏页签标题（未声明覆盖时回落 RightSide.Title / DisplayName）。
func (m *Manifest) LocalizedRightSideTitle(locale string) string {
	if m == nil {
		return ""
	}
	if entry, ok := m.lookupI18n(locale); ok && strings.TrimSpace(entry.RightSideTitle) != "" {
		return strings.TrimSpace(entry.RightSideTitle)
	}
	if m.RightSide != nil && strings.TrimSpace(m.RightSide.Title) != "" {
		return m.RightSide.Title
	}
	return m.LocalizedDisplayName(locale)
}

// LocalizedToolDescription 返回按 locale 投影后的静态工具描述（未声明覆盖时回落 fallback）。
func (m *Manifest) LocalizedToolDescription(locale, toolName, fallback string) string {
	if m == nil {
		return fallback
	}
	if entry, ok := m.lookupI18n(locale); ok && len(entry.Tools) > 0 {
		if desc := strings.TrimSpace(entry.Tools[toolName]); desc != "" {
			return desc
		}
	}
	return fallback
}

// PluginMcpServerConfig 描述随插件绑定并交由宿主 ExternalMCPPool 托管的外部 MCP 服务器条目。
type PluginMcpServerConfig struct {
	ID                    string            `json:"id"`                              // 唯一逻辑标识符（禁止包含 "__"）
	Name                  string            `json:"name"`                            // 外部包内原始服务器名称（展示用）
	Transport             string            `json:"transport"`                       // 传输类型："stdio"、"http" 或 "sse"
	Command               string            `json:"command,omitempty"`               // stdio 启动命令
	Args                  []string          `json:"args,omitempty"`                  // stdio 参数列表
	Cwd                   string            `json:"cwd,omitempty"`                   // stdio 工作目录（相对插件根目录或绝对实体目录）
	URL                   string            `json:"url,omitempty"`                   // http / sse 服务地址
	Headers               map[string]string `json:"headers,omitempty"`               // http / sse 自定义请求头（敏感值用 ${SECRET:KEY} 占位）
	Env                   map[string]string `json:"env,omitempty"`                   // stdio 环境变量（敏感值用 ${SECRET:KEY} 占位）
	StartupTimeoutSec     int               `json:"startupTimeoutSec,omitempty"`     // 初始化握手超时（秒）
	ToolTimeoutSec        int               `json:"toolTimeoutSec,omitempty"`        // 单次工具调用超时（秒）
	ToolApprovalOverrides map[string]string `json:"toolApprovalOverrides,omitempty"` // 按工具名覆写审批策略（"prompt" / "approve"）
}

// RuntimeConfig 声明 VerdorDaemon 如何拉起或绑定插件后端运行时。
type RuntimeConfig struct {
	Kind            string `json:"kind"`                      // 运行时类型：须为 "grpc"、"wasm"、"mcp" 或 "assets"
	Entrypoint      string `json:"entrypoint,omitempty"`      // grpc 或 wasm 模式下的安全相对入口路径
	McpServer       string `json:"mcpServer,omitempty"`       // mcp 模式下引用的 settings.json MCP 服务器名称
	KeepAlive       bool   `json:"keepAlive,omitempty"`       // 为 true 时豁免 gRPC 监督器的空闲超时回收
	MinHostProtocol uint32 `json:"minHostProtocol,omitempty"` // 插件要求的最低宿主插件协议版本号
}

// AbilitiesConfig 声明插件对外提供（Provides）与向宿主申请（Uses）的开放能力标识符集合。
type AbilitiesConfig struct {
	Provides []string `json:"provides,omitempty"` // 插件向宿主与客户端提供的能力列表
	Uses     []string `json:"uses,omitempty"`     // 插件向宿主回调代理申请使用的能力列表
}

// LinkRuleConfig 声明参与 link.card@v1 链接卡片解析与直开插件视图的 URL 匹配规则。
type LinkRuleConfig struct {
	ID                 string   `json:"id"`                           // 链接规则标识符
	Patterns           []string `json:"patterns"`                     // 支持 {var} 占位符与末尾通配符 * 的 URL 模式列表
	Icon               string   `json:"icon,omitempty"`               // 可选的规则展示图标名称
	OpenViewIDTemplate string   `json:"openViewIdTemplate,omitempty"` // 可选：点击链接直开插件内部目标视图的 ID 插值模板（design/0078 v2）
	OpenSheet          bool     `json:"openSheet,omitempty"`          // 为 true 时点击链接直接展开右侧 Sheet 而不打开浏览器
}

// RightSideSheetConfig 配置右侧栏可扩展 Sheet 面板的行为策略与默认宽度。
type RightSideSheetConfig struct {
	Enabled           bool    `json:"enabled"`                     // 是否启用右侧可展开 Sheet 面板
	Policy            string  `json:"policy,omitempty"`            // 展开策略："locked-compact"、"sheet-on-select" 或 "sheet-on-open"
	DefaultWidthRatio float64 `json:"defaultWidthRatio,omitempty"` // 默认视口宽度占比，将被裁剪至 [0.45, 0.80]
}

// ManifestRegisteredView 声明插件在右侧栏静态注册的单个视图蓝图与乐观展开模板（design/0078 v2）。
type ManifestRegisteredView struct {
	ViewID                     string `json:"viewId"`                               // 视图唯一标识或通配模式（如 "main"、"pr-*"）
	Slot                       string `json:"slot,omitempty"`                       // 承载槽位："compact" 或 "sheet"（空时默认 "compact"）
	Title                      string `json:"title,omitempty"`                      // 可选静态视图标题
	SkeletonKind               string `json:"skeletonKind,omitempty"`               // 骨架屏形态（如 "compact_list"、"code_review"、"document"、"auth"）
	StaleAfterMs               uint32 `json:"staleAfterMs,omitempty"`               // 客户端 SWR 建议缓存复用窗口（毫秒）
	OptimisticTitleTemplate    string `json:"optimisticTitleTemplate,omitempty"`    // 0ms 乐观展开标题插值模板（<= 256 字节）
	OptimisticSubtitleTemplate string `json:"optimisticSubtitleTemplate,omitempty"` // 0ms 乐观展开副标题插值模板（<= 256 字节）
}

// RightSideConfig 声明右侧栏页签注册属性、UI 渲染模式、视图蓝图与降级文案。
type RightSideConfig struct {
	Register       bool                     `json:"register"`                 // 是否向客户端注册右侧栏入口
	Title          string                   `json:"title,omitempty"`          // 右侧栏页签显示标题
	Icon           string                   `json:"icon,omitempty"`           // 页签图标标识
	UIMode         string                   `json:"uiMode,omitempty"`         // UI 渲染模式："declarative" 或 "html"
	Entry          string                   `json:"entry,omitempty"`          // html 模式下的入口页面相对路径
	ChromeMode     string                   `json:"chromeMode,omitempty"`     // 壳体工艺模式："default" 或 "edge"（空串默认 "default"，design/0078 v2）
	KeepAlive      bool                     `json:"keepAlive,omitempty"`      // 为 true 时切离标签纳入客户端轻量保活池（design/0078 v2）
	Sheet          *RightSideSheetConfig    `json:"sheet,omitempty"`          // 可选的右侧 Sheet 展开配置
	Views          []ManifestRegisteredView `json:"views,omitempty"`          // 握手期下发的静态视图蓝图列表（上限 16 项，design/0078 v2）
	MobileFallback string                   `json:"mobileFallback,omitempty"` // 移动端不可渲染时的回退提示
	TuiFallback    string                   `json:"tuiFallback,omitempty"`    // TUI 环境不可渲染时的回退提示
}

// ToolConfig 声明由插件暴露给 AI 模型调用的单个静态工具契约。
type ToolConfig struct {
	Name             string          `json:"name"`                       // 工具原始名称（需匹配 ^[a-z][a-z0-9_-]{0,63}$）
	Description      string          `json:"description"`                // 面向模型理解的工具用途描述
	RequiresApproval bool            `json:"requiresApproval,omitempty"` // 标识模型调用前是否必须触发 HITL 审批
	InputSchema      json.RawMessage `json:"inputSchema,omitempty"`      // 工具输入参数的 JSON Schema 原文
}

// ==============================
// 导出清单校验、哈希锁定与路径匹配入口
// ==============================

// IsReservedPluginID 报告 id 是否使用了仅限官方内置通道使用的保留前缀。
func IsReservedPluginID(id string) bool {
	lower := strings.ToLower(strings.TrimSpace(id))
	for _, prefix := range reservedPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

// IsReservedArtifactTypeName 报告 typeName 是否命中内核内置产物类型（document / web）或官方保留前缀。
func IsReservedArtifactTypeName(typeName string) bool {
	lower := strings.ToLower(strings.TrimSpace(typeName))
	if lower == "document" || lower == "web" {
		return true
	}
	return IsReservedPluginID(lower)
}

// ClampSheetWidthRatio 将请求的右侧 Sheet 宽度比例限制在 [0.45, 0.80] 之间；
// 非正数、NaN 或无穷大统一回退至 [DefaultSheetWidthRatio]（0.75）。
func ClampSheetWidthRatio(ratio float64) float64 {
	if ratio <= 0 || math.IsNaN(ratio) || math.IsInf(ratio, 0) {
		return DefaultSheetWidthRatio
	}
	if ratio < MinSheetWidthRatio {
		return MinSheetWidthRatio
	}
	if ratio > MaxSheetWidthRatio {
		return MaxSheetWidthRatio
	}
	return ratio
}

// EffectiveSheetConfig 返回规范化后的 Sheet 启用状态、策略与限幅后的宽度占比。
//
// 当未提供 ui.right_side@v1 能力、未注册右侧栏或策略未显式设为 sheet-on-select / sheet-on-open 时，
// 统一降级返回 (false, "locked-compact", DefaultSheetWidthRatio)。
func (m *Manifest) EffectiveSheetConfig() (enabled bool, policy string, ratio float64) {
	if m == nil || m.RightSide == nil || !m.HasProvidedAbility(pluginsdk.AbilityUIRightSide) || !m.RightSide.Register {
		return false, "locked-compact", DefaultSheetWidthRatio
	}
	if m.RightSide.Sheet == nil || !m.RightSide.Sheet.Enabled {
		return false, "locked-compact", DefaultSheetWidthRatio
	}
	policy = strings.TrimSpace(m.RightSide.Sheet.Policy)
	switch policy {
	case "sheet-on-select", "sheet-on-open":
	default:
		return false, "locked-compact", DefaultSheetWidthRatio
	}
	return true, policy, ClampSheetWidthRatio(m.RightSide.Sheet.DefaultWidthRatio)
}

// EffectiveSkillDirs 返回规范化且去重后的插件 Skill 相对扫描目录列表；未声明时默认返回 `["skills"]`。
func (m *Manifest) EffectiveSkillDirs() []string {
	if m == nil || len(m.SkillDirs) == 0 {
		return []string{"skills"}
	}
	seen := make(map[string]struct{}, len(m.SkillDirs))
	out := make([]string, 0, len(m.SkillDirs))
	for _, raw := range m.SkillDirs {
		cleaned := filepath.ToSlash(filepath.Clean(strings.TrimSpace(raw)))
		if cleaned == "" || cleaned == "." || filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "..") {
			continue
		}
		if _, exists := seen[cleaned]; exists {
			continue
		}
		seen[cleaned] = struct{}{}
		out = append(out, cleaned)
	}
	if len(out) == 0 {
		return []string{"skills"}
	}
	return out
}

// HasProvidedAbility 检查 ability 是否在 manifest.abilities.provides 中声明。
func (m *Manifest) HasProvidedAbility(ability string) bool {
	return m != nil && slices.Contains(m.Abilities.Provides, ability)
}

// HasUsedAbility 检查 ability 是否在 manifest.abilities.uses 中声明。
func (m *Manifest) HasUsedAbility(ability string) bool {
	return m != nil && slices.Contains(m.Abilities.Uses, ability)
}

// HasPermission 检查 perm 是否已在 manifest.permissions 中静态声明。
func (m *Manifest) HasPermission(perm string) bool {
	return m != nil && slices.Contains(m.Permissions, perm)
}

// DeclaredSecretKeys 从 manifest.permissions 中提取全部已声明的 `secret:<key>` 键名（去重保序）。
func (m *Manifest) DeclaredSecretKeys() []string {
	if m == nil || len(m.Permissions) == 0 {
		return nil
	}
	const prefix = "secret:"
	out := make([]string, 0)
	for _, perm := range m.Permissions {
		trimmed := strings.TrimSpace(perm)
		if !strings.HasPrefix(trimmed, prefix) {
			continue
		}
		key := strings.TrimSpace(strings.TrimPrefix(trimmed, prefix))
		if key == "" || slices.Contains(out, key) {
			continue
		}
		out = append(out, key)
	}
	return out
}

// ComputeBuiltinManifestHash 基于内置插件嵌入的 manifest.json 原始字节与版本号计算稳定 SHA-256 哈希。
func ComputeBuiltinManifestHash(manifestRaw []byte, version string) string {
	if len(manifestRaw) == 0 {
		return "builtin:" + strings.TrimSpace(version)
	}
	h := sha256.New()
	h.Write(manifestRaw)
	h.Write([]byte{0})
	h.Write([]byte(strings.TrimSpace(version)))
	return hex.EncodeToString(h.Sum(nil))
}

// LoadManifest 读取、解析、校验并计算 pluginDir 下 manifest.json 的防篡改摘要哈希。
//
// 严格禁止 manifest.json 为符号链接或非常规文件；allowReserved 为 true 时允许官方内置前缀。
func LoadManifest(pluginDir string, allowReserved bool) (*Manifest, string, error) {
	manifestPath := filepath.Join(pluginDir, "manifest.json")
	regular, err := utility.IsRegularFileNoSymlink(manifestPath)
	if err != nil {
		return nil, "", fmt.Errorf("stat manifest.json: %w", err)
	}
	if !regular {
		return nil, "", errors.New("manifest.json must be a regular file (symlinks forbidden)")
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, "", fmt.Errorf("read manifest.json: %w", err)
	}

	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, "", fmt.Errorf("parse manifest.json: %w", err)
	}
	if err := ValidateManifest(&m, allowReserved); err != nil {
		return nil, "", err
	}
	hash, err := ComputeManifestHash(pluginDir, raw, m.Runtime.Kind, m.Runtime.Entrypoint)
	if err != nil {
		return nil, "", err
	}
	return &m, hash, nil
}

// ValidateManifest 对 m 执行 spec/0005 与 design/0014 规定的结构、协议版本及安全不变量校验，
// 并就地补全缺失的默认 DisplayName、Version 与限幅后的 Sheet 宽度比例。
func ValidateManifest(m *Manifest, allowReserved bool) error {
	if m == nil {
		return errors.New("manifest is nil")
	}
	if m.SchemaVersion != 1 {
		return fmt.Errorf("unsupported manifest schemaVersion %d (expected 1)", m.SchemaVersion)
	}
	if !pluginIDRegex.MatchString(m.ID) {
		return fmt.Errorf("invalid plugin id %q (must match %s)", m.ID, pluginIDRegex.String())
	}
	if !allowReserved && IsReservedPluginID(m.ID) {
		return fmt.Errorf("plugin id %q uses a reserved official prefix", m.ID)
	}
	if strings.TrimSpace(m.DisplayName) == "" {
		m.DisplayName = m.ID
	}
	if strings.TrimSpace(m.Version) == "" {
		m.Version = "0.1.0"
	}

	switch m.Runtime.Kind {
	case "grpc", "wasm":
		if strings.TrimSpace(m.Runtime.Entrypoint) == "" {
			return fmt.Errorf("runtime.entrypoint is required for runtime.kind=%q", m.Runtime.Kind)
		}
		if filepath.IsAbs(m.Runtime.Entrypoint) || strings.Contains(filepath.ToSlash(m.Runtime.Entrypoint), "..") {
			return fmt.Errorf("runtime.entrypoint %q must be a safe relative path", m.Runtime.Entrypoint)
		}
	case "mcp":
		if strings.TrimSpace(m.Runtime.McpServer) == "" {
			return errors.New("runtime.mcpServer is required for runtime.kind=\"mcp\"")
		}
	case "assets":
		// 纯静态 Skill / 提示词资产包（可选附带内联 mcpServers），无需 entrypoint 或 settings.json 单一绑定。
	case "builtin":
		if !allowReserved {
			return errors.New("runtime.kind=\"builtin\" is reserved for official built-in plugins")
		}
	default:
		return fmt.Errorf("unsupported runtime.kind %q (expected grpc, wasm, mcp, assets, or builtin)", m.Runtime.Kind)
	}

	if m.Builtin != nil {
		if !allowReserved || m.Runtime.Kind != "builtin" {
			return errors.New("builtin manifest block is reserved exclusively for official built-in plugins with runtime.kind=\"builtin\"")
		}
		stage := strings.ToLower(strings.TrimSpace(m.Builtin.Stage))
		switch stage {
		case "", BuiltinStageStable:
			m.Builtin.Stage = BuiltinStageStable
		case BuiltinStageBeta:
			m.Builtin.Stage = BuiltinStageBeta
		default:
			return fmt.Errorf("invalid builtin.stage %q (expected stable or beta)", m.Builtin.Stage)
		}
	}

	if icon := strings.TrimSpace(m.Icon); icon != "" {
		if filepath.IsAbs(icon) || strings.Contains(filepath.ToSlash(icon), "..") {
			return fmt.Errorf("icon %q must be a safe relative path", m.Icon)
		}
	}
	for _, sd := range m.SkillDirs {
		trimmed := strings.TrimSpace(sd)
		if trimmed == "" || filepath.IsAbs(trimmed) || strings.Contains(filepath.ToSlash(trimmed), "..") {
			return fmt.Errorf("skillDirs entry %q must be a safe relative path", sd)
		}
	}
	seenMcpIDs := make(map[string]struct{}, len(m.McpServers))
	for _, srv := range m.McpServers {
		id := strings.TrimSpace(srv.ID)
		if !toolNameRegex.MatchString(id) || strings.Contains(id, "__") {
			return fmt.Errorf("invalid plugin mcpServer id %q (must match tool identifier without '__')", srv.ID)
		}
		if _, dup := seenMcpIDs[id]; dup {
			return fmt.Errorf("duplicate plugin mcpServer id %q", id)
		}
		seenMcpIDs[id] = struct{}{}
		transport := strings.ToLower(strings.TrimSpace(srv.Transport))
		switch transport {
		case "stdio":
			if strings.TrimSpace(srv.Command) == "" {
				return fmt.Errorf("mcpServer %q with transport=stdio requires command", id)
			}
			if cwd := strings.TrimSpace(srv.Cwd); cwd != "" && !filepath.IsAbs(cwd) && strings.Contains(filepath.ToSlash(cwd), "..") {
				return fmt.Errorf("mcpServer %q cwd %q must not escape plugin directory", id, srv.Cwd)
			}
		case "http", "sse":
			if strings.TrimSpace(srv.URL) == "" {
				return fmt.Errorf("mcpServer %q with transport=%s requires url", id, transport)
			}
		default:
			return fmt.Errorf("mcpServer %q has unsupported transport %q", id, srv.Transport)
		}
	}

	if m.Runtime.MinHostProtocol > pluginsdk.ProtocolVersion {
		return fmt.Errorf("plugin requires host protocol %d > supported %d; please upgrade VerdorDaemon",
			m.Runtime.MinHostProtocol, pluginsdk.ProtocolVersion)
	}

	for _, ab := range m.Abilities.Provides {
		if !abilityRegex.MatchString(ab) {
			return fmt.Errorf("invalid provides ability %q", ab)
		}
		if dir, known := KnownOpenAbilities[ab]; known && dir != "provides" {
			return fmt.Errorf("ability %q must be declared under abilities.uses, not provides", ab)
		}
	}
	for _, ab := range m.Abilities.Uses {
		if !abilityRegex.MatchString(ab) {
			return fmt.Errorf("invalid uses ability %q", ab)
		}
		if dir, known := KnownOpenAbilities[ab]; known && dir != "uses" {
			return fmt.Errorf("ability %q must be declared under abilities.provides, not uses", ab)
		}
	}

	// spec/0005 §4.3：严禁 mcp / assets 运行时声明 artifact.type@v1 或 host.artifact@v1。
	if m.Runtime.Kind == "mcp" || m.Runtime.Kind == "assets" {
		if m.HasProvidedAbility(pluginsdk.AbilityArtifactType) {
			return fmt.Errorf("ability %q is forbidden for runtime.kind=%q (only grpc, wasm, or builtin allowed)", pluginsdk.AbilityArtifactType, m.Runtime.Kind)
		}
		if m.HasUsedAbility(pluginsdk.AbilityHostArtifact) {
			return fmt.Errorf("ability %q is forbidden for runtime.kind=%q (only grpc, wasm, or builtin allowed)", pluginsdk.AbilityHostArtifact, m.Runtime.Kind)
		}
	}

	if m.HasProvidedAbility(pluginsdk.AbilityArtifactType) && len(m.ArtifactTypes) == 0 {
		return fmt.Errorf("ability %q requires at least one entry in artifactTypes", pluginsdk.AbilityArtifactType)
	}
	seenArtifactTypes := make(map[string]struct{}, len(m.ArtifactTypes))
	for i := range m.ArtifactTypes {
		at := &m.ArtifactTypes[i]
		typeName := strings.TrimSpace(at.TypeName)
		if !artifactTypeNameRegex.MatchString(typeName) {
			return fmt.Errorf("invalid artifactTypes[%d].typeName %q (must match %s)", i, at.TypeName, artifactTypeNameRegex.String())
		}
		if IsReservedArtifactTypeName(typeName) {
			return fmt.Errorf("artifactTypes[%d].typeName %q is reserved (cannot override built-in document/web or use reserved prefix)", i, typeName)
		}
		if _, dup := seenArtifactTypes[typeName]; dup {
			return fmt.Errorf("duplicate artifactTypes typeName %q", typeName)
		}
		seenArtifactTypes[typeName] = struct{}{}
		at.TypeName = typeName
		if strings.TrimSpace(at.DisplayName) == "" {
			at.DisplayName = typeName
		}
		if at.FormatVersion == 0 {
			at.FormatVersion = 1
		}
		if entry := strings.TrimSpace(at.EntryFile); entry != "" {
			if filepath.IsAbs(entry) || strings.HasPrefix(entry, "/") || strings.Contains(entry, `\`) || strings.ContainsRune(entry, '\x00') || strings.Contains(filepath.ToSlash(entry), "..") {
				return fmt.Errorf("artifactTypes[%d].entryFile %q must be a safe relative path", i, at.EntryFile)
			}
			if strings.HasPrefix(strings.ToLower(strings.TrimPrefix(filepath.ToSlash(entry), "./")), "_verdor") {
				return fmt.Errorf("artifactTypes[%d].entryFile %q uses reserved _verdor prefix", i, at.EntryFile)
			}
		}
		if at.Viewer != nil {
			kind := strings.ToLower(strings.TrimSpace(at.Viewer.Kind))
			switch kind {
			case "", "sdui", "iframe", "fallback":
				at.Viewer.Kind = kind
			default:
				return fmt.Errorf("artifactTypes[%d].viewer.kind %q must be sdui, iframe, or fallback", i, at.Viewer.Kind)
			}
		}
		seenRefs := make(map[string]struct{}, len(at.References))
		for j := range at.References {
			ref := &at.References[j]
			rName := strings.TrimSpace(ref.Name)
			if rName == "" {
				return fmt.Errorf("artifactTypes[%d].references[%d].name is required", i, j)
			}
			if _, dup := seenRefs[rName]; dup {
				return fmt.Errorf("duplicate reference name %q in artifactTypes[%d]", rName, i)
			}
			seenRefs[rName] = struct{}{}
			ref.Name = rName
			if strings.TrimSpace(ref.Title) == "" {
				ref.Title = rName
			}
			if rPath := strings.TrimSpace(ref.Path); rPath != "" {
				if filepath.IsAbs(rPath) || strings.HasPrefix(rPath, "/") || strings.Contains(rPath, `\`) || strings.ContainsRune(rPath, '\x00') || strings.Contains(filepath.ToSlash(rPath), "..") {
					return fmt.Errorf("artifactTypes[%d].references[%d].path %q must be a safe relative path", i, j, ref.Path)
				}
			}
		}
	}

	for _, perm := range m.Permissions {
		trimmed := strings.TrimSpace(perm)
		if trimmed == "" {
			return errors.New("manifest permissions must not contain empty entries")
		}
		lowerPerm := strings.ToLower(trimmed)
		if strings.EqualFold(trimmed, "events:*") || (strings.HasPrefix(lowerPerm, "events:") && strings.Contains(trimmed, "*")) {
			return fmt.Errorf("wildcard event permission %q is forbidden; declare explicit event domains", perm)
		}
		if strings.HasPrefix(lowerPerm, "artifact:") {
			if _, ok := AllowedArtifactPermissions[trimmed]; !ok {
				return fmt.Errorf("unsupported artifact permission %q (allowed: artifact:read, artifact:write, artifact:comment)", perm)
			}
		}
	}

	for i := range m.Links {
		lr := &m.Links[i]
		lr.OpenViewIDTemplate = strings.TrimSpace(lr.OpenViewIDTemplate)
		if len(lr.OpenViewIDTemplate) > MaxOptimisticTemplateBytes {
			return fmt.Errorf("links[%d].openViewIdTemplate exceeds %d bytes", i, MaxOptimisticTemplateBytes)
		}
	}

	if m.RightSide != nil {
		if m.RightSide.UIMode != "" && m.RightSide.UIMode != "declarative" && m.RightSide.UIMode != "html" {
			return fmt.Errorf("invalid rightSide.uiMode %q", m.RightSide.UIMode)
		}
		chromeMode := strings.ToLower(strings.TrimSpace(m.RightSide.ChromeMode))
		switch chromeMode {
		case "", "default":
			m.RightSide.ChromeMode = "default"
		case "edge":
			m.RightSide.ChromeMode = "edge"
		default:
			return fmt.Errorf("invalid rightSide.chromeMode %q (expected default or edge)", m.RightSide.ChromeMode)
		}
		if len(m.RightSide.Views) > MaxRegisteredViews {
			return fmt.Errorf("rightSide.views has %d entries (max %d)", len(m.RightSide.Views), MaxRegisteredViews)
		}
		for i := range m.RightSide.Views {
			v := &m.RightSide.Views[i]
			v.ViewID = strings.TrimSpace(v.ViewID)
			if v.ViewID == "" {
				return fmt.Errorf("rightSide.views[%d].viewId is required", i)
			}
			slot := strings.ToLower(strings.TrimSpace(v.Slot))
			switch slot {
			case "", "compact":
				v.Slot = "compact"
			case "sheet":
				v.Slot = "sheet"
			default:
				return fmt.Errorf("invalid rightSide.views[%d].slot %q (expected compact or sheet)", i, v.Slot)
			}
			v.Title = strings.TrimSpace(v.Title)
			v.SkeletonKind = strings.ToLower(strings.TrimSpace(v.SkeletonKind))
			if len(v.OptimisticTitleTemplate) > MaxOptimisticTemplateBytes {
				return fmt.Errorf("rightSide.views[%d].optimisticTitleTemplate exceeds %d bytes", i, MaxOptimisticTemplateBytes)
			}
			if len(v.OptimisticSubtitleTemplate) > MaxOptimisticTemplateBytes {
				return fmt.Errorf("rightSide.views[%d].optimisticSubtitleTemplate exceeds %d bytes", i, MaxOptimisticTemplateBytes)
			}
		}
		if m.RightSide.Sheet != nil {
			if p := strings.TrimSpace(m.RightSide.Sheet.Policy); p != "" && p != "locked-compact" && p != "sheet-on-select" && p != "sheet-on-open" {
				return fmt.Errorf("invalid rightSide.sheet.policy %q", p)
			}
			m.RightSide.Sheet.DefaultWidthRatio = ClampSheetWidthRatio(m.RightSide.Sheet.DefaultWidthRatio)
		}
	}

	for _, tool := range m.Tools {
		if !toolNameRegex.MatchString(tool.Name) {
			return fmt.Errorf("invalid tool name %q", tool.Name)
		}
	}
	return nil
}

// ComputeManifestHash 计算 `sha256(manifest.json || 0x00 || entrypoint 字节流)` 摘要，
// 确保工作区插件的清单或入口文件任意字节发生修改时自动令既有信任失效。
func ComputeManifestHash(pluginDir string, manifestBytes []byte, runtimeKind, entrypointRel string) (string, error) {
	return computeManifestHashForOS(runtime.GOOS, pluginDir, manifestBytes, runtimeKind, entrypointRel)
}

func computeManifestHashForOS(goos, pluginDir string, manifestBytes []byte, runtimeKind, entrypointRel string) (string, error) {
	h := sha256.New()
	h.Write(manifestBytes)
	h.Write([]byte{0})

	if runtimeKind == "grpc" || runtimeKind == "wasm" {
		absEntry, err := resolveEntrypointForOS(goos, runtimeKind, pluginDir, entrypointRel)
		if err != nil {
			return "", err
		}
		data, err := os.ReadFile(absEntry)
		if err != nil {
			return "", fmt.Errorf("read entrypoint %q: %w", entrypointRel, err)
		}
		h.Write(data)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// resolveEntrypointForOS 在 pluginDir 内安全解析并校验 grpc/wasm 插件入口常规文件（拒绝逃逸与软链）。
// 当 goos == "windows" 且 runtimeKind == "grpc" 时，若清单声明的无后缀入口不存在，安全回退探测同目录 `.exe` 常规文件。
func resolveEntrypointForOS(goos, runtimeKind, pluginDir, entrypointRel string) (string, error) {
	cleaned := filepath.Clean(entrypointRel)
	if filepath.IsAbs(cleaned) || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("entrypoint %q must stay within plugin directory", entrypointRel)
	}
	absEntry := filepath.Join(pluginDir, cleaned)
	rel, err := filepath.Rel(pluginDir, absEntry)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("entrypoint %q escapes plugin directory", entrypointRel)
	}

	info, err := os.Lstat(absEntry)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && goos == "windows" && runtimeKind == "grpc" && !strings.HasSuffix(strings.ToLower(absEntry), ".exe") {
			exeCand := absEntry + ".exe"
			relExe, relErr := filepath.Rel(pluginDir, exeCand)
			if relErr == nil && relExe != ".." && !strings.HasPrefix(relExe, ".."+string(filepath.Separator)) {
				if exeInfo, exeErr := os.Lstat(exeCand); exeErr == nil {
					if regular, regErr := utility.IsRegularFileNoSymlink(exeCand); regErr != nil || !regular || exeInfo.Mode()&os.ModeSymlink != 0 || !exeInfo.Mode().IsRegular() {
						return "", fmt.Errorf("entrypoint %q must be a regular file", entrypointRel)
					}
					return exeCand, nil
				}
			}
		}
		return "", fmt.Errorf("stat entrypoint %q: %w", entrypointRel, err)
	}
	if regular, regErr := utility.IsRegularFileNoSymlink(absEntry); regErr != nil || !regular || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return "", fmt.Errorf("entrypoint %q must be a regular file", entrypointRel)
	}
	return absEntry, nil
}

// ResolveEntrypointPath 安全解析位于 pluginDir 内部的可执行、WASM 或子目录相对路径，拒绝目录逃逸；
// 在 Windows 上若目标无后缀路径不存在但同目录存在 `.exe` 常规非软链文件，则自动兼容回退至 `.exe`。
func ResolveEntrypointPath(pluginDir, entrypointRel string) (string, error) {
	cleaned := filepath.Clean(entrypointRel)
	if filepath.IsAbs(cleaned) || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("entrypoint %q must stay within plugin directory", entrypointRel)
	}
	abs := filepath.Join(pluginDir, cleaned)
	rel, err := filepath.Rel(pluginDir, abs)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("entrypoint %q escapes plugin directory", entrypointRel)
	}
	if runtime.GOOS == "windows" && !strings.HasSuffix(strings.ToLower(abs), ".exe") {
		if _, err := os.Lstat(abs); errors.Is(err, os.ErrNotExist) {
			exeCand := abs + ".exe"
			if regular, rErr := utility.IsRegularFileNoSymlink(exeCand); rErr == nil && regular {
				return exeCand, nil
			}
		}
	}
	return abs, nil
}

// QualifiedToolName 返回提供给 AgentHarness 的规范化插件工具限定名称：`plugin__<id>__<tool>`。
func QualifiedToolName(pluginID, toolName string) string {
	return fmt.Sprintf("plugin__%s__%s", pluginID, toolName)
}

// ParseQualifiedToolName 将 `plugin__<id>__<tool>` 拆分还原为 (pluginID, toolName, ok)。
func ParseQualifiedToolName(qualified string) (pluginID, toolName string, ok bool) {
	if !strings.HasPrefix(qualified, "plugin__") {
		return "", "", false
	}
	rest := strings.TrimPrefix(qualified, "plugin__")
	idx := strings.Index(rest, "__")
	if idx <= 0 || idx+2 >= len(rest) {
		return "", "", false
	}
	return rest[:idx], rest[idx+2:], true
}

// MatchURLPattern 判断 rawURL 是否匹配声明式模式（如 `"https://linear.app/{workspace}/issue/{issueId}"`
// 或 `"https://example.com/items/*"`）。
//
// 协议与主机名按大小写不敏感匹配；路径逐段比对，`{name}` 匹配任意非空单段，尾段 `*` 匹配后续任意路径前缀。
func MatchURLPattern(pattern, rawURL string) bool {
	p := strings.TrimSpace(pattern)
	u := strings.TrimSpace(rawURL)
	if p == "" || u == "" {
		return false
	}
	pu, err1 := url.Parse(p)
	tu, err2 := url.Parse(u)
	if err1 != nil || err2 != nil {
		return false
	}
	if !strings.EqualFold(pu.Scheme, tu.Scheme) {
		return false
	}
	if !strings.EqualFold(pu.Host, tu.Host) {
		return false
	}
	pSegs := splitPathSegments(pu.Path)
	tSegs := splitPathSegments(tu.Path)
	for i, seg := range pSegs {
		if seg == "*" {
			return true
		}
		if i >= len(tSegs) {
			return false
		}
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") && len(seg) > 2 {
			if tSegs[i] == "" {
				return false
			}
			continue
		}
		if seg != tSegs[i] {
			return false
		}
	}
	return len(pSegs) == len(tSegs)
}

// ==============================
// 私有正则校验规则与路径分段辅助
// ==============================

var (
	pluginIDRegex         = regexp.MustCompile(`^[a-z][a-z0-9-]{1,47}$`)                          // 合法插件 ID 格式正则
	abilityRegex          = regexp.MustCompile(`^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*@v[1-9][0-9]*$`) // 开放能力标识符格式正则
	toolNameRegex         = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)                         // 插件工具名称格式正则
	artifactTypeNameRegex = regexp.MustCompile(`^[a-z][a-z0-9_-]{1,47}$`)                         // 自定义产物类型标识格式正则
	reservedPrefixes      = []string{"verdor-", "core-", "builtin-", "system-"}                   // 仅允许内置插件通道使用的保留前缀
)

func splitPathSegments(p string) []string {
	trimmed := strings.Trim(p, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}
