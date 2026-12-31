package plugin

import (
	"bytes"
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
	"unicode"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出插件安全阈值与开放能力目录
// ==============================

// 插件界面面板比例限制、独立窗口尺寸护栏与静态资源、TUI 帧尺寸上限常量。
const (
	MinSheetWidthRatio           = 0.45             // 插件右侧 Sheet 面板允许的最小宽度占比下限
	MaxSheetWidthRatio           = 0.80             // 插件右侧 Sheet 面板允许的最大宽度占比上限
	DefaultSheetWidthRatio       = 0.75             // 未指定或非法比例时使用的默认右侧 Sheet 宽度占比（3/4 视口）
	MaxPluginAssetBytes          = 5 * 1024 * 1024  // 通过 ReadPluginAsset 提供单次静态资源读取的单文件上限（5 MiB）
	MaxPluginAssetChunkFileBytes = 64 * 1024 * 1024 // 通过 ReadPluginAssetChunk 提供大体积静态资源分片读取的单文件硬上限（64 MiB，design/0091）
	MaxPluginAssetChunkBytes     = 1024 * 1024      // ReadPluginAssetChunk 单片最大读取字节数（1 MiB，design/0091）
	MaxTuiFrameBytes             = 256 * 1024       // 单次 RenderTui 帧允许的最大 ANSI/UTF-8 字节长度（256 KiB）
	MaxRegisteredViews           = 16               // 单个插件 rightSide.views 允许静态声明的最大视图蓝图数量（design/0078 v2）
	MaxOptimisticTemplateBytes   = 256              // 乐观展开标题/副标题及链接视图模板允许的最大 UTF-8 字节数（design/0078 v2）
	MaxPluginWindowBlueprints    = 8                // 单个插件 manifest.windows 允许静态声明的最大独立窗口蓝图数量（design/0091）

	MaxActivationGitHostKinds    = 8   // rightSide.activation 单子句允许声明的最大 Git 宿主类型数（design/0102）
	MaxActivationWorkspaceFiles  = 16  // rightSide.activation 单子句允许声明的最大工作区探测文件路径数（design/0102）
	MaxActivationFilePathBytes   = 128 // rightSide.activation 单条工作区探测文件路径的最大 UTF-8 字节数（design/0102）
	MaxActivationSettings        = 8   // rightSide.activation 单子句允许声明的最大私有设置键数（design/0102）
	MaxActivationSecrets         = 8   // rightSide.activation 单子句允许声明的最大凭据键数（design/0102）
	MaxActivationAnyOfClauses    = 8   // rightSide.activation.anyOf 允许声明的最大分支数量（禁止嵌套，design/0102）
	MaxActivationInactiveHintLen = 120 // rightSide.activation.inactiveHint 允许的最大 Unicode 字符数（design/0102）

	MinPanelWindowWidth        uint32 = 280 // panel 独立面板允许的最小逻辑宽度（CSS px）
	MinPanelWindowHeight       uint32 = 240 // panel 独立面板允许的最小逻辑高度（CSS px）
	DefaultPanelWindowWidth    uint32 = 520 // panel 独立面板缺省逻辑宽度（CSS px）
	DefaultPanelWindowHeight   uint32 = 640 // panel 独立面板缺省逻辑高度（CSS px）
	MinOverlayWindowSize       uint32 = 48  // overlay 透明悬浮窗允许的最小边长（CSS px）
	MaxOverlayWindowSize       uint32 = 420 // overlay 透明悬浮窗允许的最大边长（CSS px）
	DefaultOverlayWindowWidth  uint32 = 120 // overlay 透明悬浮窗缺省逻辑宽度（CSS px）
	DefaultOverlayWindowHeight uint32 = 130 // overlay 透明悬浮窗缺省逻辑高度（CSS px）
	MinWindowPopoverWidth      uint32 = 160 // overlay 附属无头弹出卡允许的最小宽度（CSS px）
	MaxWindowPopoverWidth      uint32 = 320 // overlay 附属无头弹出卡允许的最大宽度（CSS px）
	DefaultWindowPopoverWidth  uint32 = 280 // overlay 附属无头弹出卡缺省宽度（CSS px）
	MinWindowPopoverHeight     uint32 = 80  // overlay 附属无头弹出卡允许的最小高度（CSS px）
	MaxWindowPopoverHeight     uint32 = 240 // overlay 附属无头弹出卡允许的最大高度（CSS px）
	DefaultWindowPopoverHeight uint32 = 160 // overlay 附属无头弹出卡缺省高度（CSS px）
)

// KnownOpenAbilities 枚举 spec/0005 登记的全部 28 项开放能力标识符（首批 11 项 + 第二批域级聚合 12 项 + 产物子系统 2 项 + 插件认证中心 1 项 + 独立窗口与自由悬浮表面 2 项）及其合法声明方向（provides 或 uses）。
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

	// 独立窗口与自由悬浮表面 2 项对称开放 Ability（spec/0005 §4.5 · design/0091）。
	pluginsdk.AbilityUIWindow:   "provides",
	pluginsdk.AbilityHostWindow: "uses",
}

// HostSupportedAbilities 列出当前 VerdorDaemon 版本支持并向插件握手返回的全部 28 项宿主能力清单。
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
	pluginsdk.AbilityUIWindow,
	pluginsdk.AbilityHostWindow,
}

// AllowedArtifactPermissions 枚举 host.artifact@v1 允许声明的细粒度产物权限白名单（spec/0005 §4.3 · design/0071）。
// 严禁通配符 artifact:* 以及任何不可逆硬抹除权限（如 artifact:erase）。
var AllowedArtifactPermissions = map[string]struct{}{
	"artifact:read":    {},
	"artifact:write":   {},
	"artifact:comment": {},
}

// AllowedWindowPermissions 枚举独立窗口与自由悬浮表面允许声明的 window:* 权限白名单（spec/0005 §4.5 · design/0091）。
// 其中 window:manage 与 window:pointer_vector 为 Default-Deny 敏感权限，window:wasm_eval 为非敏感沙箱标记。
var AllowedWindowPermissions = map[string]struct{}{
	"window:manage":         {},
	"window:pointer_vector": {},
	"window:wasm_eval":      {},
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

// IsSensitivePermission 报告 perm 是否属于 spec/0005 §6.1、design/0014 §7.1、design/0078 v2 与 design/0091 规定的敏感业务权限。
// 所有敏感权限（含 artifact:*、auth:account、git:history、ui:navigate、window:manage 与 window:pointer_vector）
// 对全局插件与工作区插件统一实行 Default-Deny，必须由用户显式授权；window:wasm_eval 为非敏感沙箱标记。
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
		p == "ui:navigate",
		p == "window:manage",
		p == "window:pointer_vector":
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
	Windows       []PluginWindowBlueprint `json:"windows,omitempty"`       // 可选的 ui.window@v1 独立窗口与自由悬浮挂件蓝图列表（上限 8 项，design/0091）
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
	DisplayName           string            `json:"displayName,omitempty"`           // 可选：本地化展示名
	Description           string            `json:"description,omitempty"`           // 可选：本地化功能简介
	RightSideTitle        string            `json:"rightSideTitle,omitempty"`        // 可选：本地化右侧栏页签标题
	RightSideInactiveHint string            `json:"rightSideInactiveHint,omitempty"` // 可选：本地化右侧栏不可激活说明文案（<= 120 Rune，design/0102）
	Tools                 map[string]string `json:"tools,omitempty"`                 // 可选：按工具名映射的本地化工具描述
	ToolTimelineTitles    map[string]string `json:"toolTimelineTitles,omitempty"`    // 可选：按工具名映射的本地化时间线预投影默认标题（design/0097）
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

// LocalizedRightSideInactiveHint 返回按 locale 投影后的右侧栏不可激活说明文案（未声明覆盖时回落 RightSide.Activation.InactiveHint，design/0102）。
func (m *Manifest) LocalizedRightSideInactiveHint(locale string) string {
	if m == nil {
		return ""
	}
	if entry, ok := m.lookupI18n(locale); ok && strings.TrimSpace(entry.RightSideInactiveHint) != "" {
		return strings.TrimSpace(entry.RightSideInactiveHint)
	}
	if m.RightSide != nil && m.RightSide.Activation != nil {
		return strings.TrimSpace(m.RightSide.Activation.InactiveHint)
	}
	return ""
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

// LocalizedToolTimelineTitle 返回按 locale 投影后的工具时间线预投影默认标题（未声明覆盖时回落 fallback，design/0097）。
func (m *Manifest) LocalizedToolTimelineTitle(locale, toolName, fallback string) string {
	if m == nil {
		return strings.TrimSpace(fallback)
	}
	if entry, ok := m.lookupI18n(locale); ok && len(entry.ToolTimelineTitles) > 0 {
		if title := strings.TrimSpace(entry.ToolTimelineTitles[toolName]); title != "" {
			return title
		}
	}
	return strings.TrimSpace(fallback)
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

// ActivationConditionClause 描述 rightSide.activation 的单个逻辑条件子句（用于顶层前提与 1 层 anyOf 分支，严禁二层嵌套，design/0102）。
type ActivationConditionClause struct {
	RequiresWorkspace bool     `json:"requiresWorkspace,omitempty"` // 是否要求已选择/挂载至少 1 个项目工作区
	RequiresGitRepo   bool     `json:"requiresGitRepo,omitempty"`   // 是否要求至少 1 个 Git 仓库（自动蕴含 requiresWorkspace）
	GitHostKinds      []string `json:"gitHostKinds,omitempty"`      // 命中的托管平台白名单：github/gitlab/gitea/bitbucket/local（自动蕴含 requiresGitRepo）
	AnyWorkspaceFiles []string `json:"anyWorkspaceFiles,omitempty"` // 任一挂载命中任一相对路径即满足（自动蕴含 requiresWorkspace）
	AllWorkspaceFiles []string `json:"allWorkspaceFiles,omitempty"` // 至少一个挂载同时命中全部相对路径即满足（自动蕴含 requiresWorkspace）
	RequiredSettings  []string `json:"requiredSettings,omitempty"`  // 插件私有设置键名列表（支持 {project_id} 占位符，JSON 语义判非空）
	RequiredSecrets   []string `json:"requiredSecrets,omitempty"`   // 须已在 permissions 声明 secret:<key> 的凭据键名列表（仅查存在性）

	hasNestedAnyOf bool // 反序列化探测到非法二层嵌套 anyOf 时置位，由 ValidateManifest 拒绝
}

// UnmarshalJSON 解析单个激活条件子句并标记非法嵌套的 anyOf 键，确保在 ValidateManifest 阶段稳定拦截。
func (c *ActivationConditionClause) UnmarshalJSON(data []byte) error {
	type alias ActivationConditionClause
	var aux struct {
		alias
		AnyOf json.RawMessage `json:"anyOf"`
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*c = ActivationConditionClause(aux.alias)
	trimmed := bytes.TrimSpace(aux.AnyOf)
	if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		c.hasNestedAnyOf = true
	}
	return nil
}

// RequiresDaemonEvaluation 报告该条件子句是否包含必须由 VerdorDaemon 核验的文件、设置或凭据规则。
func (c ActivationConditionClause) RequiresDaemonEvaluation() bool {
	return len(c.AnyWorkspaceFiles) > 0 ||
		len(c.AllWorkspaceFiles) > 0 ||
		len(c.RequiredSettings) > 0 ||
		len(c.RequiredSecrets) > 0
}

// SurfaceActivationConfig 声明插件自主定义的右侧栏页签上下文激活规则与可选动态逃生舱（design/0102）。
type SurfaceActivationConfig struct {
	Contexts             []string                    `json:"contexts,omitempty"`             // 生效上下文白名单："session" | "welcome"（缺省归一化为 ["session"]）
	AllowArchivedSession *bool                       `json:"allowArchivedSession,omitempty"` // 归档只读会话中是否允许激活（缺省 true）
	RequiresWorkspace    bool                        `json:"requiresWorkspace,omitempty"`    // 顶层公共前提：要求已选/挂载项目
	RequiresGitRepo      bool                        `json:"requiresGitRepo,omitempty"`      // 顶层公共前提：要求 Git 仓库
	GitHostKinds         []string                    `json:"gitHostKinds,omitempty"`         // 顶层公共前提：Git 托管平台白名单
	AnyWorkspaceFiles    []string                    `json:"anyWorkspaceFiles,omitempty"`    // 顶层公共前提：任一工作区文件命中
	AllWorkspaceFiles    []string                    `json:"allWorkspaceFiles,omitempty"`    // 顶层公共前提：全部工作区文件命中
	RequiredSettings     []string                    `json:"requiredSettings,omitempty"`     // 顶层公共前提：插件私有设置语义非空
	RequiredSecrets      []string                    `json:"requiredSecrets,omitempty"`      // 顶层公共前提：已声明凭据存在
	AnyOf                []ActivationConditionClause `json:"anyOf,omitempty"`                // 可选 1 层逻辑或分支列表（上限 8 条，禁止嵌套）
	DynamicCheck         bool                        `json:"dynamicCheck,omitempty"`         // 是否启用统一可选动态逃生舱 EvaluateActivation（仅 builtin/wasm/grpc 允许）
	InactiveHint         string                      `json:"inactiveHint,omitempty"`         // 不可激活时展示的默认本地化提示文案（<= 120 Unicode 字符）
	InactiveAction       string                      `json:"inactiveAction,omitempty"`       // 不可激活时的引导动作："" | "select_project" | "start_session" | "open_settings"
}

// EffectiveContexts 返回归一化后的允许上下文列表（缺省回落 ["session"]）。
func (a *SurfaceActivationConfig) EffectiveContexts() []string {
	if a == nil || len(a.Contexts) == 0 {
		return []string{"session"}
	}
	return append([]string(nil), a.Contexts...)
}

// EffectiveAllowArchivedSession 返回归一化后的归档只读会话允许标志（缺省 true）。
func (a *SurfaceActivationConfig) EffectiveAllowArchivedSession() bool {
	if a == nil || a.AllowArchivedSession == nil {
		return true
	}
	return *a.AllowArchivedSession
}

// TopClause 将顶层条件字段封装为统一的 [ActivationConditionClause]。
func (a *SurfaceActivationConfig) TopClause() ActivationConditionClause {
	if a == nil {
		return ActivationConditionClause{}
	}
	return ActivationConditionClause{
		RequiresWorkspace: a.RequiresWorkspace,
		RequiresGitRepo:   a.RequiresGitRepo,
		GitHostKinds:      a.GitHostKinds,
		AnyWorkspaceFiles: a.AnyWorkspaceFiles,
		AllWorkspaceFiles: a.AllWorkspaceFiles,
		RequiredSettings:  a.RequiredSettings,
		RequiredSecrets:   a.RequiredSecrets,
	}
}

// RequiresDaemonEvaluation 报告该激活规则是否需要由 VerdorDaemon 进行服务端静态文件/配置/凭据或动态回调评估。
func (a *SurfaceActivationConfig) RequiresDaemonEvaluation() bool {
	if a == nil {
		return false
	}
	if a.DynamicCheck || a.TopClause().RequiresDaemonEvaluation() {
		return true
	}
	for _, cl := range a.AnyOf {
		if cl.RequiresDaemonEvaluation() {
			return true
		}
	}
	return false
}

// UsesRequiredSettings 报告激活规则是否在顶层或任意 anyOf 分支中引用了插件私有设置。
func (a *SurfaceActivationConfig) UsesRequiredSettings() bool {
	if a == nil {
		return false
	}
	if len(a.RequiredSettings) > 0 {
		return true
	}
	for _, cl := range a.AnyOf {
		if len(cl.RequiredSettings) > 0 {
			return true
		}
	}
	return false
}

// UsesRequiredSecrets 报告激活规则是否在顶层或任意 anyOf 分支中引用了插件凭据。
func (a *SurfaceActivationConfig) UsesRequiredSecrets() bool {
	if a == nil {
		return false
	}
	if len(a.RequiredSecrets) > 0 {
		return true
	}
	for _, cl := range a.AnyOf {
		if len(cl.RequiredSecrets) > 0 {
			return true
		}
	}
	return false
}

// RightSideConfig 声明右侧栏页签注册属性、UI 渲染模式、视图蓝图、激活规则与降级文案。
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
	Activation     *SurfaceActivationConfig `json:"activation,omitempty"`     // 可选的右侧栏页签上下文激活规则（design/0102）
	MobileFallback string                   `json:"mobileFallback,omitempty"` // 移动端不可渲染时的回退提示
	TuiFallback    string                   `json:"tuiFallback,omitempty"`    // TUI 环境不可渲染时的回退提示
}

// WindowPopoverConfig 声明 overlay 形态关联的宿主独立无头弹出卡约束（design/0091）。
type WindowPopoverConfig struct {
	Enabled   bool   `json:"enabled"`             // 是否允许呼出附属无头 SDUI 弹出卡
	ViewID    string `json:"viewId,omitempty"`    // declarative 模式下点击默认请求的弹出卡 view_id
	MaxWidth  uint32 `json:"maxWidth,omitempty"`  // 钳制于 [160, 320]，默认 280
	MaxHeight uint32 `json:"maxHeight,omitempty"` // 钳制于 [80, 240]，默认 160
}

// WindowPlatformFallbackConfig 声明移动端 / Web / TUI 端的窗口映射策略（design/0091）。
type WindowPlatformFallbackConfig struct {
	Mode            string `json:"mode,omitempty"`            // "declarative" | "in_workbench" | "badge" | "hidden"
	ViewID          string `json:"viewId,omitempty"`          // 对应端请求的 SDUI view_id
	StaticViewPath  string `json:"staticViewPath,omitempty"`  // assets 静态插件可选的相对 ui/ JSON 路径
	LiveCapsuleSync bool   `json:"liveCapsuleSync,omitempty"` // overlay 退后台时是否同步 window_summary 至系统实况胶囊
}

// PluginWindowBlueprint 声明 ui.window@v1 插件的单个独立窗口（panel）或无边框透明悬浮挂件（overlay）蓝图（design/0091）。
type PluginWindowBlueprint struct {
	WindowKey           string                        `json:"windowKey"`                     // 蓝图标识（匹配 ^[a-z][a-z0-9_-]{0,47}$）
	Preset              string                        `json:"preset"`                        // 窗口形态："panel" | "overlay"
	Title               string                        `json:"title,omitempty"`               // 窗口标题
	Icon                string                        `json:"icon,omitempty"`                // Lucide 图标名或相对图标路径
	AutoOpenOnEnable    bool                          `json:"autoOpenOnEnable,omitempty"`    // 插件启用时是否默认打开此窗口（单插件至多 1 个为 true）
	AllowPopOutFromTab  bool                          `json:"allowPopOutFromTab,omitempty"`  // panel 专属：是否在 Right Side 页签顶栏显示「拆出为独立窗口」按钮
	UIMode              string                        `json:"uiMode,omitempty"`              // "declarative"（默认）| "html"
	Entry               string                        `json:"entry,omitempty"`               // html 模式下相对 ui/ 的入口路径
	ViewID              string                        `json:"viewId,omitempty"`              // declarative 模式下的 SDUI view_id
	StaticViewPath      string                        `json:"staticViewPath,omitempty"`      // assets 静态插件的相对 ui/ JSON 视图路径
	ChromeMode          string                        `json:"chromeMode,omitempty"`          // panel 专属："standard"（默认）| "frameless"
	DefaultWidth        uint32                        `json:"defaultWidth,omitempty"`        // panel 默认 520；overlay 默认 120（[48, 420]）
	DefaultHeight       uint32                        `json:"defaultHeight,omitempty"`       // panel 默认 640；overlay 默认 130（[48, 420]）
	MinWidth            uint32                        `json:"minWidth,omitempty"`            // panel >= 280；overlay >= 48
	MinHeight           uint32                        `json:"minHeight,omitempty"`           // panel >= 240；overlay >= 48
	MaxWidth            uint32                        `json:"maxWidth,omitempty"`            // overlay <= 420；panel 0 表示跟随 85% workArea
	MaxHeight           uint32                        `json:"maxHeight,omitempty"`           // overlay <= 420；panel 0 表示跟随 85% workArea
	Resizable           *bool                         `json:"resizable,omitempty"`           // panel 默认 true；overlay 默认 false
	AlwaysOnTop         *bool                         `json:"alwaysOnTop,omitempty"`         // panel 默认 false；overlay 默认 true
	Transparent         *bool                         `json:"transparent,omitempty"`         // overlay 默认 true；panel 默认 false
	ClickThrough        string                        `json:"clickThrough,omitempty"`        // overlay 专属："none" | "regions" | "dynamic_hit_test"
	SnapToEdge          bool                          `json:"snapToEdge,omitempty"`          // overlay 松手靠近屏边是否自动吸附
	ShowOnAllWorkspaces bool                          `json:"showOnAllWorkspaces,omitempty"` // 跨虚拟桌面空间可见
	Popover             *WindowPopoverConfig          `json:"popover,omitempty"`             // overlay 可选附属无头弹出卡配置
	Mobile              *WindowPlatformFallbackConfig `json:"mobile,omitempty"`              // VerdorMobile 呈现配置（严禁 html）
	Web                 *WindowPlatformFallbackConfig `json:"web,omitempty"`                 // VerdorWeb 呈现配置
	Tui                 *WindowPlatformFallbackConfig `json:"tui,omitempty"`                 // VerdorCLI 呈现配置
}

// EffectiveResizable 返回归一化后的窗口可缩放标记（panel 默认 true，overlay 默认 false）。
func (bp *PluginWindowBlueprint) EffectiveResizable() bool {
	if bp == nil {
		return false
	}
	if bp.Resizable != nil {
		return *bp.Resizable
	}
	return bp.Preset == pluginsdk.WindowPresetPanel
}

// EffectiveAlwaysOnTop 返回归一化后的窗口置顶标记（overlay 默认 true，panel 默认 false）。
func (bp *PluginWindowBlueprint) EffectiveAlwaysOnTop() bool {
	if bp == nil {
		return false
	}
	if bp.AlwaysOnTop != nil {
		return *bp.AlwaysOnTop
	}
	return bp.Preset == pluginsdk.WindowPresetOverlay
}

// EffectiveTransparent 返回归一化后的窗口全透明标记（overlay 默认 true，panel 默认 false）。
func (bp *PluginWindowBlueprint) EffectiveTransparent() bool {
	if bp == nil {
		return false
	}
	if bp.Transparent != nil {
		return *bp.Transparent
	}
	return bp.Preset == pluginsdk.WindowPresetOverlay
}

// FindWindowBlueprint 在 manifest.Windows 中按 windowKey 查找已登记的静态窗口蓝图；未命中返回 nil。
func (m *Manifest) FindWindowBlueprint(windowKey string) *PluginWindowBlueprint {
	if m == nil {
		return nil
	}
	key := strings.TrimSpace(windowKey)
	if key == "" {
		return nil
	}
	for i := range m.Windows {
		if m.Windows[i].WindowKey == key {
			return &m.Windows[i]
		}
	}
	return nil
}

// ToolConfig 声明由插件暴露给 AI 模型调用的单个静态工具契约。
type ToolConfig struct {
	Name                 string          `json:"name"`                           // 工具原始名称（需匹配 ^[a-z][a-z0-9_-]{0,63}$）
	Description          string          `json:"description"`                    // 面向模型理解的工具用途描述
	RequiresApproval     bool            `json:"requiresApproval,omitempty"`     // 标识模型调用前是否必须触发 HITL 审批
	InputSchema          json.RawMessage `json:"inputSchema,omitempty"`          // 工具输入参数的 JSON Schema 原文
	TimelineDefaultTitle string          `json:"timelineDefaultTitle,omitempty"` // 可选时间线预投影默认标题（design/0097）
	TimelineIcon         string          `json:"timelineIcon,omitempty"`         // 可选时间线预投影语义图标键（design/0097）
	MaxTimeoutSec        int             `json:"maxTimeoutSec,omitempty"`        // 可选单次工具调用超时上限（秒，范围 1..1800；0 表示默认 30s）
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

// ValidateNetworkPermission 校验 `network:<host>` 或受限子域通配 `network:*.<domain>` 权限声明：
// 严格禁止裸 `network:*`、单段顶级域通配（如 `network:*.com`）或非法主机字符，确保最小暴露面。
func ValidateNetworkPermission(perm string) error {
	trimmed := strings.ToLower(strings.TrimSpace(perm))
	if !strings.HasPrefix(trimmed, "network:") {
		return fmt.Errorf("invalid network permission %q", perm)
	}
	host := strings.TrimSpace(strings.TrimPrefix(trimmed, "network:"))
	if host == "" || host == "*" {
		return fmt.Errorf("wildcard network permission %q is forbidden; declare explicit host or subdomain suffix", perm)
	}
	if strings.Contains(host, "*") {
		if !strings.HasPrefix(host, "*.") {
			return fmt.Errorf("invalid wildcard network permission %q (only leading '*.' subdomain wildcard is supported)", perm)
		}
		suffix := strings.TrimPrefix(host, "*.")
		if suffix == "" || strings.Contains(suffix, "*") {
			return fmt.Errorf("invalid wildcard network permission %q", perm)
		}
		labels := strings.Split(suffix, ".")
		if len(labels) < 2 {
			return fmt.Errorf("wildcard network permission %q must include at least two domain labels", perm)
		}
		for _, lbl := range labels {
			if !isValidDNSLabel(lbl) {
				return fmt.Errorf("invalid domain label %q in network permission %q", lbl, perm)
			}
		}
		if !containsASCIILetter(labels[len(labels)-1]) {
			return fmt.Errorf("wildcard network permission %q must end with a valid DNS TLD", perm)
		}
		return nil
	}
	return nil
}

// MatchNetworkHostPermission 判断已授权权限条目 `perm` 是否允许访问归一化小写主机名 `targetHost`。
func MatchNetworkHostPermission(perm, targetHost string) bool {
	p := strings.ToLower(strings.TrimSpace(perm))
	host := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(targetHost)), ".")
	if !strings.HasPrefix(p, "network:") || host == "" {
		return false
	}
	pattern := strings.TrimPrefix(p, "network:")
	if pattern == "" || pattern == "*" {
		return false
	}
	if !strings.Contains(pattern, "*") {
		return pattern == host
	}
	if !strings.HasPrefix(pattern, "*.") {
		return false
	}
	suffix := strings.TrimPrefix(pattern, "*.")
	suffixLabels := strings.Split(suffix, ".")
	if suffix == "" || strings.Contains(suffix, "*") || len(suffixLabels) < 2 || !containsASCIILetter(suffixLabels[len(suffixLabels)-1]) {
		return false
	}
	if !strings.HasSuffix(host, "."+suffix) {
		return false
	}
	prefix := strings.TrimSuffix(host, "."+suffix)
	if prefix == "" {
		return false
	}
	for _, lbl := range strings.Split(prefix, ".") {
		if !isValidDNSLabel(lbl) {
			return false
		}
	}
	return true
}

func containsASCIILetter(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 'a' && s[i] <= 'z' {
			return true
		}
	}
	return false
}

func isValidDNSLabel(lbl string) bool {
	if len(lbl) == 0 || len(lbl) > 63 {
		return false
	}
	for i := 0; i < len(lbl); i++ {
		ch := lbl[i]
		isAlphaNum := (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')
		if !isAlphaNum && ch != '-' {
			return false
		}
		if (i == 0 || i == len(lbl)-1) && ch == '-' {
			return false
		}
	}
	return true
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

	// spec/0005 §4.5 · design/0091：mcp 禁声明 ui.window@v1；mcp / assets 禁声明 host.window@v1。
	if m.Runtime.Kind == "mcp" && m.HasProvidedAbility(pluginsdk.AbilityUIWindow) {
		return fmt.Errorf("ability %q is forbidden for runtime.kind=%q", pluginsdk.AbilityUIWindow, m.Runtime.Kind)
	}
	if (m.Runtime.Kind == "mcp" || m.Runtime.Kind == "assets") && m.HasUsedAbility(pluginsdk.AbilityHostWindow) {
		return fmt.Errorf("ability %q is forbidden for runtime.kind=%q (only grpc, wasm, or builtin allowed)", pluginsdk.AbilityHostWindow, m.Runtime.Kind)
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
		if strings.HasPrefix(lowerPerm, "window:") {
			if _, ok := AllowedWindowPermissions[trimmed]; !ok {
				return fmt.Errorf("unsupported window permission %q (allowed: window:manage, window:pointer_vector, window:wasm_eval)", perm)
			}
		}
		if strings.HasPrefix(lowerPerm, "network:") {
			if err := ValidateNetworkPermission(trimmed); err != nil {
				return err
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
		if m.RightSide.Activation != nil {
			if err := validateSurfaceActivation(m, m.RightSide.Activation); err != nil {
				return err
			}
		}
	}

	for locKey, i18nEntry := range m.I18n {
		if strings.TrimSpace(i18nEntry.RightSideInactiveHint) != "" {
			if err := validateActivationInactiveHint(i18nEntry.RightSideInactiveHint); err != nil {
				return fmt.Errorf("i18n[%q].rightSideInactiveHint: %w", locKey, err)
			}
		}
	}

	if err := validateWindowBlueprints(m); err != nil {
		return err
	}

	for i := range m.Tools {
		tool := &m.Tools[i]
		if !toolNameRegex.MatchString(tool.Name) {
			return fmt.Errorf("invalid tool name %q", tool.Name)
		}
		tool.TimelineDefaultTitle = strings.TrimSpace(tool.TimelineDefaultTitle)
		tool.TimelineIcon = strings.TrimSpace(tool.TimelineIcon)
		if tool.MaxTimeoutSec < 0 || tool.MaxTimeoutSec > maxDeclaredToolTimeoutSec {
			return fmt.Errorf("invalid tool %q maxTimeoutSec=%d (expected 0..%d)", tool.Name, tool.MaxTimeoutSec, maxDeclaredToolTimeoutSec)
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
	windowKeyRegex        = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,47}$`)                         // 独立窗口蓝图/实例键名格式正则（design/0091）
	reservedPrefixes      = []string{"verdor-", "core-", "builtin-", "system-"}                   // 仅允许内置插件通道使用的保留前缀
)

func boolPtrCopy(v bool) *bool { return &v }

func isSafeManifestRelPath(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || filepath.IsAbs(trimmed) || strings.HasPrefix(trimmed, "/") ||
		strings.Contains(trimmed, `\`) || strings.ContainsRune(trimmed, '\x00') ||
		strings.Contains(trimmed, "://") {
		return false
	}
	if len(trimmed) >= 2 && trimmed[1] == ':' && ((trimmed[0] >= 'a' && trimmed[0] <= 'z') || (trimmed[0] >= 'A' && trimmed[0] <= 'Z')) {
		return false
	}
	for _, seg := range strings.Split(filepath.ToSlash(trimmed), "/") {
		if seg == ".." {
			return false
		}
	}
	return true
}

func validateWindowBlueprints(m *Manifest) error {
	if m.HasProvidedAbility(pluginsdk.AbilityUIWindow) && len(m.Windows) == 0 {
		return fmt.Errorf("ability %q requires at least one entry in windows", pluginsdk.AbilityUIWindow)
	}
	if len(m.Windows) > MaxPluginWindowBlueprints {
		return fmt.Errorf("windows has %d entries (max %d)", len(m.Windows), MaxPluginWindowBlueprints)
	}
	if len(m.Windows) == 0 {
		return nil
	}

	seenKeys := make(map[string]struct{}, len(m.Windows))
	autoOpenCount := 0
	for i := range m.Windows {
		bp := &m.Windows[i]
		key := strings.TrimSpace(bp.WindowKey)
		if !windowKeyRegex.MatchString(key) {
			return fmt.Errorf("invalid windows[%d].windowKey %q (must match %s)", i, bp.WindowKey, windowKeyRegex.String())
		}
		if _, dup := seenKeys[key]; dup {
			return fmt.Errorf("duplicate windows windowKey %q", key)
		}
		seenKeys[key] = struct{}{}
		bp.WindowKey = key

		preset := strings.ToLower(strings.TrimSpace(bp.Preset))
		if preset != pluginsdk.WindowPresetPanel && preset != pluginsdk.WindowPresetOverlay {
			return fmt.Errorf("invalid windows[%d].preset %q (expected panel or overlay)", i, bp.Preset)
		}
		bp.Preset = preset

		if bp.AutoOpenOnEnable {
			autoOpenCount++
		}

		bp.Title = strings.TrimSpace(bp.Title)
		bp.Icon = strings.TrimSpace(bp.Icon)
		if bp.Icon != "" && !isSafeManifestRelPath(bp.Icon) {
			return fmt.Errorf("windows[%d].icon %q must be a safe icon name or relative path", i, bp.Icon)
		}

		uiMode := strings.ToLower(strings.TrimSpace(bp.UIMode))
		if uiMode == "" {
			uiMode = "declarative"
		}
		if uiMode != "declarative" && uiMode != "html" {
			return fmt.Errorf("invalid windows[%d].uiMode %q (expected declarative or html)", i, bp.UIMode)
		}
		if uiMode == "html" && !m.HasProvidedAbility(pluginsdk.AbilityUIIframe) {
			return fmt.Errorf("windows[%d] with uiMode=\"html\" requires ability %q", i, pluginsdk.AbilityUIIframe)
		}
		if uiMode == "declarative" && m.Runtime.Kind != "assets" && !m.HasProvidedAbility(pluginsdk.AbilityUISDUI) {
			return fmt.Errorf("windows[%d] with uiMode=\"declarative\" requires ability %q", i, pluginsdk.AbilityUISDUI)
		}
		bp.UIMode = uiMode

		bp.Entry = strings.TrimSpace(bp.Entry)
		if bp.Entry != "" && !isSafeManifestRelPath(bp.Entry) {
			return fmt.Errorf("windows[%d].entry %q must be a safe relative path", i, bp.Entry)
		}
		bp.ViewID = strings.TrimSpace(bp.ViewID)
		bp.StaticViewPath = strings.TrimSpace(bp.StaticViewPath)
		if bp.StaticViewPath != "" && !isSafeManifestRelPath(bp.StaticViewPath) {
			return fmt.Errorf("windows[%d].staticViewPath %q must be a safe relative path", i, bp.StaticViewPath)
		}

		chromeMode := strings.ToLower(strings.TrimSpace(bp.ChromeMode))
		if chromeMode == "" {
			if preset == pluginsdk.WindowPresetOverlay {
				chromeMode = pluginsdk.WindowChromeFrameless
			} else {
				chromeMode = pluginsdk.WindowChromeStandard
			}
		} else if chromeMode != pluginsdk.WindowChromeStandard && chromeMode != pluginsdk.WindowChromeFrameless {
			return fmt.Errorf("invalid windows[%d].chromeMode %q (expected standard or frameless)", i, bp.ChromeMode)
		}
		bp.ChromeMode = chromeMode

		clickThrough := strings.ToLower(strings.TrimSpace(bp.ClickThrough))
		if clickThrough == "" {
			clickThrough = pluginsdk.WindowClickThroughNone
		} else if clickThrough != pluginsdk.WindowClickThroughNone &&
			clickThrough != pluginsdk.WindowClickThroughRegions &&
			clickThrough != pluginsdk.WindowClickThroughDynamic {
			return fmt.Errorf("invalid windows[%d].clickThrough %q (expected none, regions, or dynamic_hit_test)", i, bp.ClickThrough)
		}
		bp.ClickThrough = clickThrough

		if preset == pluginsdk.WindowPresetPanel {
			if bp.MinWidth == 0 {
				bp.MinWidth = MinPanelWindowWidth
			} else if bp.MinWidth < MinPanelWindowWidth {
				return fmt.Errorf("windows[%d] (panel).minWidth %d must be >= %d", i, bp.MinWidth, MinPanelWindowWidth)
			}
			if bp.MinHeight == 0 {
				bp.MinHeight = MinPanelWindowHeight
			} else if bp.MinHeight < MinPanelWindowHeight {
				return fmt.Errorf("windows[%d] (panel).minHeight %d must be >= %d", i, bp.MinHeight, MinPanelWindowHeight)
			}
			if bp.MaxWidth > 0 && bp.MaxWidth < bp.MinWidth {
				return fmt.Errorf("windows[%d] (panel).maxWidth %d must be >= minWidth %d", i, bp.MaxWidth, bp.MinWidth)
			}
			if bp.MaxHeight > 0 && bp.MaxHeight < bp.MinHeight {
				return fmt.Errorf("windows[%d] (panel).maxHeight %d must be >= minHeight %d", i, bp.MaxHeight, bp.MinHeight)
			}
			if bp.DefaultWidth == 0 {
				w := max(DefaultPanelWindowWidth, bp.MinWidth)
				if bp.MaxWidth > 0 && w > bp.MaxWidth {
					w = bp.MaxWidth
				}
				bp.DefaultWidth = w
			} else if bp.DefaultWidth < bp.MinWidth || (bp.MaxWidth > 0 && bp.DefaultWidth > bp.MaxWidth) {
				return fmt.Errorf("windows[%d] (panel).defaultWidth %d out of range [%d, %d]", i, bp.DefaultWidth, bp.MinWidth, bp.MaxWidth)
			}
			if bp.DefaultHeight == 0 {
				h := max(DefaultPanelWindowHeight, bp.MinHeight)
				if bp.MaxHeight > 0 && h > bp.MaxHeight {
					h = bp.MaxHeight
				}
				bp.DefaultHeight = h
			} else if bp.DefaultHeight < bp.MinHeight || (bp.MaxHeight > 0 && bp.DefaultHeight > bp.MaxHeight) {
				return fmt.Errorf("windows[%d] (panel).defaultHeight %d out of range [%d, %d]", i, bp.DefaultHeight, bp.MinHeight, bp.MaxHeight)
			}
			if bp.Resizable == nil {
				bp.Resizable = boolPtrCopy(true)
			}
			if bp.AlwaysOnTop == nil {
				bp.AlwaysOnTop = boolPtrCopy(false)
			}
			if bp.Transparent == nil {
				bp.Transparent = boolPtrCopy(false)
			}
		} else {
			// overlay 严苛限幅 [48, 420]，默认 120x130，resizable 默认 false，transparent/alwaysOnTop 默认 true。
			for _, dim := range []struct {
				name string
				val  uint32
			}{
				{"minWidth", bp.MinWidth},
				{"minHeight", bp.MinHeight},
				{"maxWidth", bp.MaxWidth},
				{"maxHeight", bp.MaxHeight},
				{"defaultWidth", bp.DefaultWidth},
				{"defaultHeight", bp.DefaultHeight},
			} {
				if dim.val != 0 && (dim.val < MinOverlayWindowSize || dim.val > MaxOverlayWindowSize) {
					return fmt.Errorf("windows[%d] (overlay).%s %d must be within [%d, %d]",
						i, dim.name, dim.val, MinOverlayWindowSize, MaxOverlayWindowSize)
				}
			}
			if bp.MinWidth == 0 {
				bp.MinWidth = MinOverlayWindowSize
			}
			if bp.MinHeight == 0 {
				bp.MinHeight = MinOverlayWindowSize
			}
			if bp.MaxWidth == 0 {
				bp.MaxWidth = MaxOverlayWindowSize
			}
			if bp.MaxHeight == 0 {
				bp.MaxHeight = MaxOverlayWindowSize
			}
			if bp.MinWidth > bp.MaxWidth {
				return fmt.Errorf("windows[%d] (overlay).minWidth %d exceeds maxWidth %d", i, bp.MinWidth, bp.MaxWidth)
			}
			if bp.MinHeight > bp.MaxHeight {
				return fmt.Errorf("windows[%d] (overlay).minHeight %d exceeds maxHeight %d", i, bp.MinHeight, bp.MaxHeight)
			}
			if bp.DefaultWidth == 0 {
				bp.DefaultWidth = clampUint32Range(DefaultOverlayWindowWidth, bp.MinWidth, bp.MaxWidth)
			} else if bp.DefaultWidth < bp.MinWidth || bp.DefaultWidth > bp.MaxWidth {
				return fmt.Errorf("windows[%d] (overlay).defaultWidth %d out of range [%d, %d]", i, bp.DefaultWidth, bp.MinWidth, bp.MaxWidth)
			}
			if bp.DefaultHeight == 0 {
				bp.DefaultHeight = clampUint32Range(DefaultOverlayWindowHeight, bp.MinHeight, bp.MaxHeight)
			} else if bp.DefaultHeight < bp.MinHeight || bp.DefaultHeight > bp.MaxHeight {
				return fmt.Errorf("windows[%d] (overlay).defaultHeight %d out of range [%d, %d]", i, bp.DefaultHeight, bp.MinHeight, bp.MaxHeight)
			}
			if bp.Resizable == nil {
				bp.Resizable = boolPtrCopy(false)
			}
			if bp.AlwaysOnTop == nil {
				bp.AlwaysOnTop = boolPtrCopy(true)
			}
			if bp.Transparent == nil {
				bp.Transparent = boolPtrCopy(true)
			}
		}

		if bp.Popover != nil {
			bp.Popover.ViewID = strings.TrimSpace(bp.Popover.ViewID)
			if bp.Popover.MaxWidth == 0 {
				bp.Popover.MaxWidth = DefaultWindowPopoverWidth
			} else {
				bp.Popover.MaxWidth = clampUint32Range(bp.Popover.MaxWidth, MinWindowPopoverWidth, MaxWindowPopoverWidth)
			}
			if bp.Popover.MaxHeight == 0 {
				bp.Popover.MaxHeight = DefaultWindowPopoverHeight
			} else {
				bp.Popover.MaxHeight = clampUint32Range(bp.Popover.MaxHeight, MinWindowPopoverHeight, MaxWindowPopoverHeight)
			}
		}

		for _, plat := range []struct {
			name string
			cfg  *WindowPlatformFallbackConfig
		}{
			{"mobile", bp.Mobile},
			{"web", bp.Web},
			{"tui", bp.Tui},
		} {
			if plat.cfg == nil {
				continue
			}
			pmode := strings.ToLower(strings.TrimSpace(plat.cfg.Mode))
			switch pmode {
			case "", "declarative", "in_workbench", "badge", "hidden":
				plat.cfg.Mode = pmode
			default:
				return fmt.Errorf("invalid windows[%d].%s.mode %q (expected declarative, in_workbench, badge, or hidden)", i, plat.name, plat.cfg.Mode)
			}
			plat.cfg.ViewID = strings.TrimSpace(plat.cfg.ViewID)
			plat.cfg.StaticViewPath = strings.TrimSpace(plat.cfg.StaticViewPath)
			if plat.cfg.StaticViewPath != "" && !isSafeManifestRelPath(plat.cfg.StaticViewPath) {
				return fmt.Errorf("windows[%d].%s.staticViewPath %q must be a safe relative path", i, plat.name, plat.cfg.StaticViewPath)
			}
		}
	}

	if autoOpenCount > 1 {
		return fmt.Errorf("windows allows at most 1 blueprint with autoOpenOnEnable=true (got %d)", autoOpenCount)
	}
	return nil
}

func clampUint32Range(v, minVal, maxVal uint32) uint32 {
	if v < minVal {
		return minVal
	}
	if maxVal > 0 && v > maxVal {
		return maxVal
	}
	return v
}

func splitPathSegments(p string) []string {
	trimmed := strings.Trim(p, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}

// validateActivationWorkspaceFilePath 严格校验 rightSide.activation 工作区探测文件的安全相对路径（design/0102）。
// 禁止空串、超长（> 128B）、控制字符、绝对路径（Unix `/` 或 Windows 盘符）、反斜杠 `\`、
// `..` 或 `.` 段（含前导 `./`）、空段（`//` 或尾随 `/`）及通配符（`*` `?` `[` `]`）。
func validateActivationWorkspaceFilePath(p string) error {
	if p == "" {
		return errors.New("workspace file path must not be empty")
	}
	if len(p) > MaxActivationFilePathBytes {
		return fmt.Errorf("workspace file path %q exceeds %d bytes", p, MaxActivationFilePathBytes)
	}
	if strings.TrimSpace(p) != p {
		return fmt.Errorf("workspace file path %q must not have leading or trailing whitespace", p)
	}
	for _, r := range p {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("workspace file path %q contains control character", p)
		}
	}
	if strings.ContainsRune(p, '\\') || strings.HasPrefix(p, "/") || filepath.IsAbs(p) {
		return fmt.Errorf("workspace file path %q must be a relative slash path", p)
	}
	if len(p) >= 2 && p[1] == ':' && ((p[0] >= 'a' && p[0] <= 'z') || (p[0] >= 'A' && p[0] <= 'Z')) {
		return fmt.Errorf("workspace file path %q must not include a Windows drive prefix", p)
	}
	if strings.ContainsAny(p, "*?[]") {
		return fmt.Errorf("workspace file path %q must not contain wildcard characters", p)
	}
	if strings.HasPrefix(p, "./") || p == "." || strings.HasSuffix(p, "/") {
		return fmt.Errorf("workspace file path %q must not use leading './' or trailing '/'", p)
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("workspace file path %q contains invalid path segment %q", p, seg)
		}
	}
	return nil
}

func validateActivationInactiveHint(raw string) error {
	if raw == "" {
		return nil
	}
	if utf8.RuneCountInString(raw) > MaxActivationInactiveHintLen {
		return fmt.Errorf("exceeds max length of %d Unicode characters", MaxActivationInactiveHintLen)
	}
	for _, r := range raw {
		if r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return errors.New("must not contain control characters")
		}
		if r == '<' || r == '>' {
			return errors.New("must not contain HTML angle brackets")
		}
	}
	return nil
}

func validateActivationSettingKey(raw string) (string, error) {
	key := strings.TrimSpace(raw)
	if key == "" {
		return "", errors.New("requiredSettings entry must not be empty")
	}
	if len(key) > MaxPluginSettingKeyBytes {
		return "", fmt.Errorf("requiredSettings entry %q exceeds %d bytes", key, MaxPluginSettingKeyBytes)
	}
	// 仅允许标准 `{project_id}` 作用域占位符，其余字符严格限定为 `[A-Za-z0-9_.:-]`。
	stripped := strings.ReplaceAll(key, "{project_id}", "x")
	if strings.ContainsAny(stripped, "{}") {
		return "", fmt.Errorf("requiredSettings entry %q contains unsupported placeholder (only {project_id} is allowed)", key)
	}
	for i := 0; i < len(stripped); i++ {
		ch := stripped[i]
		ok := (ch >= 'a' && ch <= 'z') ||
			(ch >= 'A' && ch <= 'Z') ||
			(ch >= '0' && ch <= '9') ||
			ch == '_' || ch == '.' || ch == ':' || ch == '-'
		if !ok {
			return "", fmt.Errorf("requiredSettings entry %q contains invalid character %q", key, ch)
		}
	}
	return key, nil
}

func validateSurfaceActivation(m *Manifest, act *SurfaceActivationConfig) error {
	// 1. 归一化并校验 contexts（缺省 ["session"]）。
	if len(act.Contexts) == 0 {
		act.Contexts = []string{"session"}
	} else {
		normContexts := make([]string, 0, len(act.Contexts))
		for _, rawCtx := range act.Contexts {
			c := strings.ToLower(strings.TrimSpace(rawCtx))
			switch c {
			case "session", "welcome":
				if !slices.Contains(normContexts, c) {
					normContexts = append(normContexts, c)
				}
			default:
				return fmt.Errorf("invalid rightSide.activation.contexts entry %q (expected session or welcome)", rawCtx)
			}
		}
		if len(normContexts) == 0 {
			normContexts = []string{"session"}
		}
		act.Contexts = normContexts
	}

	// 2. allowArchivedSession 缺省 true。
	if act.AllowArchivedSession == nil {
		act.AllowArchivedSession = boolPtrCopy(true)
	}

	// 3. dynamicCheck 仅允许可编程运行时（builtin / wasm / grpc）。
	if act.DynamicCheck && (m.Runtime.Kind == "assets" || m.Runtime.Kind == "mcp") {
		return fmt.Errorf("rightSide.activation.dynamicCheck=true is forbidden for runtime.kind=%q", m.Runtime.Kind)
	}

	// 4. inactiveHint 与 inactiveAction 校验。
	act.InactiveHint = strings.TrimSpace(act.InactiveHint)
	if err := validateActivationInactiveHint(act.InactiveHint); err != nil {
		return fmt.Errorf("rightSide.activation.inactiveHint: %w", err)
	}
	act.InactiveAction = strings.ToLower(strings.TrimSpace(act.InactiveAction))
	switch act.InactiveAction {
	case "", "select_project", "start_session", "open_settings":
	default:
		return fmt.Errorf("invalid rightSide.activation.inactiveAction %q (expected select_project, start_session, or open_settings)", act.InactiveAction)
	}

	// 5. 校验并归一化顶层条件字段。
	topClause := act.TopClause()
	if err := validateActivationClause(m, &topClause, "rightSide.activation"); err != nil {
		return err
	}
	act.RequiresWorkspace = topClause.RequiresWorkspace
	act.RequiresGitRepo = topClause.RequiresGitRepo
	act.GitHostKinds = topClause.GitHostKinds
	act.AnyWorkspaceFiles = topClause.AnyWorkspaceFiles
	act.AllWorkspaceFiles = topClause.AllWorkspaceFiles
	act.RequiredSettings = topClause.RequiredSettings
	act.RequiredSecrets = topClause.RequiredSecrets

	// 6. 校验并归一化 1 层 anyOf 分支（上限 8 条，禁止二层嵌套）。
	if len(act.AnyOf) > MaxActivationAnyOfClauses {
		return fmt.Errorf("rightSide.activation.anyOf has %d clauses (max %d)", len(act.AnyOf), MaxActivationAnyOfClauses)
	}
	for i := range act.AnyOf {
		if act.AnyOf[i].hasNestedAnyOf {
			return fmt.Errorf("rightSide.activation.anyOf[%d] must not contain nested anyOf", i)
		}
		if err := validateActivationClause(m, &act.AnyOf[i], fmt.Sprintf("rightSide.activation.anyOf[%d]", i)); err != nil {
			return err
		}
	}
	return nil
}

func validateActivationClause(m *Manifest, cl *ActivationConditionClause, pathPrefix string) error {
	if len(cl.GitHostKinds) > MaxActivationGitHostKinds {
		return fmt.Errorf("%s.gitHostKinds has %d entries (max %d)", pathPrefix, len(cl.GitHostKinds), MaxActivationGitHostKinds)
	}
	if len(cl.GitHostKinds) > 0 {
		norm := make([]string, 0, len(cl.GitHostKinds))
		for _, raw := range cl.GitHostKinds {
			k := strings.ToLower(strings.TrimSpace(raw))
			switch k {
			case "github", "gitlab", "gitea", "bitbucket", "local":
				if !slices.Contains(norm, k) {
					norm = append(norm, k)
				}
			default:
				return fmt.Errorf("invalid %s.gitHostKinds entry %q (expected github, gitlab, gitea, bitbucket, or local)", pathPrefix, raw)
			}
		}
		cl.GitHostKinds = norm
	}

	if len(cl.AnyWorkspaceFiles) > MaxActivationWorkspaceFiles {
		return fmt.Errorf("%s.anyWorkspaceFiles has %d entries (max %d)", pathPrefix, len(cl.AnyWorkspaceFiles), MaxActivationWorkspaceFiles)
	}
	if len(cl.AnyWorkspaceFiles) > 0 {
		norm := make([]string, 0, len(cl.AnyWorkspaceFiles))
		for _, p := range cl.AnyWorkspaceFiles {
			if err := validateActivationWorkspaceFilePath(p); err != nil {
				return fmt.Errorf("%s.anyWorkspaceFiles: %w", pathPrefix, err)
			}
			if !slices.Contains(norm, p) {
				norm = append(norm, p)
			}
		}
		cl.AnyWorkspaceFiles = norm
	}

	if len(cl.AllWorkspaceFiles) > MaxActivationWorkspaceFiles {
		return fmt.Errorf("%s.allWorkspaceFiles has %d entries (max %d)", pathPrefix, len(cl.AllWorkspaceFiles), MaxActivationWorkspaceFiles)
	}
	if len(cl.AllWorkspaceFiles) > 0 {
		norm := make([]string, 0, len(cl.AllWorkspaceFiles))
		for _, p := range cl.AllWorkspaceFiles {
			if err := validateActivationWorkspaceFilePath(p); err != nil {
				return fmt.Errorf("%s.allWorkspaceFiles: %w", pathPrefix, err)
			}
			if !slices.Contains(norm, p) {
				norm = append(norm, p)
			}
		}
		cl.AllWorkspaceFiles = norm
	}

	if len(cl.RequiredSettings) > MaxActivationSettings {
		return fmt.Errorf("%s.requiredSettings has %d entries (max %d)", pathPrefix, len(cl.RequiredSettings), MaxActivationSettings)
	}
	if len(cl.RequiredSettings) > 0 {
		norm := make([]string, 0, len(cl.RequiredSettings))
		for _, rawKey := range cl.RequiredSettings {
			k, err := validateActivationSettingKey(rawKey)
			if err != nil {
				return fmt.Errorf("%s: %w", pathPrefix, err)
			}
			if !slices.Contains(norm, k) {
				norm = append(norm, k)
			}
		}
		cl.RequiredSettings = norm
	}

	if len(cl.RequiredSecrets) > MaxActivationSecrets {
		return fmt.Errorf("%s.requiredSecrets has %d entries (max %d)", pathPrefix, len(cl.RequiredSecrets), MaxActivationSecrets)
	}
	if len(cl.RequiredSecrets) > 0 {
		norm := make([]string, 0, len(cl.RequiredSecrets))
		for _, rawKey := range cl.RequiredSecrets {
			k := strings.TrimSpace(rawKey)
			if k == "" {
				return fmt.Errorf("%s.requiredSecrets entry must not be empty", pathPrefix)
			}
			if !m.HasPermission("secret:" + k) {
				return fmt.Errorf("%s.requiredSecrets key %q must be declared in manifest permissions as %q", pathPrefix, k, "secret:"+k)
			}
			if !slices.Contains(norm, k) {
				norm = append(norm, k)
			}
		}
		cl.RequiredSecrets = norm
	}

	// 自动蕴含归一化：gitHostKinds -> requiresGitRepo -> requiresWorkspace；文件规则 -> requiresWorkspace。
	if len(cl.GitHostKinds) > 0 {
		cl.RequiresGitRepo = true
	}
	if cl.RequiresGitRepo || len(cl.AnyWorkspaceFiles) > 0 || len(cl.AllWorkspaceFiles) > 0 {
		cl.RequiresWorkspace = true
	}
	return nil
}
