package importer

import corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"

// ==============================
// 导出枚举、来源追踪与兼容报告结构
// ==============================

// ImportOriginFile 对应插件根目录下的 `.verdor-import.json`（常规文件，禁软链）。
type ImportOriginFile struct {
	SchemaVersion int                  `json:"schema_version"`
	Ecosystem     string               `json:"ecosystem"`    // "claude_code" | "codex" | "manifestless"
	ExternalKey   string               `json:"external_key"` // "<name>@<marketplace>" 或 "<name>"
	Source        ImportOriginSource   `json:"source"`
	ImportedMs    int64                `json:"imported_unix_ms"`
	Compatibility ImportOriginCompat   `json:"compatibility"`
	Agents        []PreservedAgentMeta `json:"agents,omitempty"`
	Components    []BundleComponent    `json:"components,omitempty"`
	ReadmeRelPath string               `json:"readme_rel_path,omitempty"`
}

// BundleComponent 描述完整外部插件包内包含的单个能力模块（Skill / Command / Agent / MCP / Hook / LSP / App）。
type BundleComponent struct {
	Kind        string `json:"kind"`                  // "skill" | "command" | "agent" | "mcp" | "hook" | "lsp" | "app"
	Name        string `json:"name"`                  // 组件短名
	Description string `json:"description,omitempty"` // 面向用户的简洁说明
	RelPath     string `json:"rel_path,omitempty"`    // 相对插件根目录的安全路径，供只读文档预览
	SupportMode string `json:"support_mode"`          // "native" | "bridged" | "native_only" | "unsupported"
}

// ToProto 将 [BundleComponent] 转换为 gRPC 消息 [*corev1.PluginBundleComponent]。
func (c BundleComponent) ToProto() *corev1.PluginBundleComponent {
	return &corev1.PluginBundleComponent{
		Kind:        c.Kind,
		Name:        c.Name,
		Description: c.Description,
		RelPath:     c.RelPath,
		SupportMode: c.SupportMode,
	}
}

// ImportOriginSource 记录外部插件的原始来源位置与版本指纹。
type ImportOriginSource struct {
	Kind            string `json:"kind"` // "local_path" | "git_repo" | "marketplace_url" | "claude_cache" | "codex_cache"
	MarketplaceName string `json:"marketplace_name,omitempty"`
	Location        string `json:"location"`
	PluginSelector  string `json:"plugin_selector,omitempty"`
	Version         string `json:"version,omitempty"`
	Revision        string `json:"revision,omitempty"`
}

// ImportOriginCompat 分类记录导入时的资产兼容明细。
type ImportOriginCompat struct {
	Supported []CompatEntry `json:"supported,omitempty"`
	Degraded  []CompatEntry `json:"degraded,omitempty"`
	Preserved []CompatEntry `json:"preserved,omitempty"`
	Skipped   []CompatEntry `json:"skipped,omitempty"`
}

// CompatEntry 描述单条资产的转换结果。
type CompatEntry struct {
	AssetKind string `json:"kind"`
	Name      string `json:"name"`
	Target    string `json:"target,omitempty"`
	Note      string `json:"note,omitempty"`
}

// PreservedAgentMeta 记录从外部 `agents/*.md` 提取归档的只读元信息。
type PreservedAgentMeta struct {
	Name        string `json:"name"`
	File        string `json:"file"`
	Description string `json:"description,omitempty"`
}

// EnvRequirement 描述外部 `.mcp.json` 中引用的环境变量需求。
type EnvRequirement struct {
	Name         string   `json:"name"`
	Required     bool     `json:"required"`
	DefaultValue string   `json:"default_value,omitempty"`
	IsSet        bool     `json:"is_set"`
	ReferencedBy []string `json:"referenced_by,omitempty"`
}

// McpPreview 描述探测到的插件内嵌 MCP 服务器摘要。
type McpPreview struct {
	ID                    string            `json:"id"`
	Name                  string            `json:"name"`
	Transport             string            `json:"transport"`
	Command               string            `json:"command,omitempty"`
	Args                  []string          `json:"args,omitempty"`
	Cwd                   string            `json:"cwd,omitempty"`
	URL                   string            `json:"url,omitempty"`
	Headers               map[string]string `json:"headers,omitempty"`
	Env                   map[string]string `json:"env,omitempty"`
	StartupTimeoutSec     int               `json:"startup_timeout_sec,omitempty"`
	ToolTimeoutSec        int               `json:"tool_timeout_sec,omitempty"`
	ToolApprovalOverrides map[string]string `json:"tool_approval_overrides,omitempty"`
	HasStdioCommand       bool              `json:"has_stdio_command"`
}

// Candidate 描述本机缓存或市场索引中的单个候选插件。
type Candidate struct {
	Ecosystem         corev1.ExternalPluginEcosystem
	SourceKind        corev1.ExternalPluginSourceKind
	ExternalKey       string
	Name              string
	DisplayName       string
	Version           string
	Description       string
	MarketplaceName   string
	SourceLocation    string
	SourceRevision    string
	EnabledInOrigin   bool
	InstalledPluginID string
	InstallStatus     string // "not_installed" | "installed_same" | "installed_update_available"
}

// Inspection 是探测预览阶段的完整结果，不触碰目标插件目录。
type Inspection struct {
	Ecosystem                 corev1.ExternalPluginEcosystem
	SourceKind                corev1.ExternalPluginSourceKind
	SuggestedPluginID         string
	DisplayName               string
	Version                   string
	Description               string
	ExternalKey               string
	MarketplaceName           string
	SourceLocation            string
	SourceRevision            string
	Compatibility             []CompatEntryWithStatus
	EnvRequirements           []EnvRequirement
	McpServers                []McpPreview
	RequiresExecutionApproval bool
	ApprovalSummary           string
	MarketplaceEntries        []Candidate
	BundleComponents          []BundleComponent
	ReadmeRelPath             string
	ReadmeMarkdown            string

	// 内部用于物化转换的源目录解析快照
	resolvedDir     string
	iconRelSrc      string
	skillRelDirs    []string
	skillSources    []skillDirSource
	commandMappings []commandSkillMapping
	agentFiles      []preservedAgentFile
	rawMcpServers   []parsedMcpServer
	hasHooks        bool
	codexPet        *CodexPetInfo
}

// CompatEntryWithStatus 携带状态枚举的兼容明细。
type CompatEntryWithStatus struct {
	AssetKind string
	Name      string
	Target    string
	Status    corev1.ImportCompatibilityStatus
	Note      string
}

// ToProtoOrigin 将 [ImportOriginFile] 转换为 gRPC 消息 [*corev1.ImportedPluginOrigin]。
func (o *ImportOriginFile) ToProtoOrigin() *corev1.ImportedPluginOrigin {
	if o == nil {
		return nil
	}
	return &corev1.ImportedPluginOrigin{
		Ecosystem:        EcosystemFromString(o.Ecosystem),
		SourceKind:       SourceKindFromString(o.Source.Kind),
		ExternalKey:      o.ExternalKey,
		MarketplaceName:  o.Source.MarketplaceName,
		SourceLocation:   o.Source.Location,
		InstalledVersion: o.Source.Version,
		SourceRevision:   o.Source.Revision,
		ImportedUnixMs:   o.ImportedMs,
	}
}

// ToProto 将 [Candidate] 转换为 gRPC 消息 [*corev1.ExternalPluginCandidate]。
func (c Candidate) ToProto() *corev1.ExternalPluginCandidate {
	return &corev1.ExternalPluginCandidate{
		Ecosystem:         c.Ecosystem,
		SourceKind:        c.SourceKind,
		ExternalKey:       c.ExternalKey,
		Name:              c.Name,
		DisplayName:       c.DisplayName,
		Version:           c.Version,
		Description:       c.Description,
		MarketplaceName:   c.MarketplaceName,
		SourceLocation:    c.SourceLocation,
		SourceRevision:    c.SourceRevision,
		EnabledInOrigin:   c.EnabledInOrigin,
		InstalledPluginId: c.InstalledPluginID,
		InstallStatus:     c.InstallStatus,
	}
}

// ToProto 将 [Inspection] 转换为 gRPC 消息 [*corev1.ExternalPluginInspection]。
func (ins *Inspection) ToProto() *corev1.ExternalPluginInspection {
	if ins == nil {
		return nil
	}
	out := &corev1.ExternalPluginInspection{
		Ecosystem:                 ins.Ecosystem,
		SourceKind:                ins.SourceKind,
		SuggestedPluginId:         ins.SuggestedPluginID,
		DisplayName:               ins.DisplayName,
		Version:                   ins.Version,
		Description:               ins.Description,
		ExternalKey:               ins.ExternalKey,
		MarketplaceName:           ins.MarketplaceName,
		SourceLocation:            ins.SourceLocation,
		SourceRevision:            ins.SourceRevision,
		RequiresExecutionApproval: ins.RequiresExecutionApproval,
		ApprovalSummary:           ins.ApprovalSummary,
	}
	for _, c := range ins.Compatibility {
		out.Compatibility = append(out.Compatibility, &corev1.ImportCompatibilityItem{
			AssetKind: c.AssetKind,
			Name:      c.Name,
			Target:    c.Target,
			Status:    c.Status,
			Note:      c.Note,
		})
	}
	for _, e := range ins.EnvRequirements {
		out.EnvRequirements = append(out.EnvRequirements, &corev1.ImportEnvRequirement{
			Name:         e.Name,
			Required:     e.Required,
			DefaultValue: e.DefaultValue,
			IsSet:        e.IsSet,
			ReferencedBy: append([]string(nil), e.ReferencedBy...),
		})
	}
	for _, m := range ins.McpServers {
		out.McpServers = append(out.McpServers, &corev1.ExternalMcpServerPreview{
			Id:              m.ID,
			Name:            m.Name,
			Transport:       m.Transport,
			Command:         m.Command,
			Args:            append([]string(nil), m.Args...),
			Url:             m.URL,
			HasStdioCommand: m.HasStdioCommand,
		})
	}
	for _, entry := range ins.MarketplaceEntries {
		out.MarketplaceEntries = append(out.MarketplaceEntries, entry.ToProto())
	}
	for _, comp := range ins.BundleComponents {
		out.BundleComponents = append(out.BundleComponents, comp.ToProto())
	}
	out.ReadmeMarkdown = ins.ReadmeMarkdown
	return out
}

// EcosystemString 返回生态枚举对应的规范蛇形字符串。
func EcosystemString(e corev1.ExternalPluginEcosystem) string {
	switch e {
	case corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CLAUDE_CODE:
		return "claude_code"
	case corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX:
		return "codex"
	case corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_MANIFESTLESS:
		return "manifestless"
	default:
		return "unspecified"
	}
}

// EcosystemFromString 将字符串解析为生态枚举。
func EcosystemFromString(s string) corev1.ExternalPluginEcosystem {
	switch s {
	case "claude_code":
		return corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CLAUDE_CODE
	case "codex":
		return corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX
	case "manifestless":
		return corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_MANIFESTLESS
	default:
		return corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_UNSPECIFIED
	}
}

// SourceKindString 返回来源类型枚举对应的规范蛇形字符串。
func SourceKindString(k corev1.ExternalPluginSourceKind) string {
	switch k {
	case corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH:
		return "local_path"
	case corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_GIT_REPO:
		return "git_repo"
	case corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_MARKETPLACE_URL:
		return "marketplace_url"
	case corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CLAUDE_CACHE:
		return "claude_cache"
	case corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CODEX_CACHE:
		return "codex_cache"
	default:
		return "unspecified"
	}
}

// SourceKindFromString 将字符串解析为来源类型枚举。
func SourceKindFromString(s string) corev1.ExternalPluginSourceKind {
	switch s {
	case "local_path":
		return corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH
	case "git_repo":
		return corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_GIT_REPO
	case "marketplace_url":
		return corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_MARKETPLACE_URL
	case "claude_cache":
		return corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CLAUDE_CACHE
	case "codex_cache":
		return corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CODEX_CACHE
	default:
		return corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_UNSPECIFIED
	}
}

// ==============================
// 私有中间扫描与转换载体
// ==============================

type skillDirSource struct {
	SkillName string
	SrcDir    string
}

type commandSkillMapping struct {
	CommandName string
	SkillName   string
	Description string
	Content     string
}

type preservedAgentFile struct {
	Name        string
	RelFile     string
	SrcPath     string
	Description string
}

type parsedMcpServer struct {
	OrigName              string
	Transport             string
	Command               string
	Args                  []string
	Cwd                   string
	URL                   string
	Headers               map[string]string
	Env                   map[string]string
	EnvVars               []string
	StartupTimeoutSec     int
	ToolTimeoutSec        int
	ToolApprovalOverrides map[string]string
}
