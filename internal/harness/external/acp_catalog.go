package external

import (
	"runtime"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出 25 款精选原生态 ACP 目录定义（design/0046）
// ==============================

// ACP 多路复用策略与托管安装载体常量。
const (
	ACPMultiplexAutoByCapability = "auto_by_capability" // 须同时满足既有 supportsClose && (supportsLoad || supportsResume) + HTTP MCP 双重硬门禁
	ACPMultiplexDedicatedOnly    = "dedicated_only"     // 保守强制 1:1 独占进程

	ACPInstallCarrierBinary    = "binary"     // 官方预编译归档或裸二进制
	ACPInstallCarrierNPMPrefix = "npm-prefix" // 本地隔离 npm 前缀安装（读取 package.json "bin"）
	ACPInstallCarrierUVTool    = "uv-tool"    // 本地隔离 uv 工具目录安装
)

// ACPProviderProfile 声明单个精选原生态 ACP 外部软件的静态元数据、Local-First 探针与托管分发规则。
//
// 硬红线约束（design/0046）：
//   - Claude Code 与 Codex 必须走各自原生适配，严禁收录 claude-acp / codex-acp / pi-acp；
//   - 剔除偏企业项（IBM Bob / Cortex Code / Poolside / Muse Code）与 D 组小众长尾，严格收口为 25 款。
type ACPProviderProfile struct {
	ProviderID          string                    // 全局唯一规范逻辑助手标识（如 "gemini"、"kimi-code"、"deepseek-harness"、"opencode"）
	RegistryID          string                    // 官方 ACP Registry (registry.json) 中对应的唯一 ID（未入库直连 npm-prefix 白名单项可为空）
	DisplayName         string                    // 面向用户展示的品牌名称（遵守 spec/0007 零协议黑话）
	Group               corev1.HarnessGroup       // 生态分组（国际 / 国内 / 顶级开源）
	Tier                corev1.HarnessCatalogTier // 展示层级（featured 置顶 / curated 折叠）
	Order               int                       // 同组同层级内的确定性排列顺位
	BinaryCandidates    []string                  // 本机 PATH 与常见目录优先探测的可执行文件名列表
	FingerprintKeywords []string                  // 对短通用命令（如 duo/kimi/qoder/dsh）执行 --help 核验的 OR 关键词集合（严禁含命令本身防重名误放）
	ACPArgs             []string                  // 启动原生 ACP stdio 服务时的默认参数
	DefaultEnv          map[string]string         // 默认注入子进程的环境变量（如禁用后台自更新或开启默认模型）
	NonStreamingOutput  bool                      // 代理是否仅在消息提交后整段返回（无逐 token 流式 delta，如官方 dsh --profile acp）
	InstallCarrier      string                    // 托管下载器优先载体（binary / npm-prefix / uv-tool）
	NPXPackage          string                    // 对应 npm 包名（供 npm-prefix 托管安装与显式 npx 按需开关复用）
	NPXBinName          string                    // 多 bin npm 包时优先匹配的可执行入口名（空时取 package.json 首项）
	UVXPackage          string                    // 对应 PyPI 包名（供 uv-tool 托管安装与显式 uvx 按需开关复用）
	UVXBinName          string                    // uv 工具安装后的入口可执行文件名
	MultiplexingPolicy  string                    // auto_by_capability 或 dedicated_only
	IconKey             string                    // 前端品牌图标键（映射至 aiBrandRegistry.ts）
	InstallHint         string                    // 官方手动安装命令提示
	HomepageURL         string                    // 官方文档或主页链接
	UnsupportedOS       []string                  // 官方 Registry 明确不提供二进制包的 GOOS 列表（如 kiro 无 windows）
}

// UsesDirectNPMManagedInstall 判断该白名单 Profile 是否走不依赖官方 ACP Registry 的受控直连 npm-prefix 托管通道。
func (p ACPProviderProfile) UsesDirectNPMManagedInstall() bool {
	return strings.TrimSpace(p.RegistryID) == "" &&
		p.InstallCarrier == ACPInstallCarrierNPMPrefix &&
		strings.TrimSpace(p.NPXPackage) != ""
}

// SupportsManagedInstallForOS 判断当前操作系统下该 Profile 是否支持一键托管安装。
func (p ACPProviderProfile) SupportsManagedInstallForOS(goos string) bool {
	if strings.TrimSpace(p.InstallCarrier) == "" {
		return false
	}
	if strings.TrimSpace(p.RegistryID) == "" {
		return p.UsesDirectNPMManagedInstall()
	}
	if p.InstallCarrier == ACPInstallCarrierBinary {
		cur := strings.ToLower(strings.TrimSpace(goos))
		if cur == "" {
			cur = runtime.GOOS
		}
		for _, bad := range p.UnsupportedOS {
			if strings.EqualFold(strings.TrimSpace(bad), cur) {
				return false
			}
		}
	}
	return true
}

// OnDemandRunner 返回该 Profile 支持的显式按需包运行器类型（"npx" / "uvx" / ""）。
func (p ACPProviderProfile) OnDemandRunner() string {
	if strings.TrimSpace(p.NPXPackage) != "" {
		return "npx"
	}
	if strings.TrimSpace(p.UVXPackage) != "" {
		return "uvx"
	}
	return ""
}

// CuratedACPProfiles 返回经过团队裁决并逐条核验的 25 款精选原生态 ACP 软件白名单拷贝。
// 包含：国际一线 12 款（含 Antigravity）、国内头部 7 款（含 DeepSeek Harness）、顶级开源 6 款。
func CuratedACPProfiles() []ACPProviderProfile {
	out := make([]ACPProviderProfile, len(curatedACPProfiles))
	for i, p := range curatedACPProfiles {
		out[i] = cloneACPProviderProfile(p)
	}
	return out
}

// LookupCuratedACPProfile 按规范 provider_id 查找精选目录中的 Profile。
func LookupCuratedACPProfile(providerID string) (ACPProviderProfile, bool) {
	pid := strings.ToLower(strings.TrimSpace(providerID))
	for _, p := range curatedACPProfiles {
		if p.ProviderID == pid {
			return cloneACPProviderProfile(p), true
		}
	}
	return ACPProviderProfile{}, false
}

// LookupCuratedACPProfileByRegistryID 按官方 registry_id 查找精选目录中的 Profile（托管下载器白名单过滤使用）。
// 显式拒绝空字符串，防止无 RegistryID 的白名单直连 npm 条目被空串误命中。
func LookupCuratedACPProfileByRegistryID(registryID string) (ACPProviderProfile, bool) {
	rid := strings.ToLower(strings.TrimSpace(registryID))
	if rid == "" {
		return ACPProviderProfile{}, false
	}
	for _, p := range curatedACPProfiles {
		if strings.EqualFold(p.RegistryID, rid) {
			return cloneACPProviderProfile(p), true
		}
	}
	return ACPProviderProfile{}, false
}

// ==============================
// 私有精选静态白名单表（严格 25 款）
// ==============================

var curatedACPProfiles = []ACPProviderProfile{
	// ---------- 国际一线原生态 ACP（12 款，含 Antigravity，已剔除偏企业项） ----------
	{
		ProviderID:         "antigravity",
		RegistryID:         "antigravity-acp",
		DisplayName:        "Google Antigravity",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              10,
		BinaryCandidates:   []string{"agy"},
		ACPArgs:            []string{"acp", "--stdio"},
		InstallCarrier:     ACPInstallCarrierBinary,
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "antigravity",
		InstallHint:        "参见 https://antigravity.google/docs/ide/extensions 安装 agy CLI",
		HomepageURL:        "https://antigravity.google/docs/ide/extensions",
	},
	{
		ProviderID:         "gemini",
		RegistryID:         "gemini",
		DisplayName:        "Gemini CLI",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              20,
		BinaryCandidates:   []string{"gemini"},
		ACPArgs:            []string{"--acp"},
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "@google/gemini-cli",
		NPXBinName:         "gemini",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "gemini",
		InstallHint:        "npm install -g @google/gemini-cli",
		HomepageURL:        "https://geminicli.com",
	},
	{
		ProviderID:         "cursor",
		RegistryID:         "cursor",
		DisplayName:        "Cursor",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              30,
		BinaryCandidates:   []string{"cursor-agent"},
		ACPArgs:            []string{"acp"},
		InstallCarrier:     ACPInstallCarrierBinary,
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "cursor",
		InstallHint:        "curl https://cursor.com/install -fsS | bash",
		HomepageURL:        "https://cursor.com/docs/cli/acp",
	},
	{
		ProviderID:         "copilot",
		RegistryID:         "github-copilot-cli",
		DisplayName:        "GitHub Copilot",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              40,
		BinaryCandidates:   []string{"copilot"},
		ACPArgs:            []string{"--acp"},
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "@github/copilot",
		NPXBinName:         "copilot",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "githubcopilot",
		InstallHint:        "npm install -g @github/copilot",
		HomepageURL:        "https://github.com/features/copilot/cli/",
	},
	{
		ProviderID:         "kiro",
		RegistryID:         "kiro",
		DisplayName:        "Kiro CLI",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              50,
		BinaryCandidates:   []string{"kiro-cli"},
		ACPArgs:            []string{"acp"},
		InstallCarrier:     ACPInstallCarrierBinary,
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "aws",
		InstallHint:        "curl -fsSL https://cli.kiro.dev/install | bash",
		HomepageURL:        "https://kiro.dev/docs/cli/acp/",
		UnsupportedOS:      []string{"windows"},
	},
	{
		ProviderID:         "junie",
		RegistryID:         "junie",
		DisplayName:        "JetBrains Junie",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              60,
		BinaryCandidates:   []string{"junie"},
		ACPArgs:            []string{"--acp=true"},
		InstallCarrier:     ACPInstallCarrierBinary,
		MultiplexingPolicy: ACPMultiplexDedicatedOnly,
		IconKey:            "jetbrains",
		InstallHint:        "参见 https://junie.jetbrains.com 安装 Junie CLI",
		HomepageURL:        "https://junie.jetbrains.com",
	},
	{
		ProviderID:         "devin",
		RegistryID:         "devin",
		DisplayName:        "Devin CLI",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_CURATED,
		Order:              70,
		BinaryCandidates:   []string{"devin"},
		ACPArgs:            []string{"acp"},
		InstallCarrier:     ACPInstallCarrierBinary,
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "devin",
		InstallHint:        "参见 https://docs.devin.ai/cli 安装 Devin CLI",
		HomepageURL:        "https://docs.devin.ai/cli",
	},
	{
		ProviderID:         "grok",
		RegistryID:         "grok-build",
		DisplayName:        "Grok Build",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_CURATED,
		Order:              80,
		BinaryCandidates:   []string{"grok"},
		ACPArgs:            []string{"agent", "stdio"},
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "@xai-official/grok",
		NPXBinName:         "grok",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "grok",
		InstallHint:        "npm install -g @xai-official/grok",
		HomepageURL:        "https://x.ai/cli",
	},
	{
		ProviderID:         "mistral-vibe",
		RegistryID:         "mistral-vibe",
		DisplayName:        "Mistral Vibe",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_CURATED,
		Order:              90,
		BinaryCandidates:   []string{"vibe-acp"},
		ACPArgs:            nil,
		InstallCarrier:     ACPInstallCarrierBinary,
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "mistral",
		InstallHint:        "uv tool install mistral-vibe",
		HomepageURL:        "https://mistral.ai/products/vibe",
	},
	{
		ProviderID:       "factory-droid",
		RegistryID:       "factory-droid",
		DisplayName:      "Factory Droid",
		Group:            corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:             corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_CURATED,
		Order:            100,
		BinaryCandidates: []string{"droid"},
		ACPArgs:          []string{"exec", "--output-format", "acp-daemon"},
		DefaultEnv: map[string]string{
			"DROID_DISABLE_AUTO_UPDATE":         "true",
			"FACTORY_DROID_AUTO_UPDATE_ENABLED": "false",
		},
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "droid",
		NPXBinName:         "droid",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "factory",
		InstallHint:        "npm install -g droid",
		HomepageURL:        "https://factory.ai/product/cli",
	},
	{
		ProviderID:       "auggie",
		RegistryID:       "auggie",
		DisplayName:      "Auggie CLI",
		Group:            corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:             corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_CURATED,
		Order:            110,
		BinaryCandidates: []string{"auggie"},
		ACPArgs:          []string{"--acp"},
		DefaultEnv: map[string]string{
			"AUGMENT_DISABLE_AUTO_UPDATE": "1",
		},
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "@augmentcode/auggie",
		NPXBinName:         "auggie",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "augment",
		InstallHint:        "npm install -g @augmentcode/auggie",
		HomepageURL:        "https://www.augmentcode.com/",
	},
	{
		ProviderID:          "gitlab-duo",
		RegistryID:          "gitlab-duo",
		DisplayName:         "GitLab Duo",
		Group:               corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:                corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_CURATED,
		Order:               120,
		BinaryCandidates:    []string{"duo"},
		FingerprintKeywords: []string{"gitlab", "duo", "acp"},
		ACPArgs:             []string{"acp"},
		InstallCarrier:      ACPInstallCarrierBinary,
		MultiplexingPolicy:  ACPMultiplexDedicatedOnly,
		IconKey:             "gitlab",
		InstallHint:         "参见 GitLab Duo CLI 文档下载 duo 二进制",
		HomepageURL:         "https://docs.gitlab.com/user/gitlab_duo_cli/use/#use-the-gitlab-duo-cli-in-an-acp-client",
	},

	// ---------- 国内头部原生态 ACP（7 款） ----------
	{
		ProviderID:          "kimi-code",
		RegistryID:          "kimi-code",
		DisplayName:         "Kimi Code",
		Group:               corev1.HarnessGroup_HARNESS_GROUP_DOMESTIC,
		Tier:                corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:               10,
		BinaryCandidates:    []string{"kimi", "kimi-code"},
		FingerprintKeywords: []string{"kimi", "acp"},
		ACPArgs:             []string{"acp"},
		InstallCarrier:      ACPInstallCarrierNPMPrefix,
		NPXPackage:          "@moonshot-ai/kimi-code",
		NPXBinName:          "kimi",
		MultiplexingPolicy:  ACPMultiplexAutoByCapability,
		IconKey:             "kimi",
		InstallHint:         "npm install -g @moonshot-ai/kimi-code",
		HomepageURL:         "https://moonshotai.github.io/kimi-code/",
	},
	{
		ProviderID:         "qwen-code",
		RegistryID:         "qwen-code",
		DisplayName:        "Qwen Code",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_DOMESTIC,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              20,
		BinaryCandidates:   []string{"qwen"},
		ACPArgs:            []string{"--acp", "--experimental-skills"},
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "@qwen-code/qwen-code",
		NPXBinName:         "qwen",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "qwen",
		InstallHint:        "npm install -g @qwen-code/qwen-code",
		HomepageURL:        "https://qwenlm.github.io/qwen-code-docs/en/users/overview",
	},
	{
		ProviderID:         "codebuddy-code",
		RegistryID:         "codebuddy-code",
		DisplayName:        "Codebuddy Code",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_DOMESTIC,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              30,
		BinaryCandidates:   []string{"codebuddy"},
		ACPArgs:            []string{"--acp"},
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "@tencent-ai/codebuddy-code",
		NPXBinName:         "codebuddy",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "tencentcloud",
		InstallHint:        "npm install -g @tencent-ai/codebuddy-code",
		HomepageURL:        "https://www.codebuddy.cn/cli/",
	},
	{
		ProviderID:         "minimax-code",
		RegistryID:         "minimax-code",
		DisplayName:        "MiniMax Code",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_DOMESTIC,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              40,
		BinaryCandidates:   []string{"minimax-code", "code-acp"},
		ACPArgs:            []string{"acp"},
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "@minimax-ai/code-acp",
		NPXBinName:         "code-acp",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "minimax",
		InstallHint:        "npm install -g @minimax-ai/code-acp",
		HomepageURL:        "https://agent.minimax.io",
	},
	{
		ProviderID:          "qoder",
		RegistryID:          "qoder",
		DisplayName:         "Qoder CLI",
		Group:               corev1.HarnessGroup_HARNESS_GROUP_DOMESTIC,
		Tier:                corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:               50,
		BinaryCandidates:    []string{"qodercli", "qoder"},
		FingerprintKeywords: []string{"qoder", "acp"},
		ACPArgs:             []string{"--acp"},
		InstallCarrier:      ACPInstallCarrierNPMPrefix,
		NPXPackage:          "@qoder-ai/qodercli",
		NPXBinName:          "qodercli",
		MultiplexingPolicy:  ACPMultiplexAutoByCapability,
		IconKey:             "qoder",
		InstallHint:         "npm install -g @qoder-ai/qodercli",
		HomepageURL:         "https://qoder.com",
	},
	{
		ProviderID:          "deepseek-harness",
		RegistryID:          "",
		DisplayName:         "DeepSeek Harness",
		Group:               corev1.HarnessGroup_HARNESS_GROUP_DOMESTIC,
		Tier:                corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:               55,
		BinaryCandidates:    []string{"dsh"},
		FingerprintKeywords: []string{"deepseek harness", "deepseek"},
		ACPArgs:             []string{"--profile", "acp"},
		NonStreamingOutput:  true,
		InstallCarrier:      ACPInstallCarrierNPMPrefix,
		NPXPackage:          "@deepseek-ai/dsh",
		NPXBinName:          "dsh",
		MultiplexingPolicy:  ACPMultiplexAutoByCapability,
		IconKey:             "deepseek",
		InstallHint:         "npm install -g @deepseek-ai/dsh（需 Node.js >= 24.22.3）",
		HomepageURL:         "https://github.com/deepseek-ai/deepseek-harness",
	},
	{
		ProviderID:         "dimcode",
		RegistryID:         "dimcode",
		DisplayName:        "DimCode",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_DOMESTIC,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_CURATED,
		Order:              60,
		BinaryCandidates:   []string{"dimcode"},
		ACPArgs:            []string{"acp"},
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "dimcode",
		NPXBinName:         "dimcode",
		MultiplexingPolicy: ACPMultiplexDedicatedOnly,
		IconKey:            "dimcode",
		InstallHint:        "npm install -g dimcode",
		HomepageURL:        "https://dimagent.cn/",
	},

	// ---------- 顶级开源多模型原生态 ACP（6 款） ----------
	{
		ProviderID:         "opencode",
		RegistryID:         "opencode",
		DisplayName:        "OpenCode",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_OPEN_SOURCE,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              10,
		BinaryCandidates:   []string{"opencode"},
		ACPArgs:            []string{"acp"},
		InstallCarrier:     ACPInstallCarrierBinary,
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "opencode",
		InstallHint:        "brew install opencode 或 curl -fsSL https://opencode.ai/install | bash",
		HomepageURL:        "https://opencode.ai",
	},
	{
		ProviderID:         "cline",
		RegistryID:         "cline",
		DisplayName:        "Cline",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_OPEN_SOURCE,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              20,
		BinaryCandidates:   []string{"cline"},
		ACPArgs:            []string{"--acp"},
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "cline",
		NPXBinName:         "cline",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "cline",
		InstallHint:        "npm install -g cline",
		HomepageURL:        "https://cline.bot/cli",
	},
	{
		ProviderID:         "kilo",
		RegistryID:         "kilo",
		DisplayName:        "Kilo Code",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_OPEN_SOURCE,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              30,
		BinaryCandidates:   []string{"kilo"},
		ACPArgs:            []string{"acp"},
		InstallCarrier:     ACPInstallCarrierBinary,
		NPXPackage:         "@kilocode/cli",
		NPXBinName:         "kilo",
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "kilocode",
		InstallHint:        "npm install -g @kilocode/cli",
		HomepageURL:        "https://kilo.ai/",
	},
	{
		ProviderID:         "goose",
		RegistryID:         "goose",
		DisplayName:        "Block Goose",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_OPEN_SOURCE,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		Order:              40,
		BinaryCandidates:   []string{"goose"},
		ACPArgs:            []string{"acp"},
		InstallCarrier:     ACPInstallCarrierBinary,
		MultiplexingPolicy: ACPMultiplexAutoByCapability,
		IconKey:            "goose",
		InstallHint:        "brew install block/tap/goose",
		HomepageURL:        "https://block.github.io/goose/",
	},
	{
		ProviderID:         "deepagents",
		RegistryID:         "deepagents",
		DisplayName:        "LangChain DeepAgents",
		Group:              corev1.HarnessGroup_HARNESS_GROUP_OPEN_SOURCE,
		Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_CURATED,
		Order:              50,
		BinaryCandidates:   []string{"deepagents-acp"},
		ACPArgs:            nil,
		InstallCarrier:     ACPInstallCarrierNPMPrefix,
		NPXPackage:         "deepagents-acp",
		NPXBinName:         "deepagents-acp",
		MultiplexingPolicy: ACPMultiplexDedicatedOnly,
		IconKey:            "langchain",
		InstallHint:        "npm install -g deepagents-acp",
		HomepageURL:        "https://docs.langchain.com/oss/javascript/deepagents/overview",
	},
	{
		ProviderID:       "fast-agent",
		RegistryID:       "fast-agent",
		DisplayName:      "fast-agent",
		Group:            corev1.HarnessGroup_HARNESS_GROUP_OPEN_SOURCE,
		Tier:             corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_CURATED,
		Order:            60,
		BinaryCandidates: []string{"fast-agent-acp"},
		ACPArgs:          []string{"-x"},
		DefaultEnv: map[string]string{
			"FAST_AGENT_MODEL": "codexplan",
		},
		InstallCarrier:     ACPInstallCarrierUVTool,
		UVXPackage:         "fast-agent-acp",
		UVXBinName:         "fast-agent-acp",
		MultiplexingPolicy: ACPMultiplexDedicatedOnly,
		IconKey:            "fastagent",
		InstallHint:        "uv tool install fast-agent-acp",
		HomepageURL:        "https://fast-agent.ai",
	},
}

func cloneACPProviderProfile(p ACPProviderProfile) ACPProviderProfile {
	cp := p
	cp.BinaryCandidates = append([]string(nil), p.BinaryCandidates...)
	cp.FingerprintKeywords = append([]string(nil), p.FingerprintKeywords...)
	cp.ACPArgs = append([]string(nil), p.ACPArgs...)
	cp.UnsupportedOS = append([]string(nil), p.UnsupportedOS...)
	if len(p.DefaultEnv) > 0 {
		cp.DefaultEnv = make(map[string]string, len(p.DefaultEnv))
		for k, v := range p.DefaultEnv {
			cp.DefaultEnv[k] = v
		}
	}
	return cp
}
