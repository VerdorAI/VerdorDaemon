package market

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/importer"
)

// ==============================
// 导出常量与协议标识
// ==============================

// 市场协议标识、内置官方源、信任分级与安全配额上限常量（依据 design/0037）。
const (
	MarketOriginFileName      = ".verdor-market.json"       // 插件目录内的市场来源锁文件名（独立于 manifest.json）
	MarketProtocolV1          = "verdor-market.v1"          // 市场源协议版本标识
	DefaultOfficialSourceID   = "official"                  // 官方内置市场源固定 ID
	DefaultOfficialSourceName = "Verdor 官方市场"               // 官方内置市场源默认展示名
	DefaultOfficialSourceURL  = "https://plugins.verdor.dev" // 官方内置市场源默认地址

	SourceKindHTTPAPI               = "http_api"                // 动态 HTTP API 市场源协议形态
	SourceKindStaticIndex           = "static_index"            // 纯静态 JSON 索引市场源协议形态
	SourceKindAgentMarketplaceGit   = "agent_marketplace_git"   // Claude Code / Codex 插件市场 Git 仓库源
	SourceKindAgentMarketplaceURL   = "agent_marketplace_url"   // Claude Code / Codex 插件市场 marketplace.json URL 源
	SourceKindAgentMarketplaceLocal = "agent_marketplace_local" // Claude Code / Codex 插件市场本地目录源

	TrustTierT0 = "T0" // 纯声明文档（无 scripts / 无 MCP）
	TrustTierT1 = "T1" // 远程受控连接（纯 HTTP/SSE MCP）
	TrustTierT2 = "T2" // 沙箱扩展（wazero WASM 插件）
	TrustTierT3 = "T3" // 本机高权执行（gRPC 原生二进制 / stdio MCP / .mcpb / 含 scripts Skill）

	MaxCatalogResponseBytes  int64 = 16 * 1024 * 1024  // 单次目录或静态索引 JSON 响应体积上限（16 MiB）
	MaxArtifactDownloadBytes int64 = 128 * 1024 * 1024 // 单个分发包下载体积上限（128 MiB）
	MaxExtractedTotalBytes   int64 = 256 * 1024 * 1024 // 单个 Zip 包累计解压字节上限（256 MiB）
	MaxExtractedFiles              = 4096              // 单个 Zip 包允许的最大文件条目数

	DefaultHTTPTimeout     = 12 * time.Second  // 元数据、目录与更新接口默认短超时
	DefaultDownloadTimeout = 120 * time.Second // 包体下载默认超时
	DefaultIndexCacheTTL   = 60 * time.Second  // 静态索引本地内存短缓存有效期
)

// ==============================
// 导出市场来源锁文件与序列化读写
// ==============================

// MarketOriginFile 对应插件根目录下的 `.verdor-market.json` 市场来源锁文件（design/0037 §三.3）。
//
// 该文件独立于 `manifest.json`，用于追踪市场源、版本与包体 SHA-256 指纹而不污染 `manifest_hash`。
type MarketOriginFile struct {
	SchemaVersion    int    `json:"schemaVersion"`    // 锁文件格式版本（当前固定为 1）
	SourceID         string `json:"sourceId"`         // 市场源 ID（如 "official" 或私有源 ID）
	ListingID        string `json:"listingId"`        // 市场条目 ID（如 "verdor/linear-workbench"）
	Section          string `json:"section"`          // 市场分区："plugins" | "mcp_skills"
	Kind             string `json:"kind"`             // 资产类型："wasm_plugin" | "grpc_plugin" | "bundle_plugin" | "mcp_server" | "skill"
	InstalledVersion string `json:"installedVersion"` // 安装时的版本号
	ArtifactTarget   string `json:"artifactTarget"`   // 安装选中的平台目标（"any" 或 "<os>-<arch>"）
	ArtifactSHA256   string `json:"artifactSha256"`   // 安装包体的 SHA-256 十六进制摘要
	TrustTier        string `json:"trustTier"`        // 安装时推导的静态风险等级（T0–T3）
	InstalledAt      string `json:"installedAt"`      // 安装完成的 RFC3339 UTC 时间戳
}

// ToProto 将 [MarketOriginFile] 转换为 gRPC 消息 [*corev1.MarketPluginOrigin]。
func (o *MarketOriginFile) ToProto() *corev1.MarketPluginOrigin {
	if o == nil {
		return nil
	}
	return &corev1.MarketPluginOrigin{
		SourceId:         o.SourceID,
		ListingId:        o.ListingID,
		Section:          o.Section,
		Kind:             o.Kind,
		InstalledVersion: o.InstalledVersion,
		ArtifactTarget:   o.ArtifactTarget,
		ArtifactSha256:   o.ArtifactSHA256,
		TrustTier:        o.TrustTier,
		InstalledAt:      o.InstalledAt,
	}
}

// LoadMarketOrigin 读取 pluginDir 下的 `.verdor-market.json`；文件不存在时返回 (nil, nil)。
//
// 严格拒绝符号链接、Windows Reparse Point 或非常规文件，防止通过恶意链接读取宿主敏感文件。
func LoadMarketOrigin(pluginDir string) (*MarketOriginFile, error) {
	dir := strings.TrimSpace(pluginDir)
	if dir == "" {
		return nil, nil
	}
	target := filepath.Join(dir, MarketOriginFileName)
	info, err := os.Lstat(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("stat %s: %w", MarketOriginFileName, err)
	}
	if isSymlinkOrReparsePoint(target, info) || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s must be a regular file (symlinks and reparse points forbidden)", target)
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", MarketOriginFileName, err)
	}
	var origin MarketOriginFile
	if err := json.Unmarshal(raw, &origin); err != nil {
		return nil, fmt.Errorf("parse %s: %w", MarketOriginFileName, err)
	}
	if origin.SchemaVersion != 1 || strings.TrimSpace(origin.SourceID) == "" || strings.TrimSpace(origin.ListingID) == "" {
		return nil, fmt.Errorf("invalid %s: missing required fields", MarketOriginFileName)
	}
	return &origin, nil
}

// WriteMarketOrigin 将 origin 以跨平台私密权限原子写入 pluginDir 下的 `.verdor-market.json`。
func WriteMarketOrigin(pluginDir string, origin MarketOriginFile) error {
	if origin.SchemaVersion == 0 {
		origin.SchemaVersion = 1
	}
	if strings.TrimSpace(origin.InstalledAt) == "" {
		origin.InstalledAt = time.Now().UTC().Format(time.RFC3339)
	}
	payload, err := json.MarshalIndent(origin, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal %s: %w", MarketOriginFileName, err)
	}
	payload = append(payload, '\n')
	return writePrivateFileAtomic(pluginDir, MarketOriginFileName, payload)
}

// ==============================
// 导出 verdor-market.v1 线协议结构
// ==============================

// SnapshotWire 映射静态索引文件 `verdor-market.index.json` 或 `GET /api/v1/snapshot` 载荷。
type SnapshotWire struct {
	SchemaVersion int            `json:"schemaVersion,omitempty"`
	Protocol      string         `json:"protocol,omitempty"`
	SourceName    string         `json:"sourceName,omitempty"`
	GeneratedAt   string         `json:"generatedAt,omitempty"`
	Items         []ListingWire  `json:"items"`
	Advisories    []AdvisoryWire `json:"advisories,omitempty"`
}

// MetaResponseWire 映射 `GET /api/v1/meta` 握手自省响应。
type MetaResponseWire struct {
	Protocol       string   `json:"protocol"`
	Name           string   `json:"name,omitempty"`
	Sections       []string `json:"sections,omitempty"`
	Ed25519Pubkeys []string `json:"ed25519_pubkeys,omitempty"`
	ETag           string   `json:"etag,omitempty"`
	ItemCount      uint32   `json:"itemCount,omitempty"`
}

// CatalogResponseWire 映射 `GET /api/v1/catalog` 分页浏览与检索响应。
type CatalogResponseWire struct {
	Items         []ListingWire `json:"items"`
	NextCursor    string        `json:"nextCursor,omitempty"`
	TotalEstimate uint32        `json:"totalEstimate,omitempty"`
}

// ListingWire 映射市场条目的统一清单与详情 JSON 结构（对齐 design/0037 `listing.json`）。
type ListingWire struct {
	SchemaVersion     int                  `json:"schemaVersion,omitempty"`
	ID                string               `json:"id"`
	Section           string               `json:"section"`
	Kind              string               `json:"kind"`
	DisplayName       string               `json:"displayName"`
	Summary           string               `json:"summary,omitempty"`
	ProvidesSummary   string               `json:"providesSummary,omitempty"`
	Author            string               `json:"author,omitempty"`
	Categories        []string             `json:"categories,omitempty"`
	Tags              []string             `json:"tags,omitempty"`
	License           string               `json:"license,omitempty"`
	Homepage          string               `json:"homepage,omitempty"`
	Repository        string               `json:"repository,omitempty"`
	IconURL           string               `json:"iconUrl,omitempty"`
	OverviewMarkdown  string               `json:"overviewMarkdown,omitempty"`
	TrustTier         string               `json:"trustTier,omitempty"`
	VerificationBadge string               `json:"verificationBadge,omitempty"`
	LatestVersion     string               `json:"latestVersion,omitempty"`
	UpdatedAt         string               `json:"updatedAt,omitempty"`
	PopularScore      int                  `json:"popularScore,omitempty"`
	Status            string               `json:"status,omitempty"`
	HasScripts        bool                 `json:"hasScripts,omitempty"`
	Compat            *CompatWire          `json:"compat,omitempty"`
	Abilities         *AbilitiesWire       `json:"abilities,omitempty"`
	Permissions       []string             `json:"permissions,omitempty"`
	McpServers        []McpServerWire      `json:"mcpServers,omitempty"`
	EnvRequirements   []EnvRequirementWire `json:"envRequirements,omitempty"`
	Versions          []VersionWire        `json:"versions,omitempty"`
	Advisory          *AdvisoryWire        `json:"advisory,omitempty"`
	Ecosystem         string               `json:"ecosystem,omitempty"`       // 可选生态标识："verdor" | "claude_code" | "codex"
	MarketplaceName   string               `json:"marketplaceName,omitempty"` // 所属市场名（如 "ai-marketplace"）
	SkillCount        uint32               `json:"skillCount,omitempty"`
	McpCount          uint32               `json:"mcpCount,omitempty"`
	CommandCount      uint32               `json:"commandCount,omitempty"`
	AgentCount        uint32               `json:"agentCount,omitempty"`
	HookCount         uint32               `json:"hookCount,omitempty"`
	BundleComponents  []BundleComponentWire `json:"bundleComponents,omitempty"`
	AgentPluginSource string               `json:"-"` // 内部暂存：本地/克隆仓内已物化的插件目录路径
	AgentSelector     string               `json:"-"` // 内部暂存：marketplace 内对应 plugin selector
	AgentRevision     string               `json:"-"` // 内部暂存：Git HEAD / 缓存版本修订号
}

// BundleComponentWire 描述完整插件包内的单个能力模块，用于向客户端透传插件构成清单。
type BundleComponentWire struct {
	Kind        string `json:"kind"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	RelPath     string `json:"relPath,omitempty"`
	SupportMode string `json:"supportMode"`
}

// IsAgentMarketplaceKind 报告 kind 是否属于 Claude Code / Codex Agent 插件市场源协议形态。
func IsAgentMarketplaceKind(kind string) bool {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case SourceKindAgentMarketplaceGit, SourceKindAgentMarketplaceURL, SourceKindAgentMarketplaceLocal:
		return true
	default:
		return false
	}
}

// CompatWire 描述市场条目声明的最低宿主版本与协议版本约束。
type CompatWire struct {
	MinDaemonVersion  string `json:"minDaemonVersion,omitempty"`
	MinPluginProtocol uint32 `json:"minPluginProtocol,omitempty"`
}

// AbilitiesWire 描述市场条目提供与依赖的开放能力列表。
type AbilitiesWire struct {
	Provides []string `json:"provides,omitempty"`
	Uses     []string `json:"uses,omitempty"`
}

// VersionWire 描述单个发布版本及其多平台分发资产表。
type VersionWire struct {
	Version           string         `json:"version"`
	PublishedAt       string         `json:"publishedAt,omitempty"`
	ReleaseNotes      string         `json:"releaseNotes,omitempty"`
	Status            string         `json:"status,omitempty"` // "live" | "unlisted" | "yanked"
	MinDaemonVersion  string         `json:"minDaemonVersion,omitempty"`
	MinPluginProtocol uint32         `json:"minPluginProtocol,omitempty"`
	HasScripts        bool                 `json:"hasScripts,omitempty"`
	EnvRequirements   []EnvRequirementWire `json:"envRequirements,omitempty"`
	Advisory          *AdvisoryWire        `json:"advisory,omitempty"`
	Artifacts         []ArtifactWire       `json:"artifacts,omitempty"`
}

// ArtifactWire 描述某个平台目标下的具体分发资产。
type ArtifactWire struct {
	Target     string `json:"target"`               // "any" | "darwin-arm64" | ...
	Format     string `json:"format"`               // "vpkg_zip" | "mcpb" | "skill_zip" | "remote_mcp" | "npm_pkg" | "pypi_pkg" | "oci_pkg"
	URL        string `json:"url,omitempty"`        // 主下载地址或远端 MCP URL
	MirrorURL  string `json:"mirrorUrl,omitempty"`  // 可选 R2/镜像降级下载地址
	PackageRef string `json:"packageRef,omitempty"` // 可选包管理器引用（npm/pypi/oci），缺省回退 URL
	SHA256     string `json:"sha256,omitempty"`     // 产物 SHA-256 十六进制摘要
	SizeBytes  uint64 `json:"sizeBytes,omitempty"`  // 产物字节大小
	Signature  string `json:"signature,omitempty"`  // 可选 Ed25519 签名（hex 或 base64）
}

// McpServerWire 描述市场条目声明的 MCP 服务器元数据。
type McpServerWire struct {
	ID                string            `json:"id,omitempty"`
	Name              string            `json:"name"`
	Transport         string            `json:"transport"` // "stdio" | "http" | "sse"
	Command           string            `json:"command,omitempty"`
	Args              []string          `json:"args,omitempty"`
	Cwd               string            `json:"cwd,omitempty"`
	URL               string            `json:"url,omitempty"`
	Headers           map[string]string `json:"headers,omitempty"`
	Env               map[string]string `json:"env,omitempty"`
	StartupTimeoutSec int               `json:"startupTimeoutSec,omitempty"`
	ToolTimeoutSec    int               `json:"toolTimeoutSec,omitempty"`
}

// EnvRequirementWire 描述市场条目安装前需提示用户配置的环境变量。
type EnvRequirementWire struct {
	Name         string   `json:"name"`
	Required     bool     `json:"required,omitempty"`
	DefaultValue string   `json:"defaultValue,omitempty"`
	ReferencedBy []string `json:"referencedBy,omitempty"`
}

// AdvisoryWire 描述安全撤回（yanked）或风险通告记录。
type AdvisoryWire struct {
	ListingID        string   `json:"listingId,omitempty"`
	AffectedVersions []string `json:"affectedVersions,omitempty"`
	Severity         string   `json:"severity,omitempty"` // "critical" | "high" | "medium" | "low"
	Reason           string   `json:"reason,omitempty"`
	Yanked           bool     `json:"yanked,omitempty"`
}

// UpdatesCheckRequestWire 映射 `POST /api/v1/updates/check` 请求体。
type UpdatesCheckRequestWire struct {
	OS            string                 `json:"os"`
	Arch          string                 `json:"arch"`
	DaemonVersion string                 `json:"daemonVersion,omitempty"`
	Items         []UpdatesCheckItemWire `json:"items"`
}

// UpdatesCheckItemWire 表示待批量比对的单条已装市场项。
type UpdatesCheckItemWire struct {
	ID      string `json:"id"`
	Version string `json:"version"`
	SHA256  string `json:"sha256,omitempty"`
}

// UpdatesCheckResponseWire 映射 `POST /api/v1/updates/check` 响应体。
type UpdatesCheckResponseWire struct {
	Updates []UpdatesCheckResultWire `json:"updates"`
}

// UpdatesCheckResultWire 表示单条市场项的更新与撤回检测结果。
type UpdatesCheckResultWire struct {
	ID               string `json:"id"`
	LatestVersion    string `json:"latestVersion,omitempty"`
	UpdateAvailable  bool   `json:"updateAvailable"`
	Yanked           bool   `json:"yanked"`
	AdvisorySeverity string `json:"advisorySeverity,omitempty"`
	AdvisoryReason   string `json:"advisoryReason,omitempty"`
}

// ==============================
// 导出服务配置与实例定义
// ==============================

// StagedValidationResult 保存外层宿主校验器对 staging 目录执行 `LoadManifest` 后的结果。
type StagedValidationResult struct {
	ManifestHash        string   // 清单与入口文件联合 SHA-256 哈希
	DeclaredPermissions []string // 插件清单静态声明的全部权限
	RuntimeKind         string   // 校验后的真实运行时类型（grpc / wasm / mcp / assets）
}

// InstallResult 汇总一次 [Service.InstallItem] 完成原子落盘后的结果，供外层 [Broker] 写入授权与广播通知。
type InstallResult struct {
	PluginID                  string                 // 最终落盘的全局插件 ID
	PluginDir                 string                 // 最终落盘目录路径
	Origin                    MarketOriginFile       // 已落盘的 `.verdor-market.json` 锁内容
	Inspection                *corev1.MarketInspection // 预审快照（含最终生效的 trust_tier）
	EffectiveTrustTier        string                 // 结合解压后真实内容二次核定的信任等级（T0–T3）
	RequiresExecutionApproval bool                   // 是否需要显式执行批准（T3 或含 stdio MCP / scripts）
	ManifestHash              string                 // 宿主校验返回的清单哈希
	DeclaredPermissions       []string               // 宿主校验返回的声明权限列表
}

// ServiceConfig 配置 [Service] 的外部持久化源管理器、目录布局、HTTP 客户端与宿主校验钩子。
type ServiceConfig struct {
	Sources        contracts.MarketSourceManager                        // 可选：持久化 settings.json 中 market_sources[] 的管理器（为 nil 时使用内置内存表）
	HomeDir        string                                               // 可选：用户主目录，用于只读自动发现本机 ~/.claude 与 ~/.codex 插件市场源
	PluginsDir     string                                               // 全局插件安装根目录（~/.verdor/daemon/plugins）
	PluginDataDir  string                                               // 插件隔离数据根目录（~/.verdor/daemon/plugin-data），同时承载 _market_auth/secrets.json
	StateDir       string                                               // 守护进程宿主状态目录（用于 <stateDir>/market-staging/<rand>/）
	DaemonVersion  string                                               // 当前 VerdorDaemon 版本号（用于兼容性比对与更新请求）
	TargetOS       string                                               // 目标操作系统覆盖项（为空默认 runtime.GOOS）
	TargetArch     string                                               // 目标体系结构覆盖项（为空默认 runtime.GOARCH）
	HTTPClient     *http.Client                                         // 可选：元数据与目录请求客户端（缺省使用 DefaultHTTPTimeout）
	DownloadClient *http.Client                                         // 可选：包体下载客户端（缺省使用 DefaultDownloadTimeout）
	NetworkProxy   *netproxy.Manager                                    // 可选：全链路网络代理中枢（ProfileApp / ScopeApp）
	IndexCacheTTL  time.Duration                                        // 静态索引内存缓存 TTL（缺省 DefaultIndexCacheTTL）
	LoadSecrets    func(pluginID string) (map[string]string, error)     // 可选：读取已有插件隔离密钥以填充 env_requirements.is_set
	SaveSecrets    func(pluginDataDir string, values map[string]string) error // 可选：持久化插件隔离密钥
	ValidateStaged func(stagedDir string) (StagedValidationResult, error)     // 可选：切入前校验 staging 目录中的 manifest.json
}

// Service 是 VerdorDaemon 多源扩展市场的核心引擎，负责源管理、多源检索、预审、强校验安装与更新检查。
type Service struct {
	cfg                  ServiceConfig
	httpClient           *http.Client
	downloadClient       *http.Client
	customHTTPClient     bool
	customDownloadClient bool
	proxyMgr             *netproxy.Manager
	targetOS             string
	targetArch           string
	indexCacheTTL        time.Duration

	mu               sync.RWMutex
	memSources       []contracts.MarketSourceConfig   // 当 cfg.Sources 为 nil 时的内存源表
	sourceStats      map[string]*sourceRuntimeStatus  // 按 sourceID 记录的最近同步状态与错误
	indexCache       map[string]*cachedStaticSnapshot // 按 sourceID 缓存的静态索引快照与 ETag
	settingsProvider func(context.Context) contracts.ResolvedMarketplaceSettings
	overrideStore    contracts.ExternalDiscoveryOverrideStore
	homeDir          string
}

type sourceRuntimeStatus struct {
	ItemCount        uint32
	LastSyncedUnixMs int64
	LastError        string
}

type cachedStaticSnapshot struct {
	ETag      string
	FetchedAt time.Time
	Snapshot  *SnapshotWire
}

// NewService 根据 cfg 构造就绪的多源市场 [Service]。
func NewService(cfg ServiceConfig) *Service {
	httpClient := hardenRedirectAuthClient(cfg.HTTPClient, DefaultHTTPTimeout)
	dlClient := hardenRedirectAuthClient(cfg.DownloadClient, DefaultDownloadTimeout)
	targetOS := strings.TrimSpace(cfg.TargetOS)
	if targetOS == "" {
		targetOS = runtime.GOOS
	}
	targetArch := strings.TrimSpace(cfg.TargetArch)
	if targetArch == "" {
		targetArch = runtime.GOARCH
	}
	ttl := cfg.IndexCacheTTL
	if ttl <= 0 {
		ttl = DefaultIndexCacheTTL
	}

	svc := &Service{
		cfg:                  cfg,
		httpClient:           httpClient,
		downloadClient:       dlClient,
		customHTTPClient:     cfg.HTTPClient != nil,
		customDownloadClient: cfg.DownloadClient != nil,
		targetOS:             targetOS,
		targetArch:           targetArch,
		indexCacheTTL:        ttl,
		memSources:           []contracts.MarketSourceConfig{DefaultOfficialSource()},
		sourceStats:          make(map[string]*sourceRuntimeStatus),
		indexCache:           make(map[string]*cachedStaticSnapshot),
		homeDir:              strings.TrimSpace(cfg.HomeDir),
	}
	if cfg.NetworkProxy != nil {
		svc.SetNetworkProxy(cfg.NetworkProxy)
	}
	return svc
}

// SetNetworkProxy 注入或更新市场服务使用的全链路网络代理中枢（ProfileApp / ScopeApp），
// 同步切换目录查询客户端、包体下载客户端与 Agent 市场 Git/导入通道（design/0089 §4.1）。
func (s *Service) SetNetworkProxy(mgr *netproxy.Manager) {
	if s == nil {
		return
	}
	var newHTTP, newDL *http.Client
	if mgr != nil {
		newHTTP = hardenRedirectAuthClient(mgr.HTTPClient(netproxy.ProfileApp, DefaultHTTPTimeout), DefaultHTTPTimeout)
		newDL = hardenRedirectAuthClient(mgr.HTTPClient(netproxy.ProfileApp, DefaultDownloadTimeout), DefaultDownloadTimeout)
	} else {
		newHTTP = hardenRedirectAuthClient(nil, DefaultHTTPTimeout)
		newDL = hardenRedirectAuthClient(nil, DefaultDownloadTimeout)
	}
	s.mu.Lock()
	s.proxyMgr = mgr
	if !s.customHTTPClient {
		s.httpClient = newHTTP
	}
	if !s.customDownloadClient {
		s.downloadClient = newDL
	}
	s.mu.Unlock()
}

func (s *Service) currentHTTPClient() *http.Client {
	s.mu.RLock()
	cli := s.httpClient
	s.mu.RUnlock()
	return cli
}

func (s *Service) currentDownloadClient() *http.Client {
	s.mu.RLock()
	cli := s.downloadClient
	s.mu.RUnlock()
	return cli
}

func (s *Service) currentNetworkProxy() *netproxy.Manager {
	s.mu.RLock()
	mgr := s.proxyMgr
	s.mu.RUnlock()
	return mgr
}

func (s *Service) gitProcessEnv() []string {
	mgr := s.currentNetworkProxy()
	var env []string
	if mgr != nil {
		env = mgr.ApplyProcessEnv(os.Environ(), netproxy.ScopeApp)
	} else {
		env = os.Environ()
	}
	return append(env, "GIT_TERMINAL_PROMPT=0")
}

func (s *Service) importerFetchOptions() importer.FetchOptions {
	s.mu.RLock()
	mgr := s.proxyMgr
	httpCli := s.httpClient
	customHTTP := s.customHTTPClient
	s.mu.RUnlock()

	var opts importer.FetchOptions
	if mgr != nil {
		opts.HTTPClient = httpCli
		opts.GitEnv = mgr.ApplyProcessEnv(os.Environ(), netproxy.ScopeApp)
	} else if customHTTP {
		opts.HTTPClient = httpCli
	}
	return opts
}

// DefaultOfficialSource 返回内置默认官方市场源配置（`https://plugins.verdor.dev`，默认双区聚合 `hybrid`）。
func DefaultOfficialSource() contracts.MarketSourceConfig {
	return contracts.MarketSourceConfig{
		ID:      DefaultOfficialSourceID,
		Name:    DefaultOfficialSourceName,
		Kind:    SourceKindHTTPAPI,
		URL:     DefaultOfficialSourceURL,
		Enabled: true,
		Builtin: true,
		Scope:   contracts.MarketSourceScopeHybrid,
	}
}

// ==============================
// 私有跨平台文件操作、标识符校验与工具辅助
// ==============================

var (
	sourceIDRegex  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,47}$`)
	pluginIDRegex  = regexp.MustCompile(`^[a-z][a-z0-9-]{1,47}$`)
	sha256HexRegex = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)
	reservedPrefix = []string{"verdor-", "core-", "builtin-", "system-"}
)

func isReservedPluginID(id string) bool {
	lower := strings.ToLower(strings.TrimSpace(id))
	for _, p := range reservedPrefix {
		if strings.HasPrefix(lower, p) {
			return true
		}
	}
	return false
}

func ensurePrivateRealDir(dir string) error {
	clean := strings.TrimSpace(dir)
	if clean == "" {
		return errors.New("directory path is empty")
	}
	if err := os.MkdirAll(clean, privateDirPerm); err != nil {
		return fmt.Errorf("create private dir %q: %w", clean, err)
	}
	info, err := os.Lstat(clean)
	if err != nil {
		return fmt.Errorf("stat private dir %q: %w", clean, err)
	}
	if isSymlinkOrReparsePoint(clean, info) || !info.IsDir() {
		return fmt.Errorf("private dir %q must be a real directory (symlinks and reparse points forbidden)", clean)
	}
	hardenPrivateDir(clean)
	return nil
}

func writePrivateFileAtomic(dir, filename string, data []byte) error {
	if err := ensurePrivateRealDir(dir); err != nil {
		return err
	}
	target := filepath.Join(dir, filename)
	if st, err := os.Lstat(target); err == nil {
		if isSymlinkOrReparsePoint(target, st) || !st.Mode().IsRegular() {
			return fmt.Errorf("target file %q must be a regular file (symlinks and reparse points forbidden)", target)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat target file %q: %w", target, err)
	}

	tmp, err := os.CreateTemp(dir, ".tmp-"+filename+"-*")
	if err != nil {
		return fmt.Errorf("create temp file for %s: %w", filename, err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(privateFilePerm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Rename(tmpName, target); err != nil {
		return fmt.Errorf("rename temp file to %s: %w", target, err)
	}
	cleanup = false
	if st, err := os.Lstat(target); err == nil {
		hardenPrivateFile(target, st)
	}
	return nil
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func (s *Service) resolveStagingRoot() string {
	if st := strings.TrimSpace(s.cfg.StateDir); st != "" {
		return filepath.Join(st, "market-staging")
	}
	return filepath.Join(os.TempDir(), "verdor-market-staging")
}

func (s *Service) resolveAuthSecretsDir() string {
	if base := strings.TrimSpace(s.cfg.PluginDataDir); base != "" {
		return filepath.Join(base, "_market_auth")
	}
	if st := strings.TrimSpace(s.cfg.StateDir); st != "" {
		return filepath.Join(st, "_market_auth")
	}
	return filepath.Join(os.TempDir(), "verdor-market-auth")
}

func (s *Service) platformTarget() string {
	return s.targetOS + "-" + s.targetArch
}
