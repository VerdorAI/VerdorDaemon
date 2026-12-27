package modelcatalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

const (
	// DefaultEndpointURL 是 models.dev 公开模型元信息 API 端点。
	DefaultEndpointURL = "https://models.dev/api.json"
	// DefaultTTL 是本地精简缓存的默认刷新周期（24 小时）。
	DefaultTTL = 24 * time.Hour

	cacheSchemaVersion   = 1
	cacheFilename        = "model-catalog-cache.json"
	maxResponseBodyBytes = 32 << 20 // 32 MiB 防护上限
	defaultHTTPTimeout   = 12 * time.Second
	refreshCooldown      = 5 * time.Minute
	privateDirPerm       = 0o700
)

// Options 配置 [Catalog] 的本地缓存路径、远端端点与刷新策略。
type Options struct {
	StateDir         string            // 宿主机私有状态目录（如 ~/.verdor/daemon/hosts/<hash>/state）
	EndpointURL      string            // 可选覆盖模型目录拉取地址，默认 [DefaultEndpointURL]
	TTL              time.Duration     // 缓存有效期，默认 24 小时
	HTTPClient       *http.Client      // 可选自定义 HTTP 客户端（测试或代理注入）
	NetworkProxy     *netproxy.Manager // 可选全链路网络代理中枢（ProfileApp；未显式传入 HTTPClient 时生效）
	DisableAutoFetch bool              // 禁用后台自动拉取（单测纯离线场景使用）
	Now              func() time.Time  // 可选时钟源注入
}

// ModelCost 表示从 models.dev 提取的每百万 Token 美元计费单价。
type ModelCost struct {
	Input      float64 `json:"input,omitempty"`
	Output     float64 `json:"output,omitempty"`
	CacheRead  float64 `json:"cache_read,omitempty"`
	CacheWrite float64 `json:"cache_write,omitempty"`
}

// CompactModelSpec 表示裁剪后缓存在本地的单个模型核心元信息。
type CompactModelSpec struct {
	ID               string     `json:"id"`
	CanonicalID      string     `json:"canonical_id,omitempty"`
	Name             string     `json:"name,omitempty"`
	Family           string     `json:"family,omitempty"`
	Reasoning        bool       `json:"reasoning,omitempty"`
	ReasoningEfforts []string   `json:"reasoning_efforts,omitempty"`
	Attachment       bool       `json:"attachment,omitempty"`
	ToolCall         bool       `json:"tool_call,omitempty"`
	StructuredOutput bool       `json:"structured_output,omitempty"`
	InputModalities  []string   `json:"input_modalities,omitempty"`
	OutputModalities []string   `json:"output_modalities,omitempty"`
	ContextWindow    uint64     `json:"context_window,omitempty"`
	InputLimit       uint64     `json:"input_limit,omitempty"`
	MaxTokens        uint64     `json:"max_tokens,omitempty"`
	Cost             *ModelCost `json:"cost,omitempty"`
	Status           string     `json:"status,omitempty"`
}

// DiskCache 表示持久化至宿主机状态目录的精简模型目录缓存快照。
type DiskCache struct {
	SchemaVersion   int                           `json:"schema_version"`
	SourceURL       string                        `json:"source_url"`
	ETag            string                        `json:"etag,omitempty"`
	FetchedAtUnixMs int64                         `json:"fetched_at_unix_ms"`
	Providers       map[string][]CompactModelSpec `json:"providers"`
}

// 上下文上限解析来源常量（对齐 design/0069 §1 五级优先级）。
const (
	MatchSourceExplicit         = "explicit"
	MatchSourceNativeCodex      = "native_codex"
	MatchSourceCatalogRef       = "catalog_ref"
	MatchSourceCatalogRefCached = "catalog_ref_cached"
	MatchSourceRuntime          = "runtime"
	MatchSourceUpstream         = "upstream"
	MatchSourceNativePi         = "native_pi"
	MatchSourceCatalogAuto      = "catalog_auto"

	// AntigravityGoogleMaxContextWindow 是 Google Antigravity 渠道对 Google/Gemini 系模型施加的实际上下文上限（512K = 524,288 Token）。
	// 底层 Gemini 模型原生支持 1M（1,048,576），但通过 Antigravity 渠道调用时受平台约束上限为 512K（Claude 等非 Google 模型不受此限制）。
	AntigravityGoogleMaxContextWindow uint64 = 512 * 1024
)

// MatchResult 描述模型目录查询命中结果及其归属的目录提供商键。
type MatchResult struct {
	MatchedProvider string
	CatalogRef      string
	Model           CompactModelSpec
}

// EffectiveSpecInput 定义跨四引擎统一五级上下文解析函数 [ResolveEffectiveSpec] 的输入参数。
type EffectiveSpecInput struct {
	ScopeProviderID      string // 统一键空间：Bamboo 取具体服务商 ID，外部引擎取 codex / claude-code / pi / acpID
	AccountID            string // 可选多账号 ID（空串表示默认/全账号）
	ModelID              string // 原始模型 ID（兼容 Pi `<subProvider>/<bare>` 与 `provider::model`）
	NativeContextWindow  uint64 // 可选：Codex config.toml 原生 model_context_window 或 Pi models.json 原生 contextWindow
	NativeSource         string // 可选：[MatchSourceNativeCodex]（优先级 1）或 [MatchSourceNativePi]（优先级 3）
	RuntimeContextWindow uint64 // 可选：已过滤非原生假 200k 后的上游权威运行时/接口上限
	RuntimeSource        string // 可选：[MatchSourceRuntime] 或 [MatchSourceUpstream]
	IncludeCandidates    bool   // 未命中时是否同时产出 Top 推荐候选
	CandidateLimit       int    // 推荐候选条数上限（默认 5）
}

// EffectiveSpecResult 描述 [ResolveEffectiveSpec] 的最终权威解析结果。
type EffectiveSpecResult struct {
	Matched             bool
	MatchedProvider     string
	MatchSource         string
	CatalogRef          string
	ContextWindow       uint64
	MaxTokens           uint64
	DisplayName         string
	CachedContextWindow uint64
	Model               *corev1.ModelDefinition
	Candidates          []*corev1.ModelCatalogCandidate
}

// NativeContextLookupFunc 供调用方按 (scopeProviderID, accountID, modelID) 提供原生配置上限（如 Codex config.toml / Pi models.json）。
type NativeContextLookupFunc func(scopeProviderID, accountID, modelID string) (contextWindow uint64, source string)

// UnmatchedQueryObserver 供调用方记录近期未命中的查询（驱动未识别概览观测集）。
type UnmatchedQueryObserver func(scopeProviderID, accountID, modelID string)

// Catalog 管理 models.dev 模型元信息目录的内存索引、本地安全缓存与异步刷新。
type Catalog struct {
	stateDir         string
	cachePath        string
	endpointURL      string
	ttl              time.Duration
	httpClient       *http.Client
	disableAutoFetch bool
	now              func() time.Time

	mu              sync.RWMutex
	index           *catalogIndex
	etag            string
	fetchedAtUnixMs int64
	lastAttempt     time.Time

	refreshMu       sync.Mutex
	refreshInFlight bool
	bgMu            sync.Mutex
	bgCancel        context.CancelFunc
	bgWG            sync.WaitGroup
	closed          bool
}

// New 创建 [Catalog] 实例并尝试同步加载已有本地缓存；本地缓存缺失或损坏时静默以空索引启动，绝不阻塞。
func New(opts Options) *Catalog {
	endpoint := strings.TrimSpace(opts.EndpointURL)
	if endpoint == "" {
		endpoint = DefaultEndpointURL
	}
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	client := opts.HTTPClient
	if client == nil && opts.NetworkProxy != nil {
		client = opts.NetworkProxy.HTTPClient(netproxy.ProfileApp, defaultHTTPTimeout)
	}
	if client == nil {
		client = &http.Client{Timeout: defaultHTTPTimeout}
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	stateDir := strings.TrimSpace(opts.StateDir)
	var cachePath string
	if stateDir != "" {
		stateDir = filepath.Clean(stateDir)
		cachePath = filepath.Join(stateDir, cacheFilename)
	}

	c := &Catalog{
		stateDir:         stateDir,
		cachePath:        cachePath,
		endpointURL:      endpoint,
		ttl:              ttl,
		httpClient:       client,
		disableAutoFetch: opts.DisableAutoFetch,
		now:              nowFn,
	}
	c.loadDiskCacheBestEffort()
	return c
}

// WithHTTPClient 替换目录刷新使用的 [http.Client]（供单元测试或自定义传输注入）。
func (c *Catalog) WithHTTPClient(client *http.Client) *Catalog {
	if c == nil || client == nil {
		return c
	}
	c.mu.Lock()
	c.httpClient = client
	c.mu.Unlock()
	return c
}

// SetNetworkProxy 注入或更新全链路网络代理中枢（ProfileApp），使模型目录刷新实时走动态代理（design/0089 §4.1）。
func (c *Catalog) SetNetworkProxy(mgr *netproxy.Manager) {
	if c == nil {
		return
	}
	var cli *http.Client
	if mgr != nil {
		cli = mgr.HTTPClient(netproxy.ProfileApp, defaultHTTPTimeout)
	} else {
		cli = &http.Client{Timeout: defaultHTTPTimeout}
	}
	c.mu.Lock()
	c.httpClient = cli
	c.mu.Unlock()
}

// WithNetworkProxy 以链式调用注入全链路网络代理中枢。
func (c *Catalog) WithNetworkProxy(mgr *netproxy.Manager) *Catalog {
	c.SetNetworkProxy(mgr)
	return c
}

// Status 返回当前内存模型索引的最近更新时间戳、收录模型数与数据来源标记。
func (c *Catalog) Status() (updatedUnixMs int64, modelCount int, source string) {
	if c == nil {
		return 0, 0, "unavailable"
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.index == nil || c.index.modelCount == 0 {
		return c.fetchedAtUnixMs, 0, "empty"
	}
	return c.fetchedAtUnixMs, c.index.modelCount, c.endpointURL
}

// Lookup 按 providerID 与 modelID 执行四级归一化匹配，返回匹配到的模型元信息副本。
func (c *Catalog) Lookup(providerID, modelID string) (*MatchResult, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	idx := c.index
	c.mu.RUnlock()
	return idx.lookup(providerID, modelID)
}

// LookupByRef 按稳定绑定键 `<provider>/<model_id>` 查找基准模型；下架改名时回退 canonical_id 与归一化匹配。
func (c *Catalog) LookupByRef(catalogRef string) (*MatchResult, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	idx := c.index
	c.mu.RUnlock()
	return idx.lookupByRef(catalogRef)
}

// Close 取消在途后台刷新并等待其退出，避免守护进程或测试结束后的孤儿协程写盘。
func (c *Catalog) Close() {
	if c == nil {
		return
	}
	c.bgMu.Lock()
	c.closed = true
	cancel := c.bgCancel
	c.bgMu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.bgWG.Wait()
}

// EnsureFreshAsync 当本地缓存为空或已超过 TTL 时，以非阻塞单飞方式触发后台异步更新。
func (c *Catalog) EnsureFreshAsync(ctx context.Context) {
	if c == nil || c.disableAutoFetch {
		return
	}
	now := c.now()
	c.mu.RLock()
	hasIndex := c.index != nil && c.index.modelCount > 0
	fetchedAt := time.UnixMilli(c.fetchedAtUnixMs)
	lastAttempt := c.lastAttempt
	c.mu.RUnlock()

	if hasIndex && c.fetchedAtUnixMs > 0 && now.Sub(fetchedAt) < c.ttl {
		return
	}
	if !lastAttempt.IsZero() && now.Sub(lastAttempt) < refreshCooldown {
		return
	}

	c.bgMu.Lock()
	if c.closed {
		c.bgMu.Unlock()
		return
	}
	c.refreshMu.Lock()
	if c.refreshInFlight {
		c.refreshMu.Unlock()
		c.bgMu.Unlock()
		return
	}
	c.refreshInFlight = true
	c.refreshMu.Unlock()

	fetchCtx, cancel := context.WithTimeout(context.Background(), defaultHTTPTimeout+2*time.Second)
	c.bgCancel = cancel
	c.bgWG.Add(1)
	c.bgMu.Unlock()

	go func() {
		defer func() {
			cancel()
			c.refreshMu.Lock()
			c.refreshInFlight = false
			c.refreshMu.Unlock()
			c.bgWG.Done()
		}()
		_ = c.Refresh(fetchCtx)
	}()
}

// Refresh 同步向 models.dev 拉取最新模型目录并原子落盘缓存；支持 ETag 304 复用。
func (c *Catalog) Refresh(ctx context.Context) error {
	if c == nil {
		return errors.New("modelcatalog: catalog is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := c.now()
	c.mu.Lock()
	c.lastAttempt = now
	prevETag := c.etag
	hasIndex := c.index != nil && c.index.modelCount > 0
	c.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpointURL, nil)
	if err != nil {
		return fmt.Errorf("modelcatalog: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "VerdorDaemon/1.0")
	if prevETag != "" && hasIndex {
		req.Header.Set("If-None-Match", prevETag)
	}

	c.mu.RLock()
	client := c.httpClient
	c.mu.RUnlock()
	if client == nil {
		client = &http.Client{Timeout: defaultHTTPTimeout}
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("modelcatalog: fetch %s: %w", c.endpointURL, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotModified && hasIndex {
		nowMs := c.now().UnixMilli()
		c.mu.Lock()
		c.fetchedAtUnixMs = nowMs
		if newETag := strings.TrimSpace(resp.Header.Get("ETag")); newETag != "" {
			c.etag = newETag
		}
		c.mu.Unlock()
		_ = c.persistCurrentCacheBestEffort()
		return nil
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("modelcatalog: upstream HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	if err != nil {
		return fmt.Errorf("modelcatalog: read body: %w", err)
	}

	providers, err := parseModelsDevPayload(body)
	if err != nil {
		return err
	}
	idx := buildCatalogIndex(providers)
	nowMs := c.now().UnixMilli()
	etag := strings.TrimSpace(resp.Header.Get("ETag"))
	if etag == "" {
		etag = prevETag
	}

	c.mu.Lock()
	c.index = idx
	c.etag = etag
	c.fetchedAtUnixMs = nowMs
	c.mu.Unlock()

	if c.cachePath != "" {
		_ = c.writeDiskCache(&DiskCache{
			SchemaVersion:   cacheSchemaVersion,
			SourceURL:       c.endpointURL,
			ETag:            etag,
			FetchedAtUnixMs: nowMs,
			Providers:       providers,
		})
	}
	return nil
}

// EnrichConfigSummary 按非破坏性补全原则，为 GetConfigSummaryResponse 中缺省的模型元信息回填目录数据。
// 用户在 models.json 中已显式配置的字段始终保持更高优先级，并精确打标 match_source 防止保存回写误固化。
func (c *Catalog) EnrichConfigSummary(resp *corev1.GetConfigSummaryResponse) {
	c.EnrichConfigSummaryWithModels(resp, nil)
}

// EnrichConfigSummaryWithModels 结合 models.json（含 model_catalog_bindings）与目录缓存，为 GetConfigSummaryResponse 精确富化并标注 match_source。
func (c *Catalog) EnrichConfigSummaryWithModels(resp *corev1.GetConfigSummaryResponse, modelsCfg *contracts.ModelsConfig) {
	if resp == nil {
		return
	}
	for _, prov := range resp.GetProviders() {
		if prov == nil {
			continue
		}
		pid := strings.TrimSpace(prov.GetProviderId())
		for _, mdl := range prov.GetModels() {
			c.enrichModelDefWithModels(pid, mdl, modelsCfg)
		}
	}
}

// EnrichModelDefinition 使用目录匹配结果非破坏性地补全单条 [corev1.ModelDefinition] 的缺省字段并打标 match_source。
func (c *Catalog) EnrichModelDefinition(providerID string, def *corev1.ModelDefinition) {
	c.enrichModelDefWithModels(providerID, def, nil)
}

func (c *Catalog) enrichModelDefWithModels(providerID string, def *corev1.ModelDefinition, modelsCfg *contracts.ModelsConfig) {
	if def == nil || strings.TrimSpace(def.GetId()) == "" {
		return
	}
	// 1. 若模型本身已有显式 ContextWindow（来自 models.json 原始配置），锁定 explicit 来源并仅补全其余缺失能力字段。
	if def.GetContextWindow() > 0 {
		if strings.TrimSpace(def.GetMatchSource()) == "" {
			def.MatchSource = MatchSourceExplicit
		}
		if c != nil {
			if ref := strings.TrimSpace(def.GetCatalogRef()); ref != "" {
				if match, ok := c.LookupByRef(ref); ok {
					applySpecToModelDef(def, match.Model, false)
				}
			} else if match, ok := c.Lookup(providerID, def.GetId()); ok {
				applySpecToModelDef(def, match.Model, false)
			}
		}
		return
	}

	// 2. 检查条目自身 catalog_ref 或顶层 model_catalog_bindings。
	specRes := ResolveEffectiveSpec(modelsCfg, c, EffectiveSpecInput{
		ScopeProviderID: providerID,
		ModelID:         def.GetId(),
	})
	if ref := strings.TrimSpace(def.GetCatalogRef()); ref != "" && !specRes.Matched {
		if c != nil {
			if match, ok := c.LookupByRef(ref); ok {
				applySpecToModelDef(def, match.Model, false)
				def.MatchSource = MatchSourceCatalogRef
				if def.CachedContextWindow == 0 {
					def.CachedContextWindow = match.Model.ContextWindow
				}
				return
			}
		}
		if def.GetCachedContextWindow() > 0 {
			def.ContextWindow = def.GetCachedContextWindow()
			def.MatchSource = MatchSourceCatalogRefCached
			return
		}
	}
	if specRes.Matched && specRes.Model != nil {
		applyProtoModelDefFallback(def, specRes.Model)
		if specRes.ContextWindow > 0 {
			def.ContextWindow = specRes.ContextWindow
		}
		def.MatchSource = specRes.MatchSource
		if specRes.CatalogRef != "" {
			def.CatalogRef = specRes.CatalogRef
		}
		if specRes.CachedContextWindow > 0 && def.CachedContextWindow == 0 {
			def.CachedContextWindow = specRes.CachedContextWindow
		}
	}
}

// ToProtoModelDef 将命中条目转换为完整的 [corev1.ModelDefinition] 消息。
func ToProtoModelDef(queryModelID string, spec CompactModelSpec) *corev1.ModelDefinition {
	def := &corev1.ModelDefinition{
		Id: strings.TrimSpace(queryModelID),
	}
	if def.Id == "" {
		def.Id = spec.ID
	}
	applySpecToModelDef(def, spec, true)
	return def
}

// ResolveEffectiveSpec 按 design/0069 §1 五级权威优先级跨四引擎解析单个模型的有效上下文上限与能力规格。
// 优先级：1 用户显式上限（Bamboo/Binding/Codex原生）> 2 catalog_ref（含离线快照兜底）> 3 原生配置/上游权威实报 > 4 catalog_auto > 5 未识别(0)。
func ResolveEffectiveSpec(modelsCfg *contracts.ModelsConfig, cat *Catalog, in EffectiveSpecInput) EffectiveSpecResult {
	scopeProv := normalizeScopeProviderID(in.ScopeProviderID)
	accountID := normalizeAccountScope(in.AccountID)
	rawModel := strings.TrimSpace(in.ModelID)
	if rawModel == "" {
		return EffectiveSpecResult{}
	}

	// 提取兼容模型标识：同时支持 `provider::model` 与 Pi `<subProvider>/<bareModel>` 形态。
	if sep := strings.Index(rawModel, "::"); sep > 0 && sep < len(rawModel)-2 {
		if scopeProv == "" {
			scopeProv = normalizeScopeProviderID(rawModel[:sep])
		}
		rawModel = strings.TrimSpace(rawModel[sep+2:])
	}
	barePiModel := ""
	if scopeProv == "pi" {
		if slash := strings.IndexByte(rawModel, '/'); slash > 0 && slash < len(rawModel)-1 {
			barePiModel = strings.TrimSpace(rawModel[slash+1:])
		}
	}

	// 查找本地 Bamboo 模型条目与顶层 model_catalog_bindings。
	localProv, localEntry, hasLocalEntry := lookupLocalModelEntryStrict(modelsCfg, scopeProv, rawModel)
	binding, hasBinding := lookupCatalogBinding(modelsCfg, scopeProv, accountID, rawModel, barePiModel)

	// --- 优先级 1：用户显式填写的上下文上限 ---
	// 1a. Bamboo providers.<pid>.models[] 显式 ContextWindow
	if hasLocalEntry && localEntry.ContextWindow > 0 {
		def := modelEntryToProto(localEntry)
		def.MatchSource = MatchSourceExplicit
		if cat != nil {
			if ref := strings.TrimSpace(localEntry.CatalogRef); ref != "" {
				if m, ok := cat.LookupByRef(ref); ok {
					applySpecToModelDef(def, m.Model, false)
				}
			} else if m, ok := cat.Lookup(localProv, localEntry.ID); ok {
				applySpecToModelDef(def, m.Model, false)
			}
		}
		return EffectiveSpecResult{
			Matched:             true,
			MatchedProvider:     localProv,
			MatchSource:         MatchSourceExplicit,
			CatalogRef:          strings.TrimSpace(localEntry.CatalogRef),
			ContextWindow:       def.GetContextWindow(),
			MaxTokens:           def.GetMaxTokens(),
			DisplayName:         firstNonEmpty(def.GetName(), localEntry.ID),
			CachedContextWindow: localEntry.CachedContextWindow,
			Model:               def,
		}
	}
	// 1b. models.json 顶层 model_catalog_bindings 显式 ContextWindow
	if hasBinding && binding.ContextWindow > 0 {
		def := &corev1.ModelDefinition{
			Id:                  rawModel,
			Name:                firstNonEmpty(binding.DisplayName, rawModel),
			ContextWindow:       binding.ContextWindow,
			MaxTokens:           binding.CachedMaxTokens,
			CatalogRef:          strings.TrimSpace(binding.CatalogRef),
			MatchSource:         MatchSourceExplicit,
			CachedContextWindow: binding.CachedContextWindow,
		}
		if cat != nil && strings.TrimSpace(binding.CatalogRef) != "" {
			if m, ok := cat.LookupByRef(binding.CatalogRef); ok {
				applySpecToModelDef(def, m.Model, false)
			}
		}
		return EffectiveSpecResult{
			Matched:             true,
			MatchedProvider:     firstNonEmpty(binding.ScopeProviderID, scopeProv),
			MatchSource:         MatchSourceExplicit,
			CatalogRef:          strings.TrimSpace(binding.CatalogRef),
			ContextWindow:       def.GetContextWindow(),
			MaxTokens:           def.GetMaxTokens(),
			DisplayName:         def.GetName(),
			CachedContextWindow: binding.CachedContextWindow,
			Model:               def,
		}
	}
	// 1c. Codex config.toml 原生显式 model_context_window
	if in.NativeSource == MatchSourceNativeCodex && in.NativeContextWindow > 0 {
		def := &corev1.ModelDefinition{
			Id:            rawModel,
			Name:          rawModel,
			ContextWindow: in.NativeContextWindow,
			MatchSource:   MatchSourceNativeCodex,
		}
		if cat != nil {
			if m, ok := cat.Lookup(scopeProv, rawModel); ok {
				applySpecToModelDef(def, m.Model, false)
			}
		}
		return EffectiveSpecResult{
			Matched:         true,
			MatchedProvider: firstNonEmpty(scopeProv, "codex"),
			MatchSource:     MatchSourceNativeCodex,
			ContextWindow:   in.NativeContextWindow,
			MaxTokens:       def.GetMaxTokens(),
			DisplayName:     firstNonEmpty(def.GetName(), rawModel),
			Model:           def,
		}
	}

	// --- 优先级 2：用户选择的标准清单映射 catalog_ref（含离线只读快照兜底） ---
	if hasLocalEntry && strings.TrimSpace(localEntry.CatalogRef) != "" {
		if res, ok := resolveCatalogRefWithSnapshot(cat, rawModel, localProv, localEntry.Name, localEntry.CatalogRef, localEntry.CachedContextWindow, localEntry.MaxTokens, ""); ok {
			if localEntry.Reasoning {
				res.Model.Reasoning = true
			}
			if len(localEntry.Input) > 0 && len(res.Model.Input) == 0 {
				res.Model.Input = append([]string(nil), localEntry.Input...)
			}
			return applyAntigravityGoogleContextCap(scopeProv, rawModel, res)
		}
	}
	if hasBinding && strings.TrimSpace(binding.CatalogRef) != "" {
		if res, ok := resolveCatalogRefWithSnapshot(cat, rawModel, firstNonEmpty(binding.ScopeProviderID, scopeProv), binding.DisplayName, binding.CatalogRef, binding.CachedContextWindow, binding.CachedMaxTokens, binding.CachedDisplayName); ok {
			return applyAntigravityGoogleContextCap(scopeProv, rawModel, res)
		}
	}

	// --- 优先级 3：原生配置（Pi models.json）或上游运行时权威实报 ---
	if in.NativeSource == MatchSourceNativePi && in.NativeContextWindow > 0 {
		def := &corev1.ModelDefinition{
			Id:            rawModel,
			Name:          rawModel,
			ContextWindow: in.NativeContextWindow,
			MatchSource:   MatchSourceNativePi,
		}
		if cat != nil {
			if m, ok := lookupWithPiFallback(cat, scopeProv, rawModel, barePiModel); ok {
				applySpecToModelDef(def, m.Model, false)
			}
		}
		return applyAntigravityGoogleContextCap(scopeProv, rawModel, EffectiveSpecResult{
			Matched:         true,
			MatchedProvider: firstNonEmpty(scopeProv, "pi"),
			MatchSource:     MatchSourceNativePi,
			ContextWindow:   in.NativeContextWindow,
			MaxTokens:       def.GetMaxTokens(),
			DisplayName:     firstNonEmpty(def.GetName(), rawModel),
			Model:           def,
		})
	}
	if in.RuntimeContextWindow > 0 {
		src := strings.TrimSpace(in.RuntimeSource)
		if src == "" {
			src = MatchSourceRuntime
		}
		def := &corev1.ModelDefinition{
			Id:            rawModel,
			Name:          rawModel,
			ContextWindow: in.RuntimeContextWindow,
			MatchSource:   src,
		}
		matchedProv := scopeProv
		if cat != nil {
			if m, ok := lookupWithPiFallback(cat, scopeProv, rawModel, barePiModel); ok {
				applySpecToModelDef(def, m.Model, false)
				if m.MatchedProvider != "" {
					matchedProv = m.MatchedProvider
				}
			}
		}
		return applyAntigravityGoogleContextCap(scopeProv, rawModel, EffectiveSpecResult{
			Matched:         true,
			MatchedProvider: matchedProv,
			MatchSource:     src,
			ContextWindow:   in.RuntimeContextWindow,
			MaxTokens:       def.GetMaxTokens(),
			DisplayName:     firstNonEmpty(def.GetName(), rawModel),
			Model:           def,
		})
	}

	// --- 优先级 4：modelcatalog 高置信度自动匹配 ---
	if cat != nil {
		if m, ok := lookupWithPiFallback(cat, scopeProv, rawModel, barePiModel); ok && m.Model.ContextWindow > 0 {
			def := ToProtoModelDef(rawModel, m.Model)
			if hasLocalEntry && strings.TrimSpace(localEntry.Name) != "" {
				def.Name = localEntry.Name
			}
			def.MatchSource = MatchSourceCatalogAuto
			return applyAntigravityGoogleContextCap(scopeProv, rawModel, EffectiveSpecResult{
				Matched:         true,
				MatchedProvider: m.MatchedProvider,
				MatchSource:     MatchSourceCatalogAuto,
				CatalogRef:      m.CatalogRef,
				ContextWindow:   def.GetContextWindow(),
				MaxTokens:       def.GetMaxTokens(),
				DisplayName:     firstNonEmpty(def.GetName(), rawModel),
				Model:           def,
			})
		}
	}

	// --- 优先级 5：未识别上限（严禁伪造 200k） ---
	out := EffectiveSpecResult{
		Matched:       false,
		ContextWindow: 0,
		MatchSource:   "",
		DisplayName:   rawModel,
	}
	if hasLocalEntry {
		out.Model = modelEntryToProto(localEntry)
		out.DisplayName = firstNonEmpty(localEntry.Name, rawModel)
	}
	if in.IncludeCandidates && cat != nil {
		candLimit := in.CandidateLimit
		if candLimit <= 0 {
			candLimit = 5
		}
		hint := rawModel
		if barePiModel != "" {
			hint = barePiModel
		}
		out.Candidates = cat.RecommendCandidates(scopeProv, hint, candLimit)
	}
	return out
}

func resolveCatalogRefWithSnapshot(
	cat *Catalog,
	rawModel, matchedProv, customName, catalogRef string,
	cachedCtx, cachedMax uint64,
	cachedName string,
) (EffectiveSpecResult, bool) {
	ref := strings.TrimSpace(catalogRef)
	if ref == "" {
		return EffectiveSpecResult{}, false
	}
	if cat != nil {
		if m, ok := cat.LookupByRef(ref); ok && m.Model.ContextWindow > 0 {
			def := ToProtoModelDef(rawModel, m.Model)
			if strings.TrimSpace(customName) != "" {
				def.Name = strings.TrimSpace(customName)
			}
			def.CatalogRef = ref
			def.MatchSource = MatchSourceCatalogRef
			def.CachedContextWindow = firstNonZeroUint64(cachedCtx, m.Model.ContextWindow)
			return EffectiveSpecResult{
				Matched:             true,
				MatchedProvider:     firstNonEmpty(m.MatchedProvider, matchedProv),
				MatchSource:         MatchSourceCatalogRef,
				CatalogRef:          ref,
				ContextWindow:       m.Model.ContextWindow,
				MaxTokens:           m.Model.MaxTokens,
				DisplayName:         firstNonEmpty(customName, m.Model.Name, rawModel),
				CachedContextWindow: def.CachedContextWindow,
				Model:               def,
			}, true
		}
	}
	if cachedCtx > 0 {
		displayName := firstNonEmpty(customName, cachedName, rawModel)
		def := &corev1.ModelDefinition{
			Id:                  rawModel,
			Name:                displayName,
			ContextWindow:       cachedCtx,
			MaxTokens:           cachedMax,
			CatalogRef:          ref,
			MatchSource:         MatchSourceCatalogRefCached,
			CachedContextWindow: cachedCtx,
		}
		return EffectiveSpecResult{
			Matched:             true,
			MatchedProvider:     matchedProv,
			MatchSource:         MatchSourceCatalogRefCached,
			CatalogRef:          ref,
			ContextWindow:       cachedCtx,
			MaxTokens:           cachedMax,
			DisplayName:         displayName,
			CachedContextWindow: cachedCtx,
			Model:               def,
		}, true
	}
	return EffectiveSpecResult{}, false
}

func lookupWithPiFallback(cat *Catalog, scopeProv, rawModel, barePiModel string) (*MatchResult, bool) {
	if m, ok := cat.Lookup(scopeProv, rawModel); ok {
		return m, true
	}
	if barePiModel != "" && !strings.EqualFold(barePiModel, rawModel) {
		if m, ok := cat.Lookup("", barePiModel); ok {
			return m, true
		}
	}
	return nil, false
}

// ResolveQueries 结合本地 models.json 显式配置、绑定表与远端目录缓存，批量解析并补全模型元信息。
func ResolveQueries(
	modelsCfg *contracts.ModelsConfig,
	cat *Catalog,
	queries []*corev1.ModelMetadataQuery,
) *corev1.ResolveModelMetadataResponse {
	return ResolveQueriesWithHooks(modelsCfg, cat, queries, nil, nil)
}

// ResolveQueriesWithHooks 在 [ResolveQueries] 基础上支持原生配置上限查询与未命中观察回调。
func ResolveQueriesWithHooks(
	modelsCfg *contracts.ModelsConfig,
	cat *Catalog,
	queries []*corev1.ModelMetadataQuery,
	nativeLookup NativeContextLookupFunc,
	onUnmatched UnmatchedQueryObserver,
) *corev1.ResolveModelMetadataResponse {
	resp := &corev1.ResolveModelMetadataResponse{
		Results: make([]*corev1.ResolvedModelMetadata, 0, len(queries)),
	}
	if cat != nil {
		updatedMs, count, source := cat.Status()
		resp.CatalogUpdatedUnixMs = updatedMs
		if count > 0 {
			resp.CatalogModelCount = uint32(count)
		}
		resp.CatalogSource = source
	}

	for _, q := range queries {
		if q == nil {
			continue
		}
		qProv := strings.TrimSpace(q.GetProviderId())
		qModel := strings.TrimSpace(q.GetModelId())
		qAccount := strings.TrimSpace(q.GetAccountId())
		item := &corev1.ResolvedModelMetadata{
			QueryProviderId: qProv,
			QueryModelId:    qModel,
		}
		if qModel == "" {
			resp.Results = append(resp.Results, item)
			continue
		}

		var nativeCtx uint64
		var nativeSrc string
		if nativeLookup != nil {
			nativeCtx, nativeSrc = nativeLookup(qProv, qAccount, qModel)
		}

		res := ResolveEffectiveSpec(modelsCfg, cat, EffectiveSpecInput{
			ScopeProviderID:     qProv,
			AccountID:           qAccount,
			ModelID:             qModel,
			NativeContextWindow: nativeCtx,
			NativeSource:        nativeSrc,
			IncludeCandidates:   true,
			CandidateLimit:      5,
		})
		item.Matched = res.Matched
		item.MatchedProvider = res.MatchedProvider
		item.MatchSource = res.MatchSource
		item.CatalogRef = res.CatalogRef
		item.Model = res.Model
		item.Candidates = res.Candidates
		if !res.Matched && onUnmatched != nil {
			onUnmatched(qProv, qAccount, qModel)
		}
		resp.Results = append(resp.Results, item)
	}
	return resp
}

func normalizeScopeProviderID(raw string) string {
	clean := strings.ToLower(strings.TrimSpace(raw))
	if clean == "claude_code" {
		return "claude-code"
	}
	return clean
}

// IsAntigravityGoogleModel 判断指定 (scopeProviderID, modelID, matchedProvider) 是否属于
// Antigravity 渠道下的 Google 模型（显式排除 Claude / Anthropic 及其他非 Google 家族模型）。
func IsAntigravityGoogleModel(scopeProviderID, modelID, matchedProvider string) bool {
	if normalizeScopeProviderID(scopeProviderID) != "antigravity" {
		return false
	}
	raw := strings.TrimSpace(modelID)
	if raw == "" {
		return false
	}
	if sep := strings.Index(raw, "::"); sep > 0 && sep < len(raw)-2 {
		raw = strings.TrimSpace(raw[sep+2:])
	}
	low := strings.ToLower(raw)

	var vendorPrefix string
	modelPart := low
	if slash := strings.IndexByte(low, '/'); slash > 0 && slash < len(low)-1 {
		vendorPrefix = strings.TrimSpace(low[:slash])
		modelPart = strings.TrimSpace(low[slash+1:])
	}

	// 1. 优先排除非 Google 显式厂商前缀（尤其是 anthropic / claude / openai 等）。
	switch vendorPrefix {
	case "", "google", "google-vertex", "google-ai", "google_ai", "vertex", "antigravity", "gemini":
	default:
		return false
	}

	// 2. 基于词元检查排除 Claude 及其他互斥非 Google 模型家族，并识别 Google / Gemini / Antigravity 自研代号。
	tokens := splitIdentifierTokens(modelPart)
	hasGoogleToken := false
	for _, tok := range tokens {
		switch tok {
		case "claude", "anthropic", "sonnet", "opus", "haiku", "fable":
			return false
		}
		if fam, ok := exclusiveFamilyTokens[tok]; ok && fam != "google" {
			return false
		}
		switch tok {
		case "gemini", "gemma", "google", "orchestrator", "neon", "carbon", "helium", "hydrogen", "argon":
			hasGoogleToken = true
		}
	}
	if hasGoogleToken {
		return true
	}

	switch vendorPrefix {
	case "google", "google-vertex", "google-ai", "google_ai", "vertex", "gemini":
		return true
	}
	switch normalizeScopeProviderID(matchedProvider) {
	case "google", "google-vertex":
		return true
	}
	return false
}

// ClampContextWindowForProvider 按渠道级平台约束收敛上下文窗口上限（目前用于 Antigravity Google 模型 512K 上限）。
func ClampContextWindowForProvider(scopeProviderID, modelID, matchedProvider string, contextWindow uint64) uint64 {
	if contextWindow > AntigravityGoogleMaxContextWindow &&
		IsAntigravityGoogleModel(scopeProviderID, modelID, matchedProvider) {
		return AntigravityGoogleMaxContextWindow
	}
	return contextWindow
}

func applyAntigravityGoogleContextCap(scopeProv, rawModel string, res EffectiveSpecResult) EffectiveSpecResult {
	if !res.Matched || res.MatchSource == MatchSourceExplicit {
		return res
	}
	if !IsAntigravityGoogleModel(scopeProv, rawModel, res.MatchedProvider) {
		return res
	}
	if res.ContextWindow > AntigravityGoogleMaxContextWindow {
		res.ContextWindow = AntigravityGoogleMaxContextWindow
	}
	if res.CachedContextWindow > AntigravityGoogleMaxContextWindow {
		res.CachedContextWindow = AntigravityGoogleMaxContextWindow
	}
	if res.Model != nil {
		if res.Model.ContextWindow > AntigravityGoogleMaxContextWindow {
			res.Model.ContextWindow = AntigravityGoogleMaxContextWindow
		}
		if res.Model.InputLimit > AntigravityGoogleMaxContextWindow {
			res.Model.InputLimit = AntigravityGoogleMaxContextWindow
		}
		if res.Model.CachedContextWindow > AntigravityGoogleMaxContextWindow {
			res.Model.CachedContextWindow = AntigravityGoogleMaxContextWindow
		}
	}
	return res
}

func splitIdentifierTokens(raw string) []string {
	return strings.FieldsFunc(raw, func(r rune) bool {
		return !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'))
	})
}

func normalizeAccountScope(raw string) string {
	clean := strings.TrimSpace(raw)
	if strings.EqualFold(clean, "default") {
		return ""
	}
	return clean
}

func lookupCatalogBinding(
	cfg *contracts.ModelsConfig,
	scopeProv, accountID, rawModel, barePiModel string,
) (contracts.ModelCatalogBinding, bool) {
	if cfg == nil || len(cfg.ModelCatalogBindings) == 0 {
		return contracts.ModelCatalogBinding{}, false
	}
	modelCandidates := utility.UniqueTrimmed(rawModel, barePiModel)

	matchModel := func(bModel string) bool {
		bm := strings.TrimSpace(bModel)
		for _, cand := range modelCandidates {
			if strings.EqualFold(bm, cand) {
				return true
			}
		}
		return false
	}

	// 1. 精确命中 (scope_provider_id, account_id, model_id)
	if scopeProv != "" && accountID != "" {
		for _, b := range cfg.ModelCatalogBindings {
			if normalizeScopeProviderID(b.ScopeProviderID) == scopeProv &&
				normalizeAccountScope(b.AccountID) == accountID &&
				matchModel(b.ModelID) {
				return b, true
			}
		}
	}
	// 2. 引擎/服务商级命中 (scope_provider_id, "", model_id)
	if scopeProv != "" {
		for _, b := range cfg.ModelCatalogBindings {
			if normalizeScopeProviderID(b.ScopeProviderID) == scopeProv &&
				normalizeAccountScope(b.AccountID) == "" &&
				matchModel(b.ModelID) {
				return b, true
			}
		}
	}
	// 3. 全局兜底命中 ("", "", model_id)
	for _, b := range cfg.ModelCatalogBindings {
		if normalizeScopeProviderID(b.ScopeProviderID) == "" &&
			normalizeAccountScope(b.AccountID) == "" &&
			matchModel(b.ModelID) {
			return b, true
		}
	}
	return contracts.ModelCatalogBinding{}, false
}

func lookupLocalModelEntryStrict(cfg *contracts.ModelsConfig, scopeProv, rawModel string) (string, contracts.ModelEntryConfig, bool) {
	if cfg == nil || len(cfg.Providers) == 0 {
		return "", contracts.ModelEntryConfig{}, false
	}
	// 仅在显式指向具体 Bamboo 服务商或空提供商时查询 models.json providers，避免外部引擎（codex/claude-code/pi）误混用 Bamboo 服务商同名模型。
	if scopeProv == "codex" || scopeProv == "claude-code" || scopeProv == "pi" || scopeProv == "antigravity" {
		return "", contracts.ModelEntryConfig{}, false
	}
	if scopeProv != "" && scopeProv != "bamboo" {
		if prov, ok := cfg.Providers[scopeProv]; ok {
			for _, m := range prov.Models {
				if strings.EqualFold(strings.TrimSpace(m.ID), rawModel) {
					return scopeProv, m, true
				}
			}
		}
		return "", contracts.ModelEntryConfig{}, false
	}
	for pid, prov := range cfg.Providers {
		for _, m := range prov.Models {
			if strings.EqualFold(strings.TrimSpace(m.ID), rawModel) {
				return pid, m, true
			}
		}
	}
	return "", contracts.ModelEntryConfig{}, false
}

func modelEntryToProto(mdl contracts.ModelEntryConfig) *corev1.ModelDefinition {
	def := &corev1.ModelDefinition{
		Id:                  mdl.ID,
		Name:                mdl.Name,
		Reasoning:           mdl.Reasoning,
		Input:               append([]string(nil), mdl.Input...),
		ContextWindow:       mdl.ContextWindow,
		MaxTokens:           mdl.MaxTokens,
		Api:                 mdl.API,
		BaseUrl:             mdl.BaseURL,
		CatalogRef:          mdl.CatalogRef,
		CachedContextWindow: mdl.CachedContextWindow,
	}
	if mdl.Cost != nil {
		def.Cost = &corev1.ModelCostConfig{
			Input:      mdl.Cost.Input,
			Output:     mdl.Cost.Output,
			CacheRead:  mdl.Cost.CacheRead,
			CacheWrite: mdl.Cost.CacheWrite,
		}
	}
	return def
}

func applyProtoModelDefFallback(dst, src *corev1.ModelDefinition) {
	if dst == nil || src == nil {
		return
	}
	if strings.TrimSpace(dst.Name) == "" && src.Name != "" {
		dst.Name = src.Name
	}
	if dst.ContextWindow == 0 && src.ContextWindow > 0 {
		dst.ContextWindow = src.ContextWindow
	}
	if dst.MaxTokens == 0 && src.MaxTokens > 0 {
		dst.MaxTokens = src.MaxTokens
	}
	if len(dst.Input) == 0 && len(src.Input) > 0 {
		dst.Input = append([]string(nil), src.Input...)
	}
	if len(dst.Output) == 0 && len(src.Output) > 0 {
		dst.Output = append([]string(nil), src.Output...)
	}
	if !dst.Reasoning && src.Reasoning {
		dst.Reasoning = true
	}
	if !dst.Attachment && src.Attachment {
		dst.Attachment = true
	}
	if !dst.ToolCall && src.ToolCall {
		dst.ToolCall = true
	}
	if !dst.StructuredOutput && src.StructuredOutput {
		dst.StructuredOutput = true
	}
	if len(dst.ReasoningEfforts) == 0 && len(src.ReasoningEfforts) > 0 {
		dst.ReasoningEfforts = append([]string(nil), src.ReasoningEfforts...)
	}
	if dst.InputLimit == 0 && src.InputLimit > 0 {
		dst.InputLimit = src.InputLimit
	}
	if dst.Status == "" && src.Status != "" {
		dst.Status = src.Status
	}
	if dst.CanonicalId == "" && src.CanonicalId != "" {
		dst.CanonicalId = src.CanonicalId
	}
	if dst.Cost == nil && src.Cost != nil {
		dst.Cost = src.Cost
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func firstNonZeroUint64(vals ...uint64) uint64 {
	for _, v := range vals {
		if v > 0 {
			return v
		}
	}
	return 0
}

func applySpecToModelDef(def *corev1.ModelDefinition, spec CompactModelSpec, overwriteCore bool) {
	if overwriteCore || strings.TrimSpace(def.Name) == "" {
		if spec.Name != "" {
			def.Name = spec.Name
		}
	}
	if overwriteCore || def.ContextWindow == 0 {
		if spec.ContextWindow > 0 {
			def.ContextWindow = spec.ContextWindow
		}
	}
	if overwriteCore || def.MaxTokens == 0 {
		if spec.MaxTokens > 0 {
			def.MaxTokens = spec.MaxTokens
		}
	}
	if overwriteCore || len(def.Input) == 0 {
		if len(spec.InputModalities) > 0 {
			def.Input = append([]string(nil), spec.InputModalities...)
		}
	}
	if overwriteCore || !def.Reasoning {
		if spec.Reasoning {
			def.Reasoning = true
		}
	}
	if overwriteCore || def.Cost == nil {
		if spec.Cost != nil && (spec.Cost.Input > 0 || spec.Cost.Output > 0 || spec.Cost.CacheRead > 0 || spec.Cost.CacheWrite > 0) {
			def.Cost = &corev1.ModelCostConfig{
				Input:      spec.Cost.Input,
				Output:     spec.Cost.Output,
				CacheRead:  spec.Cost.CacheRead,
				CacheWrite: spec.Cost.CacheWrite,
			}
		}
	}

	if len(def.Output) == 0 && len(spec.OutputModalities) > 0 {
		def.Output = append([]string(nil), spec.OutputModalities...)
	}
	if !def.Attachment && spec.Attachment {
		def.Attachment = true
	}
	if !def.ToolCall && spec.ToolCall {
		def.ToolCall = true
	}
	if !def.StructuredOutput && spec.StructuredOutput {
		def.StructuredOutput = true
	}
	if len(def.ReasoningEfforts) == 0 && len(spec.ReasoningEfforts) > 0 {
		def.ReasoningEfforts = append([]string(nil), spec.ReasoningEfforts...)
	}
	if def.InputLimit == 0 && spec.InputLimit > 0 {
		def.InputLimit = spec.InputLimit
	}
	if def.Status == "" && spec.Status != "" {
		def.Status = spec.Status
	}
	if def.CanonicalId == "" && spec.CanonicalID != "" {
		def.CanonicalId = spec.CanonicalID
	}
}

// ==============================
// models.dev JSON 解析与安全磁盘缓存读写
// ==============================

type rawModelsDevProvider struct {
	ID     string                       `json:"id"`
	Models map[string]rawModelsDevModel `json:"models"`
}

type rawReasoningOption struct {
	Type   string   `json:"type"`
	Values []string `json:"values"`
}

type rawModelsDevModel struct {
	ID               string               `json:"id"`
	CanonicalModelID string               `json:"canonical_model_id"`
	Name             string               `json:"name"`
	Family           string               `json:"family"`
	Attachment       bool                 `json:"attachment"`
	Reasoning        bool                 `json:"reasoning"`
	ReasoningOptions []rawReasoningOption `json:"reasoning_options"`
	ToolCall         bool                 `json:"tool_call"`
	StructuredOutput bool                 `json:"structured_output"`
	Status           string               `json:"status"`
	Modalities       *struct {
		Input  []string `json:"input"`
		Output []string `json:"output"`
	} `json:"modalities"`
	Limit *struct {
		Context uint64 `json:"context"`
		Input   uint64 `json:"input"`
		Output  uint64 `json:"output"`
	} `json:"limit"`
	Cost *struct {
		Input      float64 `json:"input"`
		Output     float64 `json:"output"`
		CacheRead  float64 `json:"cache_read"`
		CacheWrite float64 `json:"cache_write"`
	} `json:"cost"`
}

func parseModelsDevPayload(raw []byte) (map[string][]CompactModelSpec, error) {
	var parsed map[string]rawModelsDevProvider
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("modelcatalog: decode payload: %w", err)
	}
	if len(parsed) == 0 {
		return nil, errors.New("modelcatalog: empty provider catalog")
	}

	out := make(map[string][]CompactModelSpec, len(parsed))
	for pid, prov := range parsed {
		cleanPID := strings.TrimSpace(prov.ID)
		if cleanPID == "" {
			cleanPID = strings.TrimSpace(pid)
		}
		if cleanPID == "" || len(prov.Models) == 0 {
			continue
		}
		list := make([]CompactModelSpec, 0, len(prov.Models))
		for modelKey, mdl := range prov.Models {
			id := strings.TrimSpace(mdl.ID)
			if id == "" {
				id = strings.TrimSpace(modelKey)
			}
			if id == "" {
				continue
			}
			var efforts []string
			for _, opt := range mdl.ReasoningOptions {
				if strings.EqualFold(strings.TrimSpace(opt.Type), "effort") && len(opt.Values) > 0 {
					efforts = append([]string(nil), opt.Values...)
					break
				}
			}
			spec := CompactModelSpec{
				ID:               id,
				CanonicalID:      strings.TrimSpace(mdl.CanonicalModelID),
				Name:             strings.TrimSpace(mdl.Name),
				Family:           strings.TrimSpace(mdl.Family),
				Reasoning:        mdl.Reasoning,
				ReasoningEfforts: efforts,
				Attachment:       mdl.Attachment,
				ToolCall:         mdl.ToolCall,
				StructuredOutput: mdl.StructuredOutput,
				Status:           strings.TrimSpace(mdl.Status),
			}
			if mdl.Modalities != nil {
				if len(mdl.Modalities.Input) > 0 {
					spec.InputModalities = append([]string(nil), mdl.Modalities.Input...)
				}
				if len(mdl.Modalities.Output) > 0 {
					spec.OutputModalities = append([]string(nil), mdl.Modalities.Output...)
				}
			}
			if mdl.Limit != nil {
				spec.ContextWindow = mdl.Limit.Context
				spec.InputLimit = mdl.Limit.Input
				spec.MaxTokens = mdl.Limit.Output
			}
			if mdl.Cost != nil {
				spec.Cost = &ModelCost{
					Input:      mdl.Cost.Input,
					Output:     mdl.Cost.Output,
					CacheRead:  mdl.Cost.CacheRead,
					CacheWrite: mdl.Cost.CacheWrite,
				}
			}
			list = append(list, spec)
		}
		if len(list) > 0 {
			out[cleanPID] = list
		}
	}
	if len(out) == 0 {
		return nil, errors.New("modelcatalog: decoded catalog contains no valid models")
	}
	return out, nil
}

func (c *Catalog) loadDiskCacheBestEffort() {
	if c.cachePath == "" {
		return
	}
	info, err := os.Lstat(c.cachePath)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return
	}
	raw, err := os.ReadFile(c.cachePath)
	if err != nil || len(raw) == 0 {
		return
	}
	var disk DiskCache
	if err := json.Unmarshal(raw, &disk); err != nil {
		return
	}
	if disk.SchemaVersion != cacheSchemaVersion || len(disk.Providers) == 0 {
		return
	}
	idx := buildCatalogIndex(disk.Providers)
	if idx.modelCount == 0 {
		return
	}
	c.mu.Lock()
	c.index = idx
	c.etag = strings.TrimSpace(disk.ETag)
	c.fetchedAtUnixMs = disk.FetchedAtUnixMs
	c.mu.Unlock()
}

func (c *Catalog) persistCurrentCacheBestEffort() error {
	if c.cachePath == "" {
		return nil
	}
	c.mu.RLock()
	idx := c.index
	etag := c.etag
	fetchedAt := c.fetchedAtUnixMs
	c.mu.RUnlock()
	if idx == nil || idx.modelCount == 0 {
		return nil
	}
	providers := make(map[string][]CompactModelSpec, len(idx.providerOrder))
	for _, pid := range idx.providerOrder {
		pExact := idx.byProviderExact[strings.ToLower(pid)]
		if len(pExact) == 0 {
			continue
		}
		list := make([]CompactModelSpec, 0, len(pExact))
		for _, ce := range pExact {
			list = append(list, ce.spec)
		}
		providers[pid] = list
	}
	return c.writeDiskCache(&DiskCache{
		SchemaVersion:   cacheSchemaVersion,
		SourceURL:       c.endpointURL,
		ETag:            etag,
		FetchedAtUnixMs: fetchedAt,
		Providers:       providers,
	})
}

func (c *Catalog) writeDiskCache(disk *DiskCache) error {
	if c.cachePath == "" || c.stateDir == "" || disk == nil {
		return nil
	}
	if err := os.MkdirAll(c.stateDir, privateDirPerm); err != nil {
		return err
	}
	if st, err := os.Lstat(c.stateDir); err != nil || st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return errors.New("modelcatalog: state dir is invalid or symlink")
	}
	if st, err := os.Lstat(c.cachePath); err == nil && st.Mode()&os.ModeSymlink != 0 {
		return errors.New("modelcatalog: cache file must not be a symlink")
	}

	payload, err := json.Marshal(disk)
	if err != nil {
		return err
	}
	return utility.ReplaceWithPrivateTemp(c.stateDir, ".model-catalog-*.tmp", c.cachePath, payload)
}
