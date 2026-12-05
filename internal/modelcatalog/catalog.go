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
	sensitiveFilePerm    = 0o600
)

// Options 配置 [Catalog] 的本地缓存路径、远端端点与刷新策略。
type Options struct {
	StateDir         string           // 宿主机私有状态目录（如 ~/.verdor/daemon/hosts/<hash>/state）
	EndpointURL      string           // 可选覆盖模型目录拉取地址，默认 [DefaultEndpointURL]
	TTL              time.Duration    // 缓存有效期，默认 24 小时
	HTTPClient       *http.Client     // 可选自定义 HTTP 客户端（测试或代理注入）
	DisableAutoFetch bool             // 禁用后台自动拉取（单测纯离线场景使用）
	Now              func() time.Time // 可选时钟源注入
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

// MatchResult 描述模型目录查询命中结果及其归属的目录提供商键。
type MatchResult struct {
	MatchedProvider string
	Model           CompactModelSpec
}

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

	resp, err := c.httpClient.Do(req)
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
// 用户在 models.json 中已显式配置的字段始终保持更高优先级。
func (c *Catalog) EnrichConfigSummary(resp *corev1.GetConfigSummaryResponse) {
	if c == nil || resp == nil {
		return
	}
	for _, prov := range resp.GetProviders() {
		if prov == nil {
			continue
		}
		for _, mdl := range prov.GetModels() {
			c.EnrichModelDefinition(prov.GetProviderId(), mdl)
		}
	}
}

// EnrichModelDefinition 使用目录匹配结果非破坏性地补全单条 [corev1.ModelDefinition] 的缺省字段。
func (c *Catalog) EnrichModelDefinition(providerID string, def *corev1.ModelDefinition) {
	if c == nil || def == nil || strings.TrimSpace(def.GetId()) == "" {
		return
	}
	match, ok := c.Lookup(providerID, def.GetId())
	if !ok {
		return
	}
	applySpecToModelDef(def, match.Model, false)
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

// ResolveQueries 结合本地 models.json 显式配置与远端目录缓存，批量解析并补全模型元信息。
// 本地 models.json 显式配置的字段始终优先于目录匹配结果。
func ResolveQueries(
	modelsCfg *contracts.ModelsConfig,
	cat *Catalog,
	queries []*corev1.ModelMetadataQuery,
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
		item := &corev1.ResolvedModelMetadata{
			QueryProviderId: qProv,
			QueryModelId:    qModel,
		}
		if qModel == "" {
			resp.Results = append(resp.Results, item)
			continue
		}

		// 1. 优先查找用户 models.json 中的显式配置。
		if localProv, localEntry, found := lookupLocalModelEntry(modelsCfg, qProv, qModel); found {
			def := modelEntryToProto(localEntry)
			if cat != nil {
				cat.EnrichModelDefinition(localProv, def)
			}
			item.Matched = true
			item.MatchedProvider = localProv
			item.Model = def
			resp.Results = append(resp.Results, item)
			continue
		}

		// 2. 回落至 models.dev 缓存索引匹配（兼容外部执行引擎模型与未配置在 models.json 的模型）。
		if cat != nil {
			if res, ok := cat.Lookup(qProv, qModel); ok {
				item.Matched = true
				item.MatchedProvider = res.MatchedProvider
				item.Model = ToProtoModelDef(qModel, res.Model)
				resp.Results = append(resp.Results, item)
				continue
			}
		}

		resp.Results = append(resp.Results, item)
	}
	return resp
}

func lookupLocalModelEntry(cfg *contracts.ModelsConfig, providerID, modelID string) (string, contracts.ModelEntryConfig, bool) {
	if cfg == nil || len(cfg.Providers) == 0 {
		return "", contracts.ModelEntryConfig{}, false
	}
	cleanProv, cleanModel := splitProviderAndModel(providerID, modelID)
	if cleanModel == "" {
		return "", contracts.ModelEntryConfig{}, false
	}

	if cleanProv != "" {
		if prov, ok := cfg.Providers[cleanProv]; ok {
			for _, m := range prov.Models {
				if strings.EqualFold(strings.TrimSpace(m.ID), cleanModel) {
					return cleanProv, m, true
				}
			}
		}
	}
	for pid, prov := range cfg.Providers {
		for _, m := range prov.Models {
			if strings.EqualFold(strings.TrimSpace(m.ID), cleanModel) {
				return pid, m, true
			}
		}
	}
	return "", contracts.ModelEntryConfig{}, false
}

func modelEntryToProto(mdl contracts.ModelEntryConfig) *corev1.ModelDefinition {
	def := &corev1.ModelDefinition{
		Id:            mdl.ID,
		Name:          mdl.Name,
		Reasoning:     mdl.Reasoning,
		Input:         append([]string(nil), mdl.Input...),
		ContextWindow: mdl.ContextWindow,
		MaxTokens:     mdl.MaxTokens,
		Api:           mdl.API,
		BaseUrl:       mdl.BaseURL,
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
	tmp, err := os.CreateTemp(c.stateDir, ".model-catalog-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(sensitiveFilePerm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, c.cachePath); err != nil {
		return err
	}
	cleanup = false
	return nil
}
