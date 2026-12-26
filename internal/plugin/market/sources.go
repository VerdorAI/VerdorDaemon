package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出应用市场策略、外部覆写与缓存控制注入入口（design/0087）
// ==============================

// SetMarketplaceSettingsProvider 注册解析当前权威应用市场设置快照的回调函数。
// 当未注册时回落至 [contracts.ResolveMarketplaceSettings](nil)，保持存量行为完全兼容。
func (s *Service) SetMarketplaceSettingsProvider(fn func(context.Context) contracts.ResolvedMarketplaceSettings) {
	s.mu.Lock()
	s.settingsProvider = fn
	s.mu.Unlock()
}

// SetExternalOverrideStore 注册 SQLite v36 外部发现决策覆写存储，用于无污染停用/启用自动发现的本机市场源。
func (s *Service) SetExternalOverrideStore(store contracts.ExternalDiscoveryOverrideStore) {
	s.mu.Lock()
	s.overrideStore = store
	s.mu.Unlock()
}

// SetHomeDir 覆盖用于自动发现本机外部助手市场源的用户主目录（主要用于测试与运行期热同步）。
func (s *Service) SetHomeDir(homeDir string) {
	s.mu.Lock()
	s.homeDir = strings.TrimSpace(homeDir)
	s.mu.Unlock()
}

// InvalidateAllCaches 清空所有市场源的内存快照缓存，供强制重扫与策略变更后立即刷新使用。
func (s *Service) InvalidateAllCaches() {
	s.mu.Lock()
	clear(s.indexCache)
	s.mu.Unlock()
}

// InvalidateSourceCache 清空指定 sourceID 的内存快照缓存。
func (s *Service) InvalidateSourceCache(sourceID string) {
	s.invalidateSourceCache(strings.ToLower(strings.TrimSpace(sourceID)))
}

// CountEnabledSources 统计当前已生效且处于启用状态的市场源数量，供实时指标汇总消费。
func (s *Service) CountEnabledSources(ctx context.Context) uint32 {
	sources, err := s.loadConfiguredSources(ctx)
	if err != nil {
		return 0
	}
	var count uint32
	for _, src := range sources {
		if src.Enabled {
			count++
		}
	}
	return count
}

// ==============================
// 导出市场源管理与私有凭据隔离接口
// ==============================

const marketAuthSecretsFileName = "secrets.json"

type marketAuthSecretsFile struct {
	SchemaVersion int               `json:"schema_version"`
	Tokens        map[string]string `json:"tokens"`
}

// ListSources 返回所有已配置的市场源及其运行态同步摘要。
//
// 当 req.Refresh 为 true 时，对启用状态的源执行轻量元数据探测并刷新 item_count / last_synced_unix_ms / last_error；
// 单个不可达源仅记录其 last_error，不导致整体调用失败。
func (s *Service) ListSources(ctx context.Context, req *corev1.ListMarketSourcesRequest) (*corev1.ListMarketSourcesResponse, error) {
	sources, err := s.loadConfiguredSources(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "load market sources: %v", err)
	}

	if req != nil && req.GetRefresh() {
		for _, src := range sources {
			if !src.Enabled {
				continue
			}
			s.probeSourceStatus(ctx, src)
		}
	}

	tokens, _ := s.loadAuthTokens()
	out := make([]*corev1.MarketSourceInfo, 0, len(sources))
	for _, src := range sources {
		out = append(out, s.sourceConfigToProto(src, tokens))
	}
	return &corev1.ListMarketSourcesResponse{Sources: out}, nil
}

// UpsertSource 新增或更新一条市场源订阅配置。
//
// 私有源的 Write-Only `auth_token` 会被单独写入 `<pluginDataDir>/_market_auth/secrets.json`（0600 / NTFS DACL，拒软链），
// 仅向配置层写入非敏感引用键 `auth_secret_ref`，绝不将明文令牌落盘至 `settings.json` 或回传给客户端。
func (s *Service) UpsertSource(ctx context.Context, req *corev1.UpsertMarketSourceRequest) (*corev1.UpsertMarketSourceResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	id := strings.ToLower(strings.TrimSpace(req.GetId()))
	if !sourceIDRegex.MatchString(id) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid market source id %q (must match %s)", req.GetId(), sourceIDRegex.String())
	}

	existingList, err := s.loadConfiguredSources(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "load market sources: %v", err)
	}
	var existing *contracts.MarketSourceConfig
	for i := range existingList {
		if existingList[i].ID == id {
			cp := existingList[i]
			existing = &cp
			break
		}
	}

	// M3 修复：对于自动发现的本机外部助手市场源，将启停决策写入 external_discovery_overrides，
	// 严禁反写污染 settings.json.market_sources[]。
	if existing != nil && existing.AutoDiscovered {
		if overrideStore := s.externalOverrideStore(); overrideStore != nil {
			eco := utility.FirstNonBlank(existing.Ecosystem, inferSourceEcosystem(*existing))
			if _, oErr := overrideStore.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
				WorkspaceRoot:   "",
				OriginKey:       marketSourceOriginKey(id),
				CapabilityKind:  contracts.ExternalCapabilityKindMarketSource,
				OriginEcosystem: eco,
				Approved:        req.GetEnabled(),
				Enabled:         req.GetEnabled(),
				UpdatedUnixMs:   time.Now().UnixMilli(),
			}); oErr != nil {
				return nil, status.Errorf(codes.Internal, "save market source override %q: %v", id, oErr)
			}
			s.invalidateSourceCache(id)
			saved := *existing
			saved.Enabled = req.GetEnabled()
			tokens, _ := s.loadAuthTokens()
			return &corev1.UpsertMarketSourceResponse{
				Source: s.sourceConfigToProto(saved, tokens),
			}, nil
		}
	}

	isBuiltin := id == DefaultOfficialSourceID || (existing != nil && existing.Builtin)
	kind := strings.ToLower(strings.TrimSpace(req.GetKind()))
	if kind == "" && existing != nil {
		kind = existing.Kind
	}
	if kind == "" && isBuiltin {
		kind = SourceKindHTTPAPI
	}
	switch kind {
	case SourceKindHTTPAPI, SourceKindStaticIndex, SourceKindAgentMarketplaceGit, SourceKindAgentMarketplaceURL, SourceKindAgentMarketplaceLocal:
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported market source kind %q", kind)
	}

	rawURL := strings.TrimSpace(req.GetUrl())
	if rawURL == "" && existing != nil {
		rawURL = existing.URL
	}
	if rawURL == "" && isBuiltin {
		rawURL = DefaultOfficialSourceURL
	}
	normURL, uErr := validateAndNormalizeSourceLocation(kind, rawURL)
	if uErr != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", uErr)
	}
	rawURL = normURL

	name := strings.TrimSpace(req.GetName())
	if name == "" && existing != nil {
		name = existing.Name
	}
	if name == "" {
		if isBuiltin {
			name = DefaultOfficialSourceName
		} else {
			name = id
		}
	}

	var pinned []string
	if len(req.GetPinnedPubkeys()) > 0 {
		for _, pk := range req.GetPinnedPubkeys() {
			if trimmed := strings.TrimSpace(pk); trimmed != "" {
				pinned = append(pinned, trimmed)
			}
		}
	} else if existing != nil {
		pinned = append([]string(nil), existing.PinnedPubkeys...)
	}

	authRef := ""
	if existing != nil {
		authRef = existing.AuthSecretRef
	}
	token := strings.TrimSpace(req.GetAuthToken())
	if req.GetClearAuth() {
		if authRef != "" {
			if dErr := s.deleteAuthToken(authRef); dErr != nil {
				return nil, status.Errorf(codes.Internal, "clear market source auth token: %v", dErr)
			}
		}
		_ = s.deleteAuthToken(defaultAuthRef(id))
		authRef = ""
	} else if token != "" {
		if authRef == "" {
			authRef = defaultAuthRef(id)
		}
		if sErr := s.saveAuthToken(authRef, token); sErr != nil {
			return nil, status.Errorf(codes.Internal, "save market source auth token: %v", sErr)
		}
	}

	scope := strings.TrimSpace(req.GetScope())
	if scope == "" && existing != nil {
		scope = existing.Scope
	}
	if scope == "" && IsAgentMarketplaceKind(kind) {
		scope = contracts.MarketSourceScopeAgentPlugin
	}
	scope = contracts.NormalizeMarketSourceScope(scope)

	urlToSave := rawURL
	if kind != SourceKindAgentMarketplaceLocal {
		urlToSave = strings.TrimRight(rawURL, "/")
	}
	eco := ""
	if existing != nil {
		eco = existing.Ecosystem
	}
	cfg := contracts.MarketSourceConfig{
		ID:            id,
		Name:          name,
		Kind:          kind,
		URL:           urlToSave,
		Enabled:       req.GetEnabled(),
		Builtin:       isBuiltin,
		Ecosystem:     eco,
		PinnedPubkeys: pinned,
		AuthSecretRef: authRef,
		Scope:         scope,
	}

	saved, err := s.persistUpsertSource(ctx, cfg)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "persist market source %q: %v", id, err)
	}

	// 清除旧缓存以确保后续查询立即使用新配置或新令牌。
	s.invalidateSourceCache(id)

	tokens, _ := s.loadAuthTokens()
	return &corev1.UpsertMarketSourceResponse{
		Source: s.sourceConfigToProto(*saved, tokens),
	}, nil
}

// RemoveSource 删除指定的非内置市场源并清理关联的私有源鉴权令牌。
func (s *Service) RemoveSource(ctx context.Context, req *corev1.RemoveMarketSourceRequest) (*corev1.RemoveMarketSourceResponse, error) {
	if req == nil || strings.TrimSpace(req.GetId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "market source id is required")
	}
	id := strings.ToLower(strings.TrimSpace(req.GetId()))
	if id == DefaultOfficialSourceID {
		return nil, status.Error(codes.FailedPrecondition, "cannot remove builtin official market source")
	}

	sources, err := s.loadConfiguredSources(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "load market sources: %v", err)
	}
	var target *contracts.MarketSourceConfig
	for i := range sources {
		if sources[i].ID == id {
			cp := sources[i]
			target = &cp
			break
		}
	}
	if target == nil {
		return &corev1.RemoveMarketSourceResponse{Removed: false, Id: id}, nil
	}
	if target.Builtin {
		return nil, status.Errorf(codes.FailedPrecondition, "cannot remove builtin market source %q", id)
	}

	// M3 修复：对自动发现的本机市场源执行移除时，写入停用覆写防止下次扫描复活，
	// 同时清理历史残留配置项而不污染 settings.json.market_sources[]。
	if target.AutoDiscovered {
		if overrideStore := s.externalOverrideStore(); overrideStore != nil {
			eco := utility.FirstNonBlank(target.Ecosystem, inferSourceEcosystem(*target))
			if _, oErr := overrideStore.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
				WorkspaceRoot:   "",
				OriginKey:       marketSourceOriginKey(id),
				CapabilityKind:  contracts.ExternalCapabilityKindMarketSource,
				OriginEcosystem: eco,
				Approved:        false,
				Enabled:         false,
				UpdatedUnixMs:   time.Now().UnixMilli(),
			}); oErr != nil {
				return nil, status.Errorf(codes.Internal, "disable auto-discovered market source %q: %v", id, oErr)
			}
			_, _ = s.persistRemoveSource(ctx, id)
			if target.AuthSecretRef != "" {
				_ = s.deleteAuthToken(target.AuthSecretRef)
			}
			_ = s.deleteAuthToken(defaultAuthRef(id))
			s.invalidateSourceCache(id)
			return &corev1.RemoveMarketSourceResponse{Removed: true, Id: id}, nil
		}
	}

	removed, err := s.persistRemoveSource(ctx, id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "remove market source %q: %v", id, err)
	}
	if target.AuthSecretRef != "" {
		_ = s.deleteAuthToken(target.AuthSecretRef)
	}
	_ = s.deleteAuthToken(defaultAuthRef(id))
	s.invalidateSourceCache(id)

	return &corev1.RemoveMarketSourceResponse{Removed: removed, Id: id}, nil
}

// ==============================
// 私有源配置读取、持久化与隔离令牌存储
// ==============================

func marketSourceOriginKey(sourceID string) string {
	return "market_source:" + strings.ToLower(strings.TrimSpace(sourceID))
}

func (s *Service) resolveMarketplaceSettings(ctx context.Context) contracts.ResolvedMarketplaceSettings {
	s.mu.RLock()
	fn := s.settingsProvider
	s.mu.RUnlock()
	if fn != nil {
		return fn(ctx)
	}
	return contracts.ResolveMarketplaceSettings(nil)
}

func (s *Service) externalOverrideStore() contracts.ExternalDiscoveryOverrideStore {
	s.mu.RLock()
	store := s.overrideStore
	s.mu.RUnlock()
	return store
}

func (s *Service) resolveHomeDir() string {
	s.mu.RLock()
	h := s.homeDir
	s.mu.RUnlock()
	return h
}

func (s *Service) loadConfiguredSources(ctx context.Context) ([]contracts.MarketSourceConfig, error) {
	resolved := s.resolveMarketplaceSettings(ctx)
	if !resolved.PluginsEnabled {
		return []contracts.MarketSourceConfig{}, nil
	}

	var raw []contracts.MarketSourceConfig
	if s.cfg.Sources != nil {
		list, err := s.cfg.Sources.ListMarketSources(ctx)
		if err != nil {
			return nil, err
		}
		raw = append(raw, list...)
	} else {
		s.mu.RLock()
		raw = append(raw, s.memSources...)
		s.mu.RUnlock()
	}

	hasOfficial := false
	out := make([]contracts.MarketSourceConfig, 0, len(raw)+4)
	configuredIDs := make(map[string]int, len(raw)+1)
	configuredURLs := make(map[string]bool, len(raw)+1)
	for _, src := range raw {
		if strings.EqualFold(src.ID, DefaultOfficialSourceID) {
			if !resolved.BuiltinMarketEnabled {
				continue
			}
			hasOfficial = true
			src.Builtin = true
		}
		src.Scope = contracts.NormalizeMarketSourceScope(src.Scope)
		configuredIDs[strings.ToLower(strings.TrimSpace(src.ID))] = len(out)
		if u := strings.TrimSpace(src.URL); u != "" {
			configuredURLs[u] = true
		}
		out = append(out, src)
	}
	if !hasOfficial && resolved.BuiltinMarketEnabled {
		out = append([]contracts.MarketSourceConfig{DefaultOfficialSource()}, out...)
		// 重新建立索引，保持 O(N) 准确覆盖。
		configuredIDs = make(map[string]int, len(out))
		for i, src := range out {
			configuredIDs[strings.ToLower(strings.TrimSpace(src.ID))] = i
		}
	}

	// 受正交开关控制：仅在 auto_local_markets=true 时只读扫描本机 Claude Code / Codex 插件市场源，
	// 并按 local_market_providers.{claude_code,codex} 分生态过滤。
	if resolved.AutoLocalMarkets {
		discovered := discoverLocalAgentMarketSourcesFiltered(
			s.resolveHomeDir(),
			resolved.LocalMarketClaudeCode,
			resolved.LocalMarketCodex,
		)
		for _, autoSrc := range discovered {
			if idx, exists := configuredIDs[autoSrc.ID]; exists {
				// 兼容历史 settings.json 覆写条目，补齐自动发现与生态标注。
				out[idx].AutoDiscovered = true
				if out[idx].Ecosystem == "" {
					out[idx].Ecosystem = autoSrc.Ecosystem
				}
				continue
			}
			if configuredURLs[autoSrc.URL] {
				continue
			}
			out = append(out, autoSrc)
		}
	}

	// 叠加 SQLite external_discovery_overrides 中针对市场源的决策覆写（零污染 settings.json）。
	if overrideStore := s.externalOverrideStore(); overrideStore != nil {
		if overrides, err := overrideStore.ListExternalDiscoveryOverrides(ctx, ""); err == nil && len(overrides) > 0 {
			byKey := make(map[string]*contracts.ExternalDiscoveryOverride, len(overrides))
			for _, rec := range overrides {
				if rec == nil || rec.WorkspaceRoot != "" || rec.CapabilityKind != contracts.ExternalCapabilityKindMarketSource {
					continue
				}
				byKey[strings.TrimSpace(rec.OriginKey)] = rec
			}
			for i := range out {
				if ov, ok := byKey[marketSourceOriginKey(out[i].ID)]; ok && ov != nil {
					if !ov.Enabled {
						out[i].Enabled = false
					} else if out[i].AutoDiscovered {
						out[i].Enabled = true
					}
				}
			}
		}
	}
	return out, nil
}

func (s *Service) findSource(ctx context.Context, sourceID string) (*contracts.MarketSourceConfig, error) {
	id := strings.ToLower(strings.TrimSpace(sourceID))
	if id == "" {
		id = DefaultOfficialSourceID
	}
	sources, err := s.loadConfiguredSources(ctx)
	if err != nil {
		return nil, err
	}
	for i := range sources {
		if sources[i].ID == id {
			cp := sources[i]
			return &cp, nil
		}
	}
	return nil, status.Errorf(codes.NotFound, "market source %q not found", id)
}

func (s *Service) persistUpsertSource(ctx context.Context, cfg contracts.MarketSourceConfig) (*contracts.MarketSourceConfig, error) {
	if s.cfg.Sources != nil {
		saved, err := s.cfg.Sources.UpsertMarketSource(ctx, cfg)
		if err != nil {
			return nil, err
		}
		if saved != nil {
			return saved, nil
		}
		return &cfg, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	replaced := false
	for i := range s.memSources {
		if s.memSources[i].ID == cfg.ID {
			s.memSources[i] = cfg
			replaced = true
			break
		}
	}
	if !replaced {
		s.memSources = append(s.memSources, cfg)
	}
	cp := cfg
	return &cp, nil
}

func (s *Service) persistRemoveSource(ctx context.Context, id string) (bool, error) {
	if s.cfg.Sources != nil {
		return s.cfg.Sources.RemoveMarketSource(ctx, id)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.memSources {
		if s.memSources[i].ID == id {
			s.memSources = append(s.memSources[:i], s.memSources[i+1:]...)
			return true, nil
		}
	}
	return false, nil
}

func (s *Service) recordSourceSuccess(sourceID string, itemCount uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.sourceStats[sourceID]
	if !ok {
		st = &sourceRuntimeStatus{}
		s.sourceStats[sourceID] = st
	}
	if itemCount > 0 {
		st.ItemCount = itemCount
	}
	st.LastSyncedUnixMs = time.Now().UnixMilli()
	st.LastError = ""
}

func (s *Service) recordSourceError(sourceID string, err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.sourceStats[sourceID]
	if !ok {
		st = &sourceRuntimeStatus{}
		s.sourceStats[sourceID] = st
	}
	st.LastError = err.Error()
}

func (s *Service) invalidateSourceCache(sourceID string) {
	s.mu.Lock()
	delete(s.indexCache, sourceID)
	s.mu.Unlock()
}

func (s *Service) sourceConfigToProto(src contracts.MarketSourceConfig, tokens map[string]string) *corev1.MarketSourceInfo {
	s.mu.RLock()
	st := s.sourceStats[src.ID]
	var itemCount uint32
	var lastSynced int64
	var lastErr string
	if st != nil {
		itemCount = st.ItemCount
		lastSynced = st.LastSyncedUnixMs
		lastErr = st.LastError
	}
	s.mu.RUnlock()

	authConfigured := false
	if src.AuthSecretRef != "" {
		if tok := strings.TrimSpace(tokens[src.AuthSecretRef]); tok != "" {
			authConfigured = true
		}
	}

	return &corev1.MarketSourceInfo{
		Id:               src.ID,
		Name:             src.Name,
		Kind:             src.Kind,
		Url:              src.URL,
		Enabled:          src.Enabled,
		Builtin:          src.Builtin,
		PinnedPubkeys:    append([]string(nil), src.PinnedPubkeys...),
		AuthConfigured:   authConfigured,
		ItemCount:        itemCount,
		LastSyncedUnixMs: lastSynced,
		LastError:        lastErr,
		Scope:            contracts.NormalizeMarketSourceScope(src.Scope),
		Ecosystem:        inferSourceEcosystem(src),
		AutoDiscovered:   src.AutoDiscovered,
	}
}

func (s *Service) bearerTokenForSource(src contracts.MarketSourceConfig) string {
	ref := strings.TrimSpace(src.AuthSecretRef)
	if ref == "" {
		return ""
	}
	tokens, err := s.loadAuthTokens()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(tokens[ref])
}

func (s *Service) loadAuthTokens() (map[string]string, error) {
	dir := s.resolveAuthSecretsDir()
	target := filepath.Join(dir, marketAuthSecretsFileName)
	info, err := os.Lstat(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]string{}, nil
		}
		return nil, fmt.Errorf("stat market auth secrets: %w", err)
	}
	if isSymlinkOrReparsePoint(target, info) || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("market auth secrets %q must be a regular file (symlinks and reparse points forbidden)", target)
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		return nil, fmt.Errorf("read market auth secrets: %w", err)
	}
	var parsed marketAuthSecretsFile
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("parse market auth secrets: %w", err)
	}
	if parsed.Tokens == nil {
		return map[string]string{}, nil
	}
	return parsed.Tokens, nil
}

func (s *Service) saveAuthToken(ref, token string) error {
	tokens, err := s.loadAuthTokens()
	if err != nil {
		return err
	}
	tokens[ref] = token
	return s.writeAuthTokens(tokens)
}

func (s *Service) deleteAuthToken(ref string) error {
	tokens, err := s.loadAuthTokens()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if _, ok := tokens[ref]; !ok {
		return nil
	}
	delete(tokens, ref)
	return s.writeAuthTokens(tokens)
}

func (s *Service) writeAuthTokens(tokens map[string]string) error {
	payload, err := json.MarshalIndent(marketAuthSecretsFile{
		SchemaVersion: 1,
		Tokens:        tokens,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal market auth secrets: %w", err)
	}
	payload = append(payload, '\n')
	return writePrivateFileAtomic(s.resolveAuthSecretsDir(), marketAuthSecretsFileName, payload)
}

func defaultAuthRef(sourceID string) string {
	return "market_" + sourceID
}

func validateAndNormalizeSourceLocation(kind, raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	switch kind {
	case SourceKindAgentMarketplaceLocal:
		if trimmed == "" || !filepath.IsAbs(trimmed) || strings.ContainsRune(trimmed, '\x00') {
			return "", fmt.Errorf("local agent marketplace path %q must be an absolute path", raw)
		}
		return filepath.Clean(trimmed), nil
	case SourceKindAgentMarketplaceGit:
		if trimmed == "" || strings.HasPrefix(trimmed, "-") || strings.ContainsAny(trimmed, " \t\r\n\x00") {
			return "", fmt.Errorf("invalid git marketplace url %q", raw)
		}
		if strings.HasPrefix(strings.ToLower(trimmed), "github:") {
			repo := strings.TrimPrefix(trimmed[7:], "/")
			if !strings.Contains(repo, "/") || strings.Contains(repo, "..") {
				return "", fmt.Errorf("invalid github repo shorthand %q", raw)
			}
			if !strings.HasSuffix(repo, ".git") {
				repo += ".git"
			}
			return "https://github.com/" + repo, nil
		}
		if !strings.Contains(trimmed, "://") && !strings.HasPrefix(trimmed, "git@") {
			parts := strings.Split(trimmed, "/")
			if len(parts) == 2 && parts[0] != "" && parts[1] != "" && !strings.Contains(trimmed, "..") {
				repo := strings.TrimSuffix(parts[1], ".git") + ".git"
				return "https://github.com/" + parts[0] + "/" + repo, nil
			}
			return "", fmt.Errorf("git marketplace url %q must be https://, ssh://, git@ or owner/repo", raw)
		}
		if strings.HasPrefix(trimmed, "git@") {
			if !strings.Contains(trimmed, ":") {
				return "", fmt.Errorf("invalid scp-style git url %q", raw)
			}
			return trimmed, nil
		}
		u, err := url.Parse(trimmed)
		if err != nil {
			return "", fmt.Errorf("invalid git marketplace url %q: %w", raw, err)
		}
		scheme := strings.ToLower(u.Scheme)
		if (scheme != "https" && scheme != "http" && scheme != "ssh") || strings.TrimSpace(u.Host) == "" {
			return "", fmt.Errorf("git marketplace url %q must use https, http, or ssh scheme", raw)
		}
		return trimmed, nil
	default:
		if err := validateSourceURL(trimmed); err != nil {
			return "", err
		}
		return trimmed, nil
	}
}

func validateSourceURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid market source url %q: %w", raw, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return fmt.Errorf("market source url %q must use http or https scheme", raw)
	}
	if strings.TrimSpace(u.Host) == "" {
		return fmt.Errorf("market source url %q is missing host", raw)
	}
	return nil
}
