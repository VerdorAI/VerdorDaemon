package config

import (
	"context"
	"encoding/json"
	"maps"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 ConfigServiceHandler 未命中观测与原生上下文查询入口（design/0069）
// ==============================

const (
	defaultUnmatchedRingCapacity = 128
	recentSessionsOverviewLimit  = 200
	defaultOverviewRecommendCap  = 5
)

// RecordUnmatchedModel 将运行期或解析期观测到的未识别模型记入并发安全的有界环形观察集（容量 128），
// 供全源未识别概览与单引擎配置中心合并展示（design/0069）。
func (h *ConfigServiceHandler) RecordUnmatchedModel(scopeProviderID, accountID, modelID string) {
	if h == nil || h.unmatchedRing == nil {
		return
	}
	h.unmatchedRing.Record(scopeProviderID, accountID, modelID)
}

// LookupNativeModelContext 按统一四引擎作用域只读查询宿主机或托管账号原生配置文件中的显式上下文上限：
//
//   - `codex`：读取默认或对应托管账号的 `config.toml`，返回原生 `model_context_window` 与 [modelcatalog.MatchSourceNativeCodex]；
//   - `pi`：遵循 incidents/0007 只读解析 `~/.pi/agent/models.json`，返回原生 `contextWindow` 与 [modelcatalog.MatchSourceNativePi]；
//   - 其他引擎或未配置时返回 `(0, "")`。
func (h *ConfigServiceHandler) LookupNativeModelContext(scopeProviderID, accountID, modelID string) (uint64, string) {
	if h == nil || h.manager == nil {
		return 0, ""
	}
	return lookupNativeModelContext(h.manager, scopeProviderID, accountID, modelID)
}

// ==============================
// 私有有界环形未命中观察集、原生查询与全源未识别聚合实现
// ==============================

type observedUnmatchedModel struct {
	ScopeProviderID string
	AccountID       string
	ModelID         string
	LastSeenUnixMs  int64
}

type unmatchedModelRing struct {
	mu      sync.Mutex
	cap     int
	entries []observedUnmatchedModel
	now     func() time.Time
}

func newUnmatchedModelRing(capacity int) *unmatchedModelRing {
	if capacity <= 0 {
		capacity = defaultUnmatchedRingCapacity
	}
	return &unmatchedModelRing{
		cap:     capacity,
		entries: make([]observedUnmatchedModel, 0, capacity),
		now:     time.Now,
	}
}

// Record 将一条未识别模型观测记入有界环形表（已存在同键时移至队尾保活）。
func (r *unmatchedModelRing) Record(scopeProviderID, accountID, modelID string) {
	if r == nil {
		return
	}
	mid := strings.TrimSpace(modelID)
	if mid == "" {
		return
	}
	scope := normalizeBindingScopeProviderID(scopeProviderID)
	acct := normalizeBindingAccountID(accountID)

	r.mu.Lock()
	defer r.mu.Unlock()

	nowFn := r.now
	if nowFn == nil {
		nowFn = time.Now
	}
	nowMs := nowFn().UnixMilli()

	// 若已存在同 (scope, account, model) 条目，则刷新时间戳并移至队尾（LRU 保活）。
	for i := range r.entries {
		if r.entries[i].ScopeProviderID == scope &&
			r.entries[i].AccountID == acct &&
			strings.EqualFold(r.entries[i].ModelID, mid) {
			rec := observedUnmatchedModel{
				ScopeProviderID: scope,
				AccountID:       acct,
				ModelID:         mid,
				LastSeenUnixMs:  nowMs,
			}
			r.entries = append(r.entries[:i], r.entries[i+1:]...)
			r.entries = append(r.entries, rec)
			return
		}
	}

	if len(r.entries) >= r.cap {
		copy(r.entries, r.entries[1:])
		r.entries = r.entries[:len(r.entries)-1]
	}
	r.entries = append(r.entries, observedUnmatchedModel{
		ScopeProviderID: scope,
		AccountID:       acct,
		ModelID:         mid,
		LastSeenUnixMs:  nowMs,
	})
}

// Snapshot 返回当前环形观察集中全部未识别模型记录的独立切片副本。
func (r *unmatchedModelRing) Snapshot() []observedUnmatchedModel {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.entries) == 0 {
		return nil
	}
	out := make([]observedUnmatchedModel, len(r.entries))
	copy(out, r.entries)
	return out
}

func lookupNativeModelContext(mgr contracts.ConfigManager, scopeProviderID, accountID, modelID string) (uint64, string) {
	if mgr == nil {
		return 0, ""
	}
	mid := strings.TrimSpace(modelID)
	if mid == "" {
		return 0, ""
	}
	scope := normalizeBindingScopeProviderID(scopeProviderID)
	paths := mgr.Paths()

	switch scope {
	case "codex":
		aid := contracts.NormalizeAccountID(accountID)
		cfgPath := resolveCodexConfigPathForAccount(paths, aid)
		if cfgPath == "" {
			return 0, ""
		}
		cfg, exists, _, err := ReadCodexNativeModelConfig(cfgPath)
		if err != nil || !exists || cfg == nil {
			return 0, ""
		}
		if cw := lookupCodexModelContextWindow(cfg, mid); cw > 0 {
			return cw, modelcatalog.MatchSourceNativeCodex
		}
		return 0, ""

	case "pi":
		if strings.TrimSpace(paths.HomeDir) == "" {
			return 0, ""
		}
		if cw := LookupPiNativeContextWindow(paths.HomeDir, mid); cw > 0 {
			return cw, modelcatalog.MatchSourceNativePi
		}
		return 0, ""

	default:
		return 0, ""
	}
}

func resolveCodexConfigPathForAccount(paths contracts.Paths, accountID string) string {
	aid := contracts.NormalizeAccountID(accountID)
	if aid == contracts.DefaultHarnessAccountID {
		if strings.TrimSpace(paths.HomeDir) == "" {
			return ""
		}
		return filepath.Join(paths.HomeDir, ".codex", "config.toml")
	}
	if contracts.ValidateManagedAccountID(aid) != nil || strings.TrimSpace(paths.StateDir) == "" {
		return ""
	}
	acctDir, err := HarnessAccountDir(paths.StateDir, "codex", aid)
	if err != nil {
		return ""
	}
	return filepath.Join(acctDir, "config.toml")
}

func lookupCodexModelContextWindow(cfg *CodexNativeModelConfig, modelID string) uint64 {
	if cfg == nil {
		return 0
	}
	target := strings.TrimSpace(modelID)
	if target == "" {
		return 0
	}
	for _, m := range cfg.ConfiguredModels() {
		if strings.EqualFold(strings.TrimSpace(m.ModelID), target) && m.ModelContextWindow > 0 {
			v := uint64(m.ModelContextWindow)
			if isValidContextWindowRange(v) {
				return v
			}
		}
	}
	return 0
}

type observedModelCandidate struct {
	ScopeProviderID string
	AccountID       string
	ModelID         string
	SourceLabel     string
	LastSeenUnixMs  int64
}

func collectModelRegistryOverview(
	ctx context.Context,
	mgr contracts.ConfigManager,
	store contracts.Store,
	cat *modelcatalog.Catalog,
	ring *unmatchedModelRing,
) (*corev1.ListModelRegistryOverviewResponse, error) {
	modelsCfg, err := mgr.Models(ctx)
	if err != nil {
		return nil, err
	}
	settingsCfg, _ := mgr.Settings(ctx)
	authCfg, _ := mgr.Auth(ctx)
	paths := mgr.Paths()

	resp := &corev1.ListModelRegistryOverviewResponse{
		Unregistered: []*corev1.UnregisteredModelEntry{},
		Registered:   []*corev1.ModelCatalogBinding{},
	}
	if cat != nil {
		updatedMs, count, _ := cat.Status()
		resp.CatalogUpdatedUnixMs = updatedMs
		if count > 0 {
			resp.TotalCatalogModels = uint32(count)
			resp.CatalogReady = true
		}
	}

	// 单次聚合内缓存各账号 Codex 与 Pi 原生配置，避免重复磁盘读取。
	codexByAcct := make(map[string]*CodexNativeModelConfig)
	var piCfg *PiNativeModelConfig
	if strings.TrimSpace(paths.HomeDir) != "" {
		if parsed, perr := ReadPiNativeModelConfig(paths.HomeDir); perr == nil && parsed != nil && parsed.Exists {
			piCfg = parsed
		}
	}

	readCodexCached := func(aid string) *CodexNativeModelConfig {
		normAcct := normalizeBindingAccountID(aid)
		if cached, ok := codexByAcct[normAcct]; ok {
			return cached
		}
		cfgPath := resolveCodexConfigPathForAccount(paths, normAcct)
		if cfgPath == "" {
			codexByAcct[normAcct] = nil
			return nil
		}
		cfg, exists, _, rerr := ReadCodexNativeModelConfig(cfgPath)
		if rerr != nil || !exists {
			codexByAcct[normAcct] = nil
			return nil
		}
		codexByAcct[normAcct] = cfg
		return cfg
	}

	nativeLookupCached := func(scopeProviderID, accountID, modelID string) (uint64, string) {
		switch normalizeBindingScopeProviderID(scopeProviderID) {
		case "codex":
			if cfg := readCodexCached(accountID); cfg != nil {
				if cw := lookupCodexModelContextWindow(cfg, modelID); cw > 0 {
					return cw, modelcatalog.MatchSourceNativeCodex
				}
			}
		case "pi":
			if piCfg != nil {
				if cw := piCfg.LookupContextWindow(modelID); cw > 0 {
					return cw, modelcatalog.MatchSourceNativePi
				}
			}
		}
		return 0, ""
	}

	candidates := make([]observedModelCandidate, 0, 32)

	// 1. Bamboo models.json 已配置服务商模型
	if modelsCfg != nil && len(modelsCfg.Providers) > 0 {
		for _, pid := range slices.Sorted(maps.Keys(modelsCfg.Providers)) {
			prov := modelsCfg.Providers[pid]
			label := "Bamboo · " + utility.FirstNonBlank(prov.DisplayName, pid)
			for _, mdl := range prov.Models {
				if mid := strings.TrimSpace(mdl.ID); mid != "" {
					candidates = append(candidates, observedModelCandidate{
						ScopeProviderID: normalizeBindingScopeProviderID(pid),
						ModelID:         mid,
						SourceLabel:     label,
					})
				}
			}
		}
	}

	loc := configLocaleOrLegacyZh(ctx)

	// 2. Codex config.toml（宿主机默认 + 全部托管非默认账号）
	if defCodex := readCodexCached(""); defCodex != nil {
		for _, m := range defCodex.ConfiguredModels() {
			candidates = append(candidates, observedModelCandidate{
				ScopeProviderID: "codex",
				ModelID:         m.ModelID,
				SourceLabel:     i18n.T(loc, "config.registry_codex_local", nil),
			})
		}
	}
	if settingsCfg != nil {
		codexEntry := lookupHarnessEntry(settingsCfg, "codex")
		for _, acct := range codexEntry.Accounts {
			aid := contracts.NormalizeAccountID(acct.AccountID)
			if aid == contracts.DefaultHarnessAccountID {
				continue
			}
			if acctCodex := readCodexCached(aid); acctCodex != nil {
				label := i18n.T(loc, "config.registry_codex_account", map[string]string{"label": utility.FirstNonBlank(acct.Label, aid)})
				for _, m := range acctCodex.ConfiguredModels() {
					candidates = append(candidates, observedModelCandidate{
						ScopeProviderID: "codex",
						AccountID:       aid,
						ModelID:         m.ModelID,
						SourceLabel:     label,
					})
				}
			}
		}
	}

	// 3. Claude Code settings.json / env（宿主默认账号 includeProcessEnv=true + 多账号 env_profile 叠加 auth.json 与 settings.json envOverlay）
	if strings.TrimSpace(paths.HomeDir) != "" {
		hostClaudePath := filepath.Join(paths.HomeDir, ".claude", "settings.json")
		hostDoc := readJSONObjectBestEffortNoSymlink(hostClaudePath)
		_, hostModels := ExtractClaudeConfiguredModelsLocalized(hostDoc, nil, true, loc)
		for _, m := range hostModels {
			candidates = append(candidates, observedModelCandidate{
				ScopeProviderID: "claude-code",
				ModelID:         m.ModelID,
				SourceLabel:     i18n.T(loc, "config.registry_claude_local", nil),
			})
		}
	}
	if settingsCfg != nil {
		claudeEntry := lookupHarnessEntry(settingsCfg, "claude-code")
		for _, acct := range claudeEntry.Accounts {
			aid := contracts.NormalizeAccountID(acct.AccountID)
			if aid == contracts.DefaultHarnessAccountID {
				continue
			}
			var acctDoc map[string]any
			if acctDir, derr := HarnessAccountDir(paths.StateDir, "claude-code", aid); derr == nil {
				acctDoc = readJSONObjectBestEffortNoSymlink(filepath.Join(acctDir, "settings.json"))
			}
			envOverlay := extractClaudeAccountModelEnvOverlay(acct, authCfg)
			_, acctModels := ExtractClaudeConfiguredModelsLocalized(acctDoc, envOverlay, false, loc)
			if len(acctModels) == 0 {
				continue
			}
			label := i18n.T(loc, "config.registry_claude_account", map[string]string{"label": utility.FirstNonBlank(acct.Label, aid)})
			for _, m := range acctModels {
				candidates = append(candidates, observedModelCandidate{
					ScopeProviderID: "claude-code",
					AccountID:       aid,
					ModelID:         m.ModelID,
					SourceLabel:     label,
				})
			}
		}
	}

	// 4. Pi 宿主机 ~/.pi/agent/models.json（只读）
	if piCfg != nil {
		for _, m := range piCfg.Models {
			candidates = append(candidates, observedModelCandidate{
				ScopeProviderID: "pi",
				ModelID:         m.ModelID,
				SourceLabel:     i18n.T(loc, "config.registry_pi_local", nil),
			})
		}
	}

	// 5. 近期持久化会话（复用既有 ListSessionsFiltered，零 storage Schema 改动）
	if store != nil {
		sessions, _, serr := store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{
			ArchiveFilter:      corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_INCLUDE,
			IncludeSubsessions: true,
			Limit:              recentSessionsOverviewLimit,
		})
		if serr == nil {
			for _, sess := range sessions {
				if sess == nil {
					continue
				}
				scope, mid := extractSessionModelScopeAndID(sess, piCfg)
				if mid == "" {
					continue
				}
				ts := sess.UpdatedUnixMs
				if ts == 0 {
					ts = sess.CreatedUnixMs
				}
				candidates = append(candidates, observedModelCandidate{
					ScopeProviderID: scope,
					AccountID:       normalizeBindingAccountID(sess.AccountID),
					ModelID:         mid,
					SourceLabel:     i18n.T(loc, "config.registry_recent_session", nil),
					LastSeenUnixMs:  ts,
				})
			}
		}
	}

	// 6. 进程内环形未命中观察集（容量 128）
	if ring != nil {
		for _, obs := range ring.Snapshot() {
			mid := canonicalizePiObservedModelID(obs.ScopeProviderID, obs.ModelID, piCfg)
			candidates = append(candidates, observedModelCandidate{
				ScopeProviderID: obs.ScopeProviderID,
				AccountID:       obs.AccountID,
				ModelID:         mid,
				SourceLabel:     i18n.T(loc, "config.registry_recent_call", nil),
				LastSeenUnixMs:  obs.LastSeenUnixMs,
			})
		}
	}

	// 经 ResolveEffectiveSpec 剔除已匹配项，并按 (scope_provider_id, model_id) 去重合并 source_labels。
	type aggEntry struct {
		entry       *corev1.UnregisteredModelEntry
		seenLabels  map[string]struct{}
		seenDefault bool
	}
	byKey := make(map[string]*aggEntry)
	for _, cand := range candidates {
		mid := strings.TrimSpace(cand.ModelID)
		if mid == "" {
			continue
		}
		scope := normalizeBindingScopeProviderID(cand.ScopeProviderID)
		acct := normalizeBindingAccountID(cand.AccountID)

		nativeCtx, nativeSrc := nativeLookupCached(scope, acct, mid)
		spec := modelcatalog.ResolveEffectiveSpec(modelsCfg, cat, modelcatalog.EffectiveSpecInput{
			ScopeProviderID:     scope,
			AccountID:           acct,
			ModelID:             mid,
			NativeContextWindow: nativeCtx,
			NativeSource:        nativeSrc,
		})
		if spec.Matched {
			continue
		}

		dedupKey := scope + "\x00" + strings.ToLower(mid)
		agg, exists := byKey[dedupKey]
		if !exists {
			agg = &aggEntry{
				entry: &corev1.UnregisteredModelEntry{
					ModelId:         mid,
					ScopeProviderId: scope,
					AccountId:       acct,
					LastSeenUnixMs:  cand.LastSeenUnixMs,
				},
				seenLabels:  make(map[string]struct{}),
				seenDefault: acct == "",
			}
			byKey[dedupKey] = agg
		} else {
			if cand.LastSeenUnixMs > agg.entry.LastSeenUnixMs {
				agg.entry.LastSeenUnixMs = cand.LastSeenUnixMs
			}
			if acct == "" {
				agg.seenDefault = true
				agg.entry.AccountId = ""
			} else if !agg.seenDefault && agg.entry.AccountId != acct {
				// 多个不同托管账号共同出现时收敛为引擎级作用域，避免偏置某一账号。
				agg.entry.AccountId = ""
			}
		}

		if lbl := strings.TrimSpace(cand.SourceLabel); lbl != "" {
			if _, dup := agg.seenLabels[lbl]; !dup {
				agg.seenLabels[lbl] = struct{}{}
				agg.entry.SourceLabels = append(agg.entry.SourceLabels, lbl)
			}
		}
	}

	unregistered := make([]*corev1.UnregisteredModelEntry, 0, len(byKey))
	for _, agg := range byKey {
		if cat != nil {
			agg.entry.Recommended = cat.RecommendCandidates(
				agg.entry.ScopeProviderId,
				agg.entry.ModelId,
				defaultOverviewRecommendCap,
			)
		}
		unregistered = append(unregistered, agg.entry)
	}
	sort.Slice(unregistered, func(i, j int) bool {
		if unregistered[i].LastSeenUnixMs != unregistered[j].LastSeenUnixMs {
			return unregistered[i].LastSeenUnixMs > unregistered[j].LastSeenUnixMs
		}
		if unregistered[i].ScopeProviderId != unregistered[j].ScopeProviderId {
			return unregistered[i].ScopeProviderId < unregistered[j].ScopeProviderId
		}
		return strings.ToLower(unregistered[i].ModelId) < strings.ToLower(unregistered[j].ModelId)
	})
	resp.Unregistered = unregistered

	// 组装已登记的 model_catalog_bindings 及只读最终生效预览。
	if modelsCfg != nil && len(modelsCfg.ModelCatalogBindings) > 0 {
		resp.Registered = make([]*corev1.ModelCatalogBinding, 0, len(modelsCfg.ModelCatalogBindings))
		for _, b := range modelsCfg.ModelCatalogBindings {
			resp.Registered = append(resp.Registered, modelCatalogBindingToProto(b, modelsCfg, cat, nativeLookupCached))
		}
	}

	return resp, nil
}

func modelCatalogBindingToProto(
	b contracts.ModelCatalogBinding,
	modelsCfg *contracts.ModelsConfig,
	cat *modelcatalog.Catalog,
	nativeLookup modelcatalog.NativeContextLookupFunc,
) *corev1.ModelCatalogBinding {
	out := &corev1.ModelCatalogBinding{
		BindingId:           b.BindingID,
		ScopeProviderId:     b.ScopeProviderID,
		AccountId:           b.AccountID,
		ModelId:             b.ModelID,
		DisplayName:         b.DisplayName,
		CatalogRef:          b.CatalogRef,
		ContextWindow:       b.ContextWindow,
		CachedContextWindow: b.CachedContextWindow,
		CachedMaxTokens:     b.CachedMaxTokens,
		CachedDisplayName:   b.CachedDisplayName,
		UpdatedUnixMs:       b.UpdatedUnixMs,
	}
	var nativeCtx uint64
	var nativeSrc string
	if nativeLookup != nil {
		nativeCtx, nativeSrc = nativeLookup(b.ScopeProviderID, b.AccountID, b.ModelID)
	}
	res := modelcatalog.ResolveEffectiveSpec(modelsCfg, cat, modelcatalog.EffectiveSpecInput{
		ScopeProviderID:     b.ScopeProviderID,
		AccountID:           b.AccountID,
		ModelID:             b.ModelID,
		NativeContextWindow: nativeCtx,
		NativeSource:        nativeSrc,
	})
	if res.Model != nil {
		out.ResolvedPreview = res.Model
	}
	return out
}

// collectObservedEngineCustomModels 从近期会话与环形未命中观察集中提取指定外部引擎与账号的
// 未识别（或已由幽篁绑定）自定义模型 ID，供 GetHarnessThirdPartyModels 合并展示以便原地配置。
func collectObservedEngineCustomModels(
	ctx context.Context,
	store contracts.Store,
	ring *unmatchedModelRing,
	modelsCfg *contracts.ModelsConfig,
	cat *modelcatalog.Catalog,
	piCfg *PiNativeModelConfig,
	scopeProviderID string,
	accountID string,
) []string {
	scope := normalizeBindingScopeProviderID(scopeProviderID)
	normAcct := normalizeBindingAccountID(accountID)
	if scope == "" {
		return nil
	}

	var rawModels []string
	seen := make(map[string]struct{})
	addIfEligible := func(candAcct, candModel string) {
		mid := canonicalizePiObservedModelID(scope, candModel, piCfg)
		if mid == "" {
			return
		}
		ca := normalizeBindingAccountID(candAcct)
		if normAcct != "" && ca != "" && ca != normAcct {
			return
		}
		if normAcct == "" && ca != "" {
			return
		}
		low := strings.ToLower(mid)
		if _, dup := seen[low]; dup {
			return
		}
		spec := modelcatalog.ResolveEffectiveSpec(modelsCfg, cat, modelcatalog.EffectiveSpecInput{
			ScopeProviderID: scope,
			AccountID:       normAcct,
			ModelID:         mid,
		})
		// 仅合并未识别模型，或用户曾为该引擎显式建过绑定（explicit/catalog_ref/catalog_ref_cached）的模型，
		// 避免把标准自动识别模型（如 claude-sonnet-4-6）混入第三方自定义模型列表。
		if spec.Matched &&
			spec.MatchSource != modelcatalog.MatchSourceExplicit &&
			spec.MatchSource != modelcatalog.MatchSourceCatalogRef &&
			spec.MatchSource != modelcatalog.MatchSourceCatalogRefCached {
			return
		}
		seen[low] = struct{}{}
		rawModels = append(rawModels, mid)
	}

	if store != nil {
		sessions, _, err := store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{
			ArchiveFilter:      corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_INCLUDE,
			IncludeSubsessions: true,
			Limit:              recentSessionsOverviewLimit,
		})
		if err == nil {
			for _, sess := range sessions {
				if sess == nil {
					continue
				}
				sessScope, mid := extractSessionModelScopeAndID(sess, piCfg)
				if sessScope != scope || mid == "" {
					continue
				}
				addIfEligible(sess.AccountID, mid)
			}
		}
	}

	if ring != nil {
		for _, obs := range ring.Snapshot() {
			if obs.ScopeProviderID != scope {
				continue
			}
			addIfEligible(obs.AccountID, obs.ModelID)
		}
	}

	return rawModels
}

var claudeModelEnvKeys = []string{
	"ANTHROPIC_MODEL",
	"ANTHROPIC_CUSTOM_MODEL_OPTION",
	"ANTHROPIC_CUSTOM_MODEL_OPTION_NAME",
	"ANTHROPIC_CUSTOM_MODEL_OPTION_DESCRIPTION",
	"ANTHROPIC_DEFAULT_OPUS_MODEL",
	"ANTHROPIC_DEFAULT_SONNET_MODEL",
	"ANTHROPIC_DEFAULT_HAIKU_MODEL",
	"ANTHROPIC_SMALL_FAST_MODEL",
}

// extractClaudeAccountModelEnvOverlay 仅提取 Claude 多账号的非敏感模型环境变量覆盖项
// （叠加 settings.json 账号 Options 与 auth.json harness_accounts.claude-code.<aid>.env），绝不读取任何密钥键。
func extractClaudeAccountModelEnvOverlay(acct contracts.HarnessAccountConfig, authCfg *contracts.AuthConfig) map[string]string {
	aid := contracts.NormalizeAccountID(acct.AccountID)
	var out map[string]string
	setVal := func(k, raw string) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return
		}
		if resolved, err := resolveCredentialValue(trimmed); err == nil && strings.TrimSpace(resolved) != "" {
			trimmed = strings.TrimSpace(resolved)
		}
		if out == nil {
			out = make(map[string]string)
		}
		out[k] = trimmed
	}

	for _, k := range claudeModelEnvKeys {
		if len(acct.Options) > 0 {
			if v, ok := acct.Options[k]; ok {
				setVal(k, v)
			}
		}
	}
	if authCfg != nil {
		if acctMap := authCfg.HarnessAccounts["claude-code"]; acctMap != nil {
			if rec, ok := acctMap[aid]; ok && len(rec.Env) > 0 {
				for _, k := range claudeModelEnvKeys {
					if v, exists := rec.Env[k]; exists {
						setVal(k, v)
					}
				}
			}
		}
	}
	return out
}

func readJSONObjectBestEffortNoSymlink(path string) map[string]any {
	raw, exists, _, err := readRegularNativeFileNoSymlink(path)
	if err != nil || !exists || len(raw) == 0 {
		return nil
	}
	var doc map[string]any
	if uerr := json.Unmarshal(raw, &doc); uerr != nil {
		return nil
	}
	return doc
}

func extractSessionModelScopeAndID(sess *contracts.SessionRecord, piCfg *PiNativeModelConfig) (string, string) {
	if sess == nil {
		return "", ""
	}
	mid := strings.TrimSpace(sess.ModelID)
	if mid == "" {
		for _, opt := range sess.ConfigOptions {
			if opt != nil && strings.EqualFold(strings.TrimSpace(opt.GetId()), "model") {
				if v := strings.TrimSpace(opt.GetCurrentValue()); v != "" {
					mid = v
					break
				}
			}
		}
	}
	if mid == "" {
		return "", ""
	}

	enginePID := normalizeBindingScopeProviderID(contracts.ResolveEffectiveProviderID(sess.ProviderID, sess.HarnessKind))
	scope := enginePID
	if sess.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO || enginePID == "bamboo" {
		if mp := normalizeBindingScopeProviderID(sess.ModelProvider); mp != "" {
			scope = mp
		} else {
			scope = "bamboo"
		}
	}
	// 兼容 provider::model 复合编码（Bamboo 配置选择器常见形态）
	if sep := strings.Index(mid, "::"); sep > 0 && sep < len(mid)-2 {
		if scope == "" || scope == "bamboo" {
			scope = normalizeBindingScopeProviderID(mid[:sep])
		}
		mid = strings.TrimSpace(mid[sep+2:])
	}
	mid = canonicalizePiObservedModelID(scope, mid, piCfg)
	return scope, mid
}

func canonicalizePiObservedModelID(scope, rawModel string, piCfg *PiNativeModelConfig) string {
	mid := strings.TrimSpace(rawModel)
	if scope != "pi" || mid == "" || piCfg == nil {
		return mid
	}
	if subProv, bare, ok := strings.Cut(mid, "/"); ok && piCfg.HasProviderModel(subProv, bare) {
		return strings.TrimSpace(bare)
	}
	return mid
}

func configLocaleOrLegacyZh(ctx context.Context) string {
	if loc, ok := i18n.CachedLocaleFromContext(ctx); ok {
		return loc
	}
	if loc, ok := i18n.HeaderLocaleFromContext(ctx); ok {
		return loc
	}
	return i18n.LocaleZhCN
}
