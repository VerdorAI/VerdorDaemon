package config

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出模型目录配置读写方法
// ==============================

// 模型上下文窗口 Token 数的合法校验区间（design/0069）。
const (
	MinModelContextWindow uint64 = 1024        // 最小有效上下文窗口 Token 数
	MaxModelContextWindow uint64 = 100_000_000 // 最大有效上下文窗口 Token 数
)

var _ contracts.ModelCatalogBindingManager = (*Manager)(nil)

// Models 读取并校验 ~/.verdor/daemon/models.json；文件不存在时返回空映射容器。
// 解析过程会严格拒绝受控区域内的 camelCase 键名，同时将各提供商未知字段保留至
// [contracts.ModelProviderConfig.Extra] 以便无损往返写回。
func (m *Manager) Models(_ context.Context) (*contracts.ModelsConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, _, err := m.readModelsUnlocked()
	return cfg, err
}

// UpsertModelProvider 在 models.json 中创建或更新指定 providerID 的配置，
// 同时完整保留其余提供商、顶层未知字段以及目标提供商既有的 Extra 扩展字段。
// providerID 为空时返回 [contracts.ErrInvalidArgument]；模型重复、空模型 ID 或使用 "!command"
// 密钥时返回 [contracts.ErrConfigInvalid]。
func (m *Manager) UpsertModelProvider(_ context.Context, providerID string, cfg contracts.ModelProviderConfig) (*contracts.ModelProviderConfig, error) {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := validateModelProviderStruct(providerID, cfg); err != nil {
		return nil, err
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	modelsCfg, rawTop, err := m.readModelsUnlocked()
	if err != nil {
		return nil, err
	}
	if modelsCfg.Providers == nil {
		modelsCfg.Providers = make(map[string]contracts.ModelProviderConfig)
	}

	// 若调用方未覆写原有未知字段，保留磁盘中原有的 Extra 键。
	if existing, ok := modelsCfg.Providers[providerID]; ok && len(existing.Extra) > 0 {
		merged := make(map[string]any, len(existing.Extra)+len(cfg.Extra))
		for k, v := range existing.Extra {
			merged[k] = v
		}
		for k, v := range cfg.Extra {
			merged[k] = v
		}
		cfg.Extra = merged
	}
	modelsCfg.Providers[providerID] = cfg

	if err := m.writeModelsUnlocked(modelsCfg, rawTop); err != nil {
		return nil, err
	}
	out := modelsCfg.Providers[providerID]
	return &out, nil
}

// DeleteModelProvider 在单次配置锁保护下删除 models.json 中的指定提供商，
// 按需一并移除 auth.json 中对应凭据，并自动清空 settings.json 中命中该提供商的悬空默认模型指针。
func (m *Manager) DeleteModelProvider(_ context.Context, providerID string, deleteAuth bool) (*contracts.DeleteModelProviderResult, error) {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	res := &contracts.DeleteModelProviderResult{}

	modelsCfg, rawModelsTop, err := m.readModelsUnlocked()
	if err != nil {
		return nil, err
	}
	if _, exists := modelsCfg.Providers[providerID]; exists {
		delete(modelsCfg.Providers, providerID)
		if err := m.writeModelsUnlocked(modelsCfg, rawModelsTop); err != nil {
			return nil, err
		}
		res.Deleted = true
	}

	if deleteAuth {
		authCfg, rawAuthTop, err := m.readAuthUnlocked()
		if err != nil {
			return nil, err
		}
		if _, exists := authCfg.ModelsProvider[providerID]; exists {
			delete(authCfg.ModelsProvider, providerID)
			if err := m.writeAuthUnlocked(authCfg, rawAuthTop); err != nil {
				return nil, err
			}
			res.AuthDeleted = true
		}
	}

	settingsCfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}
	settingsChanged := false
	if strings.TrimSpace(settingsCfg.DefaultProvider) == providerID {
		settingsCfg.DefaultProvider = ""
		settingsCfg.DefaultModel = ""
		res.ClearedDefaultChatModel = true
		settingsChanged = true
	}
	if settingsCfg.BambooCapabilities != nil && strings.TrimSpace(settingsCfg.BambooCapabilities.ProviderID) == providerID {
		settingsCfg.BambooCapabilities.ProviderID = ""
		settingsCfg.BambooCapabilities.ModelID = ""
		res.ClearedCapabilityModel = true
		settingsChanged = true
	}
	if settingsChanged {
		if err := m.writeSettingsUnlocked(settingsCfg); err != nil {
			return nil, err
		}
	}

	return res, nil
}

// UpsertModelCatalogBinding 在 models.json 顶层 model_catalog_bindings 中新增或幂等更新一条跨引擎模型映射与显式上下文配置（design/0069）。
//
// 当 binding.BindingID 为空时按 (scope_provider_id, account_id, model_id) 查重更新，若不存在则自动生成形如 bnd_<16位十六进制> 的稳定主键。
// model_id 为空或非零 context_window 超出 [MinModelContextWindow] 至 [MaxModelContextWindow] 区间时返回 [contracts.ErrInvalidArgument]。
func (m *Manager) UpsertModelCatalogBinding(_ context.Context, binding contracts.ModelCatalogBinding) (*contracts.ModelCatalogBinding, error) {
	normalized, err := normalizeAndValidateModelCatalogBinding(binding)
	if err != nil {
		return nil, err
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	modelsCfg, rawTop, err := m.readModelsUnlocked()
	if err != nil {
		return nil, err
	}

	nowFn := m.now
	if nowFn == nil {
		nowFn = time.Now
	}
	normalized.UpdatedUnixMs = nowFn().UnixMilli()

	// 先按 binding_id 精确查找，再按 (scope_provider_id, account_id, model_id) 幂等匹配。
	matchedIdx := -1
	if normalized.BindingID != "" {
		for i, existing := range modelsCfg.ModelCatalogBindings {
			if strings.TrimSpace(existing.BindingID) == normalized.BindingID {
				matchedIdx = i
				break
			}
		}
	}
	if matchedIdx < 0 {
		for i, existing := range modelsCfg.ModelCatalogBindings {
			if sameBindingTuple(existing, normalized) {
				matchedIdx = i
				break
			}
		}
	}

	if matchedIdx >= 0 {
		if normalized.BindingID == "" {
			normalized.BindingID = strings.TrimSpace(modelsCfg.ModelCatalogBindings[matchedIdx].BindingID)
		}
		if normalized.BindingID == "" {
			id, genErr := generateUniqueBindingID(modelsCfg.ModelCatalogBindings)
			if genErr != nil {
				return nil, genErr
			}
			normalized.BindingID = id
		}
		modelsCfg.ModelCatalogBindings[matchedIdx] = normalized
		// 移除可能与新三元组冲突的其余旧记录，保证同一三元组唯一。
		cleaned := make([]contracts.ModelCatalogBinding, 0, len(modelsCfg.ModelCatalogBindings))
		for i, existing := range modelsCfg.ModelCatalogBindings {
			if i != matchedIdx && sameBindingTuple(existing, normalized) {
				continue
			}
			cleaned = append(cleaned, existing)
		}
		modelsCfg.ModelCatalogBindings = cleaned
	} else {
		if normalized.BindingID == "" {
			id, genErr := generateUniqueBindingID(modelsCfg.ModelCatalogBindings)
			if genErr != nil {
				return nil, genErr
			}
			normalized.BindingID = id
		}
		modelsCfg.ModelCatalogBindings = append(modelsCfg.ModelCatalogBindings, normalized)
	}

	if err := m.writeModelsUnlocked(modelsCfg, rawTop); err != nil {
		return nil, err
	}
	out := normalized
	return &out, nil
}

// DeleteModelCatalogBinding 按 binding_id 从 models.json 顶层 model_catalog_bindings 移除对应条目；
// 若目标不存在返回 false。删除最后一条记录时彻底移除顶层键，避免因 rawTop 保留产生回弹复活。
func (m *Manager) DeleteModelCatalogBinding(_ context.Context, bindingID string) (bool, error) {
	id := strings.TrimSpace(bindingID)
	if id == "" {
		return false, fmt.Errorf("%w: binding_id is required", contracts.ErrInvalidArgument)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return false, err
	}
	defer unlock()

	modelsCfg, rawTop, err := m.readModelsUnlocked()
	if err != nil {
		return false, err
	}

	foundIdx := -1
	for i, existing := range modelsCfg.ModelCatalogBindings {
		if strings.TrimSpace(existing.BindingID) == id {
			foundIdx = i
			break
		}
	}
	if foundIdx < 0 {
		return false, nil
	}

	modelsCfg.ModelCatalogBindings = append(
		modelsCfg.ModelCatalogBindings[:foundIdx],
		modelsCfg.ModelCatalogBindings[foundIdx+1:]...,
	)
	if len(modelsCfg.ModelCatalogBindings) == 0 {
		modelsCfg.ModelCatalogBindings = nil
	}

	if err := m.writeModelsUnlocked(modelsCfg, rawTop); err != nil {
		return false, err
	}
	return true, nil
}

// ==============================
// 私有模型文件读写、Extra 保留与结构校验
// ==============================

var knownProviderKeys = map[string]struct{}{
	"display_name":    {},
	"preset_id":       {},
	"auth_optional":   {},
	"base_url":        {},
	"api":             {},
	"api_key":         {},
	"auth_header":     {},
	"headers":         {},
	"models":          {},
	"model_overrides": {},
}

func (m *Manager) readModelsUnlocked() (*contracts.ModelsConfig, map[string]json.RawMessage, error) {
	if err := ValidateManagedFileNoSymlink(m.paths.ModelsFile); err != nil {
		return nil, nil, err
	}
	data, err := os.ReadFile(m.paths.ModelsFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &contracts.ModelsConfig{
				Providers: make(map[string]contracts.ModelProviderConfig),
			}, make(map[string]json.RawMessage), nil
		}
		return nil, nil, fmt.Errorf("read models.json: %w", err)
	}

	var rawAny map[string]any
	if err := json.Unmarshal(data, &rawAny); err != nil {
		return nil, nil, fmt.Errorf("%w: parse models.json: %v", contracts.ErrConfigInvalid, err)
	}
	if err := validateModelsRawJSON(rawAny); err != nil {
		return nil, nil, err
	}

	var rawTop map[string]json.RawMessage
	if err := json.Unmarshal(data, &rawTop); err != nil {
		return nil, nil, fmt.Errorf("%w: parse models.json envelope: %v", contracts.ErrConfigInvalid, err)
	}

	out := &contracts.ModelsConfig{
		Providers: make(map[string]contracts.ModelProviderConfig),
	}

	if provRaw, ok := rawTop["providers"]; ok && len(provRaw) > 0 && string(provRaw) != "null" {
		var rawProviders map[string]json.RawMessage
		if err := json.Unmarshal(provRaw, &rawProviders); err != nil {
			return nil, nil, fmt.Errorf("%w: providers must be an object: %v", contracts.ErrConfigInvalid, err)
		}
		for pid, pBytes := range rawProviders {
			var pCfg contracts.ModelProviderConfig
			if err := json.Unmarshal(pBytes, &pCfg); err != nil {
				return nil, nil, fmt.Errorf("%w: decode provider %q: %v", contracts.ErrConfigInvalid, pid, err)
			}
			// 捕获并保留未列举的提供商级未知字段至 Extra。
			var pMap map[string]any
			if err := json.Unmarshal(pBytes, &pMap); err == nil {
				for k, v := range pMap {
					if _, known := knownProviderKeys[k]; !known {
						if pCfg.Extra == nil {
							pCfg.Extra = make(map[string]any)
						}
						pCfg.Extra[k] = v
					}
				}
			}
			if err := validateModelProviderStruct(pid, pCfg); err != nil {
				return nil, nil, err
			}
			out.Providers[pid] = pCfg
		}
	}

	if bindRaw, ok := rawTop["model_catalog_bindings"]; ok && len(bindRaw) > 0 && string(bindRaw) != "null" {
		var bindings []contracts.ModelCatalogBinding
		if err := json.Unmarshal(bindRaw, &bindings); err != nil {
			return nil, nil, fmt.Errorf("%w: model_catalog_bindings must be an array: %v", contracts.ErrConfigInvalid, err)
		}
		for i := range bindings {
			if err := validateModelCatalogBindingRecord(bindings[i], i); err != nil {
				return nil, nil, err
			}
		}
		out.ModelCatalogBindings = bindings
	}

	return out, rawTop, nil
}

func (m *Manager) writeModelsUnlocked(cfg *contracts.ModelsConfig, rawTop map[string]json.RawMessage) error {
	m.assistanceRevision.Add(1)
	envelope := make(map[string]any, len(rawTop)+2)
	for k, v := range rawTop {
		if k == "providers" || k == "model_catalog_bindings" {
			continue
		}
		var decoded any
		if err := json.Unmarshal(v, &decoded); err == nil {
			envelope[k] = decoded
		}
	}

	providersMap := make(map[string]any, len(cfg.Providers))
	for pid, prov := range cfg.Providers {
		serialized, err := marshalModelProviderWithExtra(prov)
		if err != nil {
			return fmt.Errorf("marshal provider %q: %w", pid, err)
		}
		providersMap[pid] = serialized
	}
	envelope["providers"] = providersMap
	if len(cfg.ModelCatalogBindings) > 0 {
		envelope["model_catalog_bindings"] = cfg.ModelCatalogBindings
	}

	raw, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal models.json: %w", err)
	}
	raw = append(raw, '\n')
	return WriteFileAtomically(m.paths.ModelsFile, raw, sensitiveFilePerm)
}

func marshalModelProviderWithExtra(prov contracts.ModelProviderConfig) (map[string]any, error) {
	knownBytes, err := json.Marshal(prov)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any)
	// 先写入 Extra，再由显式声明的标准字段覆盖以避免冲突。
	for k, v := range prov.Extra {
		out[k] = v
	}
	var knownMap map[string]any
	if err := json.Unmarshal(knownBytes, &knownMap); err != nil {
		return nil, err
	}
	for k, v := range knownMap {
		out[k] = v
	}
	return out, nil
}

func validateModelProviderStruct(providerID string, cfg contracts.ModelProviderConfig) error {
	if strings.TrimSpace(providerID) == "" {
		return fmt.Errorf("%w: provider_id cannot be empty", contracts.ErrConfigInvalid)
	}
	if strings.HasPrefix(strings.TrimSpace(cfg.APIKey), "!") {
		return fmt.Errorf("%w: provider %q api_key must not use !command execution", contracts.ErrConfigInvalid, providerID)
	}
	if len(cfg.Extra) > 0 {
		if err := validateNoForbiddenCamelCase(cfg.Extra, "providers."+providerID, map[string]bool{"headers": true, "model_overrides": true}); err != nil {
			return err
		}
	}
	seenModels := make(map[string]struct{}, len(cfg.Models))
	for _, mdl := range cfg.Models {
		id := strings.TrimSpace(mdl.ID)
		if id == "" {
			return fmt.Errorf("%w: provider %q contains model with empty id", contracts.ErrConfigInvalid, providerID)
		}
		if _, dup := seenModels[id]; dup {
			return fmt.Errorf("%w: provider %q has duplicate model id %q", contracts.ErrConfigInvalid, providerID, id)
		}
		if ref := strings.TrimSpace(mdl.CatalogRef); ref != "" && strings.ContainsAny(ref, "\r\n\t") {
			return fmt.Errorf("%w: provider %q model %q catalog_ref contains invalid control characters", contracts.ErrConfigInvalid, providerID, id)
		}
		if mdl.CachedContextWindow > 0 && !isValidContextWindowRange(mdl.CachedContextWindow) {
			return fmt.Errorf("%w: provider %q model %q cached_context_window %d out of range [%d, %d]",
				contracts.ErrConfigInvalid, providerID, id, mdl.CachedContextWindow, MinModelContextWindow, MaxModelContextWindow)
		}
		seenModels[id] = struct{}{}
	}
	return nil
}

func isValidContextWindowRange(v uint64) bool {
	return v >= MinModelContextWindow && v <= MaxModelContextWindow
}

func normalizeBindingScopeProviderID(raw string) string {
	clean := strings.ToLower(strings.TrimSpace(raw))
	if clean == "claude_code" {
		return "claude-code"
	}
	return clean
}

func normalizeBindingAccountID(raw string) string {
	clean := strings.ToLower(strings.TrimSpace(raw))
	if clean == "" || clean == contracts.DefaultHarnessAccountID {
		return ""
	}
	return clean
}

func sameBindingTuple(a, b contracts.ModelCatalogBinding) bool {
	return normalizeBindingScopeProviderID(a.ScopeProviderID) == normalizeBindingScopeProviderID(b.ScopeProviderID) &&
		normalizeBindingAccountID(a.AccountID) == normalizeBindingAccountID(b.AccountID) &&
		strings.EqualFold(strings.TrimSpace(a.ModelID), strings.TrimSpace(b.ModelID))
}

func normalizeAndValidateModelCatalogBinding(in contracts.ModelCatalogBinding) (contracts.ModelCatalogBinding, error) {
	out := in
	out.BindingID = strings.TrimSpace(in.BindingID)
	out.ScopeProviderID = normalizeBindingScopeProviderID(in.ScopeProviderID)
	out.AccountID = normalizeBindingAccountID(in.AccountID)
	out.ModelID = strings.TrimSpace(in.ModelID)
	out.DisplayName = strings.TrimSpace(in.DisplayName)
	out.CatalogRef = strings.TrimSpace(in.CatalogRef)
	out.CachedDisplayName = strings.TrimSpace(in.CachedDisplayName)

	if out.ModelID == "" {
		return contracts.ModelCatalogBinding{}, fmt.Errorf("%w: model_id is required", contracts.ErrInvalidArgument)
	}
	if out.CatalogRef != "" && strings.ContainsAny(out.CatalogRef, "\r\n\t") {
		return contracts.ModelCatalogBinding{}, fmt.Errorf("%w: catalog_ref contains invalid control characters", contracts.ErrInvalidArgument)
	}
	if out.ContextWindow > 0 && !isValidContextWindowRange(out.ContextWindow) {
		return contracts.ModelCatalogBinding{}, fmt.Errorf("%w: context_window %d must be between %d and %d",
			contracts.ErrInvalidArgument, out.ContextWindow, MinModelContextWindow, MaxModelContextWindow)
	}
	if out.CachedContextWindow > 0 && !isValidContextWindowRange(out.CachedContextWindow) {
		return contracts.ModelCatalogBinding{}, fmt.Errorf("%w: cached_context_window %d must be between %d and %d",
			contracts.ErrInvalidArgument, out.CachedContextWindow, MinModelContextWindow, MaxModelContextWindow)
	}
	return out, nil
}

func validateModelCatalogBindingRecord(b contracts.ModelCatalogBinding, idx int) error {
	if strings.TrimSpace(b.ModelID) == "" {
		return fmt.Errorf("%w: model_catalog_bindings[%d].model_id cannot be empty", contracts.ErrConfigInvalid, idx)
	}
	if ref := strings.TrimSpace(b.CatalogRef); ref != "" && strings.ContainsAny(ref, "\r\n\t") {
		return fmt.Errorf("%w: model_catalog_bindings[%d].catalog_ref contains invalid control characters", contracts.ErrConfigInvalid, idx)
	}
	if b.ContextWindow > 0 && !isValidContextWindowRange(b.ContextWindow) {
		return fmt.Errorf("%w: model_catalog_bindings[%d].context_window %d out of range [%d, %d]",
			contracts.ErrConfigInvalid, idx, b.ContextWindow, MinModelContextWindow, MaxModelContextWindow)
	}
	if b.CachedContextWindow > 0 && !isValidContextWindowRange(b.CachedContextWindow) {
		return fmt.Errorf("%w: model_catalog_bindings[%d].cached_context_window %d out of range [%d, %d]",
			contracts.ErrConfigInvalid, idx, b.CachedContextWindow, MinModelContextWindow, MaxModelContextWindow)
	}
	return nil
}

func generateUniqueBindingID(existing []contracts.ModelCatalogBinding) (string, error) {
	used := make(map[string]struct{}, len(existing))
	for _, b := range existing {
		if id := strings.TrimSpace(b.BindingID); id != "" {
			used[id] = struct{}{}
		}
	}
	for range 16 {
		var buf [8]byte
		if _, err := io.ReadFull(rand.Reader, buf[:]); err != nil {
			return "", fmt.Errorf("generate binding id: %w", err)
		}
		candidate := "bnd_" + hex.EncodeToString(buf[:])
		if _, dup := used[candidate]; !dup {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("failed to allocate unique model catalog binding id")
}

// clearExplicitModelBindingsUnlocked 清理 models.json 中与 Codex 原生 model_context_window 冲突的
// 幽篁显式 context_window 绑定（须在调用方已持有 config 锁时调用）。
func (m *Manager) clearExplicitModelBindingsUnlocked(scopeProviderID, accountID string, modelIDs []string) error {
	if len(modelIDs) == 0 {
		return nil
	}
	modelsCfg, rawTop, err := m.readModelsUnlocked()
	if err != nil || len(modelsCfg.ModelCatalogBindings) == 0 {
		return err
	}
	scope := normalizeBindingScopeProviderID(scopeProviderID)
	acct := normalizeBindingAccountID(accountID)
	targets := make(map[string]struct{}, len(modelIDs))
	for _, mid := range modelIDs {
		if clean := strings.ToLower(strings.TrimSpace(mid)); clean != "" {
			targets[clean] = struct{}{}
		}
	}
	if len(targets) == 0 {
		return nil
	}

	mutated := false
	kept := make([]contracts.ModelCatalogBinding, 0, len(modelsCfg.ModelCatalogBindings))
	for _, b := range modelsCfg.ModelCatalogBindings {
		if normalizeBindingScopeProviderID(b.ScopeProviderID) == scope &&
			normalizeBindingAccountID(b.AccountID) == acct &&
			b.ContextWindow > 0 {
			if _, hit := targets[strings.ToLower(strings.TrimSpace(b.ModelID))]; hit {
				mutated = true
				b.ContextWindow = 0
				if strings.TrimSpace(b.CatalogRef) == "" && strings.TrimSpace(b.DisplayName) == "" {
					continue
				}
			}
		}
		kept = append(kept, b)
	}
	if !mutated {
		return nil
	}
	if len(kept) == 0 {
		kept = nil
	}
	modelsCfg.ModelCatalogBindings = kept
	return m.writeModelsUnlocked(modelsCfg, rawTop)
}
