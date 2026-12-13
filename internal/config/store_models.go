package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出模型目录配置读写方法
// ==============================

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

	return out, rawTop, nil
}

func (m *Manager) writeModelsUnlocked(cfg *contracts.ModelsConfig, rawTop map[string]json.RawMessage) error {
	m.assistanceRevision.Add(1)
	envelope := make(map[string]any, len(rawTop)+1)
	for k, v := range rawTop {
		if k == "providers" {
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
		seenModels[id] = struct{}{}
	}
	return nil
}
