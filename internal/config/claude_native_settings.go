package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Claude Code 原生 settings.json 白名单净化、自定义模型提取与双向同步
// ==============================

// ClaudeSettingsWhitelistKeys 定义允许从宿主机/账号 `settings.json` 投影到隔离环境的安全键集合。
// hooks / enabledPlugins / extraKnownMarketplaces / mcpServers / statusLine / permissions 一律剥离。
var ClaudeSettingsWhitelistKeys = []string{
	"env",
	"apiKeyHelper",
	"awsAuthRefresh",
	"gcpAuthRefresh",
	"model",
	"availableModels",
	"alwaysThinkingEnabled",
	"forceLoginMethod",
	"forceLoginOrgUUID",
	"cleanupPeriodDays",
}

// ClaudeConfiguredModel 描述从 Claude Code 配置与环境变量中提取出的一条自定义/第三方模型。
type ClaudeConfiguredModel struct {
	ModelID     string // 原始模型标识（原样透传给 Claude Code）
	DisplayName string // 面向选择器的可读展示名称
	Slot        string // 来源配置槽位或环境变量键名（如 ANTHROPIC_MODEL、model、availableModels）
	Description string // 本地化后的来源说明标签
	IsDefault   bool   // 是否为当前生效的默认模型
}

// ExtractClaudeConfiguredModels 从已净化的 `settings.json`、账号/配置环境变量覆盖与（可选）宿主机进程环境中
// 汇总所有声明的自定义与第三方模型条目，并按 Claude Code 原生优先级解析默认模型（保持中文默认兼容）。
func ExtractClaudeConfiguredModels(
	sanitized map[string]any,
	envOverlay map[string]string,
	includeProcessEnv bool,
) (defaultModel string, models []ClaudeConfiguredModel) {
	return ExtractClaudeConfiguredModelsLocalized(sanitized, envOverlay, includeProcessEnv, i18n.LocaleZhCN)
}

// ExtractClaudeConfiguredModelsLocalized 按目标 locale 提取 Claude Code 自定义模型及描述标签。
func ExtractClaudeConfiguredModelsLocalized(
	sanitized map[string]any,
	envOverlay map[string]string,
	includeProcessEnv bool,
	locale string,
) (defaultModel string, models []ClaudeConfiguredModel) {
	locale = i18n.ResolveLocale(locale)
	effectiveEnv := make(map[string]string)
	envKeysOfInterest := []string{
		"ANTHROPIC_MODEL",
		"ANTHROPIC_CUSTOM_MODEL_OPTION",
		"ANTHROPIC_CUSTOM_MODEL_OPTION_NAME",
		"ANTHROPIC_CUSTOM_MODEL_OPTION_DESCRIPTION",
		"ANTHROPIC_DEFAULT_OPUS_MODEL",
		"ANTHROPIC_DEFAULT_SONNET_MODEL",
		"ANTHROPIC_DEFAULT_HAIKU_MODEL",
		"ANTHROPIC_SMALL_FAST_MODEL",
	}
	if includeProcessEnv {
		for _, k := range envKeysOfInterest {
			if v := strings.TrimSpace(os.Getenv(k)); v != "" {
				effectiveEnv[k] = v
			}
		}
	}
	if sanitized != nil {
		if rawEnv, ok := sanitized["env"].(map[string]any); ok {
			for _, k := range envKeysOfInterest {
				if v, exists := rawEnv[k]; exists {
					if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
						effectiveEnv[k] = strings.TrimSpace(s)
					}
				}
			}
		}
	}
	for _, k := range envKeysOfInterest {
		if v := strings.TrimSpace(envOverlay[k]); v != "" {
			effectiveEnv[k] = v
		}
	}

	settingsModel := ""
	var availableModels []string
	if sanitized != nil {
		if m, ok := sanitized["model"].(string); ok {
			settingsModel = strings.TrimSpace(m)
		}
		availableModels = extractStringSlice(sanitized["availableModels"])
	}

	// Claude Code 原生优先级：ANTHROPIC_MODEL > settings.json.model
	defaultModel = strings.TrimSpace(effectiveEnv["ANTHROPIC_MODEL"])
	if defaultModel == "" {
		defaultModel = settingsModel
	}

	seen := make(map[string]int)
	addModel := func(entry ClaudeConfiguredModel) {
		entry.ModelID = strings.TrimSpace(entry.ModelID)
		if entry.ModelID == "" {
			return
		}
		low := strings.ToLower(entry.ModelID)
		if idx, exists := seen[low]; exists {
			if entry.IsDefault {
				models[idx].IsDefault = true
			}
			if models[idx].DisplayName == "" || models[idx].DisplayName == models[idx].ModelID {
				if entry.DisplayName != "" {
					models[idx].DisplayName = entry.DisplayName
				}
			}
			if models[idx].Description == "" && entry.Description != "" {
				models[idx].Description = entry.Description
			}
			return
		}
		if entry.DisplayName == "" {
			entry.DisplayName = entry.ModelID
		}
		seen[low] = len(models)
		models = append(models, entry)
	}

	if envModel := strings.TrimSpace(effectiveEnv["ANTHROPIC_MODEL"]); envModel != "" {
		addModel(ClaudeConfiguredModel{
			ModelID:     envModel,
			DisplayName: envModel,
			Slot:        "ANTHROPIC_MODEL",
			Description: i18n.T(locale, "config.claude_env_default_model", nil),
			IsDefault:   strings.EqualFold(envModel, defaultModel),
		})
	}
	if settingsModel != "" {
		addModel(ClaudeConfiguredModel{
			ModelID:     settingsModel,
			DisplayName: settingsModel,
			Slot:        "model",
			Description: i18n.T(locale, "config.claude_settings_default_model", nil),
			IsDefault:   strings.EqualFold(settingsModel, defaultModel),
		})
	}
	if customOpt := strings.TrimSpace(effectiveEnv["ANTHROPIC_CUSTOM_MODEL_OPTION"]); customOpt != "" {
		display := strings.TrimSpace(effectiveEnv["ANTHROPIC_CUSTOM_MODEL_OPTION_NAME"])
		if display == "" {
			display = customOpt
		}
		desc := strings.TrimSpace(effectiveEnv["ANTHROPIC_CUSTOM_MODEL_OPTION_DESCRIPTION"])
		if desc == "" {
			desc = i18n.T(locale, "config.claude_custom_option_model", nil)
		}
		addModel(ClaudeConfiguredModel{
			ModelID:     customOpt,
			DisplayName: display,
			Slot:        "ANTHROPIC_CUSTOM_MODEL_OPTION",
			Description: desc,
			IsDefault:   strings.EqualFold(customOpt, defaultModel),
		})
	}
	for _, m := range availableModels {
		addModel(ClaudeConfiguredModel{
			ModelID:     m,
			DisplayName: m,
			Slot:        "availableModels",
			Description: i18n.T(locale, "config.claude_custom_available_model", nil),
			IsDefault:   strings.EqualFold(m, defaultModel),
		})
	}
	slotEntries := []struct {
		key     string
		descKey string
	}{
		{"ANTHROPIC_DEFAULT_OPUS_MODEL", "config.claude_opus_alias"},
		{"ANTHROPIC_DEFAULT_SONNET_MODEL", "config.claude_sonnet_alias"},
		{"ANTHROPIC_DEFAULT_HAIKU_MODEL", "config.claude_haiku_alias"},
		{"ANTHROPIC_SMALL_FAST_MODEL", "config.claude_small_fast_alias"},
	}
	for _, se := range slotEntries {
		if m := strings.TrimSpace(effectiveEnv[se.key]); m != "" {
			addModel(ClaudeConfiguredModel{
				ModelID:     m,
				DisplayName: m,
				Slot:        se.key,
				Description: i18n.T(locale, se.descKey, nil),
				IsDefault:   strings.EqualFold(m, defaultModel),
			})
		}
	}

	return defaultModel, models
}

// ReadClaudeNativeModelConfig 只读读取目标路径的 Claude Code `settings.json` 并构造严格脱敏的 Proto 视图。
func ReadClaudeNativeModelConfig(accountID, path string) (*corev1.HarnessThirdPartyModelsConfig, error) {
	return ReadClaudeNativeModelConfigWithEnv(accountID, path, nil, false)
}

// ReadClaudeNativeModelConfigWithEnv 只读读取目标路径的 Claude Code `settings.json`，
// 并可选叠加多账号 env_profile 的非敏感模型环境变量覆盖（绝不读取或回传密钥明文）。
func ReadClaudeNativeModelConfigWithEnv(
	accountID, path string,
	envOverlay map[string]string,
	includeProcessEnv bool,
) (*corev1.HarnessThirdPartyModelsConfig, error) {
	return ReadClaudeNativeModelConfigWithEnvLocalized(accountID, path, envOverlay, includeProcessEnv, i18n.LocaleZhCN)
}

// ReadClaudeNativeModelConfigWithEnvLocalized 按目标 locale 读取 Claude Code `settings.json` 并构造脱敏视图。
func ReadClaudeNativeModelConfigWithEnvLocalized(
	accountID, path string,
	envOverlay map[string]string,
	includeProcessEnv bool,
	locale string,
) (*corev1.HarnessThirdPartyModelsConfig, error) {
	loc := i18n.ResolveLocale(locale)
	out := &corev1.HarnessThirdPartyModelsConfig{
		ProviderId:      "claude-code",
		AccountId:       contracts.NormalizeAccountID(accountID),
		Supported:       true,
		ConfigPath:      strings.TrimSpace(path),
		AuthTokenEnvKey: "ANTHROPIC_AUTH_TOKEN",
		ClaudeSlots:     &corev1.ClaudeModelSlotOverrides{},
	}
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return out, nil
	}

	raw, exists, warn, err := readRegularNativeFileNoSymlink(trimmed)
	out.ConfigExists = exists
	out.Warning = warn
	if err != nil {
		return out, err
	}

	var doc map[string]any
	if !exists || len(bytes.TrimSpace(raw)) == 0 {
		out.Providers = []*corev1.HarnessThirdPartyProviderEntry{
			{
				Id:          "anthropic",
				DisplayName: i18n.T(loc, "config.claude_anthropic_compat", nil),
				EnvKey:      "ANTHROPIC_AUTH_TOKEN",
			},
		}
	} else {
		if uerr := json.Unmarshal(raw, &doc); uerr != nil {
			out.Warning = i18n.T(loc, "config.claude_settings_invalid_json", nil)
			return out, nil
		}

		envMap := extractStringMap(doc["env"])
		baseURL := strings.TrimSpace(envMap["ANTHROPIC_BASE_URL"])

		tokenKey := "ANTHROPIC_AUTH_TOKEN"
		tokenVal := ""
		if v := strings.TrimSpace(envMap["ANTHROPIC_AUTH_TOKEN"]); v != "" {
			tokenKey = "ANTHROPIC_AUTH_TOKEN"
			tokenVal = v
		} else if v := strings.TrimSpace(envMap["ANTHROPIC_API_KEY"]); v != "" {
			tokenKey = "ANTHROPIC_API_KEY"
			tokenVal = v
		}
		out.AuthTokenEnvKey = tokenKey

		tokenHint := ""
		if tokenVal != "" {
			tokenHint = FormatAPIKeyHint(tokenVal)
		}
		out.Providers = []*corev1.HarnessThirdPartyProviderEntry{
			{
				Id:              "anthropic",
				DisplayName:     i18n.T(loc, "config.claude_anthropic_compat", nil),
				BaseUrl:         baseURL,
				EnvKey:          tokenKey,
				HasInlineToken:  tokenVal != "",
				InlineTokenHint: tokenHint,
			},
		}
	}

	envMap := extractStringMap(doc["env"])
	slotVal := func(key string) string {
		if v := strings.TrimSpace(envOverlay[key]); v != "" {
			return v
		}
		return strings.TrimSpace(envMap[key])
	}
	out.ClaudeSlots = &corev1.ClaudeModelSlotOverrides{
		SonnetModel:           slotVal("ANTHROPIC_DEFAULT_SONNET_MODEL"),
		OpusModel:             slotVal("ANTHROPIC_DEFAULT_OPUS_MODEL"),
		HaikuModel:            slotVal("ANTHROPIC_DEFAULT_HAIKU_MODEL"),
		SmallFastModel:        slotVal("ANTHROPIC_SMALL_FAST_MODEL"),
		CustomModelOption:     slotVal("ANTHROPIC_CUSTOM_MODEL_OPTION"),
		CustomModelOptionName: slotVal("ANTHROPIC_CUSTOM_MODEL_OPTION_NAME"),
	}

	if doc != nil || len(envOverlay) > 0 || includeProcessEnv {
		defModel, models := ExtractClaudeConfiguredModelsLocalized(doc, envOverlay, includeProcessEnv, loc)
		out.DefaultModel = defModel
		for _, m := range models {
			out.Models = append(out.Models, &corev1.HarnessThirdPartyModelEntry{
				ModelId:     m.ModelID,
				DisplayName: m.DisplayName,
				ProviderId:  "anthropic",
				ProfileName: m.Slot,
				IsDefault:   m.IsDefault,
				Description: m.Description,
			})
		}
	}
	return out, nil
}

// PatchClaudeNativeModelConfig 将设置页编辑后的 Claude Code 第三方接口、密钥（Write-Only）与自定义模型
// 原位双向同步写回目标 `settings.json`，完整保留文件中其他无关顶层键与环境变量。
func PatchClaudeNativeModelConfig(accountID, targetPath string, req *corev1.SaveHarnessThirdPartyModelsRequest) (*corev1.HarnessThirdPartyModelsConfig, error) {
	trimmed := strings.TrimSpace(targetPath)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: claude settings path is empty", contracts.ErrConfigInvalid)
	}
	if req == nil {
		return nil, fmt.Errorf("%w: save request is nil", contracts.ErrInvalidArgument)
	}

	if err := ensureParentDirNoSymlink(trimmed); err != nil {
		return nil, err
	}
	raw, exists, _, err := readRegularNativeFileNoSymlink(trimmed)
	if err != nil {
		return nil, err
	}

	doc := make(map[string]any)
	if exists && len(bytes.TrimSpace(raw)) > 0 {
		if uerr := json.Unmarshal(raw, &doc); uerr != nil {
			return nil, fmt.Errorf("%w: existing claude settings.json is malformed JSON: %v", contracts.ErrConfigInvalid, uerr)
		}
	}

	envAny, _ := doc["env"].(map[string]any)
	if envAny == nil {
		envAny = make(map[string]any)
	}

	// 1. 校验并更新接口地址与 Write-Only 凭据
	tokenKey := normalizeClaudeTokenEnvKey(req.GetAuthTokenEnvKey())
	if len(req.GetProviders()) > 0 && req.GetProviders()[0] != nil {
		p := req.GetProviders()[0]
		baseURL := strings.TrimSpace(p.GetBaseUrl())
		if baseURL != "" && !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
			return nil, fmt.Errorf("%w: ANTHROPIC_BASE_URL must start with http:// or https://", contracts.ErrInvalidArgument)
		}
		if baseURL != "" {
			envAny["ANTHROPIC_BASE_URL"] = baseURL
		} else {
			delete(envAny, "ANTHROPIC_BASE_URL")
		}
		if ek := normalizeClaudeTokenEnvKey(p.GetEnvKey()); ek != "" && strings.TrimSpace(req.GetAuthTokenEnvKey()) == "" {
			tokenKey = ek
		}
		if p.GetClearInlineToken() {
			delete(envAny, "ANTHROPIC_API_KEY")
			delete(envAny, "ANTHROPIC_AUTH_TOKEN")
		} else if newTok := strings.TrimSpace(p.GetInlineToken()); newTok != "" {
			if tokenKey == "ANTHROPIC_API_KEY" {
				delete(envAny, "ANTHROPIC_AUTH_TOKEN")
			} else {
				delete(envAny, "ANTHROPIC_API_KEY")
			}
			envAny[tokenKey] = newTok
		} else if tokenKey != "" {
			// 切换凭据环境变量键名时，在不回传明文的前提下原位迁移已有值。
			otherKey := "ANTHROPIC_API_KEY"
			if tokenKey == "ANTHROPIC_API_KEY" {
				otherKey = "ANTHROPIC_AUTH_TOKEN"
			}
			if existing, ok := envAny[otherKey].(string); ok && strings.TrimSpace(existing) != "" {
				if cur, curOk := envAny[tokenKey].(string); !curOk || strings.TrimSpace(cur) == "" {
					envAny[tokenKey] = existing
					delete(envAny, otherKey)
				}
			}
		}
	}

	// 2. 更新默认模型与 availableModels
	defaultModel := strings.TrimSpace(req.GetDefaultModel())
	var available []string
	seen := make(map[string]struct{})
	for _, rm := range req.GetModels() {
		if rm == nil {
			continue
		}
		mid := strings.TrimSpace(rm.GetModelId())
		if mid == "" {
			continue
		}
		if defaultModel == "" && rm.GetIsDefault() {
			defaultModel = mid
		}
		low := strings.ToLower(mid)
		if _, dup := seen[low]; dup {
			continue
		}
		seen[low] = struct{}{}
		available = append(available, mid)
	}
	if defaultModel != "" {
		doc["model"] = defaultModel
		// 若原 env 曾设置 ANTHROPIC_MODEL，则同步改写避免旧环境变量覆盖新的默认模型。
		if _, hasEnvModel := envAny["ANTHROPIC_MODEL"]; hasEnvModel {
			envAny["ANTHROPIC_MODEL"] = defaultModel
		}
		if _, dup := seen[strings.ToLower(defaultModel)]; !dup {
			available = append([]string{defaultModel}, available...)
		}
	} else {
		delete(doc, "model")
		delete(envAny, "ANTHROPIC_MODEL")
	}

	if len(available) > 0 {
		doc["availableModels"] = available
	} else {
		delete(doc, "availableModels")
	}

	// 3. 更新 Claude 别名槽位映射
	if slots := req.GetClaudeSlots(); slots != nil {
		setOrDeleteEnv(envAny, "ANTHROPIC_DEFAULT_SONNET_MODEL", slots.GetSonnetModel())
		setOrDeleteEnv(envAny, "ANTHROPIC_DEFAULT_OPUS_MODEL", slots.GetOpusModel())
		setOrDeleteEnv(envAny, "ANTHROPIC_DEFAULT_HAIKU_MODEL", slots.GetHaikuModel())
		setOrDeleteEnv(envAny, "ANTHROPIC_SMALL_FAST_MODEL", slots.GetSmallFastModel())
		setOrDeleteEnv(envAny, "ANTHROPIC_CUSTOM_MODEL_OPTION", slots.GetCustomModelOption())
		setOrDeleteEnv(envAny, "ANTHROPIC_CUSTOM_MODEL_OPTION_NAME", slots.GetCustomModelOptionName())
	}

	if len(envAny) > 0 {
		doc["env"] = envAny
	} else {
		delete(doc, "env")
	}

	encoded, merr := json.MarshalIndent(doc, "", "  ")
	if merr != nil {
		return nil, fmt.Errorf("marshal claude settings.json: %w", merr)
	}
	encoded = append(encoded, '\n')

	dir := filepath.Dir(trimmed)
	if err := utility.ReplaceWithPrivateTemp(dir, ".settings-*.json.tmp", trimmed, encoded); err != nil {
		return nil, fmt.Errorf("write claude settings.json: %w", err)
	}
	if err := os.Chmod(trimmed, 0o600); err != nil {
		return nil, fmt.Errorf("chmod claude settings.json: %w", err)
	}

	return ReadClaudeNativeModelConfig(accountID, trimmed)
}

// ==============================
// 私有 JSON 提取与字段归一化助手
// ==============================

func normalizeClaudeTokenEnvKey(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "ANTHROPIC_API_KEY":
		return "ANTHROPIC_API_KEY"
	case "ANTHROPIC_AUTH_TOKEN":
		return "ANTHROPIC_AUTH_TOKEN"
	default:
		return "ANTHROPIC_AUTH_TOKEN"
	}
}

func setOrDeleteEnv(env map[string]any, key, val string) {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		delete(env, key)
		return
	}
	env[key] = trimmed
}

func extractStringMap(raw any) map[string]string {
	m, ok := raw.(map[string]any)
	if !ok || len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out
}

func extractStringSlice(raw any) []string {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		if s, ok := item.(string); ok {
			if t := strings.TrimSpace(s); t != "" {
				out = append(out, t)
			}
		}
	}
	return out
}
