package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出设置与执行引擎配置读写方法
// ==============================

// Settings 读取并校验 ~/.verdor/daemon/settings.json；文件不存在时返回空结构体。
// 若文件为符号链接、存在 camelCase 键名或配置结构违反约束，则返回 [contracts.ErrConfigInvalid]。
func (m *Manager) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	return m.readSettingsUnlocked()
}

// UpdateSettings 对 settings.json 应用 patch 中非 nil 字段的选择性修改并原子写回磁盘。
// 若传入的 SocketPath 非空，同步校验其长度是否满足 [MaxSocketPathBytes] 预算；
// 若更新后存在 DefaultModel 但缺少 DefaultProvider，则返回 [contracts.ErrConfigInvalid]。
func (m *Manager) UpdateSettings(_ context.Context, patch contracts.SettingsPatch) (*contracts.SettingsConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}

	if patch.DefaultProvider != nil {
		cfg.DefaultProvider = strings.TrimSpace(*patch.DefaultProvider)
	}
	if patch.DefaultModel != nil {
		cfg.DefaultModel = strings.TrimSpace(*patch.DefaultModel)
	}
	if patch.DefaultThinkingLevel != nil {
		cfg.DefaultThinkingLevel = strings.TrimSpace(*patch.DefaultThinkingLevel)
	}
	if patch.SocketPath != nil {
		sp := strings.TrimSpace(*patch.SocketPath)
		if sp != "" {
			if err := ValidateSocketPath(sp); err != nil {
				return nil, err
			}
			sp = filepath.Clean(sp)
		}
		cfg.SocketPath = sp
	}
	if patch.DirectListenAddr != nil || patch.DirectEnabled != nil {
		if cfg.Direct == nil {
			cfg.Direct = &contracts.DirectConfig{}
		}
		if patch.DirectListenAddr != nil {
			cfg.Direct.ListenAddr = strings.TrimSpace(*patch.DirectListenAddr)
		}
		if patch.DirectEnabled != nil {
			cfg.Direct.Enabled = *patch.DirectEnabled
		}
	}
	if patch.HubEndpoint != nil {
		if cfg.Hub == nil {
			cfg.Hub = &contracts.HubConfig{}
		}
		cfg.Hub.Endpoint = strings.TrimSpace(*patch.HubEndpoint)
	}
	if patch.BambooCapabilities != nil {
		bc := &contracts.BambooCapabilitiesConfig{
			Enabled:       patch.BambooCapabilities.Enabled,
			ProviderID:    strings.TrimSpace(patch.BambooCapabilities.ProviderID),
			ModelID:       strings.TrimSpace(patch.BambooCapabilities.ModelID),
			ThinkingLevel: strings.TrimSpace(patch.BambooCapabilities.ThinkingLevel),
		}
		if len(patch.BambooCapabilities.Features) > 0 {
			bc.Features = make(map[string]bool, len(patch.BambooCapabilities.Features))
			for k, v := range patch.BambooCapabilities.Features {
				trimmedKey := strings.TrimSpace(k)
				if trimmedKey != "" {
					bc.Features[trimmedKey] = v
				}
			}
		}
		cfg.BambooCapabilities = bc
	}
	if patch.UpdateChannel != nil {
		ch, chErr := contracts.NormalizeUpdateChannel(*patch.UpdateChannel)
		if chErr != nil {
			return nil, chErr
		}
		if cfg.Update == nil {
			cfg.Update = &contracts.DaemonUpdateConfig{}
		}
		cfg.Update.Channel = ch
	}
	if patch.MaxRollbackCheckpoints != nil {
		v := int(*patch.MaxRollbackCheckpoints)
		if v > contracts.MaxRollbackCheckpointsLimit {
			return nil, fmt.Errorf("%w: rollback.max_checkpoints must be between 0 and %d (got %d)", contracts.ErrConfigInvalid, contracts.MaxRollbackCheckpointsLimit, v)
		}
		if cfg.Rollback == nil {
			cfg.Rollback = &contracts.RollbackConfig{}
		}
		cfg.Rollback.MaxCheckpoints = &v
	}
	if patch.AllowBrowserInternalCookies != nil || patch.BrowserExecutablePath != nil || patch.BrowserPersistenceMode != nil {
		if cfg.Browser == nil {
			cfg.Browser = &contracts.BrowserConfig{}
		}
		if patch.AllowBrowserInternalCookies != nil {
			v := *patch.AllowBrowserInternalCookies
			cfg.Browser.AllowInternalCookies = &v
		}
		if patch.BrowserExecutablePath != nil {
			cfg.Browser.ExecutablePath = strings.TrimSpace(*patch.BrowserExecutablePath)
		}
		if patch.BrowserPersistenceMode != nil {
			mode, mErr := contracts.NormalizeBrowserPersistenceMode(*patch.BrowserPersistenceMode)
			if mErr != nil {
				return nil, mErr
			}
			cfg.Browser.PersistenceMode = mode
		}
	}

	if err := validateSettingsStruct(cfg); err != nil {
		return nil, err
	}
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// UpdateHarnessConfig 更新 settings.json 中指定执行引擎 kind 的配置条目并原子写回。
// 当 kind 未受支持时返回 [contracts.ErrInvalidArgument]；patch.Options 非 nil 时会深拷贝替换原有映射。
func (m *Manager) UpdateHarnessConfig(_ context.Context, kind corev1.HarnessKind, patch contracts.HarnessConfigPatch) (*contracts.HarnessConfigEntry, error) {
	key, ok := HarnessKindKey(kind)
	if !ok {
		return nil, fmt.Errorf("%w: unsupported harness kind %v", contracts.ErrInvalidArgument, kind)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}
	if cfg.Harnesses == nil {
		cfg.Harnesses = make(map[string]contracts.HarnessConfigEntry)
	}

	entry, existed := cfg.Harnesses[key]
	if !existed && patch.Enabled == nil {
		entry.Enabled = true
	}
	if patch.Enabled != nil {
		entry.Enabled = *patch.Enabled
	}
	if patch.BinaryPath != nil {
		entry.BinaryPath = strings.TrimSpace(*patch.BinaryPath)
	}
	if patch.DefaultPermissionMode != nil {
		entry.DefaultPermissionMode = strings.TrimSpace(*patch.DefaultPermissionMode)
	}
	if patch.InjectVerdorAPI != nil {
		entry.InjectVerdorAPI = *patch.InjectVerdorAPI
	}
	if patch.IsolationMode != nil {
		entry.IsolationMode = contracts.NormalizeHarnessIsolationMode(*patch.IsolationMode)
	}
	if patch.Options != nil {
		copied := make(map[string]string, len(patch.Options))
		for k, v := range patch.Options {
			copied[k] = v
		}
		entry.Options = copied
	}

	cfg.Harnesses[key] = entry
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return nil, err
	}
	return &entry, nil
}

// ListMcpServers 读取 settings.json 并返回已配置的全部 MCP 服务器条目切片副本。
func (m *Manager) ListMcpServers(_ context.Context) ([]contracts.McpServerConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}
	out := make([]contracts.McpServerConfig, len(cfg.McpServers))
	copy(out, cfg.McpServers)
	return out, nil
}

// HarnessKindKey 返回执行引擎枚举在 settings.json 中使用的规范 snake_case 键名。
// 若枚举值不受支持，第二个返回值为 false。
func HarnessKindKey(kind corev1.HarnessKind) (string, bool) {
	switch kind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		return "bamboo", true
	case corev1.HarnessKind_HARNESS_KIND_ACP:
		return "acp", true
	case corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
		return "antigravity", true
	case corev1.HarnessKind_HARNESS_KIND_PI:
		return "pi", true
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		return "claude_code", true
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		return "codex", true
	default:
		return "", false
	}
}

// ParseHarnessKind 将 settings.json 中的引擎键名（忽略两端空白与大小写）映射回 [corev1.HarnessKind]。
// 未知键名返回 HARNESS_KIND_UNSPECIFIED 与 false。
func ParseHarnessKind(key string) (corev1.HarnessKind, bool) {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "bamboo":
		return corev1.HarnessKind_HARNESS_KIND_BAMBOO, true
	case "acp":
		return corev1.HarnessKind_HARNESS_KIND_ACP, true
	case "antigravity":
		return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, true
	case "pi":
		return corev1.HarnessKind_HARNESS_KIND_PI, true
	case "claude_code":
		return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, true
	case "codex":
		return corev1.HarnessKind_HARNESS_KIND_CODEX, true
	default:
		return corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED, false
	}
}

// ResolveHarnessPoolConfig 将可选的 [contracts.HarnessPoolConfig] 归一化为带默认阈值的只读运行配置。
// 当旧版 settings.json 缺失 harness_pool 字段（cfg 为 nil）时，全部字段按安全默认值生效。
func ResolveHarnessPoolConfig(cfg *contracts.HarnessPoolConfig) contracts.ResolvedHarnessPoolConfig {
	return contracts.ResolveHarnessPoolConfig(cfg)
}

// ==============================
// 私有设置文件读写与结构校验助手
// ==============================

func (m *Manager) readSettingsUnlocked() (*contracts.SettingsConfig, error) {
	if err := ValidateManagedFileNoSymlink(m.paths.SettingsFile); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(m.paths.SettingsFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &contracts.SettingsConfig{}, nil
		}
		return nil, fmt.Errorf("read settings.json: %w", err)
	}

	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("%w: parse settings.json: %v", contracts.ErrConfigInvalid, err)
	}
	if err := validateSettingsRawJSON(raw); err != nil {
		return nil, err
	}

	var cfg contracts.SettingsConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("%w: decode settings.json: %v", contracts.ErrConfigInvalid, err)
	}
	if err := validateSettingsStruct(&cfg); err != nil {
		return nil, err
	}
	if cfg.Update != nil && strings.TrimSpace(cfg.Update.Channel) != "" {
		if ch, chErr := contracts.NormalizeUpdateChannel(cfg.Update.Channel); chErr == nil {
			cfg.Update.Channel = ch
		}
	}
	return &cfg, nil
}

func (m *Manager) writeSettingsUnlocked(cfg *contracts.SettingsConfig) error {
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal settings.json: %w", err)
	}
	raw = append(raw, '\n')
	return WriteFileAtomically(m.paths.SettingsFile, raw, sensitiveFilePerm)
}

func validateSettingsStruct(cfg *contracts.SettingsConfig) error {
	if cfg == nil {
		return nil
	}
	if cfg.DefaultModel != "" && cfg.DefaultProvider == "" {
		return fmt.Errorf("%w: default_model requires default_provider", contracts.ErrConfigInvalid)
	}
	if cfg.BambooCapabilities != nil && cfg.BambooCapabilities.ModelID != "" && cfg.BambooCapabilities.ProviderID == "" {
		return fmt.Errorf("%w: bamboo_capabilities.model_id requires bamboo_capabilities.provider_id", contracts.ErrConfigInvalid)
	}
	if strings.TrimSpace(cfg.SocketPath) != "" {
		if err := ValidateSocketPath(cfg.SocketPath); err != nil {
			return err
		}
	}
	if err := contracts.ValidateHarnessPoolConfig(cfg.HarnessPool); err != nil {
		return err
	}
	if err := contracts.ValidateDaemonUpdateConfig(cfg.Update); err != nil {
		return err
	}
	if err := contracts.ValidateRollbackConfig(cfg.Rollback); err != nil {
		return err
	}
	if err := contracts.ValidateBrowserConfig(cfg.Browser); err != nil {
		return err
	}
	return nil
}
