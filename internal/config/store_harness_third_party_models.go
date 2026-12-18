package config

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出外部引擎第三方模型配置读取与双向同步持久化（BUG 0160）
// ==============================

var _ contracts.HarnessThirdPartyModelsManager = (*Manager)(nil)

// SupportsNativeThirdPartyModelsConfig 判断给定外部引擎是否支持读写本机/账号原生第三方模型配置。
func SupportsNativeThirdPartyModelsConfig(providerID string) bool {
	switch normalizeThirdPartyModelsProviderID(providerID) {
	case "codex", "claude-code":
		return true
	default:
		return false
	}
}

// GetHarnessThirdPartyModels 读取指定外部引擎与账号的原生第三方模型配置（严格脱敏，零明文密钥）。
func (m *Manager) GetHarnessThirdPartyModels(_ context.Context, providerID, accountID string) (*corev1.HarnessThirdPartyModelsConfig, error) {
	pid := normalizeThirdPartyModelsProviderID(providerID)
	if pid == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return nil, err
	}
	aid := contracts.NormalizeAccountID(accountID)
	if !SupportsNativeThirdPartyModelsConfig(pid) {
		return &corev1.HarnessThirdPartyModelsConfig{
			ProviderId: pid,
			AccountId:  aid,
			Supported:  false,
		}, nil
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	targetPath, err := m.resolveNativeThirdPartyConfigPathUnlocked(pid, aid)
	if err != nil {
		return nil, err
	}

	switch pid {
	case "codex":
		cfg, exists, warn, rerr := ReadCodexNativeModelConfig(targetPath)
		if rerr != nil {
			// 符号链接等异常返回带明确 warning 的只读快照，避免前端整体报错打不开详情页
			return &corev1.HarnessThirdPartyModelsConfig{
				ProviderId:   "codex",
				AccountId:    aid,
				Supported:    true,
				ConfigPath:   targetPath,
				ConfigExists: exists,
				ReadOnly:     true,
				Warning:      warn,
			}, nil
		}
		return CodexNativeConfigToProto(aid, targetPath, exists, warn, cfg), nil

	case "claude-code":
		resp, rerr := ReadClaudeNativeModelConfig(aid, targetPath)
		if rerr != nil {
			resp.ReadOnly = true
			return resp, nil
		}
		return resp, nil

	default:
		return &corev1.HarnessThirdPartyModelsConfig{
			ProviderId: pid,
			AccountId:  aid,
			Supported:  false,
		}, nil
	}
}

// SaveHarnessThirdPartyModels 将用户编辑后的第三方提供商与自定义模型双向原位写回原生配置文件：
// - `account_id == "default"`：原位更新宿主机 `~/.codex/config.toml` 或 `~/.claude/settings.json`；
// - `account_id == "acct_*"`：原位更新独立账号隔离目录 `<stateDir>/harness-accounts/<pid>/<aid>/...`。
func (m *Manager) SaveHarnessThirdPartyModels(_ context.Context, req *corev1.SaveHarnessThirdPartyModelsRequest) (*corev1.HarnessThirdPartyModelsConfig, error) {
	if req == nil {
		return nil, fmt.Errorf("%w: request is required", contracts.ErrInvalidArgument)
	}
	pid := normalizeThirdPartyModelsProviderID(req.GetProviderId())
	if pid == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return nil, err
	}
	if !SupportsNativeThirdPartyModelsConfig(pid) {
		return nil, fmt.Errorf("%w: provider %q does not support native third-party model config editing", contracts.ErrUnsupported, pid)
	}
	aid := contracts.NormalizeAccountID(req.GetAccountId())

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	targetPath, err := m.resolveNativeThirdPartyConfigPathUnlocked(pid, aid)
	if err != nil {
		return nil, err
	}

	switch pid {
	case "codex":
		updated, perr := PatchCodexNativeModelConfig(targetPath, req)
		if perr != nil {
			return nil, perr
		}
		return CodexNativeConfigToProto(aid, targetPath, true, "", updated), nil

	case "claude-code":
		return PatchClaudeNativeModelConfig(aid, targetPath, req)

	default:
		return nil, fmt.Errorf("%w: provider %q does not support native third-party model config editing", contracts.ErrUnsupported, pid)
	}
}

// ==============================
// 私有原生配置路径定位助手
// ==============================

func normalizeThirdPartyModelsProviderID(raw string) string {
	pid := contracts.NormalizeProviderID(raw)
	if pid == "claude_code" {
		return "claude-code"
	}
	return pid
}

func (m *Manager) resolveNativeThirdPartyConfigPathUnlocked(pid, aid string) (string, error) {
	var fileName string
	var hostSubDir string
	switch pid {
	case "codex":
		fileName = "config.toml"
		hostSubDir = ".codex"
	case "claude-code":
		fileName = "settings.json"
		hostSubDir = ".claude"
	default:
		return "", fmt.Errorf("%w: unsupported provider %q", contracts.ErrUnsupported, pid)
	}

	if aid == contracts.DefaultHarnessAccountID {
		home := strings.TrimSpace(m.paths.HomeDir)
		if home == "" {
			return "", fmt.Errorf("%w: home directory is unavailable", contracts.ErrConfigInvalid)
		}
		return filepath.Join(home, hostSubDir, fileName), nil
	}

	if err := contracts.ValidateManagedAccountID(aid); err != nil {
		return "", err
	}
	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return "", err
	}
	entry := lookupHarnessEntry(cfg, pid)
	found := false
	for _, a := range entry.Accounts {
		if contracts.NormalizeAccountID(a.AccountID) == aid {
			found = true
			break
		}
	}
	if !found {
		return "", fmt.Errorf("%w: harness account %s/%s not found", contracts.ErrNotFound, pid, aid)
	}
	acctDir, err := HarnessAccountDir(m.paths.StateDir, pid, aid)
	if err != nil {
		return "", err
	}
	return filepath.Join(acctDir, fileName), nil
}
