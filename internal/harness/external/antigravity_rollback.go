package external

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Antigravity 外部快照安全销毁实现（design/0040 & design/0042）
// ==============================

type antigravityPurgeProfile struct {
	BinaryPath string `json:"binary_path,omitempty"`
	GeminiDir  string `json:"gemini_dir,omitempty"`
	Managed    bool   `json:"managed,omitempty"`
}

func buildAntigravityPurgeProfileJSON(binPath string, isoProfile *AntigravityIsolationProfile) string {
	prof := antigravityPurgeProfile{
		BinaryPath: strings.TrimSpace(binPath),
	}
	if isoProfile != nil {
		// 仅记录脱敏隔离目录路径（不含任何明文密钥或 Token），用于还原 agy conversations clean 的隔离域。
		for i := 0; i < len(isoProfile.ExtraACPArgs); i++ {
			arg := isoProfile.ExtraACPArgs[i]
			if arg == "--gemini-dir" && i+1 < len(isoProfile.ExtraACPArgs) {
				prof.GeminiDir = strings.TrimSpace(isoProfile.ExtraACPArgs[i+1])
				break
			}
			if strings.HasPrefix(arg, "--gemini-dir=") {
				prof.GeminiDir = strings.TrimSpace(strings.TrimPrefix(arg, "--gemini-dir="))
				break
			}
		}
	}
	raw, err := json.Marshal(prof)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

// PurgeExternalSession 实现 [contracts.HarnessStoragePurger]，在无锁后台 Worker 中启动短命子进程
// 调用 `agy conversations clean --yes <externalSessionID>` 物理回收 Antigravity 预分叉快照与废弃会话。
//
// 当目标会话已不存在时按幂等语义返回 nil；若 LaunchProfileJSON 缺少 binary_path 则自动在 PATH 查找 `agy`。
func (d *AntigravityDriver) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	extID := strings.TrimSpace(target.ExternalSessionID)
	if extID == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var prof antigravityPurgeProfile
	if trimmed := strings.TrimSpace(target.LaunchProfileJSON); trimmed != "" && trimmed != "{}" {
		_ = json.Unmarshal([]byte(trimmed), &prof)
	}
	// 托管版官方 antigravity-acp 服务器不具备 `agy conversations clean` 子命令，走池级 ACP session/delete。
	if prof.Managed {
		return purgeACPSessionFromPool(ctx, d.pool, extID)
	}

	binPath := strings.TrimSpace(prof.BinaryPath)
	if binPath == "" {
		resolved, err := resolveAgyBinary(nil, nil)
		if err != nil {
			return fmt.Errorf("resolve agy for purge: %w", err)
		}
		binPath = resolved
	}

	args := []string{"conversations", "clean", "--yes", extID}
	cmd := utility.NewHiddenCommandContext(ctx, binPath, args...)
	env := enrichedProcessEnv(applyHarnessProxyBaseEnv(d.networkProxy()), filepath.Dir(binPath))
	if prof.GeminiDir != "" {
		env = setEnvVar(env, "GEMINI_DIR", prof.GeminiDir)
	}
	cmd.Env = netproxy.FinalizeChildEnv(env)

	out, err := cmd.CombinedOutput()
	if err == nil {
		return nil
	}

	lower := strings.ToLower(string(out))
	if strings.Contains(lower, "not found") ||
		strings.Contains(lower, "no conversations") ||
		strings.Contains(lower, "does not exist") ||
		strings.Contains(lower, "unknown conversation") {
		return nil
	}
	return fmt.Errorf("agy conversations clean %s failed: %w (output: %s)", extID, err, strings.TrimSpace(string(out)))
}

func setEnvVar(env []string, key, value string) []string {
	prefix := key + "="
	for i, entry := range env {
		if strings.HasPrefix(entry, prefix) {
			env[i] = prefix + value
			return env
		}
	}
	return append(env, prefix+value)
}
