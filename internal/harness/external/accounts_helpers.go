package external

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有外部引擎多账号隔离与只读身份提取辅助（design/0068）
// ==============================

func isManagedNonDefaultAccount(account *contracts.ResolvedHarnessAccount) bool {
	return account != nil &&
		contracts.NormalizeAccountID(account.AccountID) != contracts.DefaultHarnessAccountID &&
		strings.TrimSpace(account.IsolatedDir) != ""
}

func effectiveAccountID(accountID string, account *contracts.ResolvedHarnessAccount) string {
	if account != nil && strings.TrimSpace(account.AccountID) != "" {
		return contracts.NormalizeAccountID(account.AccountID)
	}
	return contracts.NormalizeAccountID(accountID)
}

// applyAccountEnv 将已解析的非默认/环境变量账号凭据安全合并进子进程 env 切片（仅在内存中传递，绝不落盘或打印）。
func applyAccountEnv(env []string, account *contracts.ResolvedHarnessAccount) []string {
	if account == nil || len(account.Env) == 0 {
		return env
	}
	keys := make([]string, 0, len(account.Env))
	for k := range account.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := env
	for _, k := range keys {
		trimmedKey := strings.TrimSpace(k)
		if trimmedKey == "" {
			continue
		}
		out = setProcessEnvKey(out, trimmedKey, account.Env[k])
	}
	return out
}

// buildAntigravityShortLivedEnv 为短命 `agy` 命令（如 `agy usage --json`、`agy login`/`logout`）构建隔离环境变量：
// 非默认托管账号临时将 HOME 指向 <IsolatedDir>、GEMINI_DIR 指向 <IsolatedDir>/.gemini，确保凭据读写与宿主机完全隔离；
// 绝不用于工作期 `agy acp --stdio` 进程（工作进程保持真实 $HOME 并通过 --gemini-dir 隔离）。
func buildAntigravityShortLivedEnv(base []string, account *contracts.ResolvedHarnessAccount) []string {
	env := base
	if len(env) == 0 {
		env = os.Environ()
	} else {
		env = append([]string(nil), env...)
	}
	if isManagedNonDefaultAccount(account) {
		isoDir := strings.TrimSpace(account.IsolatedDir)
		gemDir := filepath.Join(isoDir, ".gemini")
		env = setProcessEnvKey(env, "HOME", isoDir)
		env = setProcessEnvKey(env, "GEMINI_DIR", gemDir)
	}
	return applyAccountEnv(env, account)
}

// inspectAntigravityObservedIdentity 只读提取指定 .gemini 目录下已登录的脱敏邮箱身份（拒绝符号链接，绝不泄露 Token）。
func inspectAntigravityObservedIdentity(geminiDir string) string {
	if strings.TrimSpace(geminiDir) == "" {
		return ""
	}
	raw, err := readRegularFileNoSymlink(filepath.Join(geminiDir, "google_accounts.json"), quotaMaxLocalFileBytes)
	if err == nil && len(raw) > 0 {
		var doc struct {
			Active string `json:"active"`
			Email  string `json:"email"`
		}
		if json.Unmarshal(raw, &doc) == nil {
			if email := strings.TrimSpace(doc.Active); email != "" {
				return maskQuotaAccountIdentity(email)
			}
			if email := strings.TrimSpace(doc.Email); email != "" {
				return maskQuotaAccountIdentity(email)
			}
		}
	}
	raw, err = readRegularFileNoSymlink(filepath.Join(geminiDir, "oauth_creds.json"), quotaMaxLocalFileBytes)
	if err == nil && len(raw) > 0 {
		var doc struct {
			IDToken string `json:"id_token"`
			Email   string `json:"email"`
		}
		if json.Unmarshal(raw, &doc) == nil {
			if email := strings.TrimSpace(doc.Email); email != "" {
				return maskQuotaAccountIdentity(email)
			}
			if doc.IDToken != "" {
				email, _ := extractRedactedClaimsFromJWT(doc.IDToken)
				if email != "" {
					return maskQuotaAccountIdentity(email)
				}
			}
		}
	}
	return ""
}
