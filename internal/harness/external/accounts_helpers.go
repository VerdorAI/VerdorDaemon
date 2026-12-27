package external

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有外部引擎多账号隔离与只读身份提取辅助（design/0068）
// ==============================

func isManagedNonDefaultAccount(account *contracts.ResolvedHarnessAccount) bool {
	return account != nil &&
		contracts.NormalizeAccountID(account.AccountID) != contracts.DefaultHarnessAccountID &&
		strings.TrimSpace(account.IsolatedDir) != ""
}

const agyEnvForceFileTokenStorage = "AGY_CLI_FORCE_FILE_TOKEN_STORAGE"

// buildAntigravityAccountRuntimeEnv 为工作期 `agy` 进程（`agy acp --stdio` / `stream-json`）注入非默认账号隔离环境：
// 保持宿主机真实 `$HOME` 不受污染（确保 git/ssh/gh 等用户工具正常），同时通过 `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1`
// 与 `GEMINI_DIR` 配合 `--gemini-dir <IsolatedDir>/.gemini`，强制 `agy` 读写账号独立文件令牌而非系统钥匙串。
func buildAntigravityAccountRuntimeEnv(base []string, account *contracts.ResolvedHarnessAccount) []string {
	env := applyAccountEnv(base, account)
	if isManagedNonDefaultAccount(account) {
		env = ensureBaseProcessEnv(env)
		gemDir := filepath.Join(strings.TrimSpace(account.IsolatedDir), ".gemini")
		env = setProcessEnvKey(env, agyEnvForceFileTokenStorage, "1")
		env = setProcessEnvKey(env, "GEMINI_DIR", gemDir)
	}
	if len(env) > 0 {
		return netproxy.FinalizeChildEnv(env)
	}
	return env
}

func effectiveAccountID(accountID string, account *contracts.ResolvedHarnessAccount) string {
	if account != nil && strings.TrimSpace(account.AccountID) != "" {
		return contracts.NormalizeAccountID(account.AccountID)
	}
	return contracts.NormalizeAccountID(accountID)
}

// applyAccountEnv 将已解析的非默认/环境变量账号凭据安全合并进子进程 env 切片（仅在内存中传递，绝不落盘或打印）。
// 对代理键使用大小写对齐覆写，确保账号级代理覆盖不被底层残留配对大小写键遮蔽。
func applyAccountEnv(env []string, account *contracts.ResolvedHarnessAccount) []string {
	if account == nil || len(account.Env) == 0 {
		return env
	}
	keys := make([]string, 0, len(account.Env))
	for k := range account.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := ensureBaseProcessEnv(env)
	for _, k := range keys {
		trimmedKey := strings.TrimSpace(k)
		if trimmedKey == "" {
			continue
		}
		out = overlayProcessEnvKey(out, trimmedKey, account.Env[k])
	}
	return out
}

// buildAntigravityShortLivedEnv 为短命 `agy` 命令（如 `agy usage --json`、`agy login`/`logout`）构建隔离环境变量：
// 非默认托管账号临时将 HOME 指向 <IsolatedDir>、GEMINI_DIR 指向 <IsolatedDir>/.gemini，并设置 `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1`
// 强制走文件令牌存储（`<IsolatedDir>/.gemini/antigravity-cli/antigravity-oauth-token-unified`），彻底避开系统钥匙串串号；
// 绝不用于工作期 `agy acp --stdio` 进程（工作进程保持真实 $HOME 并通过 --gemini-dir + AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1 隔离）。
func buildAntigravityShortLivedEnv(base []string, account *contracts.ResolvedHarnessAccount) []string {
	env := ensureBaseProcessEnv(base)
	if isManagedNonDefaultAccount(account) {
		isoDir := strings.TrimSpace(account.IsolatedDir)
		gemDir := filepath.Join(isoDir, ".gemini")
		env = setProcessEnvKey(env, "HOME", isoDir)
		env = setProcessEnvKey(env, "GEMINI_DIR", gemDir)
		env = setProcessEnvKey(env, agyEnvForceFileTokenStorage, "1")
	}
	return netproxy.FinalizeChildEnv(applyAccountEnv(env, account))
}

// inspectAntigravityObservedIdentity 只读提取指定 .gemini 目录下已登录的脱敏邮箱身份及脱敏前主体哈希（拒绝符号链接，绝不泄露 Token）。
func inspectAntigravityObservedIdentity(geminiDir string) (maskedIdentity string, identityHash string) {
	if strings.TrimSpace(geminiDir) == "" {
		return "", ""
	}
	raw, err := readRegularFileNoSymlink(filepath.Join(geminiDir, "google_accounts.json"), quotaMaxLocalFileBytes)
	if err == nil && len(raw) > 0 {
		var doc struct {
			Active string `json:"active"`
			Email  string `json:"email"`
		}
		if json.Unmarshal(raw, &doc) == nil {
			if email := strings.TrimSpace(doc.Active); email != "" {
				return maskQuotaAccountIdentity(email), contracts.ComputeQuotaAccountIdentityHash("antigravity", email)
			}
			if email := strings.TrimSpace(doc.Email); email != "" {
				return maskQuotaAccountIdentity(email), contracts.ComputeQuotaAccountIdentityHash("antigravity", email)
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
				return maskQuotaAccountIdentity(email), contracts.ComputeQuotaAccountIdentityHash("antigravity", email)
			}
			if doc.IDToken != "" {
				email, _ := extractRedactedClaimsFromJWT(doc.IDToken)
				if email != "" {
					return maskQuotaAccountIdentity(email), contracts.ComputeQuotaAccountIdentityHash("antigravity", email)
				}
			}
		}
	}
	return "", ""
}

const (
	agyLoginStatusTimeout  = 3 * time.Second
	agyHostStatusCacheTTL  = 15 * time.Second
	agyLoginStatusMaxBytes = 16 * 1024
)

var (
	agySignedInEmailRegexp = regexp.MustCompile(`(?i)signed\s+in\s+as\s+([^\s()]+)`)

	agyHostLoginStatusMu    sync.RWMutex
	agyHostLoginStatusCache = make(map[string]agyHostLoginStatusEntry)
)

type agyHostLoginStatusEntry struct {
	loggedIn       bool
	maskedIdentity string
	expiresAt      time.Time
}

func clearAntigravityHostLoginStatusCache() {
	agyHostLoginStatusMu.Lock()
	clear(agyHostLoginStatusCache)
	agyHostLoginStatusMu.Unlock()
}

// extractEmailFromAgyLoginStatus 从 `agy login --status` 输出中提取账号邮箱（仅限局部栈内即时脱敏）。
func extractEmailFromAgyLoginStatus(output string) string {
	m := agySignedInEmailRegexp.FindStringSubmatch(output)
	if len(m) < 2 {
		return ""
	}
	email := strings.TrimSpace(strings.Trim(m[1], `"'.,;:`))
	if !strings.Contains(email, "@") {
		return ""
	}
	return email
}

// inspectAntigravityLoginStatus 通过短命无副作用的 `agy login --status` 查询真实登录态与脱敏账号邮箱。
// 仅在目标为真实 `agy` 可执行文件时触发子进程调用（避开测试桩脚本），并严守 3s 超时与输出字节上限。
func inspectAntigravityLoginStatus(
	ctx context.Context,
	binaryPath string,
	account *contracts.ResolvedHarnessAccount,
) (loggedIn bool, maskedIdentity string, checked bool) {
	return inspectAntigravityLoginStatusWithProxy(ctx, binaryPath, account, nil)
}

func inspectAntigravityLoginStatusWithProxy(
	ctx context.Context,
	binaryPath string,
	account *contracts.ResolvedHarnessAccount,
	proxyMgr *netproxy.Manager,
) (loggedIn bool, maskedIdentity string, checked bool) {
	trimmed := strings.TrimSpace(binaryPath)
	if !isLikelyRealAgyBinary(trimmed) {
		return false, "", false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithTimeout(ctx, agyLoginStatusTimeout)
	defer cancel()

	cmd := utility.NewHiddenCommandContext(runCtx, trimmed, "login", "--status")
	cmd.Env = buildAntigravityShortLivedEnv(applyHarnessProxyBaseEnv(proxyMgr), account)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &limitedBuffer{buf: &stdout, max: agyLoginStatusMaxBytes}
	cmd.Stderr = &limitedBuffer{buf: &stderr, max: agyLoginStatusMaxBytes}

	err := cmd.Run()
	combined := strings.TrimSpace(stdout.String() + "\n" + stderr.String())
	if err == nil {
		if email := extractEmailFromAgyLoginStatus(combined); email != "" {
			maskedIdentity = maskQuotaAccountIdentity(email)
		}
		return true, maskedIdentity, true
	}
	lower := strings.ToLower(combined)
	if strings.Contains(lower, "not signed in") ||
		strings.Contains(lower, "not logged in") ||
		strings.Contains(lower, "login required") {
		return false, "", true
	}
	return false, "", false
}

// cachedInspectAntigravityHostLoginStatus 带短 TTL 缓存查询宿主机默认 `agy` 登录态，避免高频 `ListHarnesses` 反复拉起子进程。
func cachedInspectAntigravityHostLoginStatus(
	ctx context.Context,
	binaryPath string,
) (loggedIn bool, maskedIdentity string, checked bool) {
	return cachedInspectAntigravityHostLoginStatusWithProxy(ctx, binaryPath, nil)
}

func cachedInspectAntigravityHostLoginStatusWithProxy(
	ctx context.Context,
	binaryPath string,
	proxyMgr *netproxy.Manager,
) (loggedIn bool, maskedIdentity string, checked bool) {
	trimmed := strings.TrimSpace(binaryPath)
	if !isLikelyRealAgyBinary(trimmed) {
		return false, "", false
	}
	homeDir, _ := os.UserHomeDir()
	cacheKey := antigravityProbeCacheKey(trimmed) + "|" + strings.TrimSpace(homeDir)
	now := time.Now()
	agyHostLoginStatusMu.RLock()
	entry, ok := agyHostLoginStatusCache[cacheKey]
	agyHostLoginStatusMu.RUnlock()
	if ok && now.Before(entry.expiresAt) {
		return entry.loggedIn, entry.maskedIdentity, true
	}

	loggedIn, maskedIdentity, checked = inspectAntigravityLoginStatusWithProxy(ctx, trimmed, nil, proxyMgr)
	if checked {
		agyHostLoginStatusMu.Lock()
		agyHostLoginStatusCache[cacheKey] = agyHostLoginStatusEntry{
			loggedIn:       loggedIn,
			maskedIdentity: maskedIdentity,
			expiresAt:      now.Add(agyHostStatusCacheTTL),
		}
		agyHostLoginStatusMu.Unlock()
	}
	return loggedIn, maskedIdentity, checked
}
