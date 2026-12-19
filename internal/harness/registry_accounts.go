package harness

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出实时多账号摘要构建与能力判定（design/0068）
// ==============================

// MultiAccountSupportForProvider 返回指定逻辑助手当前是否具备官方独立目录多账号隔离能力。
// macOS 上 `agy` v1.6.1 固定读写系统默认 Keychain（`login.keychain-db`），无法在不篡改工作进程 `$HOME` 的前提下隔离多个账号，
// 因此 darwin 平台诚实返回 UNSUPPORTED。
func MultiAccountSupportForProvider(providerID string) corev1.HarnessMultiAccountSupport {
	switch contracts.NormalizeProviderID(providerID) {
	case "codex", "claude-code", "pi":
		return corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_NATIVE_ISOLATED_DIR
	case "antigravity":
		if runtime.GOOS == "darwin" {
			return corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_UNSUPPORTED
		}
		return corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_NATIVE_ISOLATED_DIR
	default:
		return corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_UNSUPPORTED
	}
}

// BuildLiveAccountSummaries 实时融合 settings.json 账号配置、auth.json 脱敏摘要与本地隔离目录认证态，
// 返回与 ListHarnesses 完全一致的默认账号 ID 及脱敏账号摘要切片。
func (r *Registry) BuildLiveAccountSummaries(ctx context.Context, providerID string) (string, []*corev1.HarnessAccountSummary, error) {
	pid := contracts.NormalizeProviderID(providerID)
	deps := r.Deps()
	acctMgr, ok := deps.Config.(contracts.HarnessAccountConfigManager)
	if !ok || acctMgr == nil {
		return contracts.DefaultHarnessAccountID, []*corev1.HarnessAccountSummary{
			{
				AccountId: contracts.DefaultHarnessAccountID,
				Label:     contracts.DefaultHarnessAccountLabel,
				Kind:      corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_HOST_DEFAULT,
				AuthMode:  contracts.HarnessAccountAuthModeOAuth,
				AuthState: corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN,
				IsDefault: true,
				Enabled:   true,
			},
		}, nil
	}

	defaultID, accounts, err := acctMgr.ListHarnessAccounts(ctx, pid)
	if err != nil {
		return "", nil, err
	}
	hostAuthState := corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN
	if drv, exists := r.DriverByProviderID(pid); exists && drv != nil {
		settingsMap, _ := r.loadHarnessConfigs(ctx)
		cfgEntry := lookupHarnessConfigByProvider(settingsMap, pid, drv.Kind())
		info := r.probeDriver(ctx, drv, pid, cfgEntry, false)
		if info != nil {
			hostAuthState = info.AuthState
		}
	}
	stateDir := strings.TrimSpace(deps.Config.Paths().StateDir)
	homeDir := strings.TrimSpace(deps.Config.Paths().HomeDir)
	out := buildLiveAccountSummaries(ctx, pid, defaultID, accounts, hostAuthState, acctMgr, stateDir, homeDir)
	return defaultID, out, nil
}

// ==============================
// 私有探测结果多账号水合与隔离凭据探测助手
// ==============================

func (r *Registry) enrichHarnessInfoAccounts(ctx context.Context, pid string, info *corev1.HarnessInfo) {
	if info == nil {
		return
	}
	info.MultiAccountSupport = MultiAccountSupportForProvider(pid)
	info.DefaultAccountId = contracts.DefaultHarnessAccountID

	deps := r.Deps()
	acctMgr, ok := deps.Config.(contracts.HarnessAccountConfigManager)
	if !ok || acctMgr == nil {
		return
	}
	defaultID, accounts, err := acctMgr.ListHarnessAccounts(ctx, pid)
	if err != nil {
		return
	}
	stateDir := strings.TrimSpace(deps.Config.Paths().StateDir)
	homeDir := strings.TrimSpace(deps.Config.Paths().HomeDir)
	info.DefaultAccountId = defaultID
	info.Accounts = buildLiveAccountSummaries(ctx, pid, defaultID, accounts, info.AuthState, acctMgr, stateDir, homeDir)
}

func buildLiveAccountSummaries(
	ctx context.Context,
	pid string,
	defaultID string,
	accounts []contracts.HarnessAccountConfig,
	hostAuthState corev1.HarnessAuthState,
	acctMgr contracts.HarnessAccountConfigManager,
	stateDir string,
	homeDir string,
) []*corev1.HarnessAccountSummary {
	out := make([]*corev1.HarnessAccountSummary, 0, len(accounts))
	for _, a := range accounts {
		aid := contracts.NormalizeAccountID(a.AccountID)
		envKeys, authHint, hasEnvAuth, _ := acctMgr.HarnessAccountAuthSummary(ctx, pid, aid)

		authState := corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN
		switch {
		case aid == contracts.DefaultHarnessAccountID:
			authState = hostAuthState
			if authState == corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN || authState == corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNSPECIFIED {
				if hasLocalHostCredentials(pid, homeDir) {
					authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
				}
			}
		case a.AuthMode == contracts.HarnessAccountAuthModeEnvProfile:
			if hasEnvAuth {
				authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
			} else {
				authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED
			}
		default:
			if pid == "antigravity" && runtime.GOOS == "darwin" {
				// macOS 上 `agy` 仅读写用户默认 Keychain，绝不把隔离目录内残留状态误判为已登录。
				authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED
			} else if stateDir != "" {
				isolatedDir := filepath.Join(stateDir, "harness-accounts", pid, aid)
				if hasIsolatedAccountCredentials(pid, isolatedDir) {
					authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
				} else {
					authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED
				}
			}
		}

		out = append(out, &corev1.HarnessAccountSummary{
			AccountId:      aid,
			Label:          a.Label,
			Kind:           contracts.HarnessAccountKindToProto(a.Kind),
			AuthMode:       a.AuthMode,
			AuthState:      authState,
			MaskedIdentity: a.MaskedIdentity,
			PlanLabel:      a.PlanLabel,
			IsDefault:      aid == contracts.NormalizeAccountID(defaultID),
			Enabled:        a.Enabled,
			EnvKeys:        envKeys,
			AuthHint:       authHint,
			CreatedUnixMs:  a.CreatedUnixMs,
			LastUsedUnixMs: a.LastUsedUnixMs,
		})
	}
	return out
}

func hasLocalHostCredentials(pid, homeDir string) bool {
	if strings.TrimSpace(homeDir) == "" {
		return false
	}
	switch contracts.NormalizeProviderID(pid) {
	case "antigravity":
		return hasRegularNonSymlinkEntry(
			filepath.Join(homeDir, ".gemini", "oauth_creds.json"),
			filepath.Join(homeDir, ".gemini", "google_accounts.json"),
			filepath.Join(homeDir, ".gemini", "auth.json"),
		)
	case "codex":
		return hasRegularNonSymlinkEntry(filepath.Join(homeDir, ".codex", "auth.json")) ||
			strings.TrimSpace(os.Getenv("OPENAI_API_KEY")) != "" ||
			strings.TrimSpace(os.Getenv("CODEX_API_KEY")) != ""
	case "claude-code":
		return hasRegularNonSymlinkEntry(filepath.Join(homeDir, ".claude", ".credentials.json")) ||
			strings.TrimSpace(os.Getenv("ANTHROPIC_API_KEY")) != "" ||
			strings.TrimSpace(os.Getenv("ANTHROPIC_AUTH_TOKEN")) != "" ||
			strings.TrimSpace(os.Getenv("CLAUDE_CODE_OAUTH_TOKEN")) != ""
	case "pi":
		return hasRegularNonSymlinkEntry(
			filepath.Join(homeDir, ".pi", "agent", "auth.json"),
			filepath.Join(homeDir, ".pi", "agent", "models.json"),
		)
	default:
		return false
	}
}

func hasIsolatedAccountCredentials(pid, isolatedDir string) bool {
	if strings.TrimSpace(isolatedDir) == "" {
		return false
	}
	switch contracts.NormalizeProviderID(pid) {
	case "antigravity":
		gem := filepath.Join(isolatedDir, ".gemini")
		return hasRegularNonSymlinkEntry(
			filepath.Join(gem, "oauth_creds.json"),
			filepath.Join(gem, "google_accounts.json"),
			filepath.Join(gem, "auth.json"),
		)
	case "codex":
		return hasRegularNonSymlinkEntry(filepath.Join(isolatedDir, "auth.json"))
	case "claude-code":
		return hasRegularNonSymlinkEntry(
			filepath.Join(isolatedDir, ".credentials.json"),
			filepath.Join(isolatedDir, "credentials.json"),
		)
	case "pi":
		return hasRegularNonSymlinkEntry(filepath.Join(isolatedDir, "auth.json"))
	default:
		return false
	}
}

func hasRegularNonSymlinkEntry(paths ...string) bool {
	for _, p := range paths {
		info, err := os.Lstat(p)
		if err != nil {
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if info.Mode().IsRegular() && info.Size() > 0 {
			return true
		}
	}
	return false
}
