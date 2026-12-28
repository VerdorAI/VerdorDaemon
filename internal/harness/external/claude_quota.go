package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
)

// ==============================
// 导出 Claude Code 订阅配额探针（design/0056 §三.2）
// ==============================

const (
	defaultClaudeOAuthUsageURL = "https://api.anthropic.com/api/oauth/usage"
	claudeOAuthBetaHeader      = "oauth-2025-04-20"
	claudeQuotaHTTPTimeout     = 10 * time.Second
	claudeQuotaDefault429Wait  = 5 * time.Minute
	claudeQuotaDefaultVersion  = "2.1.0"
)

// 测试可注入的端点、钥匙串读取器与 HTTP 客户端（生产态保持默认常量值）。
var (
	defaultClaudeQuotaHTTPClient = &http.Client{Timeout: claudeQuotaHTTPTimeout}
	claudeOAuthUsageURL          = defaultClaudeOAuthUsageURL
	claudeKeychainReader         = readClaudeKeychainCredentials
	claudeQuotaHTTPClient        = defaultClaudeQuotaHTTPClient
)

var _ harness.AccountQuotaProbeDriver = (*ClaudeCodeDriver)(nil)

// ProbeQuota 实现 [harness.QuotaProbeDriver]：
//   - 若仅配置 ANTHROPIC_API_KEY 且无 OAuth 订阅凭据，直接标明 QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO；
//   - 否则在函数局部栈内读取 macOS Keychain `Claude Code-credentials`（darwin）或 `~/.claude/.credentials.json`（严格拒绝符号链接），
//     发起受控只读 GET 请求获取订阅窗口配额，严格识别 429 Retry-After 与 401/403，且严禁在任何返回值或日志中泄漏明文令牌。
func (d *ClaudeCodeDriver) ProbeQuota(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*corev1.ProviderQuotaSnapshot, error) {
	return d.ProbeAccountQuota(ctx, cfg, nil, deps)
}

// ProbeAccountQuota 实现 [harness.AccountQuotaProbeDriver]（design/0068）：
// 非默认托管账号严格只读取自身隔离目录 .credentials.json 与账号级 env，绝不回退宿主机默认 Keychain 防止跨账号污染。
func (d *ClaudeCodeDriver) ProbeAccountQuota(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	account *contracts.ResolvedHarnessAccount,
	deps harness.DriverDeps,
) (*corev1.ProviderQuotaSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := time.Now()
	nowMs := now.UnixMilli()
	accountID := effectiveAccountID("", account)
	managedNonDefault := isManagedNonDefaultAccount(account)

	// 凭据仅存活于本函数局部变量栈内，使用完毕即丢弃，绝不落盘、不打日志、不透传。
	var (
		accessToken     string
		planLabel       string
		maskedIdent     string
		identHash       string
		symlinkRejected bool
	)
	if managedNonDefault {
		accessToken, planLabel, maskedIdent, identHash, symlinkRejected = loadClaudeAccountOAuthCredentialLocal(account)
		if accessToken == "" && !symlinkRejected && (account.AuthMode == contracts.HarnessAccountAuthModeEnvProfile || hasClaudeAccountAPIKeyOnly(account)) {
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:          "claude-code",
				AccountId:           accountID,
				AccountLabel:        account.Label,
				HarnessKind:         corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
				DisplayName:         "Claude Code",
				IconKey:             "claude-code",
				AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO,
				FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
				PlanLabel:           "API Key",
				MaskedAccount:       maskedIdent,
				AccountIdentityHash: identHash,
				DataSource:          "local",
				FetchedAtUnixMs:     nowMs,
				StatusMessage:       i18n.T(i18n.LocaleFromContext(ctx), "harness.quota_pay_as_you_go", nil),
			}, nil
		}
	} else {
		accessToken, planLabel, maskedIdent, identHash, symlinkRejected = loadClaudeOAuthCredentialLocal(ctx, cfg, deps)
	}
	loc := i18n.LocaleFromContext(ctx)
	if accessToken == "" {
		if !managedNonDefault && !symlinkRejected && hasClaudeAPIKeyOnly(cfg) {
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:      "claude-code",
				AccountId:       accountID,
				HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
				DisplayName:     "Claude Code",
				IconKey:         "claude-code",
				AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO,
				FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
				PlanLabel:       "API Key",
				DataSource:      "local",
				FetchedAtUnixMs: nowMs,
				StatusMessage:   i18n.T(loc, "harness.quota_pay_as_you_go", nil),
			}, nil
		}
		diag := "AUTH_EXPIRED"
		msg := i18n.T(loc, "harness.quota_claude_missing_cred", nil)
		if symlinkRejected {
			diag = "CREDENTIALS_SYMLINK_REJECTED"
			msg = i18n.T(loc, "harness.quota_claude_symlink_rejected", nil)
		}
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "claude-code",
			AccountId:       accountID,
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			DisplayName:     "Claude Code",
			IconKey:         "claude-code",
			AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED,
			DataSource:      "oauth_api",
			FetchedAtUnixMs: nowMs,
			DiagnosticCode:  diag,
			StatusMessage:   msg,
		}, nil
	}

	reqCtx, cancel := context.WithTimeout(ctx, claudeQuotaHTTPTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, claudeOAuthUsageURL, nil)
	if err != nil {
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "claude-code",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			DisplayName:     "Claude Code",
			IconKey:         "claude-code",
			AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
			PlanLabel:       planLabel,
			DataSource:      "oauth_api",
			FetchedAtUnixMs: nowMs,
			DiagnosticCode:  "REQUEST_BUILD_FAILED",
			StatusMessage:   i18n.T(loc, "harness.quota_claude_req_failed", nil),
		}, nil
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("anthropic-beta", claudeOAuthBetaHeader)
	req.Header.Set("User-Agent", "claude-code/"+claudeQuotaDefaultVersion)
	req.Header.Set("Accept", "application/json")

	// 立即清空局部变量引用，避免后续错误分支误触。
	accessToken = ""

	client := claudeQuotaHTTPClient
	if client == defaultClaudeQuotaHTTPClient || client == nil {
		if proxyClient := d.quotaClient(); proxyClient != nil {
			client = proxyClient
		}
	}
	if client == nil {
		client = &http.Client{Timeout: claudeQuotaHTTPTimeout}
	}
	resp, err := client.Do(req)
	if err != nil {
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "claude-code",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			DisplayName:     "Claude Code",
			IconKey:         "claude-code",
			AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
			PlanLabel:       planLabel,
			DataSource:      "oauth_api",
			FetchedAtUnixMs: nowMs,
			DiagnosticCode:  "UPSTREAM_UNREACHABLE",
			StatusMessage:   i18n.T(loc, "harness.quota_claude_unreachable", nil),
		}, nil
	}
	defer func() { _ = resp.Body.Close() }()

	switch {
	case resp.StatusCode == http.StatusOK:
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, quotaMaxLocalFileBytes))
		if readErr != nil {
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:      "claude-code",
				HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
				DisplayName:     "Claude Code",
				IconKey:         "claude-code",
				AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
				PlanLabel:       planLabel,
				DataSource:      "oauth_api",
				FetchedAtUnixMs: nowMs,
				DiagnosticCode:  "UPSTREAM_READ_FAILED",
				StatusMessage:   i18n.T(loc, "harness.quota_claude_read_failed", nil),
			}, nil
		}
		snap := parseClaudeQuotaPayload(body, "oauth_api", planLabel)
		if snap == nil {
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:      "claude-code",
				HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
				DisplayName:     "Claude Code",
				IconKey:         "claude-code",
				AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
				PlanLabel:       planLabel,
				DataSource:      "oauth_api",
				FetchedAtUnixMs: nowMs,
				DiagnosticCode:  "PARSE_ERROR",
				StatusMessage:   i18n.T(loc, "harness.quota_claude_parse_failed", nil),
			}, nil
		}
		snap.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK
		snap.DataSource = "oauth_api"
		if strings.TrimSpace(snap.MaskedAccount) == "" && maskedIdent != "" {
			snap.MaskedAccount = maskedIdent
		}
		if strings.TrimSpace(snap.AccountIdentityHash) == "" && identHash != "" {
			snap.AccountIdentityHash = identHash
		}
		return snap, nil

	case resp.StatusCode == http.StatusTooManyRequests:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		cooldownUntil := parseRetryAfterUnixMs(resp.Header.Get("Retry-After"), now)
		if cooldownUntil <= nowMs {
			cooldownUntil = now.Add(claudeQuotaDefault429Wait).UnixMilli()
		}
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:          "claude-code",
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			DisplayName:         "Claude Code",
			IconKey:             "claude-code",
			AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
			SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED,
			PlanLabel:           planLabel,
			MaskedAccount:       maskedIdent,
			AccountIdentityHash: identHash,
			DataSource:          "oauth_api",
			FetchedAtUnixMs:     nowMs,
			CooldownUntilUnixMs: cooldownUntil,
			DiagnosticCode:      "UPSTREAM_429",
			StatusMessage:       i18n.T(loc, "harness.quota_claude_rate_limited", nil),
		}, nil

	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:          "claude-code",
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			DisplayName:         "Claude Code",
			IconKey:             "claude-code",
			AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
			SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED,
			PlanLabel:           planLabel,
			MaskedAccount:       maskedIdent,
			AccountIdentityHash: identHash,
			DataSource:          "oauth_api",
			FetchedAtUnixMs:     nowMs,
			DiagnosticCode:      "AUTH_EXPIRED",
			StatusMessage:       i18n.T(loc, "harness.quota_claude_expired", nil),
		}, nil

	default:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:          "claude-code",
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			DisplayName:         "Claude Code",
			IconKey:             "claude-code",
			AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
			SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
			PlanLabel:           planLabel,
			MaskedAccount:       maskedIdent,
			AccountIdentityHash: identHash,
			DataSource:          "oauth_api",
			FetchedAtUnixMs:     nowMs,
			DiagnosticCode:      fmt.Sprintf("UPSTREAM_HTTP_%d", resp.StatusCode),
			StatusMessage:       i18n.T(loc, "harness.quota_claude_unavailable", nil),
		}, nil
	}
}

// ==============================
// 私有 Claude 本地 OAuth 凭据局部读取与套餐标签归一化
// ==============================

type claudeOAuthCredentialDoc struct {
	ClaudeAiOauth      *claudeOAuthTokenEntry `json:"claudeAiOauth"`
	ClaudeAiOauthSnake *claudeOAuthTokenEntry `json:"claude_ai_oauth"`
	AccessToken        string                 `json:"accessToken"`
	AccessTokenSnake   string                 `json:"access_token"`
	SubscriptionType   string                 `json:"subscriptionType"`
	SubscriptionSnake  string                 `json:"subscription_type"`
	RateLimitTier      string                 `json:"rateLimitTier"`
	RateLimitTierSnake string                 `json:"rate_limit_tier"`
	Email              string                 `json:"email"`
	EmailAddress       string                 `json:"emailAddress"`
	EmailAddressSnake  string                 `json:"email_address"`
	AccountUUID        string                 `json:"accountUuid"`
	AccountUUIDSnake   string                 `json:"account_uuid"`
}

type claudeOAuthTokenEntry struct {
	AccessToken        string `json:"accessToken"`
	AccessTokenSnake   string `json:"access_token"`
	SubscriptionType   string `json:"subscriptionType"`
	SubscriptionSnake  string `json:"subscription_type"`
	RateLimitTier      string `json:"rateLimitTier"`
	RateLimitTierSnake string `json:"rate_limit_tier"`
	Email              string `json:"email"`
	EmailAddress       string `json:"emailAddress"`
	EmailAddressSnake  string `json:"email_address"`
	AccountUUID        string `json:"accountUuid"`
	AccountUUIDSnake   string `json:"account_uuid"`
}

func loadClaudeOAuthCredentialLocal(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (accessToken string, planLabel string, maskedIdent string, identHash string, symlinkRejected bool) {
	homeDir := resolveQuotaProbeHomeDir(deps)
	var fileMasked, fileHash string
	if homeDir != "" {
		fileMasked, fileHash = inspectClaudeLocalAccountIdentity(filepath.Join(homeDir, ".claude.json"))
	}

	if claudeKeychainReader != nil {
		if raw, err := claudeKeychainReader(ctx); err == nil && len(raw) > 0 {
			if tok, plan := parseClaudeOAuthCredentialJSON(raw); tok != "" {
				m, h := parseClaudeOAuthIdentityJSON(raw)
				if m == "" {
					m = fileMasked
				}
				if h == "" {
					h = fileHash
				}
				return tok, plan, m, h, false
			}
		}
	}

	if homeDir != "" {
		credPath := filepath.Join(homeDir, ".claude", ".credentials.json")
		raw, err := readRegularFileNoSymlink(credPath, quotaMaxLocalFileBytes)
		if err != nil {
			if errors.Is(err, errQuotaSymlinkRejected) {
				symlinkRejected = true
			}
		} else if len(raw) > 0 {
			if tok, plan := parseClaudeOAuthCredentialJSON(raw); tok != "" {
				m, h := parseClaudeOAuthIdentityJSON(raw)
				if m == "" {
					m = fileMasked
				}
				if h == "" {
					h = fileHash
				}
				return tok, plan, m, h, false
			}
		}
	}

	if envTok := lookupEnvOrConfigOption(cfg, "CLAUDE_CODE_OAUTH_TOKEN"); envTok != "" {
		return envTok, "", fileMasked, fileHash, false
	}
	return "", "", fileMasked, fileHash, symlinkRejected
}

func parseClaudeOAuthIdentityJSON(raw []byte) (maskedIdent string, identHash string) {
	var doc claudeOAuthCredentialDoc
	if json.Unmarshal(raw, &doc) != nil {
		return "", ""
	}
	var rawIdent string
	entry := doc.ClaudeAiOauth
	if entry == nil {
		entry = doc.ClaudeAiOauthSnake
	}
	if entry != nil {
		rawIdent = firstNonEmptyQuotaStr(entry.Email, entry.EmailAddress, entry.EmailAddressSnake, entry.AccountUUID, entry.AccountUUIDSnake)
	}
	if rawIdent == "" {
		rawIdent = firstNonEmptyQuotaStr(doc.Email, doc.EmailAddress, doc.EmailAddressSnake, doc.AccountUUID, doc.AccountUUIDSnake)
	}
	if rawIdent == "" {
		return "", ""
	}
	return maskQuotaAccountIdentity(rawIdent), contracts.ComputeQuotaAccountIdentityHash("claude-code", rawIdent)
}

func inspectClaudeLocalAccountIdentity(claudeJSONPath string) (maskedIdent string, identHash string) {
	raw, err := readRegularFileNoSymlink(claudeJSONPath, quotaMaxLocalFileBytes)
	if err != nil || len(raw) == 0 {
		return "", ""
	}
	var doc struct {
		OAuthAccount *struct {
			EmailAddress string `json:"emailAddress"`
			Email        string `json:"email"`
			AccountUUID  string `json:"accountUuid"`
		} `json:"oauthAccount"`
	}
	if json.Unmarshal(raw, &doc) != nil || doc.OAuthAccount == nil {
		return "", ""
	}
	rawIdent := firstNonEmptyQuotaStr(doc.OAuthAccount.EmailAddress, doc.OAuthAccount.Email, doc.OAuthAccount.AccountUUID)
	if rawIdent == "" {
		return "", ""
	}
	return maskQuotaAccountIdentity(rawIdent), contracts.ComputeQuotaAccountIdentityHash("claude-code", rawIdent)
}

func parseClaudeOAuthCredentialJSON(raw []byte) (accessToken string, planLabel string) {
	var doc claudeOAuthCredentialDoc
	if json.Unmarshal(raw, &doc) != nil {
		return "", ""
	}
	entry := doc.ClaudeAiOauth
	if entry == nil {
		entry = doc.ClaudeAiOauthSnake
	}
	var subType, tier string
	if entry != nil {
		accessToken = strings.TrimSpace(entry.AccessToken)
		if accessToken == "" {
			accessToken = strings.TrimSpace(entry.AccessTokenSnake)
		}
		subType = strings.TrimSpace(entry.SubscriptionType)
		if subType == "" {
			subType = strings.TrimSpace(entry.SubscriptionSnake)
		}
		tier = strings.TrimSpace(entry.RateLimitTier)
		if tier == "" {
			tier = strings.TrimSpace(entry.RateLimitTierSnake)
		}
	}
	if accessToken == "" {
		accessToken = strings.TrimSpace(doc.AccessToken)
		if accessToken == "" {
			accessToken = strings.TrimSpace(doc.AccessTokenSnake)
		}
	}
	if subType == "" {
		subType = strings.TrimSpace(doc.SubscriptionType)
		if subType == "" {
			subType = strings.TrimSpace(doc.SubscriptionSnake)
		}
	}
	if tier == "" {
		tier = strings.TrimSpace(doc.RateLimitTier)
		if tier == "" {
			tier = strings.TrimSpace(doc.RateLimitTierSnake)
		}
	}
	return accessToken, formatClaudePlanLabel(subType, tier)
}

func formatClaudePlanLabel(subscriptionType, rateLimitTier string) string {
	tierLower := strings.ToLower(strings.TrimSpace(rateLimitTier))
	switch {
	case strings.Contains(tierLower, "max_20x") || strings.Contains(tierLower, "20x"):
		return "Max 20x"
	case strings.Contains(tierLower, "max_5x") || strings.Contains(tierLower, "5x"):
		return "Max 5x"
	}
	switch strings.ToLower(strings.TrimSpace(subscriptionType)) {
	case "max":
		return "Max"
	case "pro":
		return "Pro"
	case "team":
		return "Team"
	case "enterprise":
		return "Enterprise"
	case "free":
		return "Free"
	case "":
		return ""
	default:
		return strings.TrimSpace(subscriptionType)
	}
}

func hasClaudeAPIKeyOnly(cfg *contracts.HarnessConfigEntry) bool {
	return lookupEnvOrConfigOption(cfg, "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN") != ""
}

func hasClaudeAccountAPIKeyOnly(account *contracts.ResolvedHarnessAccount) bool {
	if account == nil {
		return false
	}
	return strings.TrimSpace(account.Env["ANTHROPIC_API_KEY"]) != "" || strings.TrimSpace(account.Env["ANTHROPIC_AUTH_TOKEN"]) != ""
}

// loadClaudeAccountOAuthCredentialLocal 仅读取受管非默认账号自身隔离目录 .credentials.json 及账号级环境变量，
// 严禁读取宿主机默认 macOS Keychain（Claude Code-credentials）以彻底杜绝跨账号凭据串号。
func loadClaudeAccountOAuthCredentialLocal(account *contracts.ResolvedHarnessAccount) (accessToken string, planLabel string, maskedIdent string, identHash string, symlinkRejected bool) {
	if account == nil {
		return "", "", "", "", false
	}
	var fileMasked, fileHash string
	if isoDir := strings.TrimSpace(account.IsolatedDir); isoDir != "" {
		fileMasked, fileHash = inspectClaudeLocalAccountIdentity(filepath.Join(isoDir, ".claude.json"))
		for _, name := range []string{".credentials.json", "credentials.json"} {
			credPath := filepath.Join(isoDir, name)
			raw, err := readRegularFileNoSymlink(credPath, quotaMaxLocalFileBytes)
			if err != nil {
				if errors.Is(err, errQuotaSymlinkRejected) {
					symlinkRejected = true
				}
				continue
			}
			if len(raw) > 0 {
				if tok, plan := parseClaudeOAuthCredentialJSON(raw); tok != "" {
					m, h := parseClaudeOAuthIdentityJSON(raw)
					if m == "" {
						m = fileMasked
					}
					if h == "" {
						h = fileHash
					}
					return tok, plan, m, h, false
				}
			}
		}
	}
	if envTok := strings.TrimSpace(account.Env["CLAUDE_CODE_OAUTH_TOKEN"]); envTok != "" {
		return envTok, "", fileMasked, fileHash, false
	}
	return "", "", fileMasked, fileHash, symlinkRejected
}
