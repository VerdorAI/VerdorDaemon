package external

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出多引擎订阅配额只读探针（Antigravity / Gemini / Copilot，design/0056 §三.2）
// ==============================

var (
	_ harness.QuotaProbeDriver = (*AntigravityDriver)(nil)
	_ harness.QuotaProbeDriver = (*ACPProfileDriver)(nil)
)

// ProbeQuota 实现 [harness.QuotaProbeDriver]（design/0066 §数据与接口.2）：
//   - 优先复用 [AntigravityDriver] 可信启动目标执行 `agy usage --json`（无 Shell 拼接、有界超时与输出上限），
//     按模型组解析 `remaining_fraction` 与可选 ISO 重置时间（两组四窗无跨组覆盖）；
//   - 若旧版 CLI 不支持 `usage` 子命令或未找到二进制，按真实鉴权态诚实回落为按量计费或仅本地记录，绝不执行 `-p` 兜底对话。
func (d *AntigravityDriver) ProbeQuota(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*corev1.ProviderQuotaSnapshot, error) {
	return d.ProbeAccountQuota(ctx, cfg, nil, deps)
}

// ProbeAccountQuota 实现 [harness.AccountQuotaProbeDriver]（design/0068）：
// 非默认托管账号在短命 `agy usage --json` 与 `agy acp` 探针进程中隔离 HOME 与 GEMINI_DIR，
// 绝不读取宿主机默认 ~/.gemini 凭据，也不会污染主进程或其他账号。
func (d *AntigravityDriver) ProbeAccountQuota(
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
	now := time.Now().UnixMilli()
	accountID := effectiveAccountID("", account)
	managedNonDefault := isManagedNonDefaultAccount(account)

	var (
		geminiDir   string
		hasOAuth    bool
		hasAPIKey   bool
		maskedIdent string
		identHash   string
	)
	if managedNonDefault {
		geminiDir = filepath.Join(strings.TrimSpace(account.IsolatedDir), ".gemini")
		hasOAuth = hasAntigravityAuthInDir(geminiDir)
		hasAPIKey = account.AuthMode == contracts.HarnessAccountAuthModeEnvProfile || hasAntigravityAccountEnvCreds(account)
		maskedIdent, identHash = inspectAntigravityObservedIdentity(geminiDir)
	} else {
		homeDir := resolveQuotaProbeHomeDir(deps)
		geminiDir = filepath.Join(homeDir, ".gemini")
		hasOAuth = hasAnyRegularFileNoSymlink(
			filepath.Join(geminiDir, "oauth_creds.json"),
			filepath.Join(homeDir, ".antigravity", "auth.json"),
			filepath.Join(homeDir, ".config", "antigravity", "auth.json"),
		)
		hasAPIKey = lookupEnvOrConfigOption(cfg, "ANTIGRAVITY_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY") != ""
		maskedIdent, identHash = inspectAntigravityObservedIdentity(geminiDir)
	}

	if hasAPIKey && !hasOAuth {
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:          "antigravity",
			AccountId:           accountID,
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			DisplayName:         "Google Antigravity",
			IconKey:             "antigravity",
			AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
			SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO,
			FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
			PlanLabel:           "API Key",
			MaskedAccount:       maskedIdent,
			AccountIdentityHash: identHash,
			DataSource:          "local",
			FetchedAtUnixMs:     now,
			StatusMessage:       i18n.T(i18n.LocaleFromContext(ctx), "harness.quota_pay_as_you_go", nil),
		}, nil
	}

	if managedNonDefault && !hasOAuth {
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "antigravity",
			AccountId:       accountID,
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			DisplayName:     "Google Antigravity",
			IconKey:         "antigravity",
			AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED,
			DataSource:      "local",
			FetchedAtUnixMs: now,
			DiagnosticCode:  "AUTH_EXPIRED",
			StatusMessage:   i18n.T(i18n.LocaleFromContext(ctx), "harness.quota_account_not_logged_in", nil),
		}, nil
	}

	daemonDir := ""
	if d != nil {
		daemonDir = d.daemonDir
	}
	if daemonDir == "" && deps.Config != nil {
		daemonDir = strings.TrimSpace(deps.Config.Paths().DaemonDir)
	}
	resolved := resolveAntigravityLaunchTarget(cfg, nil, daemonDir, antigravityProtocolACP)
	if resolved.err == nil && resolved.source != "managed" && strings.TrimSpace(resolved.binaryPath) != "" {
		if snap, handled := probeAntigravityUsageCLIWithAccountProxy(ctx, resolved.binaryPath, cfg, account, d.networkProxy(), now); handled && snap != nil {
			snap.AccountId = accountID
			if strings.TrimSpace(snap.MaskedAccount) == "" && maskedIdent != "" {
				snap.MaskedAccount = maskedIdent
			}
			if strings.TrimSpace(snap.AccountIdentityHash) == "" && identHash != "" {
				snap.AccountIdentityHash = identHash
			}
			return snap, nil
		}
	}

	authState := corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN
	if hasOAuth {
		authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
	}
	return &corev1.ProviderQuotaSnapshot{
		ProviderId:          "antigravity",
		AccountId:           accountID,
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		DisplayName:         "Google Antigravity",
		IconKey:             "antigravity",
		AuthState:           authState,
		SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY,
		FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
		MaskedAccount:       maskedIdent,
		AccountIdentityHash: identHash,
		DataSource:          "local",
		FetchedAtUnixMs:     now,
		StatusMessage:       i18n.T(i18n.LocaleFromContext(ctx), "harness.quota_local_only", nil),
	}, nil
}

const antigravityUsageMaxOutputBytes = 512 * 1024

func probeAntigravityUsageCLI(
	ctx context.Context,
	binaryPath string,
	cfg *contracts.HarnessConfigEntry,
	nowMs int64,
) (*corev1.ProviderQuotaSnapshot, bool) {
	return probeAntigravityUsageCLIWithAccount(ctx, binaryPath, cfg, nil, nowMs)
}

func probeAntigravityUsageCLIWithAccount(
	ctx context.Context,
	binaryPath string,
	cfg *contracts.HarnessConfigEntry,
	account *contracts.ResolvedHarnessAccount,
	nowMs int64,
) (*corev1.ProviderQuotaSnapshot, bool) {
	return probeAntigravityUsageCLIWithAccountProxy(ctx, binaryPath, cfg, account, nil, nowMs)
}

func probeAntigravityUsageCLIWithAccountProxy(
	ctx context.Context,
	binaryPath string,
	cfg *contracts.HarnessConfigEntry,
	account *contracts.ResolvedHarnessAccount,
	proxyMgr *netproxy.Manager,
	nowMs int64,
) (*corev1.ProviderQuotaSnapshot, bool) {
	runCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	cmd := utility.NewHiddenCommandContext(runCtx, binaryPath, "usage", "--json")
	cmd.Env = buildAntigravityShortLivedEnv(buildAntigravityUsageEnvWithProxy(proxyMgr, cfg), account)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &limitedBuffer{buf: &stdout, max: antigravityUsageMaxOutputBytes}
	cmd.Stderr = &limitedBuffer{buf: &stderr, max: 64 * 1024}

	err := cmd.Run()
	loc := i18n.LocaleFromContext(ctx)
	if snap := parseAntigravityUsageJSONLocalized(loc, stdout.Bytes(), nowMs); snap != nil {
		if snap.PlanLabel == "" || snap.PlanLabel == "Google AI" {
			if tierLabel := probeAntigravityTierLabelWithAccountProxy(ctx, binaryPath, cfg, account, proxyMgr); tierLabel != "" {
				snap.PlanLabel = tierLabel
			}
		}
		return snap, true
	}

	combined := strings.ToLower(strings.TrimSpace(stderr.String() + " " + stdout.String()))
	if err != nil {
		if strings.Contains(combined, "unknown command") ||
			strings.Contains(combined, "unrecognized subcommand") ||
			strings.Contains(combined, "invalid command") {
			return nil, false
		}
		if strings.Contains(combined, "not logged in") ||
			strings.Contains(combined, "not signed in") ||
			strings.Contains(combined, "please sign in") ||
			strings.Contains(combined, "login required") ||
			strings.Contains(combined, "unauthenticated") ||
			strings.Contains(combined, "401") {
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:      "antigravity",
				HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				DisplayName:     "Google Antigravity",
				IconKey:         "antigravity",
				AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
				SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED,
				DataSource:      "cli_usage",
				FetchedAtUnixMs: nowMs,
				DiagnosticCode:  "AUTH_EXPIRED",
				StatusMessage:   i18n.T(loc, "harness.quota_antigravity_expired", nil),
				WindowsComplete: proto.Bool(false),
			}, true
		}
		if strings.Contains(combined, "429") || strings.Contains(combined, "rate limit") {
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:      "antigravity",
				HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				DisplayName:     "Google Antigravity",
				IconKey:         "antigravity",
				AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED,
				DataSource:      "cli_usage",
				FetchedAtUnixMs: nowMs,
				DiagnosticCode:  "UPSTREAM_429",
				StatusMessage:   i18n.T(loc, "harness.quota_antigravity_rate_limited", nil),
				WindowsComplete: proto.Bool(false),
			}, true
		}
	}
	return nil, false
}

type limitedBuffer struct {
	buf *bytes.Buffer
	max int
}

// Write 实现 [io.Writer]，在不超过容量上限的前提下截断写入字节并返回原始长度以避免写入方报错。
func (l *limitedBuffer) Write(p []byte) (int, error) {
	if l.buf.Len() < l.max {
		remain := l.max - l.buf.Len()
		if len(p) > remain {
			_, _ = l.buf.Write(p[:remain])
		} else {
			_, _ = l.buf.Write(p)
		}
	}
	return len(p), nil
}

func buildAntigravityUsageEnv(cfg *contracts.HarnessConfigEntry) []string {
	return buildAntigravityUsageEnvWithProxy(nil, cfg)
}

func buildAntigravityUsageEnvWithProxy(proxyMgr *netproxy.Manager, cfg *contracts.HarnessConfigEntry) []string {
	return buildProcessEnvWithProxy(proxyMgr, cfg, nil)
}

// probeAntigravityTierLabel 在 `agy usage --json` 确认已登录后，通过短命只读 `agy acp --stdio`
// 执行 `initialize` + `authenticate(oauth-personal)` 获取真实订阅等级（如 `Google AI Ultra` / `Google AI Pro`）。
func probeAntigravityTierLabel(ctx context.Context, binaryPath string, cfg *contracts.HarnessConfigEntry) string {
	return probeAntigravityTierLabelWithAccountProxy(ctx, binaryPath, cfg, nil, nil)
}

func probeAntigravityTierLabelWithAccount(ctx context.Context, binaryPath string, cfg *contracts.HarnessConfigEntry, account *contracts.ResolvedHarnessAccount) string {
	return probeAntigravityTierLabelWithAccountProxy(ctx, binaryPath, cfg, account, nil)
}

func probeAntigravityTierLabelWithAccountProxy(ctx context.Context, binaryPath string, cfg *contracts.HarnessConfigEntry, account *contracts.ResolvedHarnessAccount, proxyMgr *netproxy.Manager) string {
	if strings.TrimSpace(binaryPath) == "" {
		return ""
	}
	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	args := []string{"acp", "--stdio"}
	if isManagedNonDefaultAccount(account) {
		args = append(args, "--gemini-dir", filepath.Join(strings.TrimSpace(account.IsolatedDir), ".gemini"))
	}
	cmd := utility.NewHiddenCommandContext(runCtx, binaryPath, args...)
	cmd.Env = buildAntigravityShortLivedEnv(buildAntigravityUsageEnvWithProxy(proxyMgr, cfg), account)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return ""
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return ""
	}
	cmd.Stderr = io.Discard

	if err := cmd.Start(); err != nil {
		return ""
	}
	defer func() {
		_ = stdin.Close()
		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(600 * time.Millisecond):
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-done
		}
	}()

	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 32*1024), 512*1024)

	call := func(id int, method string, params any) (json.RawMessage, bool) {
		raw, mErr := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"method":  method,
			"params":  params,
		})
		if mErr != nil {
			return nil, false
		}
		if _, wErr := stdin.Write(append(raw, '\n')); wErr != nil {
			return nil, false
		}
		for skipped := 0; skipped < 32 && scanner.Scan(); skipped++ {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			var env struct {
				ID     *int            `json:"id"`
				Result json.RawMessage `json:"result"`
				Error  json.RawMessage `json:"error"`
			}
			if json.Unmarshal([]byte(line), &env) != nil {
				continue
			}
			if env.ID != nil && *env.ID == id {
				if len(env.Error) > 0 && string(env.Error) != "null" {
					return nil, false
				}
				return env.Result, len(env.Result) > 0
			}
		}
		return nil, false
	}

	initRes, ok := call(1, "initialize", map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{},
	})
	if !ok || !antigravitySupportsTierCapability(initRes) {
		return ""
	}

	authRes, ok := call(2, "authenticate", map[string]any{
		"methodId": "oauth-personal",
	})
	if !ok {
		return ""
	}
	return parseAntigravityTierFromAuthenticate(authRes)
}

func antigravitySupportsTierCapability(initResult json.RawMessage) bool {
	var parsed struct {
		AgentCapabilities struct {
			Meta struct {
				Antigravity struct {
					Tier bool `json:"tier"`
				} `json:"antigravity"`
			} `json:"_meta"`
		} `json:"agentCapabilities"`
	}
	if err := json.Unmarshal(initResult, &parsed); err != nil {
		return false
	}
	return parsed.AgentCapabilities.Meta.Antigravity.Tier
}

func parseAntigravityTierFromAuthenticate(authResult json.RawMessage) string {
	var parsed struct {
		Meta struct {
			Antigravity struct {
				Tier struct {
					Name string `json:"name"`
					ID   string `json:"id"`
				} `json:"tier"`
			} `json:"antigravity"`
		} `json:"_meta"`
	}
	if err := json.Unmarshal(authResult, &parsed); err != nil {
		return ""
	}
	if name := strings.TrimSpace(parsed.Meta.Antigravity.Tier.Name); name != "" {
		return name
	}
	switch strings.ToLower(strings.TrimSpace(parsed.Meta.Antigravity.Tier.ID)) {
	case "g1-ultra-tier", "ultra":
		return "Google AI Ultra"
	case "g1-pro-tier", "pro":
		return "Google AI Pro"
	case "free-tier", "free":
		return "Free"
	default:
		return strings.TrimSpace(parsed.Meta.Antigravity.Tier.ID)
	}
}

type antigravityUsageCLIResponse struct {
	Status  string `json:"status"`
	Command *struct {
		Name string `json:"name"`
		Data *struct {
			Plan   string `json:"plan"`
			Tier   string `json:"tier"`
			Groups []struct {
				ID                 string   `json:"id"`
				Name               string   `json:"name"`
				ApplicableModelIDs []string `json:"applicable_model_ids"`
				ModelIDs           []string `json:"model_ids"`
				Buckets            []struct {
					ID                string          `json:"id"`
					Name              string          `json:"name"`
					Description       string          `json:"description"`
					Window            string          `json:"window"`
					RemainingFraction *float64        `json:"remaining_fraction"`
					ResetTime         json.RawMessage `json:"reset_time"`
				} `json:"buckets"`
			} `json:"groups"`
		} `json:"data"`
	} `json:"command"`
}

// parseAntigravityUsageJSON 解析 `agy usage --json` 输出为脱敏分组配额快照（design/0066 §数据与接口.2）。
func parseAntigravityUsageJSON(raw []byte, nowMs int64) *corev1.ProviderQuotaSnapshot {
	return parseAntigravityUsageJSONLocalized(i18n.LocaleZhCN, raw, nowMs)
}

func parseAntigravityUsageJSONLocalized(locale string, raw []byte, nowMs int64) *corev1.ProviderQuotaSnapshot {
	loc := i18n.ResolveLocale(locale)
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	var resp antigravityUsageCLIResponse
	if err := json.Unmarshal(trimmed, &resp); err != nil {
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(resp.Status), "SUCCESS") {
		return nil
	}
	if resp.Command == nil || !strings.EqualFold(strings.TrimSpace(resp.Command.Name), "usage") || resp.Command.Data == nil {
		return nil
	}

	var windows []*corev1.QuotaWindow
	hadInvalid := false
	seenIDs := make(map[string]int)

	for gi, grp := range resp.Command.Data.Groups {
		groupName := strings.TrimSpace(grp.Name)
		groupRawID := strings.TrimSpace(grp.ID)
		if groupRawID == "" {
			groupRawID = groupName
		}
		if groupRawID == "" {
			groupRawID = fmt.Sprintf("group_%d", gi+1)
		}
		groupID := sanitizeQuotaWindowSlug(groupRawID)
		var modelIDs []string
		for _, mid := range grp.ApplicableModelIDs {
			if m := strings.TrimSpace(mid); m != "" {
				modelIDs = append(modelIDs, m)
			}
		}
		if len(modelIDs) == 0 {
			for _, mid := range grp.ModelIDs {
				if m := strings.TrimSpace(mid); m != "" {
					modelIDs = append(modelIDs, m)
				}
			}
		}

		for bi, bucket := range grp.Buckets {
			if bucket.RemainingFraction == nil {
				hadInvalid = true
				continue
			}
			rem := *bucket.RemainingFraction
			if math.IsNaN(rem) || math.IsInf(rem, 0) || rem < 0 || rem > 1 {
				hadInvalid = true
				continue
			}
			usedPct := math.Round((1.0-rem)*10000) / 100
			if usedPct < 0 {
				usedPct = 0
			} else if usedPct > 100 {
				usedPct = 100
			}
			durMins, durLabel := parseAntigravityWindowSpecLocalized(loc, bucket.Window, bucket.Name)
			bucketSlug := sanitizeQuotaWindowSlug(firstNonEmptyQuotaStr(bucket.ID, bucket.Window, bucket.Name, fmt.Sprintf("b%d", bi+1)))
			winID := groupID + ":" + bucketSlug
			if cnt := seenIDs[winID]; cnt > 0 {
				winID = fmt.Sprintf("%s_%d", winID, cnt+1)
			}
			seenIDs[groupID+":"+bucketSlug]++

			label := durLabel
			if label == "" {
				label = strings.TrimSpace(bucket.Name)
			}
			if label == "" {
				label = i18n.T(loc, "harness.quota_window_fallback", nil)
			}

			windows = append(windows, &corev1.QuotaWindow{
				WindowId:           winID,
				Label:              label,
				ScopeModel:         groupName,
				UsedPercent:        usedPct,
				WindowDurationMins: durMins,
				ResetsAtUnixMs:     parseStrictISOResetMs(bucket.ResetTime),
				IsPrimary:          true,
				Unit:               "percent",
				GroupId:            groupID,
				ApplicableModelIds: modelIDs,
				ObservedAtUnixMs:   nowMs,
			})
		}
	}

	if len(windows) == 0 {
		return nil
	}

	planLabel := strings.TrimSpace(resp.Command.Data.Plan)
	if planLabel == "" {
		planLabel = strings.TrimSpace(resp.Command.Data.Tier)
	}
	if planLabel == "" {
		planLabel = "Google AI"
	}

	return &corev1.ProviderQuotaSnapshot{
		ProviderId:      "antigravity",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		DisplayName:     "Google Antigravity",
		IconKey:         "antigravity",
		AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
		SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
		PlanLabel:       planLabel,
		Windows:         windows,
		DataSource:      "cli_usage",
		FetchedAtUnixMs: nowMs,
		WindowsComplete: proto.Bool(!hadInvalid),
	}
}

func parseAntigravityWindowSpec(rawWindow string, rawName string) (uint32, string) {
	return parseAntigravityWindowSpecLocalized(i18n.LocaleZhCN, rawWindow, rawName)
}

func parseAntigravityWindowSpecLocalized(locale, rawWindow, rawName string) (uint32, string) {
	loc := i18n.ResolveLocale(locale)
	w := strings.ToLower(strings.TrimSpace(rawWindow))
	switch w {
	case "5h", "five_hour", "5_hour":
		return 300, i18n.T(loc, "harness.quota_window_5h", nil)
	case "weekly", "7d", "seven_day", "7_day":
		return 10080, i18n.T(loc, "harness.quota_window_7d", nil)
	case "daily", "24h", "1d":
		return 1440, i18n.T(loc, "harness.quota_window_24h", nil)
	}
	if strings.HasSuffix(w, "h") {
		if hrs, err := strconv.Atoi(strings.TrimSuffix(w, "h")); err == nil && hrs > 0 {
			return uint32(hrs * 60), i18n.T(loc, "harness.quota_window_hours", map[string]string{"hours": strconv.Itoa(hrs)})
		}
	}
	if strings.HasSuffix(w, "d") {
		if days, err := strconv.Atoi(strings.TrimSuffix(w, "d")); err == nil && days > 0 {
			return uint32(days * 1440), i18n.T(loc, "harness.quota_window_days", map[string]string{"days": strconv.Itoa(days)})
		}
	}
	return 0, strings.TrimSpace(rawName)
}

// parseStrictISOResetMs 仅解析带明确时区的 ISO-8601/RFC3339 时间字符串，非 ISO 文本（如占位符或未知）返回 0。
func parseStrictISOResetMs(raw json.RawMessage) int64 {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0
	}
	var str string
	if json.Unmarshal(trimmed, &str) != nil {
		return 0
	}
	s := strings.TrimSpace(str)
	if s == "" {
		return 0
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UnixMilli()
		}
	}
	return 0
}

func firstNonEmptyQuotaStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

// ProbeQuota 实现 [harness.QuotaProbeDriver]，为精选 ACP 队列中的 Grok Build、Gemini CLI 与 GitHub Copilot 提供只读配额探测：
//   - Grok Build：短命只读 `grok agent stdio` 调用 `_x.ai/auth/info` + `_x.ai/billing` 读取订阅余量与周期重置时间；
//   - Gemini CLI：纯 API Key 模式标为 PAY_AS_YOU_GO，OAuth 已登录态诚实降级为 LOCAL_ONLY（零伪造百分比）；
//   - GitHub Copilot：诚实归入 LOCAL_ONLY（绝不阻塞总览或伪造剩余比例）；
//   - 其余未接入上游配额协议的 ACP 助手：返回 [contracts.ErrQuotaUnsupported] 交由上层归入纯本地统计路径。
func (d *ACPProfileDriver) ProbeQuota(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*corev1.ProviderQuotaSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if d == nil {
		return nil, contracts.ErrQuotaUnsupported
	}

	pid := contracts.NormalizeProviderID(d.profile.ProviderID)
	now := time.Now().UnixMilli()
	observedAuth, _, _ := d.SnapshotAuthMethods()
	homeDir := resolveQuotaProbeHomeDir(deps)

	switch pid {
	case "grok":
		return probeGrokQuota(ctx, d, cfg, deps, observedAuth)

	case "gemini":
		hasOAuth := isRegularFileNoSymlink(filepath.Join(homeDir, ".gemini", "oauth_creds.json"))
		hasAPIKey := lookupEnvOrConfigOption(cfg, "GEMINI_API_KEY", "GOOGLE_API_KEY") != ""
		if hasAPIKey && !hasOAuth {
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:      "gemini",
				HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
				DisplayName:     d.profile.DisplayName,
				IconKey:         d.profile.IconKey,
				AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO,
				FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
				PlanLabel:       "API Key",
				DataSource:      "local",
				FetchedAtUnixMs: now,
				StatusMessage:   i18n.T(i18n.LocaleFromContext(ctx), "harness.quota_pay_as_you_go", nil),
			}, nil
		}
		authState := observedAuth
		if hasOAuth && authState == corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN {
			authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
		}
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "gemini",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
			DisplayName:     d.profile.DisplayName,
			IconKey:         d.profile.IconKey,
			AuthState:       authState,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
			DataSource:      "local",
			FetchedAtUnixMs: now,
			StatusMessage:   i18n.T(i18n.LocaleFromContext(ctx), "harness.quota_local_only", nil),
		}, nil

	case "copilot":
		hasLocalAuth := hasAnyRegularFileNoSymlink(
			filepath.Join(homeDir, ".config", "github-copilot", "hosts.json"),
			filepath.Join(homeDir, ".config", "github-copilot", "apps.json"),
			filepath.Join(homeDir, ".copilot", "config.json"),
		) || lookupEnvOrConfigOption(cfg, "GH_TOKEN", "GITHUB_TOKEN", "COPILOT_GITHUB_TOKEN") != ""
		authState := observedAuth
		if hasLocalAuth && authState == corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN {
			authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
		}
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "copilot",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
			DisplayName:     d.profile.DisplayName,
			IconKey:         d.profile.IconKey,
			AuthState:       authState,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
			DataSource:      "local",
			FetchedAtUnixMs: now,
			StatusMessage:   i18n.T(i18n.LocaleFromContext(ctx), "harness.quota_local_only", nil),
		}, nil

	default:
		return nil, contracts.ErrQuotaUnsupported
	}
}

// ==============================
// 私有配额解析、掩码脱敏与无符号链接文件读取辅助
// ==============================

const quotaMaxLocalFileBytes = 1 << 20 // 本地只读凭据/配置文件读取上限（1 MiB）

var errQuotaSymlinkRejected = errors.New("refusing to read symlinked credential file or directory")

func resolveQuotaProbeHomeDir(deps harness.DriverDeps) string {
	if deps.Config != nil {
		if h := strings.TrimSpace(deps.Config.Paths().HomeDir); h != "" {
			return h
		}
	}
	if h, err := os.UserHomeDir(); err == nil && strings.TrimSpace(h) != "" {
		return h
	}
	return ""
}

// maskQuotaAccountIdentity 对邮箱或账号名执行脱敏掩码（如 x***@verdor.dev），
// 若入参疑似原始凭据令牌则直接丢弃返回空字符串，严守凭据零泄漏红线（design/0056 §二.3.1）。
func maskQuotaAccountIdentity(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	lower := strings.ToLower(s)
	if strings.HasPrefix(lower, "sk-") ||
		strings.HasPrefix(lower, "bearer ") ||
		strings.HasPrefix(lower, "gho_") ||
		strings.HasPrefix(lower, "ghp_") ||
		strings.HasPrefix(lower, "eyj") ||
		(len(s) > 64 && !strings.Contains(s, "@")) {
		return ""
	}
	if at := strings.Index(s, "@"); at > 0 && at < len(s)-1 {
		local := []rune(s[:at])
		domain := s[at+1:]
		if len(local) <= 1 {
			return "***@" + domain
		}
		return string(local[:1]) + "***@" + domain
	}
	runes := []rune(s)
	if len(runes) <= 2 {
		return string(runes[:1]) + "***"
	}
	return string(runes[:1]) + "***" + string(runes[len(runes)-1:])
}

// parseFlexibleUnixMs 宽容解析 Unix 秒、Unix 毫秒、浮点时间戳或 RFC3339 字符串，统一返回 Unix 毫秒时间戳。
func parseFlexibleUnixMs(raw json.RawMessage) int64 {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0
	}
	var num float64
	if json.Unmarshal(trimmed, &num) == nil {
		return normalizeUnixNumberToMs(num)
	}
	var str string
	if json.Unmarshal(trimmed, &str) == nil {
		s := strings.TrimSpace(str)
		if s == "" {
			return 0
		}
		for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05.999999999-07:00", "2006-01-02T15:04:05Z07:00"} {
			if t, err := time.Parse(layout, s); err == nil {
				return t.UnixMilli()
			}
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return normalizeUnixNumberToMs(f)
		}
	}
	return 0
}

func normalizeUnixNumberToMs(v float64) int64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	if v < 1e12 {
		return int64(math.Round(v * 1000))
	}
	return int64(math.Round(v))
}

func parseFlexibleFloat(raw json.RawMessage) (float64, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, false
	}
	var num float64
	if json.Unmarshal(trimmed, &num) == nil && !math.IsNaN(num) && !math.IsInf(num, 0) {
		return num, true
	}
	var str string
	if json.Unmarshal(trimmed, &str) == nil {
		if f, err := strconv.ParseFloat(strings.TrimSpace(str), 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f, true
		}
	}
	return 0, false
}

// parseRetryAfterUnixMs 解析 HTTP Retry-After 响应头（支持秒数或标准 HTTP-date），返回冷却截止 Unix 毫秒。
func parseRetryAfterUnixMs(headerVal string, now time.Time) int64 {
	trimmed := strings.TrimSpace(headerVal)
	if trimmed == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		if secs <= 0 {
			return 0
		}
		return now.Add(time.Duration(secs) * time.Second).UnixMilli()
	}
	if t, err := http.ParseTime(trimmed); err == nil {
		if t.After(now) {
			return t.UnixMilli()
		}
	}
	return 0
}

func clampQuotaPercent(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return v
}

// readRegularFileNoSymlink 使用 os.Lstat 同时校验父目录与目标文件均非符号链接且目标为普通文件后再读取。
func readRegularFileNoSymlink(path string, maxBytes int64) ([]byte, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return nil, os.ErrNotExist
	}
	dir := filepath.Dir(trimmed)
	dirInfo, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
		return nil, fmt.Errorf("%w: parent dir", errQuotaSymlinkRejected)
	}
	info, err := os.Lstat(trimmed)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, errQuotaSymlinkRejected
	}
	f, err := os.Open(trimmed)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if maxBytes <= 0 {
		maxBytes = quotaMaxLocalFileBytes
	}
	return io.ReadAll(io.LimitReader(f, maxBytes))
}

func isRegularFileNoSymlink(path string) bool {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return false
	}
	dirInfo, err := os.Lstat(filepath.Dir(trimmed))
	if err != nil || dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
		return false
	}
	info, err := os.Lstat(trimmed)
	return err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular()
}

func hasAnyRegularFileNoSymlink(paths ...string) bool {
	for _, p := range paths {
		if isRegularFileNoSymlink(p) {
			return true
		}
	}
	return false
}

func lookupEnvOrConfigOption(cfg *contracts.HarnessConfigEntry, envKeys ...string) string {
	if cfg != nil && len(cfg.Options) > 0 {
		for _, k := range envKeys {
			if v := strings.TrimSpace(cfg.Options["env."+k]); v != "" {
				return v
			}
			if v := strings.TrimSpace(cfg.Options["env_"+k]); v != "" {
				return v
			}
		}
		if rawEnv := strings.TrimSpace(cfg.Options["env"]); rawEnv != "" && strings.HasPrefix(rawEnv, "{") {
			var parsed map[string]string
			if json.Unmarshal([]byte(rawEnv), &parsed) == nil {
				for _, k := range envKeys {
					if v := strings.TrimSpace(parsed[k]); v != "" {
						return v
					}
				}
			}
		}
	}
	for _, k := range envKeys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}
