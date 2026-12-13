package external

import (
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
)

// ==============================
// 导出多引擎订阅配额只读探针（Antigravity / Gemini / Copilot，design/0056 §三.2）
// ==============================

var (
	_ harness.QuotaProbeDriver = (*AntigravityDriver)(nil)
	_ harness.QuotaProbeDriver = (*ACPProfileDriver)(nil)
)

// ProbeQuota 实现 [harness.QuotaProbeDriver]，诚实识别 Google Antigravity 当前鉴权模式：
// 仅配置 API Key 时标明按量计费（QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO），其余已登录态归入本地消耗记录（QUOTA_SUPPORT_KIND_LOCAL_ONLY），
// 绝不编造配额百分比，亦不因上游私有接口不可用而阻塞总览查询。
func (d *AntigravityDriver) ProbeQuota(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*corev1.ProviderQuotaSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	now := time.Now().UnixMilli()
	homeDir := resolveQuotaProbeHomeDir(deps)
	hasOAuth := hasAnyRegularFileNoSymlink(
		filepath.Join(homeDir, ".gemini", "oauth_creds.json"),
		filepath.Join(homeDir, ".antigravity", "auth.json"),
		filepath.Join(homeDir, ".config", "antigravity", "auth.json"),
	)
	hasAPIKey := lookupEnvOrConfigOption(cfg, "ANTIGRAVITY_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY") != ""

	if hasAPIKey && !hasOAuth {
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:    "antigravity",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			DisplayName:   "Google Antigravity",
			IconKey:       "antigravity",
			AuthState:     corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
			SupportKind:   corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO,
			FetchStatus:   corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
			PlanLabel:     "API Key",
			DataSource:    "local",
			FetchedAtUnixMs: now,
			StatusMessage: "当前使用 API 密钥按量计费，无订阅配额窗口",
		}, nil
	}

	authState := corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN
	if hasOAuth {
		authState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
	}
	return &corev1.ProviderQuotaSnapshot{
		ProviderId:      "antigravity",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		DisplayName:     "Google Antigravity",
		IconKey:         "antigravity",
		AuthState:       authState,
		SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY,
		FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
		DataSource:      "local",
		FetchedAtUnixMs: now,
		StatusMessage:   "当前展示幽篁本地消耗记录",
	}, nil
}

// ProbeQuota 实现 [harness.QuotaProbeDriver]，为精选 ACP 队列中的 Gemini CLI 与 GitHub Copilot 提供诚实只读识别：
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
				StatusMessage:   "当前使用 API 密钥按量计费，无订阅配额窗口",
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
			StatusMessage:   "当前展示幽篁本地消耗记录",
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
			StatusMessage:   "当前展示幽篁本地消耗记录",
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
