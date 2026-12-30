package external

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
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
// Grok Build (_x.ai/billing) 只读订阅额度探测
// ==============================

const (
	grokQuotaProbeTimeout   = 12 * time.Second
	grokQuotaMaxLineBytes   = 1 << 20 // 单行 JSON-RPC 响应上限（1 MiB）
	grokQuotaMaxSkipNotices = 64      // 单次 RPC 等待期间最多跳过服务端异步通知帧数
)

type grokRPCRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int    `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type grokRPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type grokRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int            `json:"id,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *grokRPCError   `json:"error,omitempty"`
}

type grokAuthInfoPayload struct {
	MethodID string `json:"methodId"`
	Email    string `json:"email"`
}

type grokCheckSubscriptionPayload struct {
	Authenticated bool `json:"authenticated"`
	Meta          *struct {
		SubscriptionTier        string `json:"subscription_tier"`
		SubscriptionTierCamel   string `json:"subscriptionTier"`
		SubscriptionTierDisplay string `json:"subscription_tier_display"`
		Tier                    string `json:"tier"`
		Plan                    string `json:"plan"`
	} `json:"meta"`
}

type grokBillingResponsePayload struct {
	Config                *grokBillingConfigPayload `json:"config"`
	OnDemandEnabled       bool                      `json:"on_demand_enabled"`
	OnDemandEnabledCamel  bool                      `json:"onDemandEnabled"`
	SubscriptionTier      string                    `json:"subscription_tier"`
	SubscriptionTierCamel string                    `json:"subscriptionTier"`
}

// grokMoneyAmount 兼容 xAI 上游返回的裸数字、数字字符串或对象包装（如 `{"val": 0}`）。
type grokMoneyAmount struct {
	Value float64
	Valid bool
}

// UnmarshalJSON 实现 [json.Unmarshaler]，兼容解析数值、数值字符串或含 val 字段的金额对象。
func (a *grokMoneyAmount) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	var num float64
	if err := json.Unmarshal(data, &num); err == nil {
		if !math.IsNaN(num) && !math.IsInf(num, 0) {
			a.Value = num
			a.Valid = true
		}
		return nil
	}
	var str string
	if err := json.Unmarshal(data, &str); err == nil {
		if parsed, pErr := strconv.ParseFloat(strings.TrimSpace(str), 64); pErr == nil && !math.IsNaN(parsed) && !math.IsInf(parsed, 0) {
			a.Value = parsed
			a.Valid = true
		}
		return nil
	}
	var obj struct {
		Val    json.RawMessage `json:"val"`
		Value  json.RawMessage `json:"value"`
		Amount json.RawMessage `json:"amount"`
	}
	if err := json.Unmarshal(data, &obj); err == nil {
		for _, candidate := range []json.RawMessage{obj.Val, obj.Value, obj.Amount} {
			if len(candidate) == 0 {
				continue
			}
			var inner grokMoneyAmount
			if inner.UnmarshalJSON(candidate) == nil && inner.Valid {
				a.Value = inner.Value
				a.Valid = true
				return nil
			}
		}
	}
	return nil
}

type grokBillingConfigPayload struct {
	CreditUsagePercent   *float64                     `json:"creditUsagePercent"`
	CurrentPeriod        *grokUsagePeriodPayload      `json:"currentPeriod"`
	MonthlyLimit         *grokMoneyAmount             `json:"monthlyLimit"`
	OnDemandCap          *grokMoneyAmount             `json:"onDemandCap"`
	OnDemandUsed         *grokMoneyAmount             `json:"onDemandUsed"`
	PrepaidBalance       *grokMoneyAmount             `json:"prepaidBalance"`
	IsUnifiedBillingUser bool                         `json:"isUnifiedBillingUser"`
	BillingPeriodStart   json.RawMessage              `json:"billingPeriodStart"`
	BillingPeriodEnd     json.RawMessage              `json:"billingPeriodEnd"`
	History              []grokBillingPeriodUsageItem `json:"history"`
}

type grokUsagePeriodPayload struct {
	Type  string          `json:"type"`
	Start json.RawMessage `json:"start"`
	End   json.RawMessage `json:"end"`
}

type grokBillingPeriodUsageItem struct {
	IncludedUsed *grokMoneyAmount `json:"includedUsed"`
	TotalUsed    *grokMoneyAmount `json:"totalUsed"`
}

// probeGrokQuota 通过短命只读 `grok agent stdio` ACP 会话查询 Grok Build 订阅剩余额度：
//   - 严格按 `initialize → _x.ai/auth/info → _x.ai/auth/check_subscription → _x.ai/billing` 执行；
//   - 严禁发起 `authenticate`（防交互弹窗）、`session/new` 或 `session/prompt`（零 Token 消耗）；
//   - 超时、取消、解析失败均强制回收子进程，绝不残留孤儿进程；
//   - 仅使用 API Key 时诚实标注 `PAY_AS_YOU_GO`，未登录 `grok.com` 时返回 `AUTH_EXPIRED`，旧版无扩展方法时平稳回落 `LOCAL_ONLY`。
func probeGrokQuota(
	ctx context.Context,
	d *ACPProfileDriver,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
	observedAuth corev1.HarnessAuthState,
) (*corev1.ProviderQuotaSnapshot, error) {
	now := time.Now().UnixMilli()
	displayName := firstNonEmptyQuotaStr(d.profile.DisplayName, "Grok Build")
	iconKey := firstNonEmptyQuotaStr(d.profile.IconKey, "grok")
	hasAPIKey := lookupEnvOrConfigOption(cfg, "XAI_API_KEY") != ""

	target := d.resolveTarget(ctx, cfg, nil, false)
	if target.Err != nil || strings.TrimSpace(target.BinaryPath) == "" {
		if hasAPIKey {
			return buildGrokPayAsYouGoSnapshot(displayName, iconKey, now), nil
		}
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "grok",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
			DisplayName:     displayName,
			IconKey:         iconKey,
			AuthState:       observedAuth,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
			DataSource:      "local",
			FetchedAtUnixMs: now,
			StatusMessage:   i18n.T(i18n.LocaleFromContext(ctx), "harness.quota_local_only", nil),
		}, nil
	}

	loc := i18n.LocaleFromContext(ctx)
	probeCtx := ctx
	if probeCtx == nil {
		probeCtx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(probeCtx, grokQuotaProbeTimeout)
	defer cancel()

	authInfo, subInfo, billingRaw, billingErr, procErr := queryGrokACPQuota(probeCtx, target, cfg, d.networkProxy())
	if procErr != nil {
		if hasAPIKey {
			return buildGrokPayAsYouGoSnapshot(displayName, iconKey, now), nil
		}
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "grok",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
			DisplayName:     displayName,
			IconKey:         iconKey,
			AuthState:       observedAuth,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
			DataSource:      "rpc",
			FetchedAtUnixMs: now,
			DiagnosticCode:  "RPC_UNAVAILABLE",
			StatusMessage:   i18n.T(loc, "harness.quota_grok_unavailable", nil),
		}, nil
	}

	if billingErr != nil {
		return classifyGrokBillingErrorLocalized(loc, billingErr, authInfo, hasAPIKey, displayName, iconKey, now), nil
	}

	snap := parseGrokBillingSnapshot(billingRaw, authInfo, subInfo, displayName, iconKey, now)
	if snap != nil {
		return snap, nil
	}
	if hasAPIKey {
		return buildGrokPayAsYouGoSnapshot(displayName, iconKey, now), nil
	}
	return &corev1.ProviderQuotaSnapshot{
		ProviderId:          "grok",
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		DisplayName:         displayName,
		IconKey:             iconKey,
		AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
		SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
		PlanLabel:           formatGrokPlanLabel(extractGrokSubscriptionTier(subInfo, nil)),
		AccountIdentityHash: contracts.ComputeQuotaAccountIdentityHash("grok", authInfo.Email),
		MaskedAccount:       maskEmailIfPresent(authInfo.Email),
		DataSource:          "rpc",
		FetchedAtUnixMs:     now,
		WindowsComplete:     proto.Bool(false),
		DiagnosticCode:      "NO_VALID_WINDOWS",
		StatusMessage:       i18n.T(loc, "harness.quota_grok_empty", nil),
	}, nil
}

// ==============================
// 私有短命 stdio JSON-RPC 客户端与响应解析辅助
// ==============================

func queryGrokACPQuota(
	ctx context.Context,
	target resolvedACPLaunchTarget,
	cfg *contracts.HarnessConfigEntry,
	proxyMgr *netproxy.Manager,
) (grokAuthInfoPayload, grokCheckSubscriptionPayload, json.RawMessage, *grokRPCError, error) {
	var (
		authInfo grokAuthInfoPayload
		subInfo  grokCheckSubscriptionPayload
	)

	cmd := utility.NewHiddenCommandContext(ctx, target.BinaryPath, target.Args...)
	var extraEnv map[string]string
	for k, v := range target.ExtraEnv {
		if trimmed := strings.TrimSpace(k); trimmed != "" {
			if extraEnv == nil {
				extraEnv = make(map[string]string, len(target.ExtraEnv))
			}
			extraEnv[trimmed] = v
		}
	}
	baseEnv := buildProcessEnvWithProxy(proxyMgr, cfg, nil)
	cmd.Env = netproxy.FinalizeChildEnv(enrichedProcessEnv(mergeProfileEnvSlice(baseEnv, extraEnv), filepath.Dir(target.BinaryPath)))

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return authInfo, subInfo, nil, nil, fmt.Errorf("grok quota stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return authInfo, subInfo, nil, nil, fmt.Errorf("grok quota stdout pipe: %w", err)
	}
	cmd.Stderr = io.Discard

	if err := cmd.Start(); err != nil {
		return authInfo, subInfo, nil, nil, fmt.Errorf("grok quota start: %w", err)
	}

	cleanup := func() {
		_ = stdin.Close()
		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(800 * time.Millisecond):
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-done
		}
	}
	defer cleanup()

	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 64*1024), grokQuotaMaxLineBytes)

	call := func(id int, method string, params any) (*grokRPCResponse, error) {
		raw, mErr := json.Marshal(grokRPCRequest{
			JSONRPC: "2.0",
			ID:      id,
			Method:  method,
			Params:  params,
		})
		if mErr != nil {
			return nil, mErr
		}
		if _, wErr := stdin.Write(append(raw, '\n')); wErr != nil {
			return nil, wErr
		}
		skipped := 0
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			var resp grokRPCResponse
			if uErr := json.Unmarshal([]byte(line), &resp); uErr != nil {
				continue
			}
			if resp.ID != nil && *resp.ID == id {
				return &resp, nil
			}
			skipped++
			if skipped > grokQuotaMaxSkipNotices {
				return nil, fmt.Errorf("grok quota exceeded max skipped notifications for %s", method)
			}
		}
		if sErr := scanner.Err(); sErr != nil {
			return nil, sErr
		}
		return nil, io.EOF
	}

	// 1. 标准 ACP initialize 握手（仅声明空客户端能力，不建会话）
	initResp, err := call(1, "initialize", map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{},
	})
	if err != nil {
		return authInfo, subInfo, nil, nil, fmt.Errorf("grok initialize: %w", err)
	}
	if initResp.Error != nil {
		return authInfo, subInfo, nil, nil, fmt.Errorf("grok initialize rpc error %d: %s", initResp.Error.Code, initResp.Error.Message)
	}

	// 2. 只读获取当前认证方式与脱敏邮箱来源
	if authResp, aErr := call(2, "_x.ai/auth/info", map[string]any{}); aErr == nil && authResp != nil && authResp.Error == nil && len(authResp.Result) > 0 {
		_ = json.Unmarshal(authResp.Result, &authInfo)
	}

	// 3. 只读检查订阅元数据（可选，失败不影响后续 _x.ai/billing 读取）
	if subResp, sErr := call(3, "_x.ai/auth/check_subscription", map[string]any{}); sErr == nil && subResp != nil && subResp.Error == nil && len(subResp.Result) > 0 {
		_ = json.Unmarshal(subResp.Result, &subInfo)
	}

	// 4. 只读查询 _x.ai/billing 订阅配额快照
	billingResp, err := call(4, "_x.ai/billing", map[string]any{})
	if err != nil {
		return authInfo, subInfo, nil, nil, fmt.Errorf("grok _x.ai/billing: %w", err)
	}
	if billingResp.Error != nil {
		return authInfo, subInfo, nil, billingResp.Error, nil
	}
	return authInfo, subInfo, billingResp.Result, nil, nil
}

func classifyGrokBillingError(
	rpcErr *grokRPCError,
	authInfo grokAuthInfoPayload,
	hasAPIKey bool,
	displayName string,
	iconKey string,
	nowMs int64,
) *corev1.ProviderQuotaSnapshot {
	return classifyGrokBillingErrorLocalized(i18n.LocaleZhCN, rpcErr, authInfo, hasAPIKey, displayName, iconKey, nowMs)
}

func classifyGrokBillingErrorLocalized(
	locale string,
	rpcErr *grokRPCError,
	authInfo grokAuthInfoPayload,
	hasAPIKey bool,
	displayName string,
	iconKey string,
	nowMs int64,
) *corev1.ProviderQuotaSnapshot {
	loc := i18n.ResolveLocale(locale)
	detail := strings.ToLower(strings.TrimSpace(rpcErr.Message + " " + string(rpcErr.Data)))

	// 旧版 grok CLI 未实现 _x.ai/billing 扩展方法 -> 平稳回落 LOCAL_ONLY。
	if rpcErr.Code == -32601 || strings.Contains(detail, "method not found") || strings.Contains(detail, "unknown acp extension") {
		if hasAPIKey {
			return buildGrokPayAsYouGoSnapshot(displayName, iconKey, nowMs)
		}
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "grok",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
			DisplayName:     displayName,
			IconKey:         iconKey,
			AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
			DataSource:      "local",
			FetchedAtUnixMs: nowMs,
			StatusMessage:   i18n.T(loc, "harness.quota_grok_cli_unsupported", nil),
		}
	}

	// 429 限流 -> 标记 RATE_LIMITED，交由 QuotaManager 触发退避并保留旧窗。
	if strings.Contains(detail, "429") || strings.Contains(detail, "rate limit") || strings.Contains(detail, "too many requests") {
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:          "grok",
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ACP,
			DisplayName:         displayName,
			IconKey:             iconKey,
			AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
			SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED,
			AccountIdentityHash: contracts.ComputeQuotaAccountIdentityHash("grok", authInfo.Email),
			MaskedAccount:       maskEmailIfPresent(authInfo.Email),
			DataSource:          "rpc",
			FetchedAtUnixMs:     nowMs,
			DiagnosticCode:      "UPSTREAM_429",
			StatusMessage:       i18n.T(loc, "harness.quota_grok_rate_limited", nil),
		}
	}

	// 鉴权缺失 / 需要 grok.com 登录
	if rpcErr.Code == -32000 || strings.Contains(detail, "auth") || strings.Contains(detail, "401") || strings.Contains(detail, "login") {
		if hasAPIKey {
			return buildGrokPayAsYouGoSnapshot(displayName, iconKey, nowMs)
		}
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "grok",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
			DisplayName:     displayName,
			IconKey:         iconKey,
			AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED,
			DataSource:      "rpc",
			FetchedAtUnixMs: nowMs,
			WindowsComplete: proto.Bool(false),
			DiagnosticCode:  "AUTH_EXPIRED",
			StatusMessage:   i18n.T(loc, "harness.quota_grok_login_required", nil),
		}
	}

	return &corev1.ProviderQuotaSnapshot{
		ProviderId:          "grok",
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		DisplayName:         displayName,
		IconKey:             iconKey,
		AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
		SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
		AccountIdentityHash: contracts.ComputeQuotaAccountIdentityHash("grok", authInfo.Email),
		MaskedAccount:       maskEmailIfPresent(authInfo.Email),
		DataSource:          "rpc",
		FetchedAtUnixMs:     nowMs,
		DiagnosticCode:      "RPC_UNAVAILABLE",
		StatusMessage:       i18n.T(loc, "harness.quota_grok_unavailable", nil),
	}
}

func parseGrokBillingSnapshot(
	raw json.RawMessage,
	authInfo grokAuthInfoPayload,
	subInfo grokCheckSubscriptionPayload,
	displayName string,
	iconKey string,
	nowMs int64,
) *corev1.ProviderQuotaSnapshot {
	if len(raw) == 0 {
		return nil
	}
	var payload grokBillingResponsePayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil
	}
	cfg := payload.Config
	if cfg == nil {
		// 兼容部分服务端直接平铺返回 BillingConfig 的场景。
		var flat grokBillingConfigPayload
		if err := json.Unmarshal(raw, &flat); err == nil &&
			(flat.CreditUsagePercent != nil || flat.CurrentPeriod != nil || flat.MonthlyLimit != nil) {
			cfg = &flat
		}
	}
	if cfg == nil {
		return nil
	}

	usedPct, ok := resolveGrokUsedPercent(cfg)
	if !ok {
		return nil
	}

	startMs, endMs, periodType := resolveGrokPeriodBounds(cfg)
	durationMins, windowID, windowLabel := resolveGrokWindowDescriptor(startMs, endMs, periodType)

	var limitVal, usedVal float64
	unit := "percent"
	if cfg.MonthlyLimit != nil && cfg.MonthlyLimit.Valid && isValidFinitePositive(cfg.MonthlyLimit.Value) {
		limitVal = cfg.MonthlyLimit.Value
		usedVal = limitVal * usedPct / 100.0
	} else {
		limitVal = 100
		usedVal = usedPct
	}

	win := &corev1.QuotaWindow{
		WindowId:           windowID,
		Label:              windowLabel,
		UsedPercent:        usedPct,
		WindowDurationMins: durationMins,
		ResetsAtUnixMs:     endMs,
		IsPrimary:          true,
		UsedValue:          usedVal,
		LimitValue:         limitVal,
		Unit:               unit,
		ObservedAtUnixMs:   nowMs,
	}

	onDemandEnabled := payload.OnDemandEnabled || payload.OnDemandEnabledCamel
	extra := buildGrokExtraUsage(cfg, onDemandEnabled)

	planLabel := formatGrokPlanLabel(extractGrokSubscriptionTier(subInfo, &payload))
	if planLabel == "" {
		planLabel = "Grok"
	}

	return &corev1.ProviderQuotaSnapshot{
		ProviderId:          "grok",
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		DisplayName:         displayName,
		IconKey:             iconKey,
		AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
		SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
		PlanLabel:           planLabel,
		AccountIdentityHash: contracts.ComputeQuotaAccountIdentityHash("grok", authInfo.Email),
		MaskedAccount:       maskEmailIfPresent(authInfo.Email),
		Windows:             []*corev1.QuotaWindow{win},
		ExtraUsage:          extra,
		DataSource:          "rpc",
		FetchedAtUnixMs:     nowMs,
		WindowsComplete:     proto.Bool(true),
	}
}

func resolveGrokUsedPercent(cfg *grokBillingConfigPayload) (float64, bool) {
	if cfg == nil {
		return 0, false
	}
	if cfg.CreditUsagePercent != nil {
		v := *cfg.CreditUsagePercent
		if !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 && v <= 100 {
			return v, true
		}
	}
	if cfg.MonthlyLimit != nil && cfg.MonthlyLimit.Valid && isValidFinitePositive(cfg.MonthlyLimit.Value) && len(cfg.History) > 0 {
		latest := cfg.History[len(cfg.History)-1]
		if latest.IncludedUsed != nil && latest.IncludedUsed.Valid && latest.IncludedUsed.Value >= 0 {
			pct := (latest.IncludedUsed.Value / cfg.MonthlyLimit.Value) * 100.0
			if pct > 100 {
				pct = 100
			}
			return pct, true
		}
	}
	return 0, false
}

func resolveGrokPeriodBounds(cfg *grokBillingConfigPayload) (startMs int64, endMs int64, periodType string) {
	if cfg == nil {
		return 0, 0, ""
	}
	if cfg.CurrentPeriod != nil {
		periodType = strings.ToUpper(strings.TrimSpace(cfg.CurrentPeriod.Type))
		startMs = parseGrokFlexibleUnixMs(cfg.CurrentPeriod.Start)
		endMs = parseGrokFlexibleUnixMs(cfg.CurrentPeriod.End)
	}
	if startMs == 0 {
		startMs = parseGrokFlexibleUnixMs(cfg.BillingPeriodStart)
	}
	if endMs == 0 {
		endMs = parseGrokFlexibleUnixMs(cfg.BillingPeriodEnd)
	}
	return startMs, endMs, periodType
}

func resolveGrokWindowDescriptor(startMs, endMs int64, periodType string) (durationMins uint32, windowID string, label string) {
	if startMs > 0 && endMs > startMs {
		mins := math.Round(float64(endMs-startMs) / float64(time.Minute/time.Millisecond))
		if mins > 0 && mins <= float64(^uint32(0)) {
			durationMins = uint32(mins)
		}
	}
	if strings.Contains(periodType, "WEEKLY") {
		if durationMins == 0 {
			durationMins = 10080
		}
		return 10080, "seven_day", "7 天"
	}
	if strings.Contains(periodType, "MONTHLY") {
		return durationMins, "monthly_credits", "本月额度"
	}
	switch {
	case durationMins >= 240 && durationMins <= 360:
		return 300, "five_hour", "5 小时"
	case durationMins >= 5*1440 && durationMins <= 9*1440:
		return 10080, "seven_day", "7 天"
	case durationMins >= 27*1440 && durationMins <= 32*1440:
		return durationMins, "monthly_credits", "本月额度"
	case durationMins > 0:
		return durationMins, fmt.Sprintf("window_%dm", durationMins), formatDurationLabelMins(durationMins)
	default:
		return 0, "billing_period", "周期额度"
	}
}

func formatDurationLabelMins(mins uint32) string {
	if mins == 300 {
		return "5 小时"
	}
	if mins == 10080 {
		return "7 天"
	}
	if mins >= 1440 {
		days := int(math.Round(float64(mins) / 1440.0))
		if days >= 27 && days <= 32 {
			return "本月"
		}
		return fmt.Sprintf("%d 天", days)
	}
	if mins >= 60 {
		hours := int(math.Round(float64(mins) / 60.0))
		return fmt.Sprintf("%d 小时", hours)
	}
	return fmt.Sprintf("%d 分钟", mins)
}

func buildGrokExtraUsage(cfg *grokBillingConfigPayload, enabled bool) *corev1.ExtraUsageInfo {
	if cfg == nil {
		return nil
	}
	var used, capVal, prepaid float64
	if cfg.OnDemandUsed != nil && cfg.OnDemandUsed.Valid && cfg.OnDemandUsed.Value >= 0 {
		used = cfg.OnDemandUsed.Value
	}
	if cfg.OnDemandCap != nil && cfg.OnDemandCap.Valid && cfg.OnDemandCap.Value > 0 {
		capVal = cfg.OnDemandCap.Value
	}
	if cfg.PrepaidBalance != nil && cfg.PrepaidBalance.Valid && cfg.PrepaidBalance.Value > 0 {
		prepaid = cfg.PrepaidBalance.Value
	}
	if !enabled && used == 0 && capVal == 0 && prepaid == 0 {
		return nil
	}
	return &corev1.ExtraUsageInfo{
		Enabled:          enabled || capVal > 0 || used > 0 || prepaid > 0,
		UsedAmount:       used,
		LimitAmount:      capVal,
		Currency:         "USD",
		RemainingCredits: prepaid,
	}
}

func extractGrokSubscriptionTier(sub grokCheckSubscriptionPayload, billing *grokBillingResponsePayload) string {
	if sub.Meta != nil {
		if s := firstNonEmptyQuotaStr(
			sub.Meta.SubscriptionTierDisplay,
			sub.Meta.SubscriptionTier,
			sub.Meta.SubscriptionTierCamel,
			sub.Meta.Tier,
			sub.Meta.Plan,
		); s != "" {
			return s
		}
	}
	if billing != nil {
		return firstNonEmptyQuotaStr(billing.SubscriptionTier, billing.SubscriptionTierCamel)
	}
	return ""
}

func formatGrokPlanLabel(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	norm := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(trimmed, "-", "_"), " ", "_"))
	switch norm {
	case "supergrok", "super_grok":
		return "SuperGrok"
	case "supergrok_plus", "super_grok_plus":
		return "SuperGrok Plus"
	case "supergrok_heavy", "super_grok_heavy":
		return "SuperGrok Heavy"
	case "plus":
		return "Plus"
	case "premium":
		return "Premium"
	case "super":
		return "Super"
	case "ultra":
		return "Ultra"
	case "free":
		return "Free"
	case "team":
		return "Team"
	case "enterprise":
		return "Enterprise"
	default:
		return trimmed
	}
}

func buildGrokPayAsYouGoSnapshot(displayName, iconKey string, nowMs int64) *corev1.ProviderQuotaSnapshot {
	return &corev1.ProviderQuotaSnapshot{
		ProviderId:      "grok",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
		DisplayName:     displayName,
		IconKey:         iconKey,
		AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
		SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO,
		FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
		PlanLabel:       "API Key",
		DataSource:      "local",
		FetchedAtUnixMs: nowMs,
		StatusMessage:   "当前使用 API 密钥按量计费，无订阅配额窗口",
	}
}

// parseGrokFlexibleUnixMs 兼容 ISO8601/RFC3339（含带时区/纯日期）与 Unix 秒/毫秒数字，解析失败返回 0。
func parseGrokFlexibleUnixMs(raw json.RawMessage) int64 {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0
	}
	if strings.HasPrefix(trimmed, "\"") {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0
		}
		s = strings.TrimSpace(s)
		if s == "" {
			return 0
		}
		for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02"} {
			if t, err := time.Parse(layout, s); err == nil {
				return t.UnixMilli()
			}
		}
		if num, err := strconv.ParseInt(s, 10, 64); err == nil {
			return normalizeUnixTimestampMs(num)
		}
		return 0
	}
	var num float64
	if err := json.Unmarshal(raw, &num); err != nil || math.IsNaN(num) || math.IsInf(num, 0) || num <= 0 {
		return 0
	}
	return normalizeUnixTimestampMs(int64(num))
}

func normalizeUnixTimestampMs(v int64) int64 {
	if v <= 0 {
		return 0
	}
	// 大于 1e12 视为毫秒，否则视为秒。
	if v >= 1_000_000_000_000 {
		return v
	}
	if v >= 1_000_000_000 {
		return v * 1000
	}
	return 0
}

func isValidFinitePositive(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0
}

func maskEmailIfPresent(email string) string {
	trimmed := strings.TrimSpace(email)
	if trimmed == "" || !strings.Contains(trimmed, "@") {
		return ""
	}
	parts := strings.SplitN(trimmed, "@", 2)
	local := parts[0]
	domain := parts[1]
	if local == "" || domain == "" {
		return ""
	}
	runes := []rune(local)
	return string(runes[0]) + "***@" + domain
}
