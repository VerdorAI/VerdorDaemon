package platformai

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出脱敏调用台账与诊断状态查询
// ==============================

const maxActivityEntries = 20

// ActivityRecord 表示单次平台高阶能力调用的脱敏诊断条目（严禁包含密钥、对话正文、Diff 或 README 原文）。
type ActivityRecord struct {
	ID               string
	Feature          FeatureKey
	IncludedFeatures []string // 可选：单次对话整理实际涵盖的子能力键名列表
	Status           string   // "ok" | "failed" | "skipped"
	Trigger          string   // "auto" | "manual" | "test"
	ProviderID       string
	ModelID          string
	LatencyMs        int64
	InputTokens      uint64
	OutputTokens     uint64
	ErrorCode        string
	Message          string
	TimestampUnixMs  int64
}

type activityLog struct {
	mu      sync.Mutex
	seq     atomic.Uint64
	entries []ActivityRecord
}

func newActivityLog() *activityLog {
	return &activityLog{
		entries: make([]ActivityRecord, 0, maxActivityEntries),
	}
}

func (l *activityLog) add(rec ActivityRecord) {
	if l == nil {
		return
	}
	if rec.ID == "" {
		rec.ID = fmt.Sprintf("pai-%d-%d", time.Now().UnixMilli(), l.seq.Add(1))
	}
	if rec.TimestampUnixMs == 0 {
		rec.TimestampUnixMs = time.Now().UnixMilli()
	}
	if rec.Trigger == "" {
		rec.Trigger = "auto"
	}

	l.mu.Lock()
	if len(l.entries) >= maxActivityEntries {
		copy(l.entries, l.entries[1:])
		l.entries[len(l.entries)-1] = rec
	} else {
		l.entries = append(l.entries, rec)
	}
	l.mu.Unlock()

	if rec.Status == "failed" {
		slog.Warn("platformai capability failed",
			"feature", string(rec.Feature),
			"trigger", rec.Trigger,
			"provider", rec.ProviderID,
			"model", rec.ModelID,
			"latency_ms", rec.LatencyMs,
			"error_code", rec.ErrorCode,
		)
	} else {
		slog.Info("platformai capability completed",
			"feature", string(rec.Feature),
			"status", rec.Status,
			"trigger", rec.Trigger,
			"provider", rec.ProviderID,
			"model", rec.ModelID,
			"latency_ms", rec.LatencyMs,
			"input_tokens", rec.InputTokens,
			"output_tokens", rec.OutputTokens,
			"error_code", rec.ErrorCode,
		)
	}
}

func (l *activityLog) snapshotProto() []*corev1.PlatformAIActivityEntry {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]*corev1.PlatformAIActivityEntry, 0, len(l.entries))
	// 最新记录排前，方便设置页自上而下阅读。
	for i := len(l.entries) - 1; i >= 0; i-- {
		e := l.entries[i]
		out = append(out, &corev1.PlatformAIActivityEntry{
			Id:               e.ID,
			Feature:          string(e.Feature),
			Status:           e.Status,
			Trigger:          e.Trigger,
			ProviderId:       e.ProviderID,
			ModelId:          e.ModelID,
			LatencyMs:        e.LatencyMs,
			InputTokens:      e.InputTokens,
			OutputTokens:     e.OutputTokens,
			ErrorCode:        e.ErrorCode,
			Message:          e.Message,
			TimestampUnixMs:  e.TimestampUnixMs,
			IncludedFeatures: append([]string(nil), e.IncludedFeatures...),
		})
	}
	return out
}

// RecordActivity 允许调用方记录一次脱敏跳过或失败状态（例如无可用 README、无已暂存变更）。
func (r *Runner) RecordActivity(rec ActivityRecord) {
	if r == nil || r.activity == nil {
		return
	}
	r.activity.add(rec)
}

// CapabilityStatus 返回当前平台内置高阶能力总就绪状态、已接线能力列表及最近 20 条脱敏调用记录。
func (r *Runner) CapabilityStatus(ctx context.Context) *corev1.GetPlatformAICapabilityStatusResponse {
	resp := &corev1.GetPlatformAICapabilityStatusResponse{
		SupportedFeatures: SupportedFeatures(),
	}
	if r == nil {
		return resp
	}
	if r.activity != nil {
		resp.RecentActivities = r.activity.snapshotProto()
	}
	if r.cfgMgr == nil {
		return resp
	}
	settingsCfg, err := r.cfgMgr.Settings(ctx)
	if err != nil || settingsCfg == nil || settingsCfg.BambooCapabilities == nil {
		return resp
	}
	bc := settingsCfg.BambooCapabilities
	resp.Enabled = bc.Enabled
	resp.ProviderId = strings.TrimSpace(bc.ProviderID)
	resp.ModelId = strings.TrimSpace(bc.ModelID)
	if resp.ProviderId != "" && resp.ModelId != "" {
		if target, tErr := ResolveModelTarget(ctx, r.cfgMgr, resp.ProviderId, resp.ModelId); tErr == nil && target != nil && target.Model != nil && (target.Provider.AuthOptional || extractAuthSecret(target.Auth) != "") {
			resp.ModelReady = true
		}
	}
	return resp
}

// ==============================
// 内部脱敏错误归类辅助
// ==============================

// classifyInvokeError 将上游错误归类为稳定脱敏错误码与人话说明，绝不透传密钥或输入正文。
func classifyInvokeError(err error) (code, message string) {
	if err == nil {
		return "", ""
	}
	if errors.Is(err, contracts.ErrCapabilityDisabled) {
		return "disabled", "高阶能力未开启或所选模型不可用"
	}
	if errors.Is(err, errGeneration) {
		return "invalid_output", "模型返回格式不符合预期，已忽略本次结果"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout", "高阶能力模型响应超时"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled", "调用已取消"
	}
	lower := strings.ToLower(err.Error())
	switch {
	case strings.Contains(lower, "401") || strings.Contains(lower, "403") || strings.Contains(lower, "unauthorized") || strings.Contains(lower, "invalid api key") || strings.Contains(lower, "authentication"):
		return "auth_failed", "密钥校验未通过或无访问权限"
	case strings.Contains(lower, "429") || strings.Contains(lower, "rate limit") || strings.Contains(lower, "too many requests"):
		return "rate_limited", "触发模型服务商频率限制，请稍后重试"
	case strings.Contains(lower, "400") || strings.Contains(lower, "bad request") || strings.Contains(lower, "invalid_request") || strings.Contains(lower, "unsupported parameter") || strings.Contains(lower, "tool_choice") || strings.Contains(lower, "reasoning_effort"):
		return "bad_request", "模型接口拒绝了请求参数，请检查所选模型与接口协议"
	case strings.Contains(lower, "404") || strings.Contains(lower, "model_not_found") || strings.Contains(lower, "does not exist"):
		return "model_not_found", "服务端未找到所选模型，请核对模型 ID"
	case strings.Contains(lower, "timeout") || strings.Contains(lower, "deadline exceeded"):
		return "timeout", "高阶能力模型响应超时"
	case strings.Contains(lower, "connection refused") || strings.Contains(lower, "no such host") || strings.Contains(lower, "eof") || strings.Contains(lower, "tls"):
		return "network", "无法连接到模型服务商地址，请检查网络或端点配置"
	default:
		return "failed", "模型调用失败，请检查模型配置或稍后重试"
	}
}

// isRetryableParamBadRequest 判断错误是否指向可选请求扩展参数不被上游接受（仅触发单次剥离重试）。
func isRetryableParamBadRequest(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	if !strings.Contains(lower, "400") && !strings.Contains(lower, "bad request") && !strings.Contains(lower, "invalid") && !strings.Contains(lower, "unsupported") {
		return false
	}
	for _, needle := range []string{"response_format", "reasoning_effort", "reasoning", "thinking", "temperature", "tool_choice", "json_object"} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

// redactDiagnosticDetail 生成面向折叠详情区的短诊断码，避免暴露密钥或长错误栈。
func redactDiagnosticDetail(err error, secret string) string {
	if err == nil {
		return ""
	}
	msg := strings.TrimSpace(err.Error())
	if secret != "" {
		msg = strings.ReplaceAll(msg, secret, "[REDACTED]")
	}
	if len(msg) > 280 {
		msg = msg[:280] + "…"
	}
	return msg
}
