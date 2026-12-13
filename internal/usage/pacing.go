package usage

import (
	"math"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出窗口消耗节奏计算函数
// ==============================

// ComputePacing 结合窗口已用百分比、窗口总时长与重置时间评估当前消耗节奏（design/0056 §二.2.3）。
//
// 判定规则：
//   - 当 usedPercent >= 90 时，直接返回 [corev1.QuotaPacingState_QUOTA_PACING_STATE_CRITICAL]；
//   - 当 windowDurationMins > 0 且 resetsAtUnixMs > 0 时，推算窗口起始时间并计算已流逝时间比例
//     elapsedPct（钳制在 [0, 100]）；若 usedPercent > elapsedPct + 10 返回
//     [corev1.QuotaPacingState_QUOTA_PACING_STATE_FAST]，否则返回
//     [corev1.QuotaPacingState_QUOTA_PACING_STATE_STEADY]；
//   - 当窗口时长或重置时间未知时回落静态阈值：usedPercent >= 75 返回 FAST，其余返回 STEADY。
func ComputePacing(usedPercent float64, windowDurationMins uint32, resetsAtUnixMs int64, now time.Time) corev1.QuotaPacingState {
	if math.IsNaN(usedPercent) || math.IsInf(usedPercent, -1) {
		usedPercent = 0
	}
	if usedPercent >= 90 {
		return corev1.QuotaPacingState_QUOTA_PACING_STATE_CRITICAL
	}
	if windowDurationMins > 0 && resetsAtUnixMs > 0 {
		if now.IsZero() {
			now = time.Now()
		}
		duration := time.Duration(windowDurationMins) * time.Minute
		windowStart := time.UnixMilli(resetsAtUnixMs).Add(-duration)
		elapsedPct := (float64(now.Sub(windowStart)) / float64(duration)) * 100
		if elapsedPct < 0 {
			elapsedPct = 0
		} else if elapsedPct > 100 {
			elapsedPct = 100
		}
		if usedPercent > elapsedPct+10 {
			return corev1.QuotaPacingState_QUOTA_PACING_STATE_FAST
		}
		return corev1.QuotaPacingState_QUOTA_PACING_STATE_STEADY
	}
	if usedPercent >= 75 {
		return corev1.QuotaPacingState_QUOTA_PACING_STATE_FAST
	}
	return corev1.QuotaPacingState_QUOTA_PACING_STATE_STEADY
}

// ApplyWindowPacing 为快照中尚未指定节奏状态的每个 [corev1.QuotaWindow] 补齐 Pacing 字段。
//
// 若 snap 为 nil 则静默返回；已显式设置非 UNSPECIFIED 的窗口保持原值不被覆盖。
func ApplyWindowPacing(snap *corev1.ProviderQuotaSnapshot, now time.Time) {
	if snap == nil {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	for _, w := range snap.Windows {
		if w == nil {
			continue
		}
		if w.Pacing == corev1.QuotaPacingState_QUOTA_PACING_STATE_UNSPECIFIED {
			w.Pacing = ComputePacing(w.UsedPercent, w.WindowDurationMins, w.ResetsAtUnixMs, now)
		}
	}
}
