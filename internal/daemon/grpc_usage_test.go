package daemon

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/usage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestUsageServerAndPassiveQuotaThresholdNoticeFlow(t *testing.T) {
	bus := NewNoticeBus("epoch-usage-test", time.Minute)
	defer bus.Close()

	mgr := usage.NewQuotaManager(usage.ManagerDeps{
		ListHarnesses: func(context.Context) []*corev1.HarnessInfo {
			return []*corev1.HarnessInfo{
				{
					Id:          "claude-code",
					Kind:        corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
					DisplayName: "Claude Code",
					IconKey:     "claudecode",
					AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
					Available:   true,
				},
			}
		},
		ProbeProvider: func(context.Context, string) (*corev1.ProviderQuotaSnapshot, error) {
			return nil, contracts.ErrQuotaUnsupported
		},
		OnThreshold: func(ev contracts.QuotaThresholdEvent) {
			bus.PublishQuotaThreshold(ev)
		},
	})

	srv := NewUsageServer(mgr)

	// 参数校验：GetProviderUsageDetail 缺少 provider_id 必须返回 InvalidArgument
	if _, err := srv.GetProviderUsageDetail(context.Background(), &corev1.GetProviderUsageDetailRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for empty provider_id, got %v", err)
	}

	// 模拟活跃会话旁路捕获到 88% 高水位限额事件 -> 触发一次 warning 级 QuotaThresholdNotice
	resetsAt := time.Now().Add(2 * time.Hour).UnixMilli()
	mgr.RecordObserved(context.Background(), "claude-code", &corev1.ProviderQuotaSnapshot{
		ProviderId:    "claude-code",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		DisplayName:   "Claude Code",
		SupportKind:   corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus:   corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
		MaskedAccount: "alice@verdor.dev",
		Windows: []*corev1.QuotaWindow{
			{
				WindowId:           "five_hour",
				UsedPercent:        88.0,
				WindowDurationMins: 300,
				ResetsAtUnixMs:     resetsAt,
				IsPrimary:          true,
			},
		},
	})

	overview, err := srv.GetUsageOverview(context.Background(), &corev1.GetUsageOverviewRequest{
		Range:           corev1.UsageTimeRange_USAGE_TIME_RANGE_7D,
		TzOffsetMinutes: 480,
	})
	if err != nil {
		t.Fatalf("GetUsageOverview failed: %v", err)
	}
	if len(overview.Providers) != 1 {
		t.Fatalf("expected 1 provider in overview, got %d", len(overview.Providers))
	}
	if got := overview.Providers[0].MaskedAccount; got != "a***@verdor.dev" {
		t.Fatalf("expected redacted account a***@verdor.dev, got %q", got)
	}

	// 验证 NoticeBus 历史帧中已收到 QuotaThresholdNotice
	bus.mu.RLock()
	var found *corev1.QuotaThresholdNotice
	for _, f := range bus.history {
		if qt := f.GetQuotaThreshold(); qt != nil {
			found = qt
			break
		}
	}
	bus.mu.RUnlock()
	if found == nil {
		t.Fatalf("expected QuotaThresholdNotice published to NoticeBus")
	}
	if found.ProviderId != "claude-code" || found.Level != "warning" || found.WindowId != "five_hour" {
		t.Fatalf("unexpected QuotaThresholdNotice: %+v", found)
	}
}
