package storage

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func TestV27MultiAccountQuotaCacheAndSessionCounting(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	// 1. 验证复合主键 (provider_id, account_id) 支持同引擎多账号独立缓存与定向删除。
	snapDefault, _ := proto.Marshal(&corev1.ProviderQuotaSnapshot{
		ProviderId:   "antigravity",
		AccountId:    "default",
		AccountLabel: "本机默认账号",
	})
	snapWork, _ := proto.Marshal(&corev1.ProviderQuotaSnapshot{
		ProviderId:   "antigravity",
		AccountId:    "work",
		AccountLabel: "工作账号",
	})
	if err := store.UpsertQuotaCache(ctx, contracts.UsageQuotaCacheEntry{
		ProviderID:      "antigravity",
		AccountID:       "default",
		FetchedAtUnixMs: 1000,
		UpdatedUnixMs:   1000,
		SnapshotProto:   snapDefault,
	}); err != nil {
		t.Fatalf("UpsertQuotaCache default failed: %v", err)
	}
	if err := store.UpsertQuotaCache(ctx, contracts.UsageQuotaCacheEntry{
		ProviderID:      "antigravity",
		AccountID:       "work",
		FetchedAtUnixMs: 2000,
		UpdatedUnixMs:   2000,
		SnapshotProto:   snapWork,
	}); err != nil {
		t.Fatalf("UpsertQuotaCache work failed: %v", err)
	}

	entries, err := store.ListQuotaCache(ctx)
	if err != nil {
		t.Fatalf("ListQuotaCache failed: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 quota cache entries for distinct accounts, got %d", len(entries))
	}

	if err := store.DeleteQuotaCache(ctx, "antigravity", "work"); err != nil {
		t.Fatalf("DeleteQuotaCache work failed: %v", err)
	}
	entriesAfter, err := store.ListQuotaCache(ctx)
	if err != nil {
		t.Fatalf("ListQuotaCache after delete failed: %v", err)
	}
	if len(entriesAfter) != 1 || entriesAfter[0].AccountID != "default" {
		t.Fatalf("expected only default entry remaining, got %+v", entriesAfter)
	}

	// 2. 验证会话 AccountID 持久化、按账号计数与用量台账隔离统计。
	for _, tc := range []struct {
		sessID    string
		accountID string
		tokens    uint64
	}{
		{sessID: "sess_def_1", accountID: "default", tokens: 120},
		{sessID: "sess_work_1", accountID: "work", tokens: 350},
		{sessID: "sess_work_2", accountID: "work", tokens: 450},
	} {
		rec := &contracts.SessionRecord{
			SessionID:     tc.sessID,
			Title:         tc.sessID,
			WorkspaceRoot: "/tmp/ws",
			EffectiveCWD:  "/tmp/ws",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
			ProviderID:    "codex",
			AccountID:     tc.accountID,
			ModelID:       "gpt-5-codex",
			CreatedUnixMs: 1000,
			UpdatedUnixMs: 1000,
		}
		if err := store.CreateSession(ctx, rec); err != nil {
			t.Fatalf("CreateSession(%s) failed: %v", tc.sessID, err)
		}
		got, err := store.GetSession(ctx, tc.sessID)
		if err != nil || got.AccountID != tc.accountID {
			t.Fatalf("GetSession(%s) account mismatch: got=%+v err=%v", tc.sessID, got, err)
		}
		acctCopy := tc.accountID
		if _, err := store.AppendEventTx(ctx, tc.sessID, &contracts.StoredEvent{
			SessionID:       tc.sessID,
			TurnID:          "turn_" + tc.sessID,
			EventType:       "usage_updated",
			TimestampUnixMs: 2000,
			PayloadBytes:    []byte{},
		}, nil, &contracts.SessionStatusUpdate{
			SegmentAccountID: &acctCopy,
			UsageDelta: &contracts.UsageTotals{
				InputTokens:  tc.tokens,
				OutputTokens: 50,
			},
			UpdatedUnixMs: 2000,
		}); err != nil {
			t.Fatalf("AppendEventTx(%s) failed: %v", tc.sessID, err)
		}
	}

	workCount, err := store.CountSessionsByProviderAccount(ctx, "codex", "work")
	if err != nil {
		t.Fatalf("CountSessionsByProviderAccount failed: %v", err)
	}
	if workCount != 2 {
		t.Fatalf("expected 2 work sessions, got %d", workCount)
	}

	workDetail, err := store.QueryProviderAccountUsageDetail(ctx, "codex", "work", 0, 0)
	if err != nil {
		t.Fatalf("QueryProviderAccountUsageDetail failed: %v", err)
	}
	if workDetail.RangeTotals == nil || workDetail.RangeTotals.TurnCount != 2 || workDetail.RangeTotals.Usage.GetInputTokens() != 800 {
		t.Fatalf("expected work account isolated tokens=800 turns=2, got %+v", workDetail.RangeTotals)
	}
}
