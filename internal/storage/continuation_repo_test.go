package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func makeTextMessage(id, sid, turnID string, role corev1.MessageRole, text string, reqModel *corev1.RequestedModel, ts int64) *contracts.StoredMessage {
	return &contracts.StoredMessage{
		MessageID:      id,
		SessionID:      sid,
		TurnID:         turnID,
		Role:           role,
		RequestedModel: reqModel,
		Blocks: []*corev1.ContentBlock{
			{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: text}}},
		},
		CreatedUnixMs: ts,
	}
}

// TestThreeSegmentCodexPiCodexLifecycleAndRestartRecovery 验证 Codex:42 → Pi:42 → Codex:87 三段映射、
// 重启后仅恢复 87、快照/分页消息附带各段署名及永久切换标记完整还原。
func TestThreeSegmentCodexPiCodexLifecycleAndRestartRecovery(t *testing.T) {
	ctx := context.Background()
	store, dbPath := openTestStore(t)
	baseTs := int64(1_700_000_000_000)

	// 1. 创建初始 Codex 会话（external_session_id = "42"），写入第 1-3 轮对话。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess_3seg",
		Title:             "三段跨渠道测试",
		WorkspaceRoot:     "/tmp/ws",
		EffectiveCWD:      "/tmp/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:        "codex",
		ModelProvider:     "openai",
		ModelID:           "gpt-5-codex",
		ExternalSessionID: "42",
		CreatedUnixMs:     baseTs,
		UpdatedUnixMs:     baseTs,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	codexModel := &corev1.RequestedModel{ModelProvider: "openai", ModelId: "gpt-5-codex"}
	for i := 1; i <= 3; i++ {
		tid := fmt.Sprintf("turn_%d", i)
		ts := baseTs + int64(i*1000)
		if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
			SessionID:       "sess_3seg",
			TurnID:          tid,
			Message:         makeTextMessage(fmt.Sprintf("m_u_%d", i), "sess_3seg", tid, corev1.MessageRole_MESSAGE_ROLE_USER, fmt.Sprintf("user %d", i), codexModel, ts),
			TimestampUnixMs: ts,
		}); err != nil {
			t.Fatalf("CommitTurnTx(%s): %v", tid, err)
		}
		completed := corev1.TurnStatus_TURN_STATUS_COMPLETED
		empty := ""
		if _, err := store.AppendEventTx(ctx, "sess_3seg",
			&contracts.StoredEvent{TurnID: tid, EventType: "assistant_message", TimestampUnixMs: ts + 100, Frame: &corev1.SessionServerFrame{TurnId: tid}},
			makeTextMessage(fmt.Sprintf("m_a_%d", i), "sess_3seg", tid, corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, fmt.Sprintf("codex reply %d", i), nil, ts+100),
			&contracts.SessionStatusUpdate{ActiveTurnID: &empty, TurnStatus: &completed, UpdatedUnixMs: ts + 100},
		); err != nil {
			t.Fatalf("AppendEventTx(reply %s): %v", tid, err)
		}
	}

	// 2. 第一次接续：Codex(42) → Pi(42)（全文接续），触发存量懒回填第 1 段。
	prep1, err := store.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        "sess_3seg",
		ExpectedSourceID: 0,
		InitialNamespace: "codex:iso_a:acct_1",
		InitialRecipient: "OpenAI · 工作账号",
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:     "pi",
			HarnessKind:    corev1.HarnessKind_HARNESS_KIND_PI,
			ModelProvider:  "anthropic",
			ModelID:        "claude-sonnet-4",
			RecipientLabel: "Anthropic · 研发账号",
			NamespaceKey:   "pi:iso_b:acct_2",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:          "op_1",
			ClientID:             "desktop_1",
			Mode:                 corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
			HistoryVersion:       "hv_1",
			CutoffTurnID:         "turn_3",
			CutoffSeq:            6,
			RequestDigestSHA256:  "digest_op_1",
			RecipientFingerprint: "fp_pi",
		},
		TimestampUnixMs: baseTs + 10_000,
	})
	if err != nil {
		t.Fatalf("PrepareContinuationSegmentTx(op_1): %v", err)
	}
	if prep1.Duplicate || prep1.SourceSegmentID != 1 || prep1.TargetSegmentID != 2 {
		t.Fatalf("unexpected prep1 result: %+v", prep1)
	}
	if prep1.Operation.Phase != corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET {
		t.Fatalf("expected phase opening_target, got %v", prep1.Operation.Phase)
	}

	// 验证打开目标前 GetSession 已展示 pending continuation。
	midSess, err := store.GetSession(ctx, "sess_3seg")
	if err != nil {
		t.Fatalf("GetSession mid: %v", err)
	}
	if midSess.ActiveSegmentID != 1 || midSess.SegmentCount != 2 ||
		midSess.PendingContinuationID != "op_1" ||
		midSess.ContinuationState != corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET {
		t.Fatalf("unexpected mid session extras: active=%d count=%d pending=%q state=%v",
			midSess.ActiveSegmentID, midSess.SegmentCount, midSess.PendingContinuationID, midSess.ContinuationState)
	}

	// 推进至 dispatching 并写入 Pi 的外部句柄 "42"（与 Codex 段 1 同号但不同命名空间！）。
	if err := store.UpdateContinuationDispatchingTx(ctx, "sess_3seg", "op_1", 2, "42", "/tmp/pi/42.jsonl", `{"mode":"rpc"}`, "turn_4", baseTs+11_000); err != nil {
		t.Fatalf("UpdateContinuationDispatchingTx(op_1): %v", err)
	}

	// 原子提交第 1 次换段。
	piModel := &corev1.RequestedModel{ModelProvider: "anthropic", ModelId: "claude-sonnet-4"}
	piCaps := &corev1.HarnessCapabilities{
		SupportsStreaming:                 true,
		SupportsCrossProviderContinuation: true,
		SupportsNativeModelSwitch:         true,
	}
	commit1, err := store.CommitContinuationSegmentTx(ctx, contracts.CommitContinuationSegmentParams{
		SessionID:        "sess_3seg",
		OperationID:      "op_1",
		SourceSegmentID:  1,
		TargetSegmentID:  2,
		TargetExternalID: "42",
		TargetCapabilities: piCaps,
		TargetTurnID:     "turn_4",
		TargetAckRef:     "pi_ack_4",
		Marker: &contracts.ContinuationMarkerRecord{
			FirstTurnID:             "turn_4",
			Reason:                  corev1.ContinuationReason_CONTINUATION_REASON_CROSS_PROVIDER,
			Mode:                    corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
			IncludedTurnCount:       3,
			ThroughTurnID:           "turn_3",
			FirstSourceMessageID:    "m_u_1",
			LastSourceMessageID:     "m_a_3",
			OmittedAttachmentNames:  []string{"old_spec.pdf"},
		},
		UserMessage: makeTextMessage("m_u_4", "sess_3seg", "turn_4", corev1.MessageRole_MESSAGE_ROLE_USER, "按刚才的方案补测试", piModel, baseTs+12_000),
		CommittedEvent: &contracts.StoredEvent{
			EventType:       "continuation_committed",
			TimestampUnixMs: baseTs + 12_000,
			Frame: &corev1.SessionServerFrame{
				Event: &corev1.SessionServerFrame_ContinuationCommitted{
					ContinuationCommitted: &corev1.ContinuationCommittedEvent{},
				},
			},
		},
		UserTurnCommittedEvent: &contracts.StoredEvent{
			TurnID:          "turn_4",
			EventType:       "user_turn_committed",
			TimestampUnixMs: baseTs + 12_000,
			Frame: &corev1.SessionServerFrame{
				TurnId: "turn_4",
				Event: &corev1.SessionServerFrame_UserTurnCommitted{
					UserTurnCommitted: &corev1.UserTurnCommittedEvent{
						MessageId:      "m_u_4",
						Prompt:         "按刚才的方案补测试",
						RequestedModel: piModel,
					},
				},
			},
		},
		TimestampUnixMs: baseTs + 12_000,
	})
	if err != nil {
		t.Fatalf("CommitContinuationSegmentTx(op_1): %v", err)
	}
	if commit1.MarkerSeq != 7 || commit1.UserTurnSeq != 8 {
		t.Fatalf("expected markerSeq=7 userTurnSeq=8, got %d/%d", commit1.MarkerSeq, commit1.UserTurnSeq)
	}
	if commit1.UpdatedSession.ProviderID != "pi" ||
		commit1.UpdatedSession.HarnessKind != corev1.HarnessKind_HARNESS_KIND_PI ||
		commit1.UpdatedSession.ExternalSessionID != "42" ||
		commit1.UpdatedSession.ActiveSegmentID != 2 ||
		commit1.UpdatedSession.SegmentCount != 2 ||
		commit1.UpdatedSession.PendingContinuationID != "" ||
		!commit1.UpdatedSession.HarnessCapabilities.GetSupportsCrossProviderContinuation() {
		t.Fatalf("unexpected updatedSession after commit1: %+v", commit1.UpdatedSession)
	}

	// Pi 段 2 完成第 4 轮与第 5 轮。
	completed := corev1.TurnStatus_TURN_STATUS_COMPLETED
	empty := ""
	if _, err := store.AppendEventTx(ctx, "sess_3seg",
		&contracts.StoredEvent{TurnID: "turn_4", EventType: "assistant_message", TimestampUnixMs: baseTs + 13_000, Frame: &corev1.SessionServerFrame{TurnId: "turn_4"}},
		makeTextMessage("m_a_4", "sess_3seg", "turn_4", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, "pi reply 4", nil, baseTs+13_000),
		&contracts.SessionStatusUpdate{ActiveTurnID: &empty, TurnStatus: &completed, UpdatedUnixMs: baseTs + 13_000},
	); err != nil {
		t.Fatalf("AppendEventTx(m_a_4): %v", err)
	}
	if err := store.RecordTurnSegment(ctx, contracts.TurnSegmentRecord{
		SessionID:     "sess_3seg",
		TurnID:        "turn_5",
		SegmentID:     2,
		ProviderID:    "pi",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		ModelProvider: "anthropic",
		ModelID:       "claude-sonnet-4",
		CreatedUnixMs: baseTs + 14_000,
	}); err != nil {
		t.Fatalf("RecordTurnSegment(turn_5): %v", err)
	}
	if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID:       "sess_3seg",
		TurnID:          "turn_5",
		Message:         makeTextMessage("m_u_5", "sess_3seg", "turn_5", corev1.MessageRole_MESSAGE_ROLE_USER, "继续优化", piModel, baseTs+14_000),
		TimestampUnixMs: baseTs + 14_000,
	}); err != nil {
		t.Fatalf("CommitTurnTx(turn_5): %v", err)
	}
	if _, err := store.AppendEventTx(ctx, "sess_3seg",
		&contracts.StoredEvent{TurnID: "turn_5", EventType: "assistant_message", TimestampUnixMs: baseTs + 15_000, Frame: &corev1.SessionServerFrame{TurnId: "turn_5"}},
		makeTextMessage("m_a_5", "sess_3seg", "turn_5", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, "pi reply 5", nil, baseTs+15_000),
		&contracts.SessionStatusUpdate{ActiveTurnID: &empty, TurnStatus: &completed, UpdatedUnixMs: baseTs + 15_000},
	); err != nil {
		t.Fatalf("AppendEventTx(m_a_5): %v", err)
	}

	// 3. 第二次接续：Pi(42) → Codex(87)（摘要接续）。
	prep2, err := store.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        "sess_3seg",
		ExpectedSourceID: 2,
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:     "codex",
			HarnessKind:    corev1.HarnessKind_HARNESS_KIND_CODEX,
			ModelProvider:  "openai",
			ModelID:        "gpt-5.3-codex",
			RecipientLabel: "OpenAI · 工作账号",
			NamespaceKey:   "codex:iso_a:acct_1",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:          "op_2",
			Mode:                 corev1.ContinuationMode_CONTINUATION_MODE_SUMMARY,
			HistoryVersion:       "hv_2",
			CutoffTurnID:         "turn_5",
			CutoffSeq:            11,
			RequestDigestSHA256:  "digest_op_2",
			RecipientFingerprint: "fp_codex",
		},
		TimestampUnixMs: baseTs + 20_000,
	})
	if err != nil {
		t.Fatalf("PrepareContinuationSegmentTx(op_2): %v", err)
	}
	if prep2.SourceSegmentID != 2 || prep2.TargetSegmentID != 3 {
		t.Fatalf("expected seg 2 -> 3, got %d -> %d", prep2.SourceSegmentID, prep2.TargetSegmentID)
	}
	if err := store.UpdateContinuationDispatchingTx(ctx, "sess_3seg", "op_2", 3, "87", "", `{"mode":"app-server"}`, "turn_6", baseTs+21_000); err != nil {
		t.Fatalf("UpdateContinuationDispatchingTx(op_2): %v", err)
	}
	codexModel2 := &corev1.RequestedModel{ModelProvider: "openai", ModelId: "gpt-5.3-codex"}
	if _, err := store.CommitContinuationSegmentTx(ctx, contracts.CommitContinuationSegmentParams{
		SessionID:        "sess_3seg",
		OperationID:      "op_2",
		SourceSegmentID:  2,
		TargetSegmentID:  3,
		TargetExternalID: "87",
		TargetTurnID:     "turn_6",
		Marker: &contracts.ContinuationMarkerRecord{
			FirstTurnID:             "turn_6",
			Mode:                    corev1.ContinuationMode_CONTINUATION_MODE_SUMMARY,
			IncludedTurnCount:       5,
			ThroughTurnID:           "turn_5",
			IncludedAttachmentNames: []string{"diagram.png"},
			OmittedAttachmentNames:  []string{"large.zip"},
			ConfirmedSummaryText:    "当前目标：完成 W1A；已确认：三段映射模型。",
		},
		UserMessage: makeTextMessage("m_u_6", "sess_3seg", "turn_6", corev1.MessageRole_MESSAGE_ROLE_USER, "继续收尾", codexModel2, baseTs+22_000),
		CommittedEvent: &contracts.StoredEvent{
			EventType:       "continuation_committed",
			TimestampUnixMs: baseTs + 22_000,
			Frame: &corev1.SessionServerFrame{
				Event: &corev1.SessionServerFrame_ContinuationCommitted{
					ContinuationCommitted: &corev1.ContinuationCommittedEvent{},
				},
			},
		},
		UserTurnCommittedEvent: &contracts.StoredEvent{
			TurnID:          "turn_6",
			EventType:       "user_turn_committed",
			TimestampUnixMs: baseTs + 22_000,
			Frame: &corev1.SessionServerFrame{
				TurnId: "turn_6",
				Event: &corev1.SessionServerFrame_UserTurnCommitted{
					UserTurnCommitted: &corev1.UserTurnCommittedEvent{
						MessageId:      "m_u_6",
						Prompt:         "继续收尾",
						RequestedModel: codexModel2,
					},
				},
			},
		},
		TimestampUnixMs: baseTs + 22_000,
	}); err != nil {
		t.Fatalf("CommitContinuationSegmentTx(op_2): %v", err)
	}

	// 4. 模拟 Daemon 重启：关闭并重新打开 SQLite。
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen Open: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	// 重启后仅恢复唯一 active 的第 3 段（Codex:87）。
	activeSeg, err := reopened.GetActiveSessionSegment(ctx, "sess_3seg")
	if err != nil {
		t.Fatalf("GetActiveSessionSegment: %v", err)
	}
	if activeSeg == nil || activeSeg.SegmentID != 3 || activeSeg.ProviderID != "codex" || activeSeg.ExternalSessionID != "87" {
		t.Fatalf("expected active segment 3 (codex:87), got %+v", activeSeg)
	}

	segs, err := reopened.ListSessionSegments(ctx, "sess_3seg")
	if err != nil || len(segs) != 3 {
		t.Fatalf("expected 3 segments, got len=%d err=%v", len(segs), err)
	}
	if segs[0].State != contracts.SessionSegmentStateClosed || segs[0].ExternalSessionID != "42" || segs[0].ProviderID != "codex" {
		t.Fatalf("unexpected seg 1: %+v", segs[0])
	}
	if segs[1].State != contracts.SessionSegmentStateClosed || segs[1].ExternalSessionID != "42" || segs[1].ProviderID != "pi" {
		t.Fatalf("unexpected seg 2: %+v", segs[1])
	}
	if segs[2].State != contracts.SessionSegmentStateActive || segs[2].ExternalSessionID != "87" || segs[2].ProviderID != "codex" {
		t.Fatalf("unexpected seg 3: %+v", segs[2])
	}

	// 验证快照水合：每条消息准确还原其所在运行段的 SegmentID/ProviderID/HarnessKind，且返回全部 2 条切换标记。
	snap, err := reopened.GetSnapshotDataWindow(ctx, "sess_3seg", 20, 50)
	if err != nil {
		t.Fatalf("GetSnapshotDataWindow: %v", err)
	}
	if snap.Session.ActiveSegmentID != 3 || snap.Session.SegmentCount != 3 || snap.ActiveContinuation != nil {
		t.Fatalf("unexpected snapshot session state: active=%d count=%d activeOp=%v",
			snap.Session.ActiveSegmentID, snap.Session.SegmentCount, snap.ActiveContinuation)
	}
	if len(snap.ContinuationMarkers) != 2 {
		t.Fatalf("expected 2 continuation markers in snapshot, got %d", len(snap.ContinuationMarkers))
	}
	if snap.ContinuationMarkers[0].FirstTurnId != "turn_4" || snap.ContinuationMarkers[0].Mode != corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT {
		t.Fatalf("unexpected marker 0: %+v", snap.ContinuationMarkers[0])
	}
	m2 := snap.ContinuationMarkers[1]
	if m2.FirstTurnId != "turn_6" ||
		m2.Mode != corev1.ContinuationMode_CONTINUATION_MODE_SUMMARY ||
		m2.ConfirmedSummaryText != "当前目标：完成 W1A；已确认：三段映射模型。" ||
		len(m2.IncludedAttachmentNames) != 1 || m2.IncludedAttachmentNames[0] != "diagram.png" ||
		len(m2.OmittedAttachmentNames) != 1 || m2.OmittedAttachmentNames[0] != "large.zip" {
		t.Fatalf("unexpected marker 1: %+v", m2)
	}

	expectedSegByTurn := map[string]struct {
		segID uint64
		prov  string
		kind  corev1.HarnessKind
	}{
		"turn_1": {1, "codex", corev1.HarnessKind_HARNESS_KIND_CODEX},
		"turn_2": {1, "codex", corev1.HarnessKind_HARNESS_KIND_CODEX},
		"turn_3": {1, "codex", corev1.HarnessKind_HARNESS_KIND_CODEX},
		"turn_4": {2, "pi", corev1.HarnessKind_HARNESS_KIND_PI},
		"turn_5": {2, "pi", corev1.HarnessKind_HARNESS_KIND_PI},
		"turn_6": {3, "codex", corev1.HarnessKind_HARNESS_KIND_CODEX},
	}
	for _, m := range snap.Messages {
		want, ok := expectedSegByTurn[m.TurnID]
		if !ok {
			t.Fatalf("unexpected turn_id %q", m.TurnID)
		}
		if m.SegmentID != want.segID || m.SegmentProviderID != want.prov || m.SegmentHarnessKind != want.kind {
			t.Fatalf("msg %s (turn %s): want seg=%d/%s/%v, got %d/%s/%v",
				m.MessageID, m.TurnID, want.segID, want.prov, want.kind, m.SegmentID, m.SegmentProviderID, m.SegmentHarnessKind)
		}
	}

	// 验证 ListSessionMessages 分页精确携带本页对应的切换标记。
	page1, err := reopened.ListSessionMessages(ctx, "sess_3seg", 0, 3)
	if err != nil {
		t.Fatalf("ListSessionMessages(page1): %v", err)
	}
	// 最新 3 条消息：m_u_5(turn_5), m_a_5(turn_5), m_u_6(turn_6) -> 应仅包含 turn_6 的 marker。
	if len(page1.ContinuationMarkers) != 1 || page1.ContinuationMarkers[0].FirstTurnId != "turn_6" {
		t.Fatalf("expected only turn_6 marker in page1, got %+v", page1.ContinuationMarkers)
	}
	page2, err := reopened.ListSessionMessages(ctx, "sess_3seg", page1.OldestSeq, 3)
	if err != nil {
		t.Fatalf("ListSessionMessages(page2): %v", err)
	}
	// 次新 3 条消息：m_a_3(turn_3), m_u_4(turn_4), m_a_4(turn_4) -> 应仅包含 turn_4 的 marker。
	if len(page2.ContinuationMarkers) != 1 || page2.ContinuationMarkers[0].FirstTurnId != "turn_4" {
		t.Fatalf("expected only turn_4 marker in page2, got %+v", page2.ContinuationMarkers)
	}
}

// TestPrepareContinuationIdempotencyAndConflict 验证同操作同摘要幂等、同操作异摘要冲突及并发段冲突。
func TestPrepareContinuationIdempotencyAndConflict(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_idem",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:    "codex",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	params := contracts.PrepareContinuationSegmentParams{
		SessionID:        "sess_idem",
		InitialNamespace: "codex:default",
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:   "pi",
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_PI,
			NamespaceKey: "pi:default",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:         "op_same",
			Mode:                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
			RequestDigestSHA256: "sha256_aaa",
		},
	}

	res1, err := store.PrepareContinuationSegmentTx(ctx, params)
	if err != nil || res1.Duplicate {
		t.Fatalf("first prepare failed: res=%+v err=%v", res1, err)
	}

	// 同 operation_id + 同 request_digest_sha256 -> Duplicate: true。
	res2, err := store.PrepareContinuationSegmentTx(ctx, params)
	if err != nil {
		t.Fatalf("idempotent prepare failed: %v", err)
	}
	if !res2.Duplicate || res2.SourceSegmentID != res1.SourceSegmentID || res2.TargetSegmentID != res1.TargetSegmentID {
		t.Fatalf("expected Duplicate=true with identical segments, got %+v", res2)
	}

	// 同 operation_id + 不同 request_digest_sha256 -> ErrAlreadyExists。
	badDigest := params
	badDigest.Operation.RequestDigestSHA256 = "sha256_bbb"
	if _, err := store.PrepareContinuationSegmentTx(ctx, badDigest); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists on digest mismatch, got %v", err)
	}

	// 不同 operation_id 但已有 preparing 段 -> ErrPreconditionFailed。
	otherOp := params
	otherOp.Operation.OperationID = "op_concurrent"
	if _, err := store.PrepareContinuationSegmentTx(ctx, otherOp); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on concurrent preparing segment, got %v", err)
	}

	// ExpectedSourceID 不匹配 -> ErrPreconditionFailed。
	badSrc := otherOp
	badSrc.ExpectedSourceID = 99
	if _, err := store.PrepareContinuationSegmentTx(ctx, badSrc); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on wrong ExpectedSourceID, got %v", err)
	}
}

// TestLazyBackfillEdgeCases 覆盖存量懒回填的全部边界：空库、无外部 ID、回退分支、历史模型未知不倒填、中途失败整事务回滚。
func TestLazyBackfillEdgeCases(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)
	now := time.Now().UnixMilli()

	// 子场景 A：空会话且无 external_session_id。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_empty",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ProviderID:    "bamboo",
	}); err != nil {
		t.Fatalf("CreateSession(empty): %v", err)
	}
	resEmpty, err := store.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        "sess_empty",
		InitialNamespace: "bamboo:acct_1",
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:   "codex",
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CODEX,
			NamespaceKey: "codex:acct_1",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:         "op_empty",
			RequestDigestSHA256: "d_empty",
		},
	})
	if err != nil || resEmpty.SourceSegmentID != 1 || resEmpty.TargetSegmentID != 2 {
		t.Fatalf("empty session lazy backfill failed: res=%+v err=%v", resEmpty, err)
	}
	seg1Empty, err := store.GetActiveSessionSegment(ctx, "sess_empty")
	if err != nil || seg1Empty == nil || seg1Empty.ExternalSessionID != "" {
		t.Fatalf("expected seg1 with empty extID, got %+v err=%v", seg1Empty, err)
	}

	// 子场景 B：存量有历史消息（含：有 RequestedModel、无 RequestedModel 且当前会话已切新模型、被回退软归档轮次）。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_legacy_hist",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:    "codex",
		ModelProvider: "openai",
		ModelID:       "gpt-5-current-should-not-backfill",
	}); err != nil {
		t.Fatalf("CreateSession(hist): %v", err)
	}
	// turn_known 带有历史 RequestedModel。
	if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID: "sess_legacy_hist",
		TurnID:    "turn_known",
		Message: makeTextMessage("m_known", "sess_legacy_hist", "turn_known", corev1.MessageRole_MESSAGE_ROLE_USER, "hi",
			&corev1.RequestedModel{ModelProvider: "openai", ModelId: "gpt-4.1-old"}, now),
		TimestampUnixMs: now,
	}); err != nil {
		t.Fatalf("CommitTurnTx(turn_known): %v", err)
	}
	// turn_unknown 缺失 RequestedModel（不得用当前模型 gpt-5-current-should-not-backfill 倒填）。
	if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID:       "sess_legacy_hist",
		TurnID:          "turn_unknown",
		Message:         makeTextMessage("m_unknown", "sess_legacy_hist", "turn_unknown", corev1.MessageRole_MESSAGE_ROLE_USER, "no model", nil, now+10),
		TimestampUnixMs: now + 10,
	}); err != nil {
		t.Fatalf("CommitTurnTx(turn_unknown): %v", err)
	}
	// turn_rolled_back 被回退软归档（superseded_by_seq > 0），不得回填进 session_turn_segments。
	if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID:       "sess_legacy_hist",
		TurnID:          "turn_rolled_back",
		Message:         makeTextMessage("m_rb", "sess_legacy_hist", "turn_rolled_back", corev1.MessageRole_MESSAGE_ROLE_USER, "undo me", nil, now+20),
		TimestampUnixMs: now + 20,
	}); err != nil {
		t.Fatalf("CommitTurnTx(turn_rolled_back): %v", err)
	}
	if _, err := store.CommitRollbackTx(ctx, contracts.CommitRollbackParams{
		SessionID:         "sess_legacy_hist",
		RolledBackTurnIDs: []string{"turn_rolled_back"},
		TimestampUnixMs:   now + 30,
	}); err != nil {
		t.Fatalf("CommitRollbackTx: %v", err)
	}

	// 子场景 C：先注入一次句柄冲突导致候选段插入失败，断言懒回填第 1 段也整体回滚（0 残留）。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_holder",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		ProviderID:    "pi",
	}); err != nil {
		t.Fatalf("CreateSession(holder): %v", err)
	}
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, external_session_id, state, created_unix_ms
) VALUES ('sess_holder', 1, 0, 'pi', ?, 'pi:shared_ns', 'taken_handle', 'active', ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_PI), now,
	); err != nil {
		t.Fatalf("seed holder segment: %v", err)
	}

	if _, err := store.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        "sess_legacy_hist",
		InitialNamespace: "codex:hist_ns",
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:        "pi",
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_PI,
			NamespaceKey:      "pi:shared_ns",
			ExternalSessionID: "taken_handle",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:         "op_fail_midway",
			RequestDigestSHA256: "d_fail",
		},
	}); err == nil {
		t.Fatalf("expected handle collision to fail PrepareContinuationSegmentTx")
	}
	segsAfterFail, err := store.ListSessionSegments(ctx, "sess_legacy_hist")
	if err != nil || len(segsAfterFail) != 0 {
		t.Fatalf("expected lazy backfill rolled back completely on failure, got %d segments (err=%v)", len(segsAfterFail), err)
	}

	// 换用合法句柄重试，验证懒回填精确落盘。
	if _, err := store.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        "sess_legacy_hist",
		InitialNamespace: "codex:hist_ns",
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:   "pi",
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_PI,
			NamespaceKey: "pi:shared_ns",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:         "op_retry_ok",
			RequestDigestSHA256: "d_ok",
		},
	}); err != nil {
		t.Fatalf("retry PrepareContinuationSegmentTx failed: %v", err)
	}

	tsKnown, err := store.GetTurnSegment(ctx, "sess_legacy_hist", "turn_known")
	if err != nil || tsKnown == nil || tsKnown.SegmentID != 1 || tsKnown.ModelProvider != "openai" || tsKnown.ModelID != "gpt-4.1-old" {
		t.Fatalf("expected turn_known to keep historical model gpt-4.1-old, got %+v err=%v", tsKnown, err)
	}
	tsUnknown, err := store.GetTurnSegment(ctx, "sess_legacy_hist", "turn_unknown")
	if err != nil || tsUnknown == nil || tsUnknown.SegmentID != 1 || tsUnknown.ModelProvider != "" || tsUnknown.ModelID != "" {
		t.Fatalf("expected turn_unknown to leave model empty (not backfilled with current model), got %+v err=%v", tsUnknown, err)
	}
	tsRolled, err := store.GetTurnSegment(ctx, "sess_legacy_hist", "turn_rolled_back")
	if err != nil || tsRolled != nil {
		t.Fatalf("expected rolled-back turn NOT backfilled, got %+v err=%v", tsRolled, err)
	}
}

// TestStreamActiveMessagesCompositeCursorSameSeqAcrossPages 验证复合游标 (seq, created_unix_ms, message_id)
// 在同 seq 多消息跨页时零重复、零遗漏，且严格排除 superseded 与超出 cutoffSeq 的消息。
func TestStreamActiveMessagesCompositeCursorSameSeqAcrossPages(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_cursor",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:    "codex",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 准备段 1 与轮次归属以便验证水合。
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, state, created_unix_ms
) VALUES ('sess_cursor', 1, 0, 'codex', ?, 'codex:ns', 'active', 1000)`,
		int32(corev1.HarnessKind_HARNESS_KIND_CODEX),
	); err != nil {
		t.Fatalf("seed segment: %v", err)
	}
	for _, tid := range []string{"t1", "t2", "t3"} {
		if err := store.RecordTurnSegment(ctx, contracts.TurnSegmentRecord{
			SessionID:   "sess_cursor",
			TurnID:      tid,
			SegmentID:   1,
			ProviderID:  "codex",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX,
		}); err != nil {
			t.Fatalf("RecordTurnSegment(%s): %v", tid, err)
		}
	}

	// 构造 6 条有效消息（其中 seq=5 上有 3 条消息，且 m_5_a 与 m_5_b 同 seq 同 created_unix_ms），
	// 外加 1 条已软归档消息（superseded_by_seq=9）与 1 条超过 cutoffSeq=6 的消息（seq=7）。
	type seedMsg struct {
		id         string
		turnID     string
		seq        int64
		createdMs  int64
		superseded int64
	}
	seeds := []seedMsg{
		{"m_1", "t1", 1, 1000, 0},
		{"m_5_b", "t2", 5, 2000, 0},
		{"m_5_a", "t2", 5, 2000, 0}, // 同 seq=5 同 created=2000，按 message_id 应排在 m_5_b 前
		{"m_5_c", "t2", 5, 2001, 0}, // 同 seq=5 但 created 更大
		{"m_5_sup", "t2", 5, 2002, 9}, // 被回退，必须排除
		{"m_6_a", "t3", 6, 3000, 0},
		{"m_6_b", "t3", 6, 3001, 0},
		{"m_7_after", "t3", 7, 4000, 0}, // 超过 cutoffSeq=6，必须排除
	}
	for _, sm := range seeds {
		msg := makeTextMessage(sm.id, "sess_cursor", sm.turnID, corev1.MessageRole_MESSAGE_ROLE_USER, sm.id, nil, sm.createdMs)
		raw, err := proto.Marshal(msg.ToProto())
		if err != nil {
			t.Fatalf("marshal %s: %v", sm.id, err)
		}
		if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO messages (message_id, session_id, turn_id, role, blocks_proto, seq, created_unix_ms, superseded_by_seq)
VALUES (?, 'sess_cursor', ?, ?, ?, ?, ?, ?)`,
			sm.id, sm.turnID, int32(msg.Role), raw, sm.seq, sm.createdMs, sm.superseded,
		); err != nil {
			t.Fatalf("insert seed msg %s: %v", sm.id, err)
		}
	}

	var gotIDs []string
	var cursor *contracts.ActiveMessageCursor
	pages := 0
	for {
		batch, next, hasMore, err := store.StreamActiveMessagesForContinuation(ctx, "sess_cursor", 6, cursor, 2)
		if err != nil {
			t.Fatalf("StreamActiveMessagesForContinuation(page %d): %v", pages, err)
		}
		pages++
		for _, m := range batch {
			gotIDs = append(gotIDs, m.MessageID)
			if m.SegmentID != 1 || m.SegmentProviderID != "codex" || m.SegmentHarnessKind != corev1.HarnessKind_HARNESS_KIND_CODEX {
				t.Fatalf("msg %s missing segment hydration: %+v", m.MessageID, m)
			}
		}
		if !hasMore {
			break
		}
		cursor = next
		if pages > 10 {
			t.Fatalf("pagination did not terminate")
		}
	}

	wantOrder := []string{"m_1", "m_5_a", "m_5_b", "m_5_c", "m_6_a", "m_6_b"}
	if len(gotIDs) != len(wantOrder) {
		t.Fatalf("want %v, got %v", wantOrder, gotIDs)
	}
	for i := range wantOrder {
		if gotIDs[i] != wantOrder[i] {
			t.Fatalf("index %d: want %s, got %s (full=%v)", i, wantOrder[i], gotIDs[i], gotIDs)
		}
	}
}

// TestCommitFailureRollbackAndFailOrIsolate 验证原子换段失败回滚及 FailOrIsolateContinuationTx（含 reconcile_required → cancelled 与入队清理）。
func TestCommitFailureRollbackAndFailOrIsolate(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)
	now := time.Now().UnixMilli()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess_iso",
		WorkspaceRoot:     "/tmp/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:        "codex",
		ExternalSessionID: "codex_src",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	prep, err := store.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        "sess_iso",
		InitialNamespace: "codex:ns1",
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:   "pi",
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_PI,
			NamespaceKey: "pi:ns2",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:         "op_iso",
			Mode:                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
			RequestDigestSHA256: "dig_iso",
		},
		TimestampUnixMs: now,
	})
	if err != nil {
		t.Fatalf("PrepareContinuationSegmentTx: %v", err)
	}
	if err := store.UpdateContinuationDispatchingTx(ctx, "sess_iso", "op_iso", prep.TargetSegmentID, "pi_orphan_1", "", `{}`, "turn_new", now+100); err != nil {
		t.Fatalf("UpdateContinuationDispatchingTx: %v", err)
	}

	// 错误的 SourceSegmentID 提交必须失败并完全回滚，源段仍保持 active。
	if _, err := store.CommitContinuationSegmentTx(ctx, contracts.CommitContinuationSegmentParams{
		SessionID:       "sess_iso",
		OperationID:     "op_iso",
		SourceSegmentID: 999,
		TargetSegmentID: prep.TargetSegmentID,
		TargetTurnID:    "turn_new",
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on wrong source segment, got %v", err)
	}
	activeSeg, err := store.GetActiveSessionSegment(ctx, "sess_iso")
	if err != nil || activeSeg == nil || activeSeg.SegmentID != 1 {
		t.Fatalf("expected source segment 1 still active after failed commit, got %+v err=%v", activeSeg, err)
	}

	// 进入 reconcile_required 核对态：候选段隔离、但操作仍属于未终结（ListOpenContinuations/GetSnapshotDataWindow 可见）。
	if err := store.FailOrIsolateContinuationTx(
		ctx,
		"sess_iso",
		"op_iso",
		prep.TargetSegmentID,
		corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED,
		corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_RECONCILE_PENDING,
		"dispatch ack timed out",
		nil,
		now+200,
	); err != nil {
		t.Fatalf("FailOrIsolateContinuationTx(reconcile_required): %v", err)
	}

	openOp, err := store.GetLatestOpenContinuation(ctx, "sess_iso")
	if err != nil || openOp == nil || openOp.Phase != corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED {
		t.Fatalf("expected open reconcile_required op, got %+v err=%v", openOp, err)
	}
	allOpen, err := store.ListOpenContinuations(ctx)
	if err != nil || len(allOpen) != 1 || allOpen[0].OperationID != "op_iso" {
		t.Fatalf("expected 1 open continuation across DB, got %+v err=%v", allOpen, err)
	}
	snap, err := store.GetSnapshotDataWindow(ctx, "sess_iso", 10, 10)
	if err != nil || snap.ActiveContinuation == nil || snap.ActiveContinuation.Phase != corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED {
		t.Fatalf("expected snapshot ActiveContinuation=reconcile_required, got %+v err=%v", snap, err)
	}

	// 用户选择「结束核对，保留原渠道」→ 收敛为 cancelled 并同事务入队清理。
	if err := store.FailOrIsolateContinuationTx(
		ctx,
		"sess_iso",
		"op_iso",
		prep.TargetSegmentID,
		corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
		corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED,
		"",
		&contracts.PendingExternalPurge{
			PurgeID:           "purge_iso_1",
			OriginSessionID:   "sess_iso",
			ProviderID:        "pi",
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_PI,
			NamespaceKey:      "pi:ns2",
			ExternalSessionID: "pi_orphan_1",
		},
		now+300,
	); err != nil {
		t.Fatalf("FailOrIsolateContinuationTx(cancelled): %v", err)
	}

	if openAfter, err := store.GetLatestOpenContinuation(ctx, "sess_iso"); err != nil || openAfter != nil {
		t.Fatalf("expected no open continuation after cancel, got %+v err=%v", openAfter, err)
	}
	segs, err := store.ListSessionSegments(ctx, "sess_iso")
	if err != nil || len(segs) != 2 || segs[1].State != contracts.SessionSegmentStateIsolated {
		t.Fatalf("expected segment 2 isolated, got %+v err=%v", segs, err)
	}
	purges, err := store.ListDueExternalPurges(ctx, now+1000, 10)
	if err != nil || len(purges) != 1 || purges[0].PurgeID != "purge_iso_1" || purges[0].DedupKey != "pi:ns2\x00pi_orphan_1" {
		t.Fatalf("expected isolated purge enqueued with dedup_key, got %+v err=%v", purges, err)
	}
}

// TestUnifiedHandleSyncRollbackMarkersAndSummaryUsage 验证统一句柄写入口、段级用量记账、
// 回退/重做同步软归档恢复切换标记及摘要调用独立入账 usage_turn_ledger。
func TestUnifiedHandleSyncRollbackMarkersAndSummaryUsage(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)
	now := time.Now().UnixMilli()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess_sync",
		WorkspaceRoot:     "/tmp/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:        "codex",
		ExternalSessionID: "ext_s1",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 准备并提交切换到段 2（Pi）。
	prep, err := store.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        "sess_sync",
		InitialNamespace: "codex:ns",
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:   "pi",
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_PI,
			ModelProvider: "anthropic",
			ModelID:      "claude-sonnet-4",
			NamespaceKey: "pi:ns",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:         "op_sync",
			RequestDigestSHA256: "d_sync",
		},
		TimestampUnixMs: now,
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if _, err := store.CommitContinuationSegmentTx(ctx, contracts.CommitContinuationSegmentParams{
		SessionID:        "sess_sync",
		OperationID:      "op_sync",
		SourceSegmentID:  prep.SourceSegmentID,
		TargetSegmentID:  prep.TargetSegmentID,
		TargetExternalID: "ext_s2_v1",
		TargetTurnID:     "turn_seg2_1",
		UserMessage:      makeTextMessage("m_s2_1", "sess_sync", "turn_seg2_1", corev1.MessageRole_MESSAGE_ROLE_USER, "hello pi", nil, now+10),
		TimestampUnixMs:  now + 10,
	}); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// 1. AppendEventTx 使用过期段号 ExpectedSegmentID=1 必须被拒绝。
	staleSeg := uint64(1)
	newExt := "ext_s2_v2"
	if _, err := store.AppendEventTx(ctx, "sess_sync", nil, nil, &contracts.SessionStatusUpdate{
		ExpectedSegmentID: &staleSeg,
		ExternalSessionID: &newExt,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for stale ExpectedSegmentID=1, got %v", err)
	}

	// 使用正确段号 ExpectedSegmentID=2 更新句柄并按 SegmentProviderID/SegmentHarnessKind 记账。
	validSeg := uint64(2)
	segProv := "pi"
	segKind := corev1.HarnessKind_HARNESS_KIND_PI
	if _, err := store.AppendEventTx(ctx, "sess_sync",
		&contracts.StoredEvent{TurnID: "turn_seg2_1", EventType: "usage_updated", TimestampUnixMs: now + 20, Frame: &corev1.SessionServerFrame{TurnId: "turn_seg2_1"}},
		nil,
		&contracts.SessionStatusUpdate{
			ExpectedSegmentID:  &validSeg,
			ExternalSessionID:  &newExt,
			SegmentProviderID:  &segProv,
			SegmentHarnessKind: &segKind,
			UsageDelta: &contracts.UsageTotals{
				InputTokens:  1200,
				OutputTokens: 300,
				CostUSD:      0.015,
			},
			UpdatedUnixMs: now + 20,
		},
	); err != nil {
		t.Fatalf("AppendEventTx(validSeg=2): %v", err)
	}

	activeSeg, err := store.GetActiveSessionSegment(ctx, "sess_sync")
	if err != nil || activeSeg.ExternalSessionID != "ext_s2_v2" {
		t.Fatalf("expected active segment external_session_id synced to ext_s2_v2, got %+v err=%v", activeSeg, err)
	}

	// 2. UpdateSessionMeta 同步更新活跃段句柄与模型，且拒绝过期的 ActiveSegmentID。
	sessRec, err := store.GetSession(ctx, "sess_sync")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	sessRec.ActiveSegmentID = 1 // 故意传过期段号
	sessRec.ExternalSessionID = "ext_should_fail"
	if err := store.UpdateSessionMeta(ctx, sessRec); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected UpdateSessionMeta reject stale ActiveSegmentID=1, got %v", err)
	}
	sessRec.ActiveSegmentID = 2
	sessRec.ExternalSessionID = "ext_s2_v3"
	sessRec.ModelID = "claude-opus-4"
	if err := store.UpdateSessionMeta(ctx, sessRec); err != nil {
		t.Fatalf("UpdateSessionMeta(valid seg 2): %v", err)
	}
	activeSeg, _ = store.GetActiveSessionSegment(ctx, "sess_sync")
	if activeSeg.ExternalSessionID != "ext_s2_v3" || activeSeg.ModelID != "claude-opus-4" {
		t.Fatalf("expected active segment synced by UpdateSessionMeta, got %+v", activeSeg)
	}

	// 3. CommitRollbackTx / CommitRedoTx：同步软归档/恢复切换标记，并校验 ExpectedSegmentID 与同步句柄。
	rbExt := "ext_s2_rb"
	if _, err := store.CommitRollbackTx(ctx, contracts.CommitRollbackParams{
		SessionID:            "sess_sync",
		RolledBackTurnIDs:    []string{"turn_seg2_1"},
		NewExternalSessionID: &rbExt,
		ExpectedSegmentID:    1, // 过期段号应失败
		TimestampUnixMs:      now + 30,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected CommitRollbackTx reject stale ExpectedSegmentID=1, got %v", err)
	}

	rbSeq, err := store.CommitRollbackTx(ctx, contracts.CommitRollbackParams{
		SessionID:            "sess_sync",
		RolledBackTurnIDs:    []string{"turn_seg2_1"},
		NewExternalSessionID: &rbExt,
		ExpectedSegmentID:    2,
		TimestampUnixMs:      now + 40,
	})
	if err != nil {
		t.Fatalf("CommitRollbackTx(valid): %v", err)
	}
	markersAfterRB, err := store.ListContinuationMarkers(ctx, "sess_sync")
	if err != nil || len(markersAfterRB) != 0 {
		t.Fatalf("expected marker soft-archived after rollback, got %+v err=%v", markersAfterRB, err)
	}
	activeSeg, _ = store.GetActiveSessionSegment(ctx, "sess_sync")
	if activeSeg.ExternalSessionID != "ext_s2_rb" {
		t.Fatalf("expected active segment handle synced to ext_s2_rb, got %+v", activeSeg)
	}

	redoExt := "ext_s2_redo"
	if _, err := store.CommitRedoTx(ctx, contracts.CommitRedoParams{
		SessionID:            "sess_sync",
		RollbackEventSeq:     rbSeq,
		RestoredTurnIDs:      []string{"turn_seg2_1"},
		NewExternalSessionID: &redoExt,
		ExpectedSegmentID:    2,
		TimestampUnixMs:      now + 50,
	}); err != nil {
		t.Fatalf("CommitRedoTx: %v", err)
	}
	markersAfterRedo, err := store.ListContinuationMarkers(ctx, "sess_sync")
	if err != nil || len(markersAfterRedo) != 1 || markersAfterRedo[0].FirstTurnID != "turn_seg2_1" {
		t.Fatalf("expected marker restored after redo, got %+v err=%v", markersAfterRedo, err)
	}
	activeSeg, _ = store.GetActiveSessionSegment(ctx, "sess_sync")
	if activeSeg.ExternalSessionID != "ext_s2_redo" {
		t.Fatalf("expected active segment handle synced to ext_s2_redo, got %+v", activeSeg)
	}

	// 4. RecordContinuationSummaryUsage 独立记入 usage_turn_ledger，不污染 messages 或覆盖对话轮次。
	if err := store.RecordContinuationSummaryUsage(ctx, contracts.UsageLedgerRecord{
		SessionID:      "sess_sync",
		TurnID:         "req_summary_1",
		ProviderID:     "bamboo",
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider:  "google",
		ModelID:        "gemini-2.5-flash",
		InputTokens:    4000,
		OutputTokens:   500,
		CostUSD:        0.004,
		CostSource:     contracts.UsageCostSourceReported,
		RecordedUnixMs: now + 60,
	}); err != nil {
		t.Fatalf("RecordContinuationSummaryUsage: %v", err)
	}

	var storedTurnID string
	if err := store.sqlDB.QueryRowContext(ctx,
		`SELECT turn_id FROM usage_turn_ledger WHERE session_id = 'sess_sync' AND provider_id = 'bamboo'`,
	).Scan(&storedTurnID); err != nil {
		t.Fatalf("query summary usage row: %v", err)
	}
	if storedTurnID != contracts.ContinuationSummaryTurnPrefix+"req_summary_1" {
		t.Fatalf("expected prefixed summary turn_id, got %q", storedTurnID)
	}

	overview, err := store.QueryUsageOverview(ctx, 0, 0)
	if err != nil {
		t.Fatalf("QueryUsageOverview: %v", err)
	}
	if overview.Summary.TotalTurns != 2 || overview.Summary.Total.InputTokens != 5200 || overview.Summary.Total.OutputTokens != 800 {
		t.Fatalf("unexpected usage overview totals: turns=%d in=%d out=%d",
			overview.Summary.TotalTurns, overview.Summary.Total.InputTokens, overview.Summary.Total.OutputTokens)
	}
	if overview.ByProvider["pi"] == nil || overview.ByProvider["bamboo"] == nil {
		t.Fatalf("expected both pi and bamboo in ByProvider, got %+v", overview.ByProvider)
	}
}

// TestArchiveCompactionProtectsSegmentHandlesAndOwnershipCheck 验证归档压实保护 session_segments 句柄
// 以及 IsExternalHandleOwnedByActiveSegment 的命名空间与状态隔离。
func TestArchiveCompactionProtectsSegmentHandlesAndOwnershipCheck(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)
	now := time.Now().UnixMilli()

	// 会话 A（将被归档压实）与会话 B（持有运行段句柄）。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess_arch_a",
		Title:             "arch A",
		WorkspaceRoot:     "/tmp/ws",
		EffectiveCWD:      "/tmp/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_PI,
		ProviderID:        "pi",
		ExternalSessionID: "pi_main_a",
		CreatedUnixMs:     now,
		UpdatedUnixMs:     now,
	}); err != nil {
		t.Fatalf("CreateSession(a): %v", err)
	}
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess_holder_b",
		Title:             "holder B",
		WorkspaceRoot:     "/tmp/ws",
		EffectiveCWD:      "/tmp/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_PI,
		ProviderID:        "pi",
		ExternalSessionID: "pi_main_b",
		CreatedUnixMs:     now,
		UpdatedUnixMs:     now,
	}); err != nil {
		t.Fatalf("CreateSession(b): %v", err)
	}

	// 会话 B 的运行段持有外部 ID "seg_protected_id" 与路径 "/tmp/pi/seg_protected.jsonl"（一个 active，一个 closed）。
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, external_session_id, external_session_path, state, created_unix_ms
) VALUES
	('sess_holder_b', 1, 0, 'pi', ?, 'pi:ns_b', 'seg_protected_id', '', 'closed', ?),
	('sess_holder_b', 2, 1, 'pi', ?, 'pi:ns_b', 'pi_main_b', '/tmp/pi/seg_protected.jsonl', 'active', ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_PI), now,
		int32(corev1.HarnessKind_HARNESS_KIND_PI), now,
	); err != nil {
		t.Fatalf("seed holder_b segments: %v", err)
	}

	// 给会话 A 写入 3 条检查点：受 seg.external_session_id 保护、受 seg.external_session_path 保护、无保护应清理。
	for _, cp := range []contracts.TurnRollbackAnchor{
		{SessionID: "sess_arch_a", TurnID: "t1", TurnSeq: 1, PreTurnExternalID: "seg_protected_id", Status: contracts.TurnCheckpointStatusActive, CreatedUnixMs: now},
		{SessionID: "sess_arch_a", TurnID: "t2", TurnSeq: 2, PreTurnExternalID: "other_id", PreTurnExternalPath: "/tmp/pi/seg_protected.jsonl", Status: contracts.TurnCheckpointStatusActive, CreatedUnixMs: now + 1},
		{SessionID: "sess_arch_a", TurnID: "t3", TurnSeq: 3, PreTurnExternalID: "unowned_id", PreTurnExternalPath: "/tmp/pi/unowned.jsonl", Status: contracts.TurnCheckpointStatusActive, CreatedUnixMs: now + 2},
	} {
		if err := store.SaveTurnCheckpoint(ctx, cp); err != nil {
			t.Fatalf("SaveTurnCheckpoint(%s): %v", cp.TurnID, err)
		}
	}

	// 归档并触发冷压缩。
	if err := store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
		SessionId:      "sess_arch_a",
		ArchivedUnixMs: now + 100,
		FrozenLatestSeq: 0,
	}}); err != nil {
		t.Fatalf("ArchiveSessions: %v", err)
	}
	if err := store.CompactArchivedSessions(ctx, now+200); err != nil {
		t.Fatalf("CompactArchivedSessions: %v", err)
	}

	due, err := store.ListDueExternalPurges(ctx, now+10_000, 10)
	if err != nil {
		t.Fatalf("ListDueExternalPurges: %v", err)
	}
	if len(due) != 1 || due[0].ExternalSessionID != "unowned_id" {
		t.Fatalf("expected only unowned_id to be purged while segment handles protected, got %+v", due)
	}

	// 验证 IsExternalHandleOwnedByActiveSegment：
	// active 段匹配返回 true；closed 段返回 false；不同 namespace 同 ID 返回 false。
	ownedActive, err := store.IsExternalHandleOwnedByActiveSegment(ctx, "pi:ns_b", "pi_main_b", "")
	if err != nil || !ownedActive {
		t.Fatalf("expected active handle owned=true, got %v err=%v", ownedActive, err)
	}
	ownedByPath, err := store.IsExternalHandleOwnedByActiveSegment(ctx, "pi:ns_b", "", "/tmp/pi/seg_protected.jsonl")
	if err != nil || !ownedByPath {
		t.Fatalf("expected active path handle owned=true, got %v err=%v", ownedByPath, err)
	}
	ownedClosed, err := store.IsExternalHandleOwnedByActiveSegment(ctx, "pi:ns_b", "seg_protected_id", "")
	if err != nil || ownedClosed {
		t.Fatalf("expected closed segment handle owned=false, got %v err=%v", ownedClosed, err)
	}
	ownedOtherNS, err := store.IsExternalHandleOwnedByActiveSegment(ctx, "codex:other_ns", "pi_main_b", "")
	if err != nil || ownedOtherNS {
		t.Fatalf("expected different namespace same handle owned=false, got %v err=%v", ownedOtherNS, err)
	}
}

// TestDeleteSessionWithThreeSegmentPurgesAndCascade 验证三段会话删除原子入队 3 条带命名空间清理任务并级联清空全部 4 张表。
func TestDeleteSessionWithThreeSegmentPurgesAndCascade(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)
	now := time.Now().UnixMilli()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess_del_3seg",
		WorkspaceRoot:     "/tmp/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:        "codex",
		ExternalSessionID: "42",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 建立三段记录 + 轮次归属 + 接续操作 + 标记。
	p1, err := store.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        "sess_del_3seg",
		InitialNamespace: "codex:iso_a:acct_1",
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:   "pi",
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_PI,
			NamespaceKey: "pi:iso_b:acct_2",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:         "op_d1",
			RequestDigestSHA256: "dd1",
		},
		TimestampUnixMs: now,
	})
	if err != nil {
		t.Fatalf("prep1: %v", err)
	}
	if _, err := store.CommitContinuationSegmentTx(ctx, contracts.CommitContinuationSegmentParams{
		SessionID:        "sess_del_3seg",
		OperationID:      "op_d1",
		SourceSegmentID:  p1.SourceSegmentID,
		TargetSegmentID:  p1.TargetSegmentID,
		TargetExternalID: "42",
		TargetTurnID:     "t_d1",
		TimestampUnixMs:  now + 10,
	}); err != nil {
		t.Fatalf("commit1: %v", err)
	}
	p2, err := store.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        "sess_del_3seg",
		ExpectedSourceID: 2,
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:   "codex",
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CODEX,
			NamespaceKey: "codex:iso_a:acct_1",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:         "op_d2",
			RequestDigestSHA256: "dd2",
		},
		TimestampUnixMs: now + 20,
	})
	if err != nil {
		t.Fatalf("prep2: %v", err)
	}
	if _, err := store.CommitContinuationSegmentTx(ctx, contracts.CommitContinuationSegmentParams{
		SessionID:        "sess_del_3seg",
		OperationID:      "op_d2",
		SourceSegmentID:  p2.SourceSegmentID,
		TargetSegmentID:  p2.TargetSegmentID,
		TargetExternalID: "87",
		TargetTurnID:     "t_d2",
		TimestampUnixMs:  now + 30,
	}); err != nil {
		t.Fatalf("commit2: %v", err)
	}

	purges := []contracts.PendingExternalPurge{
		{
			PurgeID:           "purge_seg1",
			OriginSessionID:   "sess_del_3seg",
			ProviderID:        "codex",
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
			NamespaceKey:      "codex:iso_a:acct_1",
			ExternalSessionID: "42",
		},
		{
			PurgeID:           "purge_seg2",
			OriginSessionID:   "sess_del_3seg",
			ProviderID:        "pi",
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_PI,
			NamespaceKey:      "pi:iso_b:acct_2",
			ExternalSessionID: "42",
		},
		{
			PurgeID:           "purge_seg3",
			OriginSessionID:   "sess_del_3seg",
			ProviderID:        "codex",
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
			NamespaceKey:      "codex:iso_a:acct_1",
			ExternalSessionID: "87",
		},
	}

	if err := store.DeleteSessionWithPurges(ctx, "sess_del_3seg", purges); err != nil {
		t.Fatalf("DeleteSessionWithPurges(3 segments): %v", err)
	}

	// 验证全部 4 张关系表均级联清空。
	for _, tbl := range []string{
		"session_segments",
		"session_turn_segments",
		"session_continuations",
		"session_continuation_markers",
	} {
		var count int
		if err := store.sqlDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tbl+" WHERE session_id = 'sess_del_3seg'").Scan(&count); err != nil {
			t.Fatalf("count %s: %v", tbl, err)
		}
		if count != 0 {
			t.Fatalf("expected 0 rows in %s after cascade delete, got %d", tbl, count)
		}
	}

	// 验证发件箱保留 3 条独立带命名空间和 dedup_key 的清理任务。
	due, err := store.ListDueExternalPurges(ctx, now+10_000, 10)
	if err != nil {
		t.Fatalf("ListDueExternalPurges: %v", err)
	}
	if len(due) != 3 {
		t.Fatalf("expected 3 independent segment purges in outbox, got %d: %+v", len(due), due)
	}
	gotDedup := make(map[string]string, 3)
	for _, item := range due {
		gotDedup[item.PurgeID] = item.DedupKey
	}
	if gotDedup["purge_seg1"] != "codex:iso_a:acct_1\x0042" ||
		gotDedup["purge_seg2"] != "pi:iso_b:acct_2\x0042" ||
		gotDedup["purge_seg3"] != "codex:iso_a:acct_1\x0087" {
		t.Fatalf("unexpected dedup keys: %+v", gotDedup)
	}
}
