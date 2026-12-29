package daemon

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type stubCompactionModelsCfg struct {
	contracts.ConfigManager
	models *contracts.ModelsConfig
}

func (c *stubCompactionModelsCfg) Models(_ context.Context) (*contracts.ModelsConfig, error) {
	return c.models, nil
}
func (c *stubCompactionModelsCfg) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	return &contracts.SettingsConfig{}, nil
}
func (c *stubCompactionModelsCfg) ResolveInstruction(_ context.Context) (*contracts.InstructionSnapshot, error) {
	return &contracts.InstructionSnapshot{Source: corev1.InstructionSource_INSTRUCTION_SOURCE_NONE}, nil
}

type emittingBambooCompactStub struct {
	*compTestHarnessSession
	summary    string
	cw         *contracts.ContextWindowSnapshot
	emitEvents bool
}

func (s *emittingBambooCompactStub) Compact(_ context.Context, _ string) (*contracts.ContextWindowSnapshot, error) {
	if s.emitEvents {
		s.events <- contracts.CanonicalEvent{
			Kind:              contracts.CanonicalEventCompactionUpdated,
			CompactionID:      "cmp-bamboo-1",
			CompactionStatus:  "completed",
			CompactionSummary: s.summary,
			ContextWindow:     s.cw.Clone(),
			TimestampUnixMs:   time.Now().UnixMilli(),
		}
	}
	return s.cw.Clone(), nil
}
func (s *emittingBambooCompactStub) LastCompactionSummary() string { return s.summary }
func (s *emittingBambooCompactStub) EmitsCompactionEvent() bool    { return s.emitEvents }

func appendTextMessageAndEvent(
	t *testing.T,
	store *storage.SQLiteStore,
	sid, turnID, evType string,
	role corev1.MessageRole,
	text string,
	frame *corev1.SessionServerFrame,
) uint64 {
	t.Helper()
	var msg *contracts.StoredMessage
	if role != corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED {
		msg = &contracts.StoredMessage{
			MessageID: "msg_" + sid + "_" + turnID + "_" + evType,
			SessionID: sid,
			TurnID:    turnID,
			Role:      role,
			Blocks: []*corev1.ContentBlock{{
				Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: text}},
			}},
		}
	}
	seq, err := store.AppendEventTx(context.Background(), sid, &contracts.StoredEvent{
		SessionID: sid, TurnID: turnID, EventType: evType, Frame: frame,
	}, msg, nil)
	if err != nil {
		t.Fatalf("AppendEventTx(%s): %v", evType, err)
	}
	return seq
}

func TestCompactionColdRecoveryNoPenetrationAndIdleRecalibrate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 场景 A：压缩后零水位（Claude compact_boundary）冷恢复绝不穿透读取压缩前 80000 旧水位，且保留 Compacted=true。
	const sidA = "sess-compact-zero"
	wsDir := t.TempDir()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: sidA, WorkspaceRoot: wsDir, EffectiveCWD: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, ProviderID: "claude-code", ModelID: "claude-sonnet-4",
	}); err != nil {
		t.Fatalf("CreateSession A: %v", err)
	}
	appendTextMessageAndEvent(t, store, sidA, "t1", "user_turn_committed", corev1.MessageRole_MESSAGE_ROLE_USER, "old q",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_UserTurnCommitted{UserTurnCommitted: &corev1.UserTurnCommittedEvent{Prompt: "old q"}}})
	msg2Seq := appendTextMessageAndEvent(t, store, sidA, "t1", "turn_settled", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, "old a",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_TurnSettled{TurnSettled: &corev1.TurnSettledEvent{
			Status: corev1.TurnStatus_TURN_STATUS_COMPLETED, ContextWindow: &corev1.ContextWindowMetrics{UsedTokens: 80000, MaxTokens: 200000},
		}}})
	appendTextMessageAndEvent(t, store, sidA, "", "compaction_updated", corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED, "",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_CompactionUpdated{CompactionUpdated: &corev1.CompactionUpdatedEvent{Status: "completed", Summary: "Compact summary A"}}})
	appendTextMessageAndEvent(t, store, sidA, "", "usage_updated", corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED, "",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_UsageUpdated{UsageUpdated: &corev1.UsageUpdatedEvent{
			ContextWindow: &corev1.ContextWindowMetrics{UsedTokens: 0, MaxTokens: 200000, Compacted: true},
		}}})
	if err := store.UpdateSessionCompaction(ctx, sidA, msg2Seq, "Compact summary A"); err != nil {
		t.Fatalf("UpdateSessionCompaction A: %v", err)
	}

	cfg := &stubCompactionModelsCfg{
		models: &contracts.ModelsConfig{
			Providers: map[string]contracts.ModelProviderConfig{
				"openai": {Models: []contracts.ModelEntryConfig{{ID: "gpt-new", ContextWindow: 512000}}},
			},
		},
	}
	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Config: cfg})
	defer func() { _ = pool.Close(context.Background()) }()

	snapA, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sidA})
	if err != nil {
		t.Fatalf("GetSessionSnapshot A: %v", err)
	}
	cwA := snapA.GetLatestContextWindow()
	if cwA == nil || cwA.GetUsedTokens() != 0 || !cwA.GetCompacted() ||
		cwA.GetComposition().GetMode() != corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_ESTIMATED_ONLY {
		t.Fatalf("zero-watermark compaction cold recovery must not penetrate 80000, got %+v", cwA)
	}

	// 场景 B：空闲态 /compact 落盘的 Compacted=true && UsedTokens>0 (TurnId=="") 必须直接优先返回，
	// 并用重建后的 tracker 刷新 Composition 且用新模型重校准 MaxTokens（512000 覆盖旧 128000）。
	const sidB = "sess-compact-idle-nonzero"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: sidB, WorkspaceRoot: wsDir, EffectiveCWD: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO, ModelProvider: "openai", ModelID: "gpt-new",
	}); err != nil {
		t.Fatalf("CreateSession B: %v", err)
	}
	appendTextMessageAndEvent(t, store, sidB, "t1", "user_turn_committed", corev1.MessageRole_MESSAGE_ROLE_USER, "turn 1",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_UserTurnCommitted{UserTurnCommitted: &corev1.UserTurnCommittedEvent{Prompt: "turn 1"}}})
	bMsg2 := appendTextMessageAndEvent(t, store, sidB, "t1", "turn_settled", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, "reply 1",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_TurnSettled{TurnSettled: &corev1.TurnSettledEvent{
			Status: corev1.TurnStatus_TURN_STATUS_COMPLETED, ContextWindow: &corev1.ContextWindowMetrics{UsedTokens: 60000, MaxTokens: 128000},
		}}})
	appendTextMessageAndEvent(t, store, sidB, "", "compaction_updated", corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED, "",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_CompactionUpdated{CompactionUpdated: &corev1.CompactionUpdatedEvent{Status: "completed", Summary: "Fresh bamboo summary"}}})
	appendTextMessageAndEvent(t, store, sidB, "", "usage_updated", corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED, "",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_UsageUpdated{UsageUpdated: &corev1.UsageUpdatedEvent{
			ContextWindow: &corev1.ContextWindowMetrics{
				UsedTokens: 2400, MaxTokens: 128000, Compacted: true,
				Composition: &corev1.ContextCompositionBreakdown{Mode: corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_HYBRID_ANCHORED, AnchoredTotalTokens: 99999},
			},
		}}})
	if err := store.UpdateSessionCompaction(ctx, sidB, bMsg2, "Fresh bamboo summary"); err != nil {
		t.Fatalf("UpdateSessionCompaction B: %v", err)
	}

	snapB, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sidB})
	if err != nil {
		t.Fatalf("GetSessionSnapshot B: %v", err)
	}
	cwB := snapB.GetLatestContextWindow()
	if cwB == nil || cwB.GetUsedTokens() != 2400 || !cwB.GetCompacted() || cwB.GetMaxTokens() != 512000 || cwB.GetComposition().GetAnchoredTotalTokens() != 2400 {
		t.Fatalf("idle compacted cold hydration mismatch: %+v", cwB)
	}
}

func TestCompactionPiNoPollutionPreserveWatermarkAndBambooSingleBroadcast(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. Pi 压缩：UsageUpdated(Compacted=true, 2100) + SystemNotice(pi_compaction_end, "上下文压缩已完成")
	//    -> NoticeMessage 绝不污染 CompactionSummary，不重复触发 reminder；
	//    -> 同周期再收到无水位 CompactionUpdated(cw=nil, summary="Real structured summary")，保留 2100 不抹零！
	const sidPi = "sess-pi-compact"
	wsDir := t.TempDir()
	recPi := &contracts.SessionRecord{SessionID: sidPi, WorkspaceRoot: wsDir, EffectiveCWD: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI, ProviderID: "pi"}
	if err := store.CreateSession(ctx, recPi); err != nil {
		t.Fatalf("CreateSession pi: %v", err)
	}
	piSess := newCompTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_PI, "ext-pi")
	piActor := NewSessionActor(SessionActorConfig{Session: recPi, Harness: piSess, Store: store})
	defer func() { _ = piActor.Close(context.Background()) }()

	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	watchSrv := &mockWatchServer{ctx: watchCtx, ch: make(chan *corev1.SessionServerFrame, 64)}
	go func() { _ = piActor.WatchSession(0, watchSrv) }()
	<-watchSrv.ch

	piSess.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventUsageUpdated, ContextWindow: &contracts.ContextWindowSnapshot{UsedTokens: 2100, MaxTokens: 200000, Compacted: true},
	}
	piSess.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventSystemNotice, NoticeLevel: "info", NoticeCode: "pi_compaction_end", NoticeMessage: "上下文压缩已完成",
	}
	for deadline := time.After(2 * time.Second); ; {
		select {
		case f := <-watchSrv.ch:
			if sn := f.GetSystemNotice(); sn != nil && sn.GetCode() == "pi_compaction_end" {
				goto afterPiNotice
			}
		case <-deadline:
			t.Fatal("timeout waiting pi_compaction_end")
		}
	}
afterPiNotice:
	persistedPi, _ := store.GetSession(ctx, sidPi)
	if persistedPi.CompactionSummary != "" || piSess.compactReminders.Load() != 1 {
		t.Fatalf("Pi notice must not pollute summary or double-remind: sum=%q rem=%d", persistedPi.CompactionSummary, piSess.compactReminders.Load())
	}

	piSess.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventCompactionUpdated, CompactionStatus: "completed", CompactionSummary: "Real structured summary",
	}
	for deadline := time.After(2 * time.Second); ; {
		select {
		case f := <-watchSrv.ch:
			if uu := f.GetUsageUpdated(); uu != nil {
				if uu.GetContextWindow().GetUsedTokens() != 2100 {
					t.Fatalf("CompactionUpdated(cw=nil) wiped authoritative 2100 -> %d", uu.GetContextWindow().GetUsedTokens())
				}
				goto afterPreserve
			}
		case <-deadline:
			t.Fatal("timeout waiting preserved UsageUpdated")
		}
	}
afterPreserve:
	if persistedPi, _ = store.GetSession(ctx, sidPi); persistedPi.CompactionSummary != "Real structured summary" {
		t.Fatalf("expected persisted CompactionSummary updated, got %q", persistedPi.CompactionSummary)
	}

	// 2. Bamboo /compact（同步返回 cw 且异步发 CompactionUpdated）：仅落盘并广播唯一一条 usage_updated，且排在 compaction_updated 之后。
	const sidBamboo = "sess-bamboo-single-broadcast"
	recB := &contracts.SessionRecord{SessionID: sidBamboo, WorkspaceRoot: wsDir, EffectiveCWD: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO}
	if err := store.CreateSession(ctx, recB); err != nil {
		t.Fatalf("CreateSession bamboo: %v", err)
	}
	bStub := &emittingBambooCompactStub{
		compTestHarnessSession: newCompTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, "ext-b"),
		summary:                "Bamboo compacted summary",
		cw:                     &contracts.ContextWindowSnapshot{UsedTokens: 1500, MaxTokens: 128000, Compacted: true},
		emitEvents:             true,
	}
	bActor := NewSessionActor(SessionActorConfig{Session: recB, Harness: bStub, Store: store})
	defer func() { _ = bActor.Close(context.Background()) }()

	if _, err := bActor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sidBamboo, ClientCmdId: "cmd-compact-b",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{SlashCommand: &corev1.SlashCommand{Name: "/compact"}},
	}, ClientIdentity{ID: "c1"}); err != nil {
		t.Fatalf("SendCommand /compact: %v", err)
	}
	var usageCount int
	var compactSeq, usageSeq uint64
	for i := 0; i < 40; i++ {
		evs, _ := store.ListEventsAfter(ctx, sidBamboo, 0, 0)
		usageCount, compactSeq, usageSeq = 0, 0, 0
		for _, ev := range evs {
			if ev.EventType == "compaction_updated" {
				compactSeq = ev.Seq
			} else if ev.EventType == "usage_updated" {
				usageCount++
				usageSeq = ev.Seq
			}
		}
		if compactSeq > 0 && usageCount > 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	time.Sleep(60 * time.Millisecond)
	evs, _ := store.ListEventsAfter(ctx, sidBamboo, 0, 0)
	usageCount = 0
	for _, ev := range evs {
		if ev.EventType == "usage_updated" {
			usageCount++
		}
	}
	if usageCount != 1 || usageSeq <= compactSeq {
		t.Fatalf("Bamboo /compact must emit 1 usage_updated AFTER compaction_updated: count=%d compactSeq=%d usageSeq=%d", usageCount, compactSeq, usageSeq)
	}
}

func TestCompactionSegmentIsolationRollbackClearAndIdleModelRecalibration(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. 跨渠道换段隔离：第 1 段有 compaction_updated，第 2 段以 continuation_committed 分界 -> 绝不拾取第 1 段摘要。
	const sidSeg = "sess-seg-iso"
	wsDir := t.TempDir()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{SessionID: sidSeg, WorkspaceRoot: wsDir, EffectiveCWD: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	appendTextMessageAndEvent(t, store, sidSeg, "t1", "user_turn_committed", corev1.MessageRole_MESSAGE_ROLE_USER, "seg1",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_UserTurnCommitted{UserTurnCommitted: &corev1.UserTurnCommittedEvent{Prompt: "seg1"}}})
	appendTextMessageAndEvent(t, store, sidSeg, "", "compaction_updated", corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED, "",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_CompactionUpdated{CompactionUpdated: &corev1.CompactionUpdatedEvent{Status: "completed", Summary: "seg1 summary"}}})
	appendTextMessageAndEvent(t, store, sidSeg, "t2", "continuation_committed", corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED, "",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_ContinuationCommitted{ContinuationCommitted: &corev1.ContinuationCommittedEvent{}}})
	seg2MsgSeq := appendTextMessageAndEvent(t, store, sidSeg, "t2", "user_turn_committed", corev1.MessageRole_MESSAGE_ROLE_USER, "seg2",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_UserTurnCommitted{UserTurnCommitted: &corev1.UserTurnCommittedEvent{Prompt: "seg2"}}})
	if cSeq, cSum, err := store.FindLatestCompletedCompactionEvent(ctx, sidSeg, seg2MsgSeq, 0); err != nil || cSeq != 0 || cSum != "" {
		t.Fatalf("segment 2 must NOT pick up segment 1 compaction, got seq=%d sum=%q err=%v", cSeq, cSum, err)
	}

	// 2. 回退越过压缩点后清零失效压缩，且后续新回合绝不复活旧压缩；未越过压缩点时仍保留有效压缩。
	const sidRB = "sess-rb-compact"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{SessionID: sidRB, WorkspaceRoot: wsDir, EffectiveCWD: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE}); err != nil {
		t.Fatalf("CreateSession rb: %v", err)
	}
	m1 := appendTextMessageAndEvent(t, store, sidRB, "t1", "user_turn_committed", corev1.MessageRole_MESSAGE_ROLE_USER, "m1",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_UserTurnCommitted{UserTurnCommitted: &corev1.UserTurnCommittedEvent{Prompt: "m1"}}})
	m2 := appendTextMessageAndEvent(t, store, sidRB, "t2", "user_turn_committed", corev1.MessageRole_MESSAGE_ROLE_USER, "m2",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_UserTurnCommitted{UserTurnCommitted: &corev1.UserTurnCommittedEvent{Prompt: "m2"}}})
	cmpSeq := appendTextMessageAndEvent(t, store, sidRB, "", "compaction_updated", corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED, "",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_CompactionUpdated{CompactionUpdated: &corev1.CompactionUpdatedEvent{Status: "completed", Summary: "after t2"}}})
	appendTextMessageAndEvent(t, store, sidRB, "t2", "session_rolled_back", corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED, "",
		&corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_SessionRolledBack{SessionRolledBack: &corev1.SessionRolledBackEvent{Mode: corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY}}})

	if gotSeq, _, _ := store.FindLatestCompletedCompactionEvent(ctx, sidRB, m2, m2); gotSeq != cmpSeq {
		t.Fatalf("rollback not crossing compaction must keep compactSeq=%d, got %d", cmpSeq, gotSeq)
	}
	if gotSeq, gotSum, _ := store.FindLatestCompletedCompactionEvent(ctx, sidRB, m1, 0); gotSeq != 0 || gotSum != "" {
		t.Fatalf("rollback crossing compaction must invalidate old compaction, got seq=%d sum=%q", gotSeq, gotSum)
	}
	if gotSeq, _, _ := store.FindLatestCompletedCompactionEvent(ctx, sidRB, cmpSeq+5, 0); gotSeq != 0 {
		t.Fatalf("new turn after invalidated compaction must NOT resurrect old compaction, got %d", gotSeq)
	}

	// 3. 空闲态切模型（persistConfigOptionsIfChanged）同步重校准 lastContextWindow.MaxTokens。
	cfg := &stubCompactionModelsCfg{
		models: &contracts.ModelsConfig{
			Providers: map[string]contracts.ModelProviderConfig{
				"openai": {Models: []contracts.ModelEntryConfig{
					{ID: "small-m", ContextWindow: 64000},
					{ID: "large-m", ContextWindow: 256000},
				}},
			},
		},
	}
	h := newCompTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, "ext-idle")
	idleActor := NewSessionActor(SessionActorConfig{
		Session:              &contracts.SessionRecord{SessionID: "sess-idle-model", HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO, ModelProvider: "openai", ModelID: "small-m"},
		Harness:              h,
		Config:               cfg,
		InitialContextWindow: &contracts.ContextWindowSnapshot{UsedTokens: 5000, MaxTokens: 64000},
	})
	defer func() { _ = idleActor.Close(context.Background()) }()
	h.events <- contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventConfigOptionsUpdated,
		ConfigOptions: []*corev1.SessionConfigOption{{Id: "model", Category: "model", Kind: "select", CurrentValue: "openai::large-m"}},
	}
	for deadline := time.After(2 * time.Second); ; {
		if cw := idleActor.SnapshotLastContextWindow(); cw != nil && cw.MaxTokens == 256000 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("expected idle model switch to recalibrate MaxTokens=256000, got %+v", idleActor.SnapshotLastContextWindow())
		case <-time.After(15 * time.Millisecond):
		}
	}
}
