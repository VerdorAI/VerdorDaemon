package bamboo

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

func TestBambooCompactReplacesHistoryEmitsEventAndSupportsColdRestore(t *testing.T) {
	ctx := context.Background()
	mgr := setupCompactTestConfig(t, true)
	client := &compactCaptureClient{
		replies: []string{"目标：实现统一平台高阶能力压缩。\n已完成：第 1-2 轮确定了协议边界与工具调用策略。"},
	}

	dbPath := filepath.Join(t.TempDir(), "daemon", "bamboo-compact.sqlite3")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	drv := NewDriver(mgr).
		WithClientBuilder(func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) { return client, nil }).
		WithHistoryStore(store)

	rawSess, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-compact-full",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "openai",
		ModelID:       "gpt-4.1",
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatalf("drv.Open: %v", err)
	}
	sess := rawSess.(*BambooSession)
	defer func() { _ = sess.Close(ctx) }()

	// 写入 4 轮完整问答（第 1 轮含 ReAct ToolUse/ToolResult），构造真实长上下文。
	initialHistory := []bamboo.BambooMessage{
		bamboo.NewUserMessage("第 1 轮问题：" + strings.Repeat("早期历史长文本讨论需求背景与约束。", 30)),
		bamboo.NewAssistantMessageBlocks(
			bamboo.NewThinkingBlock("内部思考不应进入摘要", "sig-1"),
			bamboo.NewToolUseBlockWithRawInput("tc-1", "read_workspace_file", `{"path":"internal/daemon/actor_slash.go"}`),
		),
		bamboo.NewUserMessageBlocks(
			bamboo.NewToolResultBlock("tc-1", strings.Repeat("文件内容片段\n", 80), false),
		),
		bamboo.NewAssistantMessage("第 1 轮答复：" + strings.Repeat("已确认核心改动范围与安全边界。", 30)),
		bamboo.NewUserMessage("第 2 轮问题：" + strings.Repeat("请说明跨引擎 MCP 改名提案的权限校验。", 25)),
		bamboo.NewAssistantMessage("第 2 轮答复：" + strings.Repeat("仅顶层主会话且活跃挂载才允许提交改名确认卡。", 25)),
		bamboo.NewUserMessage("第 3 轮问题：请保留这轮原文 A"),
		bamboo.NewAssistantMessage("第 3 轮答复：最近第 1 轮保留内容 A"),
		bamboo.NewUserMessage("第 4 轮问题：请保留这轮原文 B"),
		bamboo.NewAssistantMessage("第 4 轮答复：最近第 2 轮保留内容 B"),
	}
	beforeTokens := estimateMessagesTokens(initialHistory)
	if err := sess.sessionStore.Save(ctx, sess.storeKey, initialHistory); err != nil {
		t.Fatal(err)
	}

	cw, err := sess.Compact(ctx, "重点保留接口边界与安全约束")
	if err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if cw == nil || !cw.Compacted {
		t.Fatalf("expected Compacted=true snapshot, got %+v", cw)
	}
	if cw.MaxTokens != 128000 {
		t.Fatalf("expected MaxTokens=128000, got %d", cw.MaxTokens)
	}
	if cw.UsedTokens == 0 || cw.UsedTokens >= beforeTokens {
		t.Fatalf("expected compacted UsedTokens (%d) < beforeTokens (%d)", cw.UsedTokens, beforeTokens)
	}

	// 核验发往摘要模型的请求包含用户 instructions 与第 1-2 轮，不包含第 3-4 轮原文与内部思考链。
	client.mu.Lock()
	if len(client.systems) != 1 || !strings.Contains(client.systems[0], "重点保留接口边界与安全约束") {
		t.Fatalf("expected instructions in compaction system prompt, got %v", client.systems)
	}
	if len(client.userPrompts) != 1 {
		t.Fatalf("expected single compaction chunk call, got %d", len(client.userPrompts))
	}
	promptSent := client.userPrompts[0]
	client.mu.Unlock()
	if !strings.Contains(promptSent, "第 1 轮问题") || !strings.Contains(promptSent, "第 2 轮问题") {
		t.Fatalf("expected earlier turns in compaction input, got %q", promptSent)
	}
	if strings.Contains(promptSent, "第 3 轮问题") || strings.Contains(promptSent, "内部思考不应进入摘要") {
		t.Fatalf("compaction input leaked recent turns or thinking block: %q", promptSent)
	}

	// 核验 sessionStore 已原子替换为「1 条摘要消息 + 最近 2 轮完整原文（4 条消息）」。
	storedAfter, err := sess.sessionStore.Load(ctx, sess.storeKey)
	if err != nil {
		t.Fatalf("sessionStore.Load: %v", err)
	}
	if len(storedAfter) != 5 {
		t.Fatalf("expected 5 messages (1 summary + 2 recent turns), got %d", len(storedAfter))
	}
	if !isCompactionSummaryMessage(storedAfter[0]) {
		t.Fatalf("expected first message to be structured compaction summary, got %+v", storedAfter[0])
	}
	if txt, _ := extractTextBlock(storedAfter[1].Content[0]); !strings.Contains(txt, "第 3 轮问题") {
		t.Fatalf("expected recent turn 3 preserved verbatim, got %q", txt)
	}
	if txt, _ := extractTextBlock(storedAfter[4].Content[0]); !strings.Contains(txt, "第 4 轮答复") {
		t.Fatalf("expected recent turn 4 preserved verbatim, got %q", txt)
	}

	wantSummary := "目标：实现统一平台高阶能力压缩。\n已完成：第 1-2 轮确定了协议边界与工具调用策略。"
	if got := sess.LastCompactionSummary(); got != wantSummary {
		t.Fatalf("LastCompactionSummary() = %q, want %q", got, wantSummary)
	}

	// 核验已发送 CanonicalEventCompactionUpdated（含 ContextWindow 且 Compacted=true）。
	select {
	case ev := <-sess.Events():
		if ev.Kind != contracts.CanonicalEventCompactionUpdated || ev.CompactionStatus != "completed" {
			t.Fatalf("unexpected event: %+v", ev)
		}
		if ev.CompactionSummary != wantSummary || ev.ContextWindow == nil || !ev.ContextWindow.Compacted {
			t.Fatalf("expected summary and Compacted ContextWindow on event, got %+v", ev)
		}
	default:
		t.Fatal("expected CanonicalEventCompactionUpdated event emitted")
	}

	// 核验冷启动恢复：写入 SQLite 历史消息（压缩前 + 压缩后）及 UpdateSessionCompaction，重开会话自动覆盖 <= compactedSeq 早期历史。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-compact-full",
		Title:         "压缩冷恢复测试",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "openai",
		ModelID:       "gpt-4.1",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	appendMsg := func(turnID string, role corev1.MessageRole, text string) uint64 {
		t.Helper()
		seq, err := store.AppendEventTx(ctx, "sess-compact-full", &contracts.StoredEvent{
			SessionID:    "sess-compact-full",
			TurnID:       turnID,
			EventType:    "turn_message",
			PayloadBytes: []byte{},
		}, &contracts.StoredMessage{
			MessageID: "msg-" + turnID + "-" + role.String(),
			SessionID: "sess-compact-full",
			TurnID:    turnID,
			Role:      role,
			Blocks: []*corev1.ContentBlock{{
				Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: text}},
			}},
		}, nil)
		if err != nil {
			t.Fatalf("AppendEventTx: %v", err)
		}
		return seq
	}
	appendMsg("t1", corev1.MessageRole_MESSAGE_ROLE_USER, "早期第 1 轮提问")
	appendMsg("t1", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, "早期第 1 轮答复")
	appendMsg("t2", corev1.MessageRole_MESSAGE_ROLE_USER, "早期第 2 轮提问")
	compactedThroughSeq := appendMsg("t2", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, "早期第 2 轮答复")
	appendMsg("t5", corev1.MessageRole_MESSAGE_ROLE_USER, "压缩后新增提问")
	appendMsg("t5", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, "压缩后新增答复")

	if err := store.UpdateSessionCompaction(ctx, "sess-compact-full", compactedThroughSeq, wantSummary); err != nil {
		t.Fatalf("UpdateSessionCompaction: %v", err)
	}

	restoredRaw, err := drv.Open(ctx, contracts.OpenSessionOptions{
		Restoring:     true,
		SessionID:     "sess-compact-full",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "openai",
		ModelID:       "gpt-4.1",
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatalf("cold restore Open: %v", err)
	}
	restoredSess := restoredRaw.(*BambooSession)
	defer func() { _ = restoredSess.Close(ctx) }()

	restoredMsgs, err := restoredSess.sessionStore.Load(ctx, restoredSess.storeKey)
	if err != nil {
		t.Fatalf("restored sessionStore.Load: %v", err)
	}
	if len(restoredMsgs) != 3 {
		t.Fatalf("expected 3 restored messages (1 summary + 2 post-compaction messages), got %d", len(restoredMsgs))
	}
	if !isCompactionSummaryMessage(restoredMsgs[0]) {
		t.Fatalf("expected summary message first after cold restore")
	}
	if txt, _ := extractTextBlock(restoredMsgs[0].Content[0]); !strings.Contains(txt, wantSummary) {
		t.Fatalf("restored summary content mismatch: %q", txt)
	}
	if txt, _ := extractTextBlock(restoredMsgs[1].Content[0]); txt != "压缩后新增提问" {
		t.Fatalf("expected post-compaction user message preserved, got %q", txt)
	}
	if txt, _ := extractTextBlock(restoredMsgs[2].Content[0]); txt != "压缩后新增答复" {
		t.Fatalf("expected post-compaction assistant message preserved, got %q", txt)
	}
	if restoredSess.LastCompactionSummary() != wantSummary {
		t.Fatalf("restored LastCompactionSummary() = %q, want %q", restoredSess.LastCompactionSummary(), wantSummary)
	}

	// 同时核验未注入 historyStore 时，经 HarnessOptions[HarnessOptionCompactionSummary] 亦可预载摘要。
	optDrv := NewDriver(mgr)
	optRaw, err := optDrv.Open(ctx, contracts.OpenSessionOptions{
		Restoring:     true,
		SessionID:     "sess-compact-opt",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "openai",
		ModelID:       "gpt-4.1",
		HarnessOptions: map[string]string{
			HarnessOptionCompactionSummary:   wantSummary,
			HarnessOptionCompactedThroughSeq: "12",
		},
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatalf("HarnessOptions restore Open: %v", err)
	}
	optSess := optRaw.(*BambooSession)
	defer func() { _ = optSess.Close(ctx) }()
	optMsgs, err := optSess.sessionStore.Load(ctx, optSess.storeKey)
	if err != nil || len(optMsgs) != 1 || !isCompactionSummaryMessage(optMsgs[0]) {
		t.Fatalf("expected 1 summary message from HarnessOptions restore, got msgs=%+v err=%v", optMsgs, err)
	}
}

func TestBambooCompactMultiChunkMergeAndSecondCompaction(t *testing.T) {
	ctx := context.Background()
	mgr := setupCompactTestConfig(t, true)
	client := &compactCaptureClient{
		replies: []string{
			"分片1摘要：完成了基础结构初始化。",
			"分片2摘要：完成了并发锁与安全边界检查。",
			"合并总摘要：已完成基础结构与并发安全边界，进入最终验收。",
			"二次压缩总摘要：整合前序摘要与中间轮次，保留当前验收任务。",
		},
	}

	sess := newBambooSession(
		mgr,
		func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) { return client, nil },
		contracts.OpenSessionOptions{SessionID: "sess-compact-multichunk"},
		"openai", "gpt-4.1", "medium", "ask",
	)
	defer func() { _ = sess.Close(ctx) }()

	// gpt-4.1-mini ContextWindow=16000 -> 单片预算 8000 runes；写入多轮长历史迫使拆成 2 片再合并。
	bigTurn := strings.Repeat("这是一段非常详细的技术上下文讨论内容用于触发多片摘要合并。", 120)
	history := []bamboo.BambooMessage{
		bamboo.NewUserMessage("轮次1问：" + bigTurn),
		bamboo.NewAssistantMessage("轮次1答：" + bigTurn),
		bamboo.NewUserMessage("轮次2问：" + bigTurn),
		bamboo.NewAssistantMessage("轮次2答：" + bigTurn),
		bamboo.NewUserMessage("轮次3问：保留原文3"),
		bamboo.NewAssistantMessage("轮次3答：保留原文3答"),
		bamboo.NewUserMessage("轮次4问：保留原文4"),
		bamboo.NewAssistantMessage("轮次4答：保留原文4答"),
	}
	if err := sess.sessionStore.Save(ctx, sess.storeKey, history); err != nil {
		t.Fatal(err)
	}

	if _, err := sess.Compact(ctx, ""); err != nil {
		t.Fatalf("multi-chunk Compact failed: %v", err)
	}
	client.mu.Lock()
	callsAfterFirst := len(client.userPrompts)
	client.mu.Unlock()
	if callsAfterFirst != 3 {
		t.Fatalf("expected 3 model calls (2 chunk summaries + 1 merge), got %d", callsAfterFirst)
	}
	if got := sess.LastCompactionSummary(); got != "合并总摘要：已完成基础结构与并发安全边界，进入最终验收。" {
		t.Fatalf("unexpected merged summary: %q", got)
	}

	// 追加第 5 轮后再执行二次压缩，验证旧摘要被正确融进新摘要，而非被当作普通用户轮次保留。
	afterFirst, _ := sess.sessionStore.Load(ctx, sess.storeKey)
	afterFirst = append(afterFirst,
		bamboo.NewUserMessage("轮次5问：最新提问5"),
		bamboo.NewAssistantMessage("轮次5答：最新回答5"),
	)
	if err := sess.sessionStore.Save(ctx, sess.storeKey, afterFirst); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Compact(ctx, ""); err != nil {
		t.Fatalf("second Compact failed: %v", err)
	}
	afterSecond, _ := sess.sessionStore.Load(ctx, sess.storeKey)
	if len(afterSecond) != 5 {
		t.Fatalf("expected 5 messages after second compaction (1 new summary + turns 4 & 5), got %d", len(afterSecond))
	}
	if txt, _ := extractTextBlock(afterSecond[1].Content[0]); txt != "轮次4问：保留原文4" {
		t.Fatalf("expected turn 4 kept as first recent turn, got %q", txt)
	}
	if txt, _ := extractTextBlock(afterSecond[3].Content[0]); txt != "轮次5问：最新提问5" {
		t.Fatalf("expected turn 5 kept as second recent turn, got %q", txt)
	}
}

func TestBambooRestoreExcludesActiveOptimisticTurn(t *testing.T) {
	ctx := context.Background()
	mgr := setupCompactTestConfig(t, false)
	store, err := storage.Open(filepath.Join(t.TempDir(), "bamboo-opt.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	const sid = "sess-bamboo-opt-restore"
	now := time.Now().UnixMilli()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sid,
		Title:         "Bamboo Optimistic Restore",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "openai",
		ModelID:       "gpt-4.1",
		ActiveTurnID:  "turn-2-optimistic",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	appendMsg := func(turnID string, role corev1.MessageRole, text string) {
		t.Helper()
		if _, err := store.AppendEventTx(ctx, sid, &contracts.StoredEvent{
			SessionID:    sid,
			TurnID:       turnID,
			EventType:    "turn_message",
			PayloadBytes: []byte{},
		}, &contracts.StoredMessage{
			MessageID: "msg-" + turnID + "-" + role.String(),
			SessionID: sid,
			TurnID:    turnID,
			Role:      role,
			Blocks: []*corev1.ContentBlock{{
				Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: text}},
			}},
		}, nil); err != nil {
			t.Fatalf("AppendEventTx: %v", err)
		}
	}
	appendMsg("turn-1", corev1.MessageRole_MESSAGE_ROLE_USER, "第一轮问题")
	appendMsg("turn-1", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, "第一轮回答")
	appendMsg("turn-2-optimistic", corev1.MessageRole_MESSAGE_ROLE_USER, "刚乐观落库的第二轮问题")

	drv := NewDriver(mgr).WithHistoryStore(store)
	restoredRaw, err := drv.Open(ctx, contracts.OpenSessionOptions{
		Restoring:     true,
		SessionID:     sid,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "openai",
		ModelID:       "gpt-4.1",
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	sess := restoredRaw.(*BambooSession)
	defer func() { _ = sess.Close(ctx) }()

	msgs, err := sess.sessionStore.Load(ctx, sess.storeKey)
	if err != nil {
		t.Fatalf("sessionStore.Load: %v", err)
	}
	if len(msgs) != 2 {
		t.Fatalf("expected only completed turn-1 (2 messages) restored, excluding active optimistic turn-2, got %d", len(msgs))
	}
	if txt, _ := extractTextBlock(msgs[0].Content[0]); txt != "第一轮问题" {
		t.Fatalf("unexpected msg[0]: %q", txt)
	}
	if txt, _ := extractTextBlock(msgs[1].Content[0]); txt != "第一轮回答" {
		t.Fatalf("unexpected msg[1]: %q", txt)
	}
}
