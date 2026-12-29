package external

import (
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestClaudeSessionContextWindowUsesLastMainStepNotCumulativeResult(t *testing.T) {
	t.Parallel()
	sess := &claudeSession{
		emitter:        harness.NewEventEmitter(32),
		activeTurnID:   "turn-10step",
		toolNames:      make(map[string]string),
		toolStartTimes: make(map[string]time.Time),
	}
	sess.emitter.BeginTurn("turn-10step")

	// 模拟 10 步主线程工具轮（最后一步真实上下文为 42,000），夹杂一条子代理（parent_tool_use_id != ""）99,000 帧。
	for step := uint64(1); step <= 10; step++ {
		sess.handleAssistantFrame(claudeInboundFrame{
			Type: "assistant",
			Message: &claudeMessagePayload{
				ID: "msg-main",
				Usage: &claudeUsagePayload{
					InputTokens:              2000,
					CacheReadInputTokens:     30000 + step*900,
					CacheCreationInputTokens: 500,
					OutputTokens:             500,
				},
			},
		})
	}
	// 子代理帧绝不可覆写主线程 lastMainStepUsage。
	sess.handleAssistantFrame(claudeInboundFrame{
		Type:            "assistant",
		ParentToolUseID: "tool_sub_1",
		Message: &claudeMessagePayload{
			ID: "msg-sub",
			Usage: &claudeUsagePayload{
				InputTokens:          90000,
				CacheReadInputTokens: 9000,
				OutputTokens:         500,
			},
		},
	})

	// 轮末 result.usage 汇报整轮多步 + 子代理累计总计费 335,000。
	sess.handleResultFrame(claudeInboundFrame{
		Type:    "result",
		Subtype: "success",
		Usage: &claudeUsagePayload{
			InputTokens:              25000,
			CacheReadInputTokens:     300000,
			CacheCreationInputTokens: 5000,
			OutputTokens:             5000,
		},
		TotalCostUSD: 0.42,
		ModelUsage: map[string]claudeModelUse{
			"claude-sonnet-4-5": {ContextWindow: 200000},
		},
	})

	var usageEv *contracts.CanonicalEvent
	for i := 0; i < 4; i++ {
		select {
		case ev := <-sess.emitter.Events():
			if ev.Kind == contracts.CanonicalEventUsageUpdated {
				cp := ev
				usageEv = &cp
			}
		default:
		}
	}
	if usageEv == nil || usageEv.Usage == nil || usageEv.ContextWindow == nil {
		t.Fatalf("expected UsageUpdated event with Usage and ContextWindow, got %+v", usageEv)
	}
	// 计费累计必须仍使用整轮 frame.Usage (25000 + 300000 + 5000 + 5000 = 335000)。
	if got := usageEv.Usage.InputTokens + usageEv.Usage.CacheReadTokens + usageEv.Usage.CacheWriteTokens + usageEv.Usage.OutputTokens; got != 335000 {
		t.Fatalf("billing Usage must preserve cumulative result.usage=335000, got %d", got)
	}
	// 上下文窗口水位必须锚定主线程第 10 步单步值：2000 + 39000 + 500 + 500 = 42000（而非 335000 或子代理 99500）。
	if usageEv.ContextWindow.UsedTokens != 42000 {
		t.Fatalf("ContextWindow.UsedTokens must equal last main step 42000, got %d", usageEv.ContextWindow.UsedTokens)
	}
	if usageEv.ContextWindow.MaxTokens != 200000 {
		t.Fatalf("want MaxTokens=200000, got %d", usageEv.ContextWindow.MaxTokens)
	}
}

func TestClaudeSessionContextWindowFallsBackWhenNoStepUsage(t *testing.T) {
	t.Parallel()
	sess := &claudeSession{
		emitter:      harness.NewEventEmitter(16),
		activeTurnID: "turn-fallback",
	}
	sess.emitter.BeginTurn("turn-fallback")
	sess.handleResultFrame(claudeInboundFrame{
		Type:    "result",
		Subtype: "success",
		Usage: &claudeUsagePayload{
			InputTokens:          1000,
			CacheReadInputTokens: 4000,
			OutputTokens:         200,
		},
	})

	ev := <-sess.emitter.Events()
	if ev.Kind != contracts.CanonicalEventUsageUpdated || ev.ContextWindow == nil || ev.ContextWindow.UsedTokens != 5200 {
		t.Fatalf("expected fallback UsedTokens=5200, got %+v", ev)
	}
}

func TestCodexSessionInclusiveBreakdownPreventsDoubleCountAndKeepsAdditiveCompat(t *testing.T) {
	t.Parallel()
	sess := &codexSession{
		threadID:     "thr-1",
		hasMCPBridge: true,
		emitter:      harness.NewEventEmitter(16),
	}
	if !sess.ExposesMCPTools() || sess.ToolSchemaLoadMode() != corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER {
		t.Fatalf("unexpected codex inventory capability")
	}

	// 1. OpenAI Responses API / codex-rs 包含式口径（90% 缓存命中）：
	// inputTokens=90000 已含 cachedInputTokens=81000，outputTokens=1000，totalTokens=91000。
	win := uint64(200000)
	sess.handleTokenUsageUpdated(codexThreadTokenUsageNotif{
		ThreadID: "thr-1",
		TokenUsage: codexThreadTokenUsage{
			ModelContextWindow: &win,
			Last: codexTokenBreakdown{
				InputTokens:           90000,
				CachedInputTokens:     81000,
				OutputTokens:          1000,
				ReasoningOutputTokens: 300,
				TotalTokens:           91000,
			},
			Total: codexTokenBreakdown{
				InputTokens:           90000,
				CachedInputTokens:     81000,
				OutputTokens:          1000,
				ReasoningOutputTokens: 300,
				TotalTokens:           91000,
			},
		},
	})

	ev1 := <-sess.emitter.Events()
	if ev1.Kind != contracts.CanonicalEventUsageUpdated || ev1.ContextWindow == nil || ev1.Usage == nil {
		t.Fatalf("unexpected ev1: %+v", ev1)
	}
	if ev1.ContextWindow.UsedTokens != 91000 {
		t.Fatalf("inclusive UsedTokens must be 91000 (not double-counted 172000), got %d", ev1.ContextWindow.UsedTokens)
	}
	if ev1.ContextWindow.InputTokens != 9000 || ev1.ContextWindow.CacheReadTokens != 81000 {
		t.Fatalf("inclusive InputTokens must strip CachedInputTokens (9000/81000), got %d/%d", ev1.ContextWindow.InputTokens, ev1.ContextWindow.CacheReadTokens)
	}
	if ev1.Usage.InputTokens != 9000 || ev1.Usage.CacheReadTokens != 81000 || ev1.Usage.OutputTokens != 1000 {
		t.Fatalf("inclusive UsageTotals delta mismatch: %+v", ev1.Usage)
	}

	// 2. 第二步增量求差亦应保持守恒（非缓存新增 1000，缓存新增 9000，输出新增 500）。
	sess.handleTokenUsageUpdated(codexThreadTokenUsageNotif{
		ThreadID: "thr-1",
		TokenUsage: codexThreadTokenUsage{
			Last: codexTokenBreakdown{
				InputTokens:       10000,
				CachedInputTokens: 9000,
				OutputTokens:      500,
				TotalTokens:       10500,
			},
			Total: codexTokenBreakdown{
				InputTokens:       100000,
				CachedInputTokens: 90000,
				OutputTokens:      1500,
				TotalTokens:       101500,
			},
		},
	})
	ev2 := <-sess.emitter.Events()
	if ev2.Usage.InputTokens != 1000 || ev2.Usage.CacheReadTokens != 9000 || ev2.Usage.OutputTokens != 500 {
		t.Fatalf("second step inclusive diff mismatch: %+v", ev2.Usage)
	}

	// 3. 兼容既有合成可加式单测（TotalTokens == 0 或 Input + Output != Total）。
	sessCompat := &codexSession{
		threadID: "thr-compat",
		emitter:  harness.NewEventEmitter(8),
	}
	sessCompat.handleTokenUsageUpdated(codexThreadTokenUsageNotif{
		ThreadID: "thr-compat",
		TokenUsage: codexThreadTokenUsage{
			Last: codexTokenBreakdown{
				InputTokens:       1000,
				CachedInputTokens: 500,
				OutputTokens:      200,
				TotalTokens:       0,
			},
			Total: codexTokenBreakdown{
				InputTokens:       1000,
				CachedInputTokens: 500,
				OutputTokens:      200,
			},
		},
	})
	evCompat := <-sessCompat.emitter.Events()
	if evCompat.ContextWindow.UsedTokens != 1700 || evCompat.ContextWindow.InputTokens != 1000 {
		t.Fatalf("legacy additive breakdown compatibility broken: %+v", evCompat.ContextWindow)
	}
}
