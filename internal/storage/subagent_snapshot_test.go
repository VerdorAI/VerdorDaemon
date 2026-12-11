package storage_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestGetSnapshotDataWindow_RehydratesHistoricalSubagentTimelineOutsideRecentLimit(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "subagent-history.db")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Now().UnixMilli()
	sid := "sess-subagent-hist"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sid,
		Title:         "Subagent History Test",
		WorkspaceRoot: "/tmp/ws",
		EffectiveCWD:  "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	appendEv := func(turnID, evType string, frame *corev1.SessionServerFrame) {
		t.Helper()
		if _, err := store.AppendEventTx(ctx, sid, &contracts.StoredEvent{
			SessionID:       sid,
			TurnID:          turnID,
			EventType:       evType,
			TimestampUnixMs: now,
			Frame:           frame,
		}, nil, nil); err != nil {
			t.Fatalf("AppendEventTx(%s): %v", evType, err)
		}
	}

	// 1. 第一轮产生完整外部子代理活动（父工具关联、宣告、多段思考、子工具、多段文本、跨会话消息+分块、仅更新 state 的终态补丁）
	appendEv("turn-1", "subagent_updated", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_SubagentUpdated{
			SubagentUpdated: &corev1.SubagentUpdatedEvent{
				Subagent: &corev1.ExternalSubagentSnapshot{
					SubagentId:       "sub-hist-1",
					ParentToolCallId: "tc-parent-1",
					RecognitionTier:  "acp_native",
					Title:            "代码考古员",
					Description:      "检查持久化事件流",
					State:            "running",
					CanCancel:        true,
					UpdatedUnixMs:    now,
				},
			},
		},
	})
	appendEv("turn-1", "tool_call_started", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_ToolCallStarted{
			ToolCallStarted: &corev1.ToolCallStartedEvent{
				ToolCallId:       "tc-parent-1",
				ToolName:         "invoke_subagent",
				InputJson:        `{"prompt":"检查持久化事件流"}`,
				LinkedSubagentId: "sub-hist-1",
				RecognitionTier:  "acp_native",
			},
		},
	})
	appendEv("turn-1", "thinking_delta", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_ThinkingDelta{
			ThinkingDelta: &corev1.ThinkingDeltaEvent{ItemId: "th-1", Delta: "第一步：", SubagentId: "sub-hist-1"},
		},
	})
	appendEv("turn-1", "thinking_delta", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_ThinkingDelta{
			ThinkingDelta: &corev1.ThinkingDeltaEvent{ItemId: "th-1", Delta: "查看 event_repo.go", SubagentId: "sub-hist-1"},
		},
	})
	appendEv("turn-1", "tool_call_started", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_ToolCallStarted{
			ToolCallStarted: &corev1.ToolCallStartedEvent{
				ToolCallId: "sub-tc-1",
				ToolName:   "read_file",
				InputJson:  `{"path":"internal/storage/event_repo.go"}`,
				SubagentId: "sub-hist-1",
			},
		},
	})
	appendEv("turn-1", "tool_call_completed", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_ToolCallCompleted{
			ToolCallCompleted: &corev1.ToolCallCompletedEvent{
				ToolCallId: "sub-tc-1",
				ToolName:   "read_file",
				Output:     "package storage",
				DurationMs: 12,
				SubagentId: "sub-hist-1",
			},
		},
	})
	appendEv("turn-1", "text_delta", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_TextDelta{
			TextDelta: &corev1.TextDeltaEvent{ItemId: "txt-1", Delta: "已完成定位，", SubagentId: "sub-hist-1"},
		},
	})
	appendEv("turn-1", "text_delta", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_TextDelta{
			TextDelta: &corev1.TextDeltaEvent{ItemId: "txt-1", Delta: "快照窗口缺失历史子代理帧。", SubagentId: "sub-hist-1"},
		},
	})
	appendEv("turn-1", "subagent_message", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_SubagentMessage{
			SubagentMessage: &corev1.SubagentMessageEvent{
				MessageId:        "sm-hist-1",
				SenderSubagentId: "sub-hist-1",
				Content:          "汇报：",
				IsChunk:          false,
			},
		},
	})
	appendEv("turn-1", "subagent_message", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_SubagentMessage{
			SubagentMessage: &corev1.SubagentMessageEvent{
				MessageId:        "sm-hist-1",
				SenderSubagentId: "sub-hist-1",
				Content:          "一切正常",
				IsChunk:          true,
			},
		},
	})
	// 仅更新 state 为 idle 的终态补丁（不重复带 ParentToolCallId/Title）
	appendEv("turn-1", "subagent_updated", &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_SubagentUpdated{
			SubagentUpdated: &corev1.SubagentUpdatedEvent{
				Subagent: &corev1.ExternalSubagentSnapshot{
					SubagentId:    "sub-hist-1",
					State:         "idle",
					UpdatedUnixMs: now + 50,
				},
			},
		},
	})

	// 2. 写入大量后续父会话普通流式事件，将第一轮子代理事件全部挤出 recentEventLimit=30 窗口之外
	for i := 0; i < 80; i++ {
		appendEv("turn-2", "text_delta", &corev1.SessionServerFrame{
			Event: &corev1.SessionServerFrame_TextDelta{
				TextDelta: &corev1.TextDeltaEvent{ItemId: "parent-txt", Delta: "x"},
			},
		})
	}

	snap, err := store.GetSnapshotDataWindow(ctx, sid, 20, 30)
	if err != nil {
		t.Fatalf("GetSnapshotDataWindow: %v", err)
	}

	if len(snap.ExternalSubagents) != 1 {
		t.Fatalf("expected 1 ExternalSubagent, got %d", len(snap.ExternalSubagents))
	}
	subSnap := snap.ExternalSubagents[0]
	if subSnap.GetSubagentId() != "sub-hist-1" || subSnap.GetParentToolCallId() != "tc-parent-1" || subSnap.GetTitle() != "代码考古员" || subSnap.GetState() != "idle" {
		t.Fatalf("ExternalSubagentSnapshot lost fields on partial patch: %+v", subSnap)
	}

	// 验证 RecentEvents 严格递增且保留了归并后的完整子代理时间线
	var (
		prevSeq             uint64
		sawParentLink       bool
		sawCoalescedThought bool
		sawChildToolStart   bool
		sawChildToolDone    bool
		sawCoalescedText    bool
		sawCoalescedMsg     bool
	)
	for _, ev := range snap.RecentEvents {
		if ev.Seq <= prevSeq {
			t.Fatalf("RecentEvents seq not strictly ascending: prev=%d cur=%d", prevSeq, ev.Seq)
		}
		prevSeq = ev.Seq
		if ev.Frame == nil {
			continue
		}
		switch {
		case ev.Frame.GetToolCallStarted() != nil:
			tc := ev.Frame.GetToolCallStarted()
			if tc.GetToolCallId() == "tc-parent-1" && tc.GetLinkedSubagentId() == "sub-hist-1" {
				sawParentLink = true
			}
			if tc.GetSubagentId() == "sub-hist-1" && tc.GetToolCallId() == "sub-tc-1" {
				sawChildToolStart = true
			}
		case ev.Frame.GetToolCallCompleted() != nil:
			tc := ev.Frame.GetToolCallCompleted()
			if tc.GetSubagentId() == "sub-hist-1" && tc.GetToolCallId() == "sub-tc-1" && tc.GetOutput() == "package storage" {
				sawChildToolDone = true
			}
		case ev.Frame.GetThinkingDelta() != nil:
			th := ev.Frame.GetThinkingDelta()
			if th.GetSubagentId() == "sub-hist-1" && th.GetDelta() == "第一步：查看 event_repo.go" {
				sawCoalescedThought = true
			}
		case ev.Frame.GetTextDelta() != nil:
			td := ev.Frame.GetTextDelta()
			if td.GetSubagentId() == "sub-hist-1" && td.GetDelta() == "已完成定位，快照窗口缺失历史子代理帧。" {
				sawCoalescedText = true
			}
		case ev.Frame.GetSubagentMessage() != nil:
			sm := ev.Frame.GetSubagentMessage()
			if sm.GetMessageId() == "sm-hist-1" && sm.GetContent() == "汇报：一切正常" {
				sawCoalescedMsg = true
			}
		}
	}
	if !sawParentLink || !sawCoalescedThought || !sawChildToolStart || !sawChildToolDone || !sawCoalescedText || !sawCoalescedMsg {
		t.Fatalf("missing rehydrated historical subagent timeline frames: parentLink=%v thought=%v toolStart=%v toolDone=%v text=%v msg=%v",
			sawParentLink, sawCoalescedThought, sawChildToolStart, sawChildToolDone, sawCoalescedText, sawCoalescedMsg)
	}
}
