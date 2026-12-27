package bamboo

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	bambootool "github.com/bamboo-services/bamboo-agent/tool"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

// scriptPlanBambooClient 在单轮 ReAct 中依次调用 update_steps（含 5 态与 M06 空数组清空）后正常收尾。
type scriptPlanBambooClient struct {
	mu        sync.Mutex
	step      int
	seenTools []string
}

func (c *scriptPlanBambooClient) Chat(_ context.Context, _ []bamboo.BambooMessage, _ string, cfg *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	c.mu.Lock()
	step := c.step
	c.step++
	if step == 0 && cfg != nil {
		for _, tl := range cfg.Tools {
			c.seenTools = append(c.seenTools, tl.Name)
		}
	}
	c.mu.Unlock()

	ch := make(chan bamboo.StreamEvent, 16)
	go func() {
		defer close(ch)
		emitToolUse := func(id, name string, payload map[string]any) {
			raw, _ := json.Marshal(payload)
			ch <- bamboo.StreamEvent{
				Type:         bamboo.EventContentBlockStart,
				Index:        0,
				ContentBlock: bamboo.NewToolUseBlock(id, name, nil),
			}
			ch <- bamboo.StreamEvent{
				Type:  bamboo.EventContentBlockDelta,
				Index: 0,
				Delta: &bamboo.StreamDelta{
					Type:        bamboo.DeltaInputJSON,
					PartialJSON: string(raw),
				},
			}
			ch <- bamboo.StreamEvent{Type: bamboo.EventContentBlockStop, Index: 0}
			ch <- bamboo.StreamEvent{Type: bamboo.EventMessageDelta, Delta: &bamboo.MessageDelta{StopReason: bamboo.FinishReasonToolUse}}
			ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
		}

		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStart, Usage: &bamboo.Usage{InputTokens: 10}}
		switch step {
		case 0:
			emitToolUse("tu_plan_1", updateStepsToolName, map[string]any{
				"explanation": "初始化任务计划",
				"steps": []map[string]any{
					{"title": "梳理协议", "status": "done"},
					{"title": "实现内置工具", "status": "in_progress", "active_label": "正在编写 update_steps"},
					{"title": "并行补充单测", "status": "in_progress"},
					{"title": "旧方案跳过", "status": "skipped"},
					{"title": "预检失败项", "status": "failed", "blocked_by": []string{"2"}},
				},
			})
		case 1:
			emitToolUse("tu_plan_clear", updateStepsToolName, map[string]any{
				"steps": []map[string]any{},
			})
		default:
			ch <- bamboo.StreamEvent{
				Type:  bamboo.EventContentBlockDelta,
				Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: "计划已更新并收尾。"},
			}
			ch <- bamboo.StreamEvent{Type: bamboo.EventMessageDelta, Delta: &bamboo.MessageDelta{StopReason: bamboo.FinishReasonEndTurn}}
			ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
		}
	}()
	return ch, nil
}

func (c *scriptPlanBambooClient) Complete(context.Context, []bamboo.BambooMessage, string, *bamboo.RequestConfig) (*bamboo.Response, error) {
	return nil, errors.New("unused")
}

func TestBambooPlanToolInfoAndConcurrencySafe(t *testing.T) {
	tools := buildSessionTools(contracts.OpenSessionOptions{SessionID: "sess-plan-tool-info"})
	var found bambootool.Tool
	for _, tl := range tools {
		if tl.Info().Name == updateStepsToolName {
			found = tl
			break
		}
	}
	if found == nil {
		t.Fatalf("expected builtin %q tool in buildSessionTools", updateStepsToolName)
	}

	cs, ok := found.(bambootool.ConcurrencySafeTool)
	if !ok || !cs.IsConcurrencySafe(json.RawMessage(`{"steps":[]}`)) {
		t.Fatal("update_steps must implement ConcurrencySafeTool and return true")
	}

	info := found.Info()
	stepsProp, ok := info.Parameters.Properties["steps"]
	if !ok || stepsProp.Type != "array" || stepsProp.Items == nil {
		t.Fatalf("unexpected steps schema: %+v", stepsProp)
	}
	for _, token := range []string{"title", "status", "pending", "in_progress", "done", "skipped", "failed", "active_label", "description", "blocked_by"} {
		if !strings.Contains(stepsProp.Description, token) || !strings.Contains(stepsProp.Items.Description, token) {
			t.Fatalf("steps schema descriptions must declare %q; prop=%q items=%q", token, stepsProp.Description, stepsProp.Items.Description)
		}
	}

	resBad, err := found.Execute(context.Background(), json.RawMessage(`{"invalid":1}`))
	if err != nil || !resBad.IsError {
		t.Fatalf("expected IsError=true on invalid payload, got res=%+v err=%v", resBad, err)
	}

	var captured plan.Snapshot
	called := false
	direct := &updateStepsTool{
		onUpdate: func(s plan.Snapshot) {
			called = true
			captured = s
		},
	}
	resOK, err := direct.Execute(context.Background(), json.RawMessage(`{"steps":[{"title":"校验状态","status":"done"}]}`))
	if err != nil || resOK.IsError || resOK.Content != "OK" {
		t.Fatalf("expected OK tool result, got res=%+v err=%v", resOK, err)
	}
	if !called || captured.Source != plan.SourceProtocolNative || len(captured.Entries) != 1 || captured.Entries[0].Status != plan.StatusCompleted {
		t.Fatalf("unexpected captured snapshot: called=%v snap=%+v", called, captured)
	}
}

func TestBambooPlanToolAutoAllowedAcrossModesAndEmitsPlan(t *testing.T) {
	modes := []string{"plan", "default", "accept-edits", "yolo"}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			mgr := newSessionTestManager(t)
			llm := &scriptPlanBambooClient{}

			sess := newBambooSession(mgr, func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
				return llm, nil
			}, contracts.OpenSessionOptions{
				SessionID: "sess-bamboo-plan-" + mode,
			}, "openai", "gpt-4.1", "", mode)
			defer func() { _ = sess.Close(context.Background()) }()

			turnID := "turn-bamboo-plan-" + mode
			if _, err := sess.StartTurn(ctx, contracts.TurnInput{
				TurnID: turnID,
				Prompt: "先制定步骤，再清空。",
			}); err != nil {
				t.Fatalf("StartTurn(%s): %v", mode, err)
			}

			var (
				planEvents  []contracts.CanonicalEvent
				toolResults []contracts.CanonicalEvent
			)
			deadline := time.After(8 * time.Second)
			for {
				select {
				case ev := <-sess.Events():
					if ev.Kind == contracts.CanonicalEventApprovalRequested {
						t.Fatalf("update_steps must not request approval in %q mode: %+v", mode, ev)
					}
					if ev.Kind == contracts.CanonicalEventPlanUpdated {
						planEvents = append(planEvents, ev)
					}
					if ev.Kind == contracts.CanonicalEventToolCallCompleted {
						toolResults = append(toolResults, ev)
					}
					if ev.Kind == contracts.CanonicalEventTurnSettled {
						if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
							t.Fatalf("expected TURN_STATUS_COMPLETED in %q mode, got %+v", mode, ev)
						}
						goto done
					}
				case <-deadline:
					t.Fatalf("timed out waiting for turn settlement in %q mode", mode)
				}
			}

		done:
			if len(toolResults) != 2 {
				t.Fatalf("expected 2 tool results in %q mode, got %d", mode, len(toolResults))
			}
			for _, tr := range toolResults {
				if tr.IsError || tr.Output != "OK" {
					t.Fatalf("unexpected tool result in %q mode: %+v", mode, tr)
				}
			}
			if len(planEvents) != 2 {
				t.Fatalf("expected 2 plan_updated events in %q mode, got %d", mode, len(planEvents))
			}
			first := planEvents[0]
			if first.TurnID != turnID || first.Plan == nil || first.Plan.TurnID != turnID || first.Plan.Removed {
				t.Fatalf("unexpected first plan event in %q mode: %+v", mode, first)
			}
			if first.Plan.Explanation != "初始化任务计划" || len(first.Plan.Entries) != 5 {
				t.Fatalf("unexpected first plan payload in %q mode: %+v", mode, first.Plan)
			}
			wantStatuses := []string{"completed", "in_progress", "in_progress", "skipped", "failed"}
			for i, want := range wantStatuses {
				if first.Plan.Entries[i].Status != want {
					t.Fatalf("mode %q entry[%d] status = %q, want %q", mode, i, first.Plan.Entries[i].Status, want)
				}
			}
			second := planEvents[1]
			if second.TurnID != turnID || second.Plan == nil || !second.Plan.Removed || second.Plan.PlanID != plan.DefaultPlanID {
				t.Fatalf("expected M06 Removed=true plan event in %q mode, got %+v", mode, second)
			}
		})
	}
}

func TestBambooPlanSyncStateAndRestoreBaseline(t *testing.T) {
	restored := []*corev1.SessionPlanSnapshot{
		{
			PlanId: plan.DefaultPlanID,
			Kind:   corev1.PlanKind_PLAN_KIND_CHECKLIST,
			Entries: []*corev1.SessionPlanEntry{
				{Id: "1", Content: "已恢复步骤", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_IN_PROGRESS},
			},
		},
	}

	sess := newBambooSession(nil, nil, contracts.OpenSessionOptions{
		SessionID:    "sess-bamboo-restore",
		Restoring:    true,
		InitialPlans: restored,
	}, "openai", "gpt-4.1", "", "default")

	// 恢复基线与新入参内容完全等价时应被防抖跳过。
	sess.applyPlanUpdate("turn-r1", plan.Snapshot{
		PlanID: plan.DefaultPlanID,
		Kind:   plan.KindChecklist,
		Entries: []plan.Entry{
			{ID: "1", Content: "已恢复步骤", Status: plan.StatusInProgress},
		},
	})
	select {
	case ev := <-sess.Events():
		t.Fatalf("expected equivalent plan after restore to be deduped, got %+v", ev)
	default:
	}

	// SyncPlansState 重置为空后，再推送空数组不发射冗余移除帧；推送新条目正常发射。
	sess.SyncPlansState(nil)
	sess.applyPlanUpdate("turn-r2", plan.Snapshot{
		PlanID:  plan.DefaultPlanID,
		Kind:    plan.KindChecklist,
		Entries: []plan.Entry{},
	})
	select {
	case ev := <-sess.Events():
		t.Fatalf("expected no remove event after SyncPlansState(nil), got %+v", ev)
	default:
	}

	sess.applyPlanUpdate("turn-r2", plan.Snapshot{
		PlanID: plan.DefaultPlanID,
		Kind:   plan.KindChecklist,
		Entries: []plan.Entry{
			{ID: "1", Content: "回退后新步骤", Status: plan.StatusPending},
		},
	})
	select {
	case ev := <-sess.Events():
		if ev.Kind != contracts.CanonicalEventPlanUpdated || ev.TurnID != "turn-r2" ||
			ev.Plan == nil || len(ev.Plan.Entries) != 1 || ev.Plan.Entries[0].Content != "回退后新步骤" {
			t.Fatalf("unexpected plan event after SyncPlansState reset: %+v", ev)
		}
	default:
		t.Fatal("expected plan_updated event after SyncPlansState reset")
	}
}
