package external

import (
	"encoding/json"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestBug0188AgySubagentModelStartTranscriptAndTerminal(t *testing.T) {
	// 1. invoke_subagent 显式指定模型与 inherit 过滤
	_, specsExplicit := parseAgySubagentStartSpecs(
		"tc-1",
		"invoke_subagent",
		"",
		`{"Role":"Carbon Reviewer","Prompt":"audit","Model":"Gemini Carbon (High)"}`,
	)
	if len(specsExplicit) != 1 || specsExplicit[0].Model != "Gemini Carbon (High)" {
		t.Fatalf("expected explicit model parsed, got %+v", specsExplicit)
	}
	_, specsInherit := parseAgySubagentStartSpecs(
		"tc-2",
		"invoke_subagent",
		"",
		`{"Role":"Researcher","Prompt":"scan","Model":"inherit"}`,
	)
	if len(specsInherit) != 1 || specsInherit[0].Model != "" {
		t.Fatalf("expected inherit placeholder stripped, got %+v", specsInherit)
	}

	// 2. running 事件携带模型，终态事件留空防止覆盖已升级的 transcript 真实模型
	runningEv := buildAgySubagentEvent(&specsExplicit[0], "running", "", 1000)
	if runningEv.SubagentModel != "Gemini Carbon (High)" {
		t.Fatalf("expected running event model, got %+v", runningEv)
	}
	idleEv := buildAgySubagentEvent(&specsExplicit[0], "idle", "end_turn", 2000)
	if idleEv.SubagentModel != "" {
		t.Fatalf("expected terminal event model empty to protect runtime upgrade, got %q", idleEv.SubagentModel)
	}

	// 3. transcript PLANNER_RESPONSE 捕获真实模型并按 slot 去重
	slot := &agyWatchedSubagent{
		subagentID:       "agy-subagent:tc-1",
		parentToolCallID: "tc-1",
		title:            "Carbon Reviewer",
		prompt:           "audit",
	}
	line1 := []byte(`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","model":"gemini-4-carbon-high","thinking":"checking"}`)
	evs1 := parseChildTranscriptLineLocked(slot, line1, "parent-conv")
	var modelUpdates int
	for _, ev := range evs1 {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated {
			modelUpdates++
			if ev.SubagentModel != "gemini-4-carbon-high" || ev.SubagentState != "running" {
				t.Fatalf("unexpected transcript subagent update: %+v", ev)
			}
		}
	}
	if modelUpdates != 1 {
		t.Fatalf("expected 1 model update on step 1, got %d", modelUpdates)
	}

	// 相同模型的后续步骤不得重复发射 SubagentUpdated
	line2 := []byte(`{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","model":"gemini-4-carbon-high","content":"done"}`)
	evs2 := parseChildTranscriptLineLocked(slot, line2, "parent-conv")
	for _, ev := range evs2 {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated {
			t.Fatalf("expected duplicate model suppressed on step 2, got %+v", ev)
		}
	}
}

func TestBug0188ClaudeSubagentModelCaptureAndDedup(t *testing.T) {
	s := &claudeSession{
		emitter:        harness.NewEventEmitter(32),
		toolNames:      make(map[string]string),
		toolStartTimes: make(map[string]time.Time),
		asyncSubagents: make(map[string]string),
		subagentModels: make(map[string]string),
	}

	// 1. 父工具 Agent 入参携带短别名 model:"haiku"
	s.handleAssistantFrame(claudeInboundFrame{
		Type: "assistant",
		Message: &claudeMessagePayload{
			ID: "msg-parent-1",
			Content: []claudeContentBlock{
				{
					Type:  "tool_use",
					ID:    "tu-agent-1",
					Name:  "Agent",
					Input: json.RawMessage(`{"description":"Scan files","model":"haiku"}`),
				},
			},
		},
	})

	// 2. 子代理流式 message_start 上报权威真实模型，应升级并广播一次
	s.handleStreamEventFrame(claudeInboundFrame{
		Type:            "stream_event",
		ParentToolUseID: "tu-agent-1",
		Event: &claudeStreamEventPayload{
			Type:    "message_start",
			Message: &claudeMessagePayload{Model: "claude-haiku-4-5-20251001"},
		},
	})

	// 3. 紧随其后的 assistant 帧携带相同模型，应去重不重复发射 SubagentUpdated
	s.handleAssistantFrame(claudeInboundFrame{
		Type:            "assistant",
		ParentToolUseID: "tu-agent-1",
		Message: &claudeMessagePayload{
			ID:    "msg-sub-1",
			Model: "claude-haiku-4-5-20251001",
			Content: []claudeContentBlock{
				{Type: "text", Text: "all clear"},
			},
		},
	})

	var models []string
	for {
		select {
		case ev := <-s.emitter.Events():
			if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "claude-task:tu-agent-1" {
				models = append(models, ev.SubagentModel)
			}
		default:
			goto done
		}
	}
done:
	if len(models) != 2 || models[0] != "haiku" || models[1] != "claude-haiku-4-5-20251001" {
		t.Fatalf("expected [haiku, claude-haiku-4-5-20251001], got %v", models)
	}
}

func TestBug0188CodexSubagentModelWithoutParentBackfill(t *testing.T) {
	s := &codexSession{
		emitter:             harness.NewEventEmitter(32),
		threadID:            "thread-parent",
		currentModel:        "gpt-5.4",
		collabSubagentIDs:   make(map[string]string),
		collabThreadToSubID: make(map[string]string),
	}

	// 1. item.Model 为空时严禁回填父线程 currentModel
	s.handleItemStartedForThread("", codexItemEntry{
		ID:              "collab-1",
		Type:            "collabAgentToolCall",
		Tool:            "worker",
		ReceiverThreads: []string{"thread-child-1"},
	})

	// 2. 子线程 thread/started 携带真实模型时正确上报
	s.handleServerNotification("thread/started", json.RawMessage(`{"thread":{"id":"thread-child-1","model":"gpt-5-codex","modelProvider":"openai"}}`))

	var got []contracts.CanonicalEvent
	for {
		select {
		case ev := <-s.emitter.Events():
			if ev.Kind == contracts.CanonicalEventSubagentUpdated {
				got = append(got, ev)
			}
		default:
			goto done
		}
	}
done:
	if len(got) != 2 {
		t.Fatalf("expected 2 subagent events, got %d (%+v)", len(got), got)
	}
	if got[0].SubagentModel != "" {
		t.Fatalf("must not backfill parent model on empty codex item.Model, got %q", got[0].SubagentModel)
	}
	if got[1].SubagentModel != "gpt-5-codex" || got[1].SubagentModelProvider != "openai" {
		t.Fatalf("expected child thread/started model gpt-5-codex/openai, got %+v", got[1])
	}
}

func TestBug0188ACPChildConfigOptionIsolatedAndExtracted(t *testing.T) {
	sess := &acpSession{
		events:            make(chan contracts.CanonicalEvent, 32),
		externalSessionID: "parent-acp",
		subagents:         make(map[acp.SessionId]*acpSubagentBinding),
	}
	parentOpt := acp.SessionConfigOption{
		Select: &acp.SessionConfigOptionSelect{
			Id:           "model",
			Name:         "Model",
			Category:     acp.Ptr(acp.SessionConfigOptionCategoryModel),
			CurrentValue: "parent-model",
			Options:      acp.SessionConfigSelectOptions{},
		},
	}
	sess.setConfigOptions([]acp.SessionConfigOption{parentOpt})

	binding := &acpSubagentBinding{
		ChildSessionID: "child-acp-1",
		Parent:         sess,
		Title:          "Auditor",
		State:          "running",
	}
	sess.subagents[binding.ChildSessionID] = binding

	childOpt := acp.SessionConfigOption{
		Select: &acp.SessionConfigOptionSelect{
			Id:           "model",
			Name:         "Model",
			Category:     acp.Ptr(acp.SessionConfigOptionCategoryModel),
			CurrentValue: "gemini-4-carbon-high",
			Options:      acp.SessionConfigSelectOptions{},
		},
	}
	err := handleACPSessionUpdate(sess, binding, acp.SessionNotification{
		SessionId: binding.ChildSessionID,
		Update: acp.SessionUpdate{
			ConfigOptionUpdate: &acp.SessionConfigOptionUpdate{
				ConfigOptions: []acp.SessionConfigOption{childOpt},
			},
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// 父会话 configOptions 绝不被子代理覆盖
	if len(sess.configOptions) != 1 || sess.configOptions[0].GetCurrentValue() != "parent-model" {
		t.Fatalf("parent configOptions polluted by child subagent: %+v", sess.configOptions)
	}

	var sawConfigBroadcast bool
	var announcedModel string
	for {
		select {
		case ev := <-sess.events:
			if ev.Kind == contracts.CanonicalEventConfigOptionsUpdated {
				sawConfigBroadcast = true
			}
			if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "child-acp-1" {
				announcedModel = ev.SubagentModel
			}
		default:
			goto done
		}
	}
done:
	if sawConfigBroadcast {
		t.Fatal("child ConfigOptionUpdate must not broadcast parent ConfigOptionsUpdated")
	}
	if announcedModel != "gemini-4-carbon-high" {
		t.Fatalf("expected child model extracted as gemini-4-carbon-high, got %q", announcedModel)
	}
}
