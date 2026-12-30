package daemon

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
)

func TestCorrelatorL1VirtualPathAndSubagentZeroGhostCard(t *testing.T) {
	c := newNativeToolCorrelator()

	// 1. 虚拟路径原始入参 L1 精确归并（早于 translateJSONVirtualPaths 算哈希）。
	rawVirtualArgs := `{"source_path":"/Users/u/.verdor/daemon/p/deadbeef1234/docs/spec.md","title":"Spec"}`
	u := nativetool.Unwrap("call_mcp_tool", `{"ServerName":"verdor-core","ToolName":"verdor_artifact_import","Arguments":`+rawVirtualArgs+`}`)
	pre, bound := c.OnHarnessToolStarted("tc_import_1", "tc_import_1", "", "", u, false)
	if bound || pre == nil || pre.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_PREPARING {
		t.Fatalf("expected PREPARING pre-projection before native arrives, got meta=%+v bound=%v", pre, bound)
	}

	authMeta := &corev1.ToolInvocationMeta{
		Origin:            corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName:     "verdor_artifact_import",
		ServerId:          "verdor",
		NativeDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT,
		NativeAction:      "import",
		NativeExecutionId: "nt_exec_import_1",
		Phase:             corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		Detail: &corev1.ToolInvocationMeta_Artifact{
			Artifact: &corev1.ArtifactToolDetail{
				Action:        corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_IMPORT,
				ArtifactId:    "art_99",
				Title:         "Spec",
				Version:       1,
				IsNewArtifact: true,
			},
		},
	}
	slot, rec, emit := c.OnNativeEvent(contracts.NativeToolEvent{
		Kind:          contracts.NativeToolEventCompleted,
		ExecutionID:   "nt_exec_import_1",
		CanonicalName: "verdor_artifact_import",
		RawArgsJSON:   rawVirtualArgs,
		Meta:          authMeta,
	})
	if slot == nil || slot.toolCallID != "tc_import_1" || rec == nil || !emit {
		t.Fatalf("expected L1 bind to tc_import_1, got slot=%+v rec=%+v emit=%v", slot, rec, emit)
	}
	if got := c.MetaForSlot("tc_import_1").GetArtifact().GetArtifactId(); got != "art_99" {
		t.Fatalf("expected authoritative artifact_id art_99, got %q", got)
	}

	// 2. 外部子代理（SubagentID != ""）与父共享 Token：走同一 L1 匹配池且绝不发射父主线 synthetic 兜底卡。
	subArgs := `{"title":"Subagent Report","type_name":"document","content":"# ok"}`
	subUnwrapped := nativetool.Unwrap("mcp__verdor-core__verdor_artifact_create", subArgs)
	subSlotKey := contracts.ToolCallSlotKey("sub_1", "tc_sub_1")
	_, _ = c.OnHarnessToolStarted(subSlotKey, "tc_sub_1", "sub_1", "Worker", subUnwrapped, false)

	subMeta := &corev1.ToolInvocationMeta{
		Origin:            corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName:     "verdor_artifact_create",
		ServerId:          "verdor",
		NativeDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT,
		NativeAction:      "create",
		NativeExecutionId: "nt_exec_sub_1",
		Phase:             corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		Detail: &corev1.ToolInvocationMeta_Artifact{
			Artifact: &corev1.ArtifactToolDetail{
				Action:     corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_CREATE,
				ArtifactId: "art_sub_1",
				Title:      "Subagent Report",
				Version:    1,
			},
		},
	}
	matchedSub, _, emitSub := c.OnNativeEvent(contracts.NativeToolEvent{
		Kind:          contracts.NativeToolEventCompleted,
		ExecutionID:   "nt_exec_sub_1",
		CanonicalName: "verdor_artifact_create",
		RawArgsJSON:   subArgs,
		Meta:          subMeta,
	})
	if matchedSub == nil || matchedSub.subagentID != "sub_1" || matchedSub.toolCallID != "tc_sub_1" || !emitSub {
		t.Fatalf("expected native event matched to subagent slot, got slot=%+v emit=%v", matchedSub, emitSub)
	}
	if tcID, sid, title, ok := c.ToolCallSlotForExec("nt_exec_sub_1"); !ok || tcID != "tc_sub_1" || sid != "sub_1" || title != "Worker" {
		t.Fatalf("unexpected ToolCallSlotForExec: tc=%q sub=%q title=%q ok=%v", tcID, sid, title, ok)
	}
	if fallbacks := c.CollectSyntheticFallbacks(); len(fallbacks) != 0 {
		t.Fatalf("expected 0 synthetic fallbacks when subagent claimed execution, got %d", len(fallbacks))
	}
}

func TestCorrelatorACPMultiFrameReindexAndBug0130LateBackfill(t *testing.T) {
	ctx := context.Background()
	h := newNativeTestHarness(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY)
	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:    "sess_bug0130",
			ActiveTurnID: "turn_1",
			TurnStatus:   corev1.TurnStatus_TURN_STATUS_RUNNING,
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		},
		Harness: h,
	})
	defer func() { _ = actor.Close(ctx) }()

	// 先订阅 Actor 事件流（经官方 attachCh 通道，严禁并发裸读 actor.ring）。
	frameCh := subscribeActorFrames(t, actor)

	// 先让执行现场产出 Completed（早于 Harness 补参），停留在 earlyNative。
	artArgs := `{"title":"Late Backfill Doc","type_name":"document","content":"# hi"}`
	actor.EnqueueNativeToolEvent(contracts.NativeToolEvent{
		Kind:          contracts.NativeToolEventCompleted,
		SessionID:     "sess_bug0130",
		TurnID:        "turn_1",
		ExecutionID:   "nt_late_1",
		CanonicalName: "verdor_artifact_create",
		RawArgsJSON:   artArgs,
		Meta: &corev1.ToolInvocationMeta{
			Origin:            corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName:     "verdor_artifact_create",
			ServerId:          "verdor",
			NativeDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT,
			NativeAction:      "create",
			NativeExecutionId: "nt_late_1",
			Phase:             corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
			Detail: &corev1.ToolInvocationMeta_Artifact{
				Artifact: &corev1.ArtifactToolDetail{
					Action:     corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_CREATE,
					ArtifactId: "art_late_77",
					Title:      "Late Backfill Doc",
					Version:    1,
				},
			},
		},
	})

	// 场景：BUG 0130 —— 先收到空参占位 ToolCallStarted -> 立刻 ToolCallCompleted -> 最后迟到补发完整入参 ToolCallStarted。
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		TurnID:     "turn_1",
		ToolCallID: "tc_late_1",
		ToolName:   "call_mcp_tool",
		InputJSON:  "{}",
	}
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		TurnID:     "turn_1",
		ToolCallID: "tc_late_1",
		ToolName:   "call_mcp_tool",
		Output:     `{"ok":true}`,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		TurnID:     "turn_1",
		ToolCallID: "tc_late_1",
		ToolName:   "call_mcp_tool",
		InputJSON:  `{"ServerName":"verdor-core","ToolName":"verdor_artifact_create","Arguments":` + artArgs + `}`,
	}

	// 结算前检查订阅帧流中是否落出了富化后的 ToolCallStarted 且带有权威 artifact_id=art_late_77。
	deadline := time.After(3 * time.Second)
	for {
		select {
		case f := <-frameCh:
			if tcs := f.GetToolCallStarted(); tcs != nil && tcs.GetToolCallId() == "tc_late_1" {
				if tcs.GetToolMeta().GetArtifact().GetArtifactId() == "art_late_77" {
					return
				}
			}
		case <-deadline:
			t.Fatal("timed out waiting for BUG 0130 late ToolCallStarted backfill with authoritative ToolMeta")
		}
	}
}

func TestHibernateGuardBlocksWhileNativeToolInFlightAndPurifyPrefersCanonicalName(t *testing.T) {
	ctx := context.Background()
	h := newNativeTestHarness(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE)
	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:   "sess_hib_guard",
			TurnStatus:  corev1.TurnStatus_TURN_STATUS_COMPLETED,
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		},
		Harness: h,
	})
	defer func() { _ = actor.Close(ctx) }()

	// 投入 NativeToolEventStarted（尚未 Completed）：HibernateIfIdle 必须因 HasInFlight() 拒绝休眠。
	actor.EnqueueNativeToolEvent(contracts.NativeToolEvent{
		Kind:          contracts.NativeToolEventStarted,
		SessionID:     "sess_hib_guard",
		ExecutionID:   "nt_inflight_1",
		CanonicalName: "verdor_browser_open",
		RawArgsJSON:   `{"url":"https://example.com"}`,
		Meta: &corev1.ToolInvocationMeta{
			Origin:            corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName:     "verdor_browser_open",
			NativeDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER,
			NativeExecutionId: "nt_inflight_1",
			Phase:             corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING,
		},
	})
	if actor.HibernateIfIdle(ctx, 0, true) {
		t.Fatal("expected HibernateIfIdle refused while native tool is in-flight")
	}

	// 投入 Completed 后，因果排空屏障先消费 Completed 再检查不变式，休眠必须放行。
	actor.EnqueueNativeToolEvent(contracts.NativeToolEvent{
		Kind:          contracts.NativeToolEventCompleted,
		SessionID:     "sess_hib_guard",
		ExecutionID:   "nt_inflight_1",
		CanonicalName: "verdor_browser_open",
		RawArgsJSON:   `{"url":"https://example.com"}`,
		Meta: &corev1.ToolInvocationMeta{
			Origin:            corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName:     "verdor_browser_open",
			NativeDomain:      corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER,
			NativeExecutionId: "nt_inflight_1",
			Phase:             corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		},
	})
	if !actor.HibernateIfIdle(ctx, 0, true) {
		t.Fatal("expected HibernateIfIdle allowed after native tool completed")
	}

	// 跨渠道接续净化摘要优先取 ToolMeta.CanonicalName，杜绝泄露 call_mcp_tool 黑话。
	summary, _ := formatPurifiedToolResult(&corev1.ToolResultContentBlock{
		ToolCallId: "tc_1",
		ToolName:   "call_mcp_tool",
		Output:     "created",
		ToolMeta: &corev1.ToolInvocationMeta{
			CanonicalName: "verdor_artifact_create",
		},
	})
	if !strings.Contains(summary, "verdor_artifact_create") || strings.Contains(summary, "call_mcp_tool") {
		t.Fatalf("expected purified summary to prefer canonical name, got %q", summary)
	}
}

func TestCorrelatorConcurrentEagerSingleUnderscoreSkillsWithToolSummary(t *testing.T) {
	c := newNativeToolCorrelator()

	// 并发两路 Antigravity Eager 单下划线 verdor_read_skill（Harness 带 toolSummary，mcpbridge 不带 toolSummary）
	u1 := nativetool.Unwrap("mcp_verdor-core_verdor_read_skill", `{"name":"go-doc","toolSummary":"Read go-doc skill"}`)
	u2 := nativetool.Unwrap("mcp_verdor-core_verdor_read_skill", `{"name":"git-commit","toolSummary":"Read git-commit skill"}`)
	if u1.Origin != corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE || u1.CanonicalName != "verdor_read_skill" {
		t.Fatalf("unexpected unwrap u1: %+v", u1)
	}
	if u2.Origin != corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE || u2.CanonicalName != "verdor_read_skill" {
		t.Fatalf("unexpected unwrap u2: %+v", u2)
	}
	_, _ = c.OnHarnessToolStarted("tc_skill_1", "tc_skill_1", "", "", u1, false)
	_, _ = c.OnHarnessToolStarted("tc_skill_2", "tc_skill_2", "", "", u2, false)

	// 乱序先完成第二个技能，验证 L1 精确绑定而非被 toolSummary 击穿或串绑
	slot2, _, emit2 := c.OnNativeEvent(contracts.NativeToolEvent{
		Kind:          contracts.NativeToolEventCompleted,
		ExecutionID:   "nt_skill_2",
		CanonicalName: "verdor_read_skill",
		RawArgsJSON:   `{"name":"git-commit"}`,
		Meta: &corev1.ToolInvocationMeta{
			Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName: "verdor_read_skill",
			ServerId:      "verdor",
			NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SKILL,
			NativeAction:  "read",
			Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
			Detail: &corev1.ToolInvocationMeta_Skill{
				Skill: &corev1.SkillToolDetail{Action: "read", SkillName: "git-commit", ContentBytes: 4096},
			},
		},
	})
	if slot2 == nil || slot2.toolCallID != "tc_skill_2" || !emit2 {
		t.Fatalf("expected L1 bind to tc_skill_2, got slot=%+v emit=%v", slot2, emit2)
	}
	slot1, _, emit1 := c.OnNativeEvent(contracts.NativeToolEvent{
		Kind:          contracts.NativeToolEventCompleted,
		ExecutionID:   "nt_skill_1",
		CanonicalName: "verdor_read_skill",
		RawArgsJSON:   `{"name":"go-doc"}`,
		Meta: &corev1.ToolInvocationMeta{
			Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName: "verdor_read_skill",
			ServerId:      "verdor",
			NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SKILL,
			NativeAction:  "read",
			Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
			Detail: &corev1.ToolInvocationMeta_Skill{
				Skill: &corev1.SkillToolDetail{Action: "read", SkillName: "go-doc", ContentBytes: 8192},
			},
		},
	})
	if slot1 == nil || slot1.toolCallID != "tc_skill_1" || !emit1 {
		t.Fatalf("expected L1 bind to tc_skill_1, got slot=%+v emit=%v", slot1, emit1)
	}
	if got := c.MetaForSlot("tc_skill_1").GetSkill().GetContentBytes(); got != 8192 {
		t.Fatalf("tc_skill_1 ContentBytes = %d, want 8192", got)
	}
	if got := c.MetaForSlot("tc_skill_2").GetSkill().GetContentBytes(); got != 4096 {
		t.Fatalf("tc_skill_2 ContentBytes = %d, want 4096", got)
	}
}

type nativeTestHarness struct {
	kind   corev1.HarnessKind
	events chan contracts.CanonicalEvent
	closed bool
}

func newNativeTestHarness(kind corev1.HarnessKind) *nativeTestHarness {
	return &nativeTestHarness{
		kind:   kind,
		events: make(chan contracts.CanonicalEvent, 64),
	}
}

func (h *nativeTestHarness) Kind() corev1.HarnessKind                { return h.kind }
func (h *nativeTestHarness) Capabilities() *corev1.HarnessCapabilities { return &corev1.HarnessCapabilities{} }
func (h *nativeTestHarness) ExternalSessionID() string               { return "ext_test" }
func (h *nativeTestHarness) Events() <-chan contracts.CanonicalEvent { return h.events }
func (h *nativeTestHarness) StartTurn(_ context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: "ext_test"}, nil
}
func (h *nativeTestHarness) Steer(_ context.Context, _ string) error       { return contracts.ErrUnsupported }
func (h *nativeTestHarness) FollowUp(_ context.Context, _ string) error    { return contracts.ErrUnsupported }
func (h *nativeTestHarness) Interrupt(_ context.Context, _, _ string) error { return nil }
func (h *nativeTestHarness) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (h *nativeTestHarness) Close(_ context.Context) error {
	if !h.closed {
		h.closed = true
		close(h.events)
	}
	return nil
}

func subscribeActorFrames(t *testing.T, actor *SessionActor) <-chan *corev1.SessionServerFrame {
	t.Helper()
	respCh := make(chan attachResult, 1)
	actor.attachCh <- attachRequest{
		ctx:      context.Background(),
		afterSeq: 0,
		client:   ClientIdentity{ID: "test_sub"},
		respCh:   respCh,
	}
	res := <-respCh
	if res.err != nil {
		t.Fatalf("attach test subscriber: %v", res.err)
	}
	out := make(chan *corev1.SessionServerFrame, 128)
	for _, f := range res.replay {
		out <- f
	}
	go func() {
		for f := range res.sub.ch {
			out <- f
		}
	}()
	t.Cleanup(func() {
		res.sub.closed.Store(true)
		select {
		case actor.detachCh <- detachRequest{subID: res.sub.id}:
		case <-actor.doneCh:
		}
	})
	return out
}
