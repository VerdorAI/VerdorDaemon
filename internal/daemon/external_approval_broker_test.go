package daemon

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestReconcileExternalApprovalToolCallID(t *testing.T) {
	t.Run("matches call_mcp_tool wrapper and disambiguates concurrent calls by arguments", func(t *testing.T) {
		a := &SessionActor{
			activeToolCalls: map[string]struct{}{
				contracts.ToolCallSlotKey("", "call-real-1"): {},
				contracts.ToolCallSlotKey("", "call-real-2"): {},
			},
			boundApprovalToolCallIDs: make(map[string]string),
			acc: turnAccumulator{
				blocks: []*corev1.ContentBlock{
					{
						Block: &corev1.ContentBlock_ToolUse{
							ToolUse: &corev1.ToolUseContentBlock{
								ToolCallId: "call-real-1",
								ToolName:   "call_mcp_tool",
								InputJson:  `{"ServerName":"verdor-core","ToolName":"mcp__stitch__get_screen","Arguments":{"id":"screen-1"}}`,
							},
						},
					},
					{
						Block: &corev1.ContentBlock_ToolUse{
							ToolUse: &corev1.ToolUseContentBlock{
								ToolCallId: "call-real-2",
								ToolName:   "call_mcp_tool",
								InputJson:  `{"ServerName":"verdor-core","ToolName":"mcp__stitch__get_screen","Arguments":{"id":"screen-2"}}`,
							},
						},
					},
				},
			},
		}

		rec1 := &contracts.ApprovalRecord{
			ApprovalID: "apr-1",
			ToolCallID: "tc_mcp_fake-1",
			ToolName:   "mcp__stitch__get_screen",
			InputJSON:  `{"id":"screen-1"}`,
		}
		a.reconcileExternalApprovalToolCallID(rec1)
		if rec1.ToolCallID != "call-real-1" {
			t.Fatalf("rec1.ToolCallID = %q, want %q", rec1.ToolCallID, "call-real-1")
		}

		rec2 := &contracts.ApprovalRecord{
			ApprovalID: "apr-2",
			ToolCallID: "tc_mcp_fake-2",
			ToolName:   "mcp__stitch__get_screen",
			InputJSON:  `{"id":"screen-2"}`,
		}
		a.reconcileExternalApprovalToolCallID(rec2)
		if rec2.ToolCallID != "call-real-2" {
			t.Fatalf("rec2.ToolCallID = %q, want %q", rec2.ToolCallID, "call-real-2")
		}
	})

	t.Run("matches plugin, request_project_mount, and spawn_subsession direct tool calls", func(t *testing.T) {
		a := &SessionActor{
			activeToolCalls: map[string]struct{}{
				contracts.ToolCallSlotKey("", "call-plg"):   {},
				contracts.ToolCallSlotKey("", "call-pm"):    {},
				contracts.ToolCallSlotKey("", "call-spawn"): {},
			},
			boundApprovalToolCallIDs: make(map[string]string),
			acc: turnAccumulator{
				blocks: []*corev1.ContentBlock{
					{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{
						ToolCallId: "call-plg", ToolName: "mcp__verdor-core__plugin__docker__restart", InputJson: `{"id":"web"}`,
					}}},
					{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{
						ToolCallId: "call-pm", ToolName: "default_api:request_project_mount", InputJson: `{"action":"attach","repo_id":"r1"}`,
					}}},
					{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{
						ToolCallId: "call-spawn", ToolName: "spawn_subsession", InputJson: `{"title":"sub"}`,
					}}},
				},
			},
		}

		cases := []struct {
			aprID    string
			fakeID   string
			toolName string
			want     string
		}{
			{"apr-plg", "tc_plg_x", "plugin__docker__restart", "call-plg"},
			{"apr-pm", "tc_pm_x", ToolNameRequestProjectMount, "call-pm"},
			{"apr-spawn", "tc_spawn_x", ToolNameSpawnSubSession, "call-spawn"},
		}
		for _, tc := range cases {
			rec := &contracts.ApprovalRecord{
				ApprovalID: tc.aprID,
				ToolCallID: tc.fakeID,
				ToolName:   tc.toolName,
			}
			a.reconcileExternalApprovalToolCallID(rec)
			if rec.ToolCallID != tc.want {
				t.Fatalf("%s: got ToolCallID=%q, want %q", tc.aprID, rec.ToolCallID, tc.want)
			}
		}
	})

	t.Run("matches Antigravity eager single-underscore verdor-core tools ignoring toolSummary", func(t *testing.T) {
		a := &SessionActor{
			activeToolCalls: map[string]struct{}{
				contracts.ToolCallSlotKey("", "call-eager-1"): {},
				contracts.ToolCallSlotKey("", "call-eager-2"): {},
			},
			boundApprovalToolCallIDs: make(map[string]string),
			acc: turnAccumulator{
				blocks: []*corev1.ContentBlock{
					{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{
						ToolCallId: "call-eager-1",
						ToolName:   "mcp_verdor-core_plugin__docker__restart",
						InputJson:  `{"id":"web","toolSummary":"Restart web container"}`,
					}}},
					{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{
						ToolCallId: "call-eager-2",
						ToolName:   "mcp_verdor-core_plugin__docker__restart",
						InputJson:  `{"id":"db","toolSummary":"Restart db container"}`,
					}}},
				},
			},
		}
		rec := &contracts.ApprovalRecord{
			ApprovalID: "apr-eager-db",
			ToolCallID: "tc_plg_fake",
			ToolName:   "plugin__docker__restart",
			InputJSON:  `{"id":"db"}`,
		}
		a.reconcileExternalApprovalToolCallID(rec)
		if rec.ToolCallID != "call-eager-2" {
			t.Fatalf("rec.ToolCallID = %q, want call-eager-2", rec.ToolCallID)
		}
	})

	t.Run("does not steal unrelated active tool call when no name matches", func(t *testing.T) {
		a := &SessionActor{
			activeToolCalls: map[string]struct{}{
				contracts.ToolCallSlotKey("", "call-read"): {},
			},
			boundApprovalToolCallIDs: make(map[string]string),
			acc: turnAccumulator{
				blocks: []*corev1.ContentBlock{
					{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{
						ToolCallId: "call-read", ToolName: "read_file", InputJson: `{"path":"a.go"}`,
					}}},
				},
			},
		}
		rec := &contracts.ApprovalRecord{
			ApprovalID: "apr-miss",
			ToolCallID: "tc_mcp_keep",
			ToolName:   "mcp__github__create_issue",
		}
		a.reconcileExternalApprovalToolCallID(rec)
		if rec.ToolCallID != "tc_mcp_keep" {
			t.Fatalf("unexpectedly matched unrelated tool: %q", rec.ToolCallID)
		}
	})
}

func TestExternalApprovalEndToEndCarriesRealToolCallIDAndToolName(t *testing.T) {
	prov := &subagentHarnessProvider{factory: func(opts contracts.OpenSessionOptions) *subagentTestHarness {
		return newSubagentTestHarness("ext-mcp-0086", &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsToolApproval: true}, nil)
	}}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             newMemStore(),
		Harnesses:         prov,
		DaemonEpoch:       "ep-mcp-0086",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx, cancel := context.WithTimeout(withClient(context.Background(), "desktop", "desktop-1"), 5*time.Second)
	defer cancel()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "MCP Approval Inline",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	st, _ := watchAndAttach(t, ctx, pool, sid)
	h := prov.sessions[0]

	// 1. 模拟上游 Harness 先发出真实 call_mcp_tool 的 ToolCallStarted
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		ToolCallID: "real-mcp-call-99",
		ToolName:   "call_mcp_tool",
		InputJSON:  `{"ServerName":"stitch","ToolName":"get_screen","Arguments":{"screenId":"s1"}}`,
	}
	waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetToolCallStarted() != nil && f.GetToolCallStarted().GetToolCallId() == "real-mcp-call-99"
	}, "tool_call_started")

	// 2. 经 MCP Bridge 发起外部 MCP 工具审批（原本会生成 tc_mcp_* 占位 ID）
	type authOut struct {
		allowed bool
		reason  string
		err     error
	}
	authCh := make(chan authOut, 1)
	go func() {
		allowed, reason, aErr := pool.AuthorizeExternalMCPTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     sid,
			ToolName:      "mcp__stitch__get_screen",
			ArgumentsJSON: `{"screenId":"s1"}`,
		}, contracts.MCPToolDefinition{
			Name:        "mcp__stitch__get_screen",
			Description: "Read Stitch screen",
		})
		authCh <- authOut{allowed: allowed, reason: reason, err: aErr}
	}()

	reqFrame := waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetApprovalRequested() != nil
	}, "approval_requested")
	pending := reqFrame.GetApprovalRequested().GetApproval()
	if pending.GetToolCallId() != "real-mcp-call-99" {
		t.Fatalf("ApprovalRequested.ToolCallId = %q, want real-mcp-call-99", pending.GetToolCallId())
	}

	// 3. 桌面端点击允许后，ApprovalResolvedEvent 必须携带真实 ToolCallId 与可读 ToolName
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-allow-mcp-99",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: pending.GetApprovalId(),
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("ResolveApproval: %v", err)
	}

	resFrame := waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetApprovalResolved() != nil && f.GetApprovalResolved().GetApprovalId() == pending.GetApprovalId()
	}, "approval_resolved")
	resEv := resFrame.GetApprovalResolved()
	if resEv.GetToolCallId() != "real-mcp-call-99" {
		t.Fatalf("ApprovalResolved.ToolCallId = %q, want real-mcp-call-99", resEv.GetToolCallId())
	}
	if resEv.GetToolName() != "mcp__stitch__get_screen" {
		t.Fatalf("ApprovalResolved.ToolName = %q, want mcp__stitch__get_screen", resEv.GetToolName())
	}

	out := <-authCh
	if out.err != nil || !out.allowed {
		t.Fatalf("AuthorizeExternalMCPTool result = %+v, want allowed=true err=nil", out)
	}
}
