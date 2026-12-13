//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type multiProviderMockHarness struct {
	mu       sync.Mutex
	harnesses []*corev1.HarnessInfo
	warmups  map[string]*contracts.WarmupResult
	opened   []contracts.OpenSessionOptions
	sessions map[string]*mockHarnessSession
	onOpen   func(opts contracts.OpenSessionOptions, s *mockHarnessSession)
}

func (m *multiProviderMockHarness) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return m.harnesses, nil
}

func (m *multiProviderMockHarness) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.opened = append(m.opened, opts)
	s := newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{
		SupportsSteer:        true,
		SupportsFollowUp:     true,
		SupportsToolApproval: true,
		SupportsStreaming:    true,
	})
	if m.onOpen != nil {
		m.onOpen(opts, s)
	}
	if m.sessions == nil {
		m.sessions = make(map[string]*mockHarnessSession)
	}
	m.sessions[opts.SessionID] = s
	return s, nil
}

func (m *multiProviderMockHarness) WarmupHarness(_ context.Context, kind corev1.HarnessKind, _ map[string]string, _ bool) (*contracts.WarmupResult, error) {
	if m.warmups == nil {
		return nil, nil
	}
	return m.warmups[contracts.ResolveEffectiveProviderID("", kind)], nil
}

func TestCrossProviderDiscoveryAndZeroPollutionSpawn(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "daemon.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	hp := &multiProviderMockHarness{
		harnesses: []*corev1.HarnessInfo{
			{
				Kind:        corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
				Id:          "claude-code",
				DisplayName: "Claude Code",
				Available:   true,
				AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				Capabilities: &corev1.HarnessCapabilities{SupportsFollowUp: true},
			},
			{
				Kind:        corev1.HarnessKind_HARNESS_KIND_CODEX,
				Id:          "codex",
				DisplayName: "Codex",
				Available:   true,
				AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				Capabilities: &corev1.HarnessCapabilities{SupportsFollowUp: true},
			},
			{
				Kind:              corev1.HarnessKind_HARNESS_KIND_PI,
				Id:                "pi",
				DisplayName:       "Pi",
				Available:         true,
				AuthState:         corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
				UnavailableReason: "please sign in",
			},
			{
				Kind:        corev1.HarnessKind_HARNESS_KIND_ACP,
				Id:          "acp",
				DisplayName: "Bare ACP",
				Available:   true,
			},
		},
		warmups: map[string]*contracts.WarmupResult{
			"codex": {
				ConfigOptions: []*corev1.SessionConfigOption{
					{
						Id:           "model",
						Category:     "model",
						CurrentValue: "gpt-5.3-codex",
						Choices: []*corev1.SessionConfigChoice{
							{Value: "gpt-5.3-codex", Label: "GPT-5.3 Codex"},
						},
					},
				},
			},
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Workspace: &mockWorkspace{},
		Harnesses: hp,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	wsDir := t.TempDir()
	parentResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		Title:         "Claude 主控",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ModelProvider: "anthropic",
		ModelId:       "claude-sonnet-4-6",
	})
	if err != nil {
		t.Fatalf("CreateSession(parent) failed: %v", err)
	}
	parentID := parentResp.GetSession().GetSessionId()

	// 1. list_available_providers 仅返回就绪具名引擎，过滤裸 acp 与 AUTH_REQUIRED 的 pi。
	rawProviders, err := pool.ExecuteListAvailableProvidersTool(ctx, parentID, `{}`)
	if err != nil {
		t.Fatalf("ExecuteListAvailableProvidersTool failed: %v", err)
	}
	var provOut struct {
		Providers []struct {
			HarnessKind string `json:"harness_kind"`
			ProviderID  string `json:"provider_id"`
		} `json:"providers"`
	}
	if err := json.Unmarshal([]byte(rawProviders), &provOut); err != nil {
		t.Fatalf("unmarshal providers failed: %v", err)
	}
	ids := map[string]bool{}
	for _, p := range provOut.Providers {
		ids[p.ProviderID] = true
	}
	if !ids["codex"] || !ids["claude-code"] {
		t.Fatalf("expected codex and claude-code in providers, got %v", ids)
	}
	if ids["acp"] || ids["pi"] {
		t.Fatalf("expected bare acp and unauthenticated pi excluded, got %v", ids)
	}

	// 2. 跨引擎派发 Codex 且不传 model_id -> 绝不继承父会话的 claude-sonnet-4-6。
	spawnOut, err := pool.ExecuteSpawnSubSessionTool(ctx, parentID, `{"title":"Codex 审查","harness_kind":"codex","prompt":"review code"}`)
	if err != nil {
		t.Fatalf("ExecuteSpawnSubSessionTool(codex) failed: %v", err)
	}
	var spawned struct {
		SubSessionID string `json:"subsession_id"`
		HarnessKind  string `json:"harness_kind"`
		ModelID      string `json:"model_id"`
		ControlMode  string `json:"control_mode"`
	}
	if err := json.Unmarshal([]byte(spawnOut), &spawned); err != nil {
		t.Fatalf("unmarshal spawn output failed: %v", err)
	}
	if spawned.HarnessKind != "codex" {
		t.Fatalf("expected codex harness, got %q", spawned.HarnessKind)
	}
	if spawned.ModelID != "" {
		t.Fatalf("expected empty model_id on cross-engine spawn (no parent claude pollution), got %q", spawned.ModelID)
	}
	if spawned.ControlMode != "ai_managed" {
		t.Fatalf("expected ai_managed control_mode, got %q", spawned.ControlMode)
	}

	// 3. 显式传入 Codex 不支持的模型 ID -> 立即返回 INVALID_ARGUMENT，零静默降级。
	if _, err := pool.ExecuteSpawnSubSessionTool(ctx, parentID, `{"title":"错误模型","harness_kind":"codex","model_id":"claude-sonnet-4-6","prompt":"hi"}`); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for unsupported model_id, got %v", err)
	}

	// 4. 派发未认证的 Pi -> 立即返回 FailedPrecondition，零静默降级。
	if _, err := pool.ExecuteSpawnSubSessionTool(ctx, parentID, `{"title":"Pi 任务","harness_kind":"pi","prompt":"hi"}`); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for unauthenticated pi, got %v", err)
	}
}

func TestControlModeMutualExclusionMainSessionApprovalAndHandbackDelta(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "control.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	hp := &multiProviderMockHarness{
		harnesses: []*corev1.HarnessInfo{
			{
				Kind:         corev1.HarnessKind_HARNESS_KIND_BAMBOO,
				Id:           "bamboo",
				DisplayName:  "Bamboo",
				Available:    true,
				Capabilities: &corev1.HarnessCapabilities{SupportsSteer: true, SupportsFollowUp: true, SupportsToolApproval: true},
			},
			{
				Kind:         corev1.HarnessKind_HARNESS_KIND_CODEX,
				Id:           "codex",
				DisplayName:  "Codex",
				Available:    true,
				Capabilities: &corev1.HarnessCapabilities{SupportsSteer: true, SupportsFollowUp: true, SupportsToolApproval: true},
			},
		},
		onOpen: func(_ contracts.OpenSessionOptions, s *mockHarnessSession) {
			s.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				if strings.Contains(in.Prompt, "trigger_approval") {
					emit(contracts.CanonicalEvent{
						Kind:      contracts.CanonicalEventTextDelta,
						TurnID:    in.TurnID,
						TextDelta: "已完成依赖检查，下一步需要执行测试命令验证修复。",
					})
					emit(contracts.CanonicalEvent{
						Kind:           contracts.CanonicalEventApprovalRequested,
						TurnID:         in.TurnID,
						ApprovalID:     "apr_sub_cmd_1",
						ToolCallID:     "tc_sub_1",
						ToolName:       "run_command",
						InputJSON:      `{"cmd":"go test ./..."}`,
						ApprovalReason: "执行单测",
					})
					return
				}
				emit(contracts.CanonicalEvent{
					Kind:      contracts.CanonicalEventTextDelta,
					TurnID:    in.TurnID,
					TextDelta: "已按人工指示完成微调。",
				})
				emit(contracts.CanonicalEvent{
					Kind:       contracts.CanonicalEventTurnSettled,
					TurnID:     in.TurnID,
					TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
				})
			}
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Workspace: &mockWorkspace{},
		Harnesses: hp,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	wsDir := t.TempDir()
	parentResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		Title:         "主会话",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	})
	if err != nil {
		t.Fatalf("CreateSession(parent) failed: %v", err)
	}
	parentID := parentResp.GetSession().GetSessionId()

	// 在主会话挂接 WatchSession 流，实时校验子会话审批汇聚。
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	parentStream := newFakeSessionStream(watchCtx, false)
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: parentID}, parentStream)
	}()
	// 等待 WatchAttached 握手帧到达。
	select {
	case <-parentStream.recvCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for parent WatchAttached")
	}

	spawnOut, err := pool.ExecuteSpawnSubSessionTool(ctx, parentID, `{"title":"单测核验","harness_kind":"codex","prompt":"trigger_approval"}`)
	if err != nil {
		t.Fatalf("ExecuteSpawnSubSessionTool failed: %v", err)
	}
	var spawned struct {
		SubSessionID string `json:"subsession_id"`
	}
	_ = json.Unmarshal([]byte(spawnOut), &spawned)
	subID := spawned.SubSessionID

	// 1. 即使外部客户端伪造 client_id = "verdor_parent_mcp:<parentID>"，依然必须被 AI_MANAGED 门禁拦截。
	spoofCtx := withClient(ctx, "desktop", "verdor_parent_mcp:"+parentID)
	if _, err := pool.SendSessionCommand(spoofCtx, &corev1.SendSessionCommandRequest{
		SessionId:   subID,
		ClientCmdId: "spoof_1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "spoofed input"},
		},
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for spoofed external SubmitTurn, got %v", err)
	}

	// 2. 等待主对话活流收到携带自包含决策上下文的子审批帧。
	var gotApproval *corev1.PendingApproval
	deadline := time.After(3 * time.Second)
	for gotApproval == nil {
		select {
		case f := <-parentStream.recvCh:
			if ar := f.GetApprovalRequested(); ar != nil && ar.GetApproval().GetApprovalId() == "apr_sub_cmd_1" {
				gotApproval = ar.GetApproval()
			}
		case <-deadline:
			t.Fatal("timed out waiting for mirrored subsession approval in main session")
		}
	}
	if gotApproval.GetOriginHarnessKind() != corev1.HarnessKind_HARNESS_KIND_CODEX {
		t.Fatalf("expected origin_harness_kind CODEX, got %v", gotApproval.GetOriginHarnessKind())
	}
	if gotApproval.GetOriginTitle() != "单测核验" {
		t.Fatalf("expected origin_title 单测核验, got %q", gotApproval.GetOriginTitle())
	}
	if !strings.Contains(gotApproval.GetDecisionContext(), "已完成依赖检查") {
		t.Fatalf("expected decision_context extracted from assistant text, got %q", gotApproval.GetDecisionContext())
	}

	// 3. 在主会话原地批准子会话审批 -> 子会话从 waiting_approval 恢复 running，且保持 AI_MANAGED。
	if _, err := pool.SendSessionCommand(withClient(ctx, "desktop", "desk-1"), &corev1.SendSessionCommandRequest{
		SessionId:   parentID,
		ClientCmdId: "resolve_sub_1",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: "apr_sub_cmd_1",
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("MainSession ResolveApproval failed: %v", err)
	}
	// 等待子会话回弹为 running 且仍保持 AI_MANAGED。
	time.Sleep(80 * time.Millisecond)
	subRec, err := store.GetSession(ctx, subID)
	if err != nil {
		t.Fatalf("GetSession(sub) failed: %v", err)
	}
	if subRec.ControlMode != corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		t.Fatalf("resolving approval must not flip control_mode, got %v", subRec.ControlMode)
	}

	// 4. 启动 wait_subsessions（监听 user_taken_over 唤醒）并发起 TakeoverSessionCommand（带 interrupt_active_turn=true）。
	waitDone := make(chan string, 1)
	go func() {
		out, wErr := pool.ExecuteWaitSubSessionsTool(ctx, parentID, `{"subsession_ids":["`+subID+`"],"wait_mode":"any","timeout_ms":5000}`)
		if wErr != nil {
			waitDone <- "ERR:" + wErr.Error()
			return
		}
		waitDone <- out
	}()
	time.Sleep(40 * time.Millisecond)

	if _, err := pool.SendSessionCommand(withClient(ctx, "desktop", "desk-1"), &corev1.SendSessionCommandRequest{
		SessionId:   subID,
		ClientCmdId: "takeover_1",
		Command: &corev1.SendSessionCommandRequest_TakeoverSession{
			TakeoverSession: &corev1.TakeoverSessionCommand{InterruptActiveTurn: true},
		},
	}); err != nil {
		t.Fatalf("TakeoverSession failed: %v", err)
	}

	select {
	case out := <-waitDone:
		if !strings.Contains(out, `"user_taken_over"`) {
			t.Fatalf("expected wait_subsessions woken with user_taken_over, got %s", out)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("wait_subsessions did not wake on takeover")
	}

	// 5. USER_TAKEN_OVER 期间：父 AI message_subsession 必须返回 deferred_user_taken_over，cancel_subsession 必须返回 FailedPrecondition。
	msgOut, err := pool.ExecuteMessageSubSessionTool(ctx, parentID, `{"subsession_id":"`+subID+`","message":"parent follow up"}`)
	if err != nil {
		t.Fatalf("ExecuteMessageSubSessionTool during takeover should defer without error, got %v", err)
	}
	if !strings.Contains(msgOut, `"deferred_user_taken_over"`) {
		t.Fatalf("expected deferred_user_taken_over, got %s", msgOut)
	}
	if _, err := pool.ExecuteCancelSubSessionTool(ctx, parentID, `{"subsession_id":"`+subID+`"}`); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for cancel_subsession during takeover, got %v", err)
	}

	// 6. 人类在接管态发送 1 轮对话并等待结算，然后一键交还控制权 -> 父会话收到 category=subsession 的 ContextDelta。
	if _, err := pool.SendSessionCommand(withClient(ctx, "desktop", "desk-1"), &corev1.SendSessionCommandRequest{
		SessionId:   subID,
		ClientCmdId: "human_turn_1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "请把边界条件补齐"},
		},
	}); err != nil {
		t.Fatalf("human SubmitTurn during takeover failed: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	if _, err := pool.SendSessionCommand(withClient(ctx, "desktop", "desk-1"), &corev1.SendSessionCommandRequest{
		SessionId:   subID,
		ClientCmdId: "release_1",
		Command: &corev1.SendSessionCommandRequest_ReleaseSessionControl{
			ReleaseSessionControl: &corev1.ReleaseSessionControlCommand{HandbackNote: "已补充空值单测"},
		},
	}); err != nil {
		t.Fatalf("ReleaseSessionControl failed: %v", err)
	}

	deltas, err := store.ListPendingContextDeltas(ctx, parentID)
	if err != nil {
		t.Fatalf("ListPendingContextDeltas failed: %v", err)
	}
	if len(deltas) != 1 || deltas[0].Category != contracts.ContextDeltaCategorySubSession {
		t.Fatalf("expected 1 subsession context delta after handback, got %+v", deltas)
	}
	if !strings.Contains(deltas[0].DisplayLabel, "已补充空值单测") {
		t.Fatalf("expected handback note in delta, got %q", deltas[0].DisplayLabel)
	}

	// 归还后外部再次发 SubmitTurn 必须重新被拦截。
	if _, err := pool.SendSessionCommand(withClient(ctx, "desktop", "desk-1"), &corev1.SendSessionCommandRequest{
		SessionId:   subID,
		ClientCmdId: "after_release_turn",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "should fail"},
		},
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition after release, got %v", err)
	}
}

func TestCreateNewSessionQuotaAndFirstTurnAutoHandover(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "newsess.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	hp := &multiProviderMockHarness{
		harnesses: []*corev1.HarnessInfo{
			{
				Kind:        corev1.HarnessKind_HARNESS_KIND_BAMBOO,
				Id:          "bamboo",
				DisplayName: "Bamboo",
				Available:   true,
			},
		},
		onOpen: func(_ contracts.OpenSessionOptions, s *mockHarnessSession) {
			s.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				emit(contracts.CanonicalEvent{
					Kind:      contracts.CanonicalEventTextDelta,
					TurnID:    in.TurnID,
					TextDelta: "首轮交接准备已完成。",
				})
				emit(contracts.CanonicalEvent{
					Kind:       contracts.CanonicalEventTurnSettled,
					TurnID:     in.TurnID,
					TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
				})
			}
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Workspace: &mockWorkspace{},
		Harnesses: hp,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	wsDir := t.TempDir()
	parentResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		Title:         "源主对话",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	})
	if err != nil {
		t.Fatalf("CreateSession(parent) failed: %v", err)
	}
	parentID := parentResp.GetSession().GetSessionId()

	// 1. 创建带首轮 prompt 且 handover_to_user=true 的独立顶层新会话。
	out1, err := pool.ExecuteCreateNewSessionTool(ctx, parentID, `{"title":"新课题 1","prompt":"整理架构草案","handover_to_user":true}`)
	if err != nil {
		t.Fatalf("ExecuteCreateNewSessionTool(1) failed: %v", err)
	}
	var res1 struct {
		SessionID string `json:"session_id"`
	}
	_ = json.Unmarshal([]byte(out1), &res1)

	// 等待首轮结算后自动转交为 USER_STANDARD。
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rec, gErr := store.GetSession(ctx, res1.SessionID)
		if gErr == nil && rec.ControlMode == corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	gotNew, err := store.GetSession(ctx, res1.SessionID)
	if err != nil {
		t.Fatalf("GetSession(new) failed: %v", err)
	}
	if gotNew.SubSessionDepth != 0 || gotNew.ParentSessionID != "" {
		t.Fatalf("expected top-level new session, got depth=%d parent=%q", gotNew.SubSessionDepth, gotNew.ParentSessionID)
	}
	if gotNew.SpawnedBySessionID != parentID {
		t.Fatalf("expected spawned_by_session_id=%q, got %q", parentID, gotNew.SpawnedBySessionID)
	}
	if gotNew.ControlMode != corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD {
		t.Fatalf("expected automatic handover to USER_STANDARD after first turn, got %v", gotNew.ControlMode)
	}

	// 2. 验证单轮硬上限 3 个：第 2、3 次成功，第 4 次返回 ResourceExhausted。
	if _, err := pool.ExecuteCreateNewSessionTool(ctx, parentID, `{"title":"新课题 2"}`); err != nil {
		t.Fatalf("ExecuteCreateNewSessionTool(2) failed: %v", err)
	}
	if _, err := pool.ExecuteCreateNewSessionTool(ctx, parentID, `{"title":"新课题 3"}`); err != nil {
		t.Fatalf("ExecuteCreateNewSessionTool(3) failed: %v", err)
	}
	if _, err := pool.ExecuteCreateNewSessionTool(ctx, parentID, `{"title":"新课题 4"}`); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted on 4th create_new_session in same turn, got %v", err)
	}

	// 3. 验证 MCPToolFilter 对 SubSession 屏蔽全部 8 个顶层编排工具。
	subResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:   wsDir,
		Title:           "子会话",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ParentSessionId: parentID,
	})
	if err != nil {
		t.Fatalf("CreateSession(sub) failed: %v", err)
	}
	filter := pool.MCPToolFilter()
	allTools := BuiltinSubSessionMCPToolDefs()
	if len(allTools) != 8 {
		t.Fatalf("expected 8 top-level orchestration tools, got %d", len(allTools))
	}
	if got := filter(ctx, subResp.GetSession().GetSessionId(), allTools); len(got) != 0 {
		t.Fatalf("expected all 8 orchestration tools hidden from subsession, got %d", len(got))
	}
	if got := filter(ctx, parentID, allTools); len(got) != 8 {
		t.Fatalf("expected all 8 orchestration tools visible to top-level session, got %d", len(got))
	}
}
