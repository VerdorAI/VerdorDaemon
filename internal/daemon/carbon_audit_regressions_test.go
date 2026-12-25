//go:build unix

package daemon

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type fallibleConfigHarnessProvider struct {
	openFn func(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error)
}

func (p *fallibleConfigHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{Kind: corev1.HarnessKind_HARNESS_KIND_ACP, Available: true}}, nil
}

func (p *fallibleConfigHarnessProvider) OpenSession(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	return p.openFn(ctx, opts)
}

// TestPoolReopenCoalescesModelSwitchWithoutBlocking 验证后台异步重建期间再收到 SetConfigOption("model")
// 不会被 Pool.EnsureHarness 阻塞等待旧一代 30s，而是直通 Actor 取消旧代并立即合并重排到最新目标模型。
func TestPoolReopenCoalescesModelSwitchWithoutBlocking(t *testing.T) {
	store := newMemStore()
	firstReopenStarted := make(chan struct{})
	releaseFirstReopen := make(chan struct{})
	secondReopenDone := make(chan string, 1)

	var (
		mu       sync.Mutex
		openSeq  int
		sessions []*fakeModelSwitchSession
	)
	provider := &fallibleConfigHarnessProvider{
		openFn: func(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			mu.Lock()
			openSeq++
			callNum := openSeq
			mu.Unlock()

			model := opts.HarnessOptions["model"]
			if model == "" {
				model = "gemini-neon"
			}
			if callNum == 2 {
				close(firstReopenStarted)
				select {
				case <-releaseFirstReopen:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			sess := newFakeModelSwitchSession("reopen-coalesce-ext", model, false)
			sess.opts[0].Choices = append(sess.opts[0].Choices, &corev1.SessionConfigChoice{
				Value: "gemini-helium",
				Label: "Gemini Helium",
			})
			mu.Lock()
			sessions = append(sessions, sess)
			mu.Unlock()
			if callNum == 3 {
				secondReopenDone <- model
			}
			return sess, nil
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-coalesce-1",
		HeartbeatInterval: 30 * time.Second,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// 第 1 次切换模型触发后台异步重建（阻塞在 firstReopenStarted）
	ack1, err := pool.SendSessionCommand(withClient(context.Background(), "desktop", "c1"), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-model-1",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "model",
				Value:    "gemini-carbon",
			},
		},
	})
	if err != nil || ack1.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("first model switch failed: ack=%+v err=%v", ack1, err)
	}

	select {
	case <-firstReopenStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first reopen to start")
	}

	// 在第 1 次重建仍未完成时立刻发送第 2 次切换模型，必须毫秒级入 Actor 合并重排而非卡死在 EnsureHarness
	cmdCtx, cancel := context.WithTimeout(withClient(context.Background(), "desktop", "c1"), 1500*time.Millisecond)
	defer cancel()
	ack2, err := pool.SendSessionCommand(cmdCtx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-model-2",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "model",
				Value:    "gemini-helium",
			},
		},
	})
	if err != nil {
		t.Fatalf("second model switch during reopen must not block or fail: %v", err)
	}
	if ack2.GetMessage() != "model switch rescheduled" {
		t.Fatalf("expected 'model switch rescheduled', got %q", ack2.GetMessage())
	}

	select {
	case finalModel := <-secondReopenDone:
		if finalModel != "gemini-helium" {
			t.Fatalf("expected rescheduled reopen to use gemini-helium, got %q", finalModel)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for rescheduled reopen")
	}
	close(releaseFirstReopen)
}

// TestAsyncReopenFailureRollsBackDirtyModelAndEmitsNotice 验证异步重建失败时回滚脏目标模型/配置，
// 广播回滚配置与 model_switch_failed 通知，彻底消除 Catch-22 重启死锁。
func TestAsyncReopenFailureRollsBackDirtyModelAndEmitsNotice(t *testing.T) {
	store := newMemStore()
	var (
		mu      sync.Mutex
		openSeq int
	)
	provider := &fallibleConfigHarnessProvider{
		openFn: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			mu.Lock()
			openSeq++
			callNum := openSeq
			mu.Unlock()
			if callNum == 2 {
				return nil, errors.New("upstream model unavailable")
			}
			model := opts.HarnessOptions["model"]
			if model == "" {
				model = "gemini-neon"
			}
			return newFakeModelSwitchSession("rollback-ext-1", model, false), nil
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-rollback-1",
		HeartbeatInterval: 30 * time.Second,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	watchCtx, watchCancel := context.WithCancel(withClient(context.Background(), "desktop", "c1"))
	defer watchCancel()
	stream := newFakeSessionStream(watchCtx, false)
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, stream)
	}()
	select {
	case <-stream.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}

	_, err = pool.SendSessionCommand(withClient(context.Background(), "desktop", "c1"), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-bad-model",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "model",
				Value:    "gemini-carbon",
			},
		},
	})
	if err != nil {
		t.Fatalf("SetConfigOption: %v", err)
	}

	sawRolledBackConfig := false
	sawFailedNotice := false
	deadline := time.After(3 * time.Second)
	for !(sawRolledBackConfig && sawFailedNotice) {
		select {
		case frame := <-stream.recvCh:
			if cfg := frame.GetConfigOptionsUpdated(); cfg != nil {
				if contracts.ExtractModelFromConfigOptions(cfg.GetConfigOptions()) == "gemini-neon" {
					sawRolledBackConfig = true
				}
			}
			if notice := frame.GetSystemNotice(); notice != nil && notice.GetCode() == "model_switch_failed" {
				sawFailedNotice = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting rollback & notice: sawRolledBackConfig=%v sawFailedNotice=%v", sawRolledBackConfig, sawFailedNotice)
		}
	}

	snap, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if got := contracts.ExtractModelFromConfigOptions(snap.GetSession().GetConfigOptions()); got != "gemini-neon" {
		t.Fatalf("expected rolled-back model gemini-neon in persisted snapshot, got %q", got)
	}
}

// TestPromptSuggestionGuardsAgainstWaitingAbnormalAndClear 验证等待决策态、异常终态与 /clear 下的预测隔离。
func TestPromptSuggestionGuardsAgainstWaitingAbnormalAndClear(t *testing.T) {
	store := newMemStore()
	var hSess *mockHarnessSession
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			hSess = newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true})
			return hSess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-suggest-guard",
		HeartbeatInterval: 30 * time.Second,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	watchCtx, watchCancel := context.WithCancel(withClient(context.Background(), "desktop", "c1"))
	defer watchCancel()
	stream := newFakeSessionStream(watchCtx, false)
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, stream)
	}()
	select {
	case <-stream.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}

	// 1. 正常轮完成并收到预测，随后执行 /clear 必须清空预测并广播 RuntimeStateChanged
	ack1, err := pool.SendSessionCommand(withClient(context.Background(), "desktop", "c1"), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello"},
		},
	})
	if err != nil {
		t.Fatalf("SubmitTurn 1: %v", err)
	}
	hSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     ack1.GetTurnId(),
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitForTurnSettled(t, stream.recvCh, ack1.GetTurnId())

	hSess.events <- contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
		PromptSuggestion: "继续完善单测",
	}
	waitForRuntimeState(t, stream.recvCh, func(rs *corev1.SessionRuntimeState) bool {
		return rs.GetPromptSuggestion() == "继续完善单测"
	}, "initial prompt suggestion")

	_, err = pool.SendSessionCommand(withClient(context.Background(), "desktop", "c1"), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-clear",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/clear"},
		},
	})
	if err != nil {
		t.Fatalf("/clear: %v", err)
	}
	waitForRuntimeState(t, stream.recvCh, func(rs *corev1.SessionRuntimeState) bool {
		return rs.GetPromptSuggestion() == ""
	}, "cleared prompt suggestion on /clear")

	// 2. 失败轮次结算后，空 TurnID 迟到预测不得被接纳
	ack2, err := pool.SendSessionCommand(withClient(context.Background(), "desktop", "c1"), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-turn-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "trigger failure"},
		},
	})
	if err != nil {
		t.Fatalf("SubmitTurn 2: %v", err)
	}
	hSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     ack2.GetTurnId(),
		TurnStatus: corev1.TurnStatus_TURN_STATUS_FAILED,
	}
	waitForTurnSettled(t, stream.recvCh, ack2.GetTurnId())

	hSess.events <- contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
		PromptSuggestion: "失败轮不应出现的幽灵建议",
	}
	time.Sleep(80 * time.Millisecond)

	snap, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if got := snap.GetRuntimeState().GetPromptSuggestion(); got != "" {
		t.Fatalf("expected empty promptSuggestion after FAILED turn, got %q", got)
	}
}

// TestAskQuestionNameUpgradeEmitsEnrichedToolStartedAndDecisionWait 验证工具以占位名启动、
// 完成帧或后到回填帧才揭示 ask_question 时，能够向在线流补发富化 ToolCallStarted 并正确置位 waitingForDecision。
func TestAskQuestionNameUpgradeEmitsEnrichedToolStartedAndDecisionWait(t *testing.T) {
	store := newMemStore()
	var hSess *mockHarnessSession
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			hSess = newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true})
			return hSess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-ask-upgrade",
		HeartbeatInterval: 30 * time.Second,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	watchCtx, watchCancel := context.WithCancel(withClient(context.Background(), "desktop", "c1"))
	defer watchCancel()
	stream := newFakeSessionStream(watchCtx, false)
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, stream)
	}()
	select {
	case <-stream.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}

	ack, err := pool.SendSessionCommand(withClient(context.Background(), "desktop", "c1"), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-ask-turn",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "ask me"},
		},
	})
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	turnID := ack.GetTurnId()

	// 先以占位工具名启动，再在完成帧揭示真实 ask_question 工具名
	hSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		TurnID:     turnID,
		ToolCallID: "tc-ask-1",
		ToolName:   "other",
		InputJSON:  `{"questions":[{"question":"选择方案？","options":["A","B"]}]}`,
	}
	hSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		TurnID:     turnID,
		ToolCallID: "tc-ask-1",
		ToolName:   "ask_question",
		Output:     "Waiting for user input",
	}

	sawEnrichedStartBeforeComplete := false
	sawComplete := false
	sawWaitingDecision := false
	deadline := time.After(3 * time.Second)
	for !(sawEnrichedStartBeforeComplete && sawComplete && sawWaitingDecision) {
		select {
		case frame := <-stream.recvCh:
			if ts := frame.GetToolCallStarted(); ts != nil && ts.GetToolCallId() == "tc-ask-1" && ts.GetToolName() == "ask_question" {
				if !sawComplete {
					sawEnrichedStartBeforeComplete = true
				}
			}
			if tc := frame.GetToolCallCompleted(); tc != nil && tc.GetToolCallId() == "tc-ask-1" {
				sawComplete = true
			}
			if rsc := frame.GetRuntimeStateChanged(); rsc != nil && rsc.GetRuntimeState().GetWaitingForDecision() {
				sawWaitingDecision = true
			}
		case <-deadline:
			t.Fatalf(
				"missing expected events: enrichedStart=%v complete=%v waiting=%v",
				sawEnrichedStartBeforeComplete, sawComplete, sawWaitingDecision,
			)
		}
	}
}
