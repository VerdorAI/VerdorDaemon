//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockPiAdapterSession struct {
	*mockHarnessSession
	cmds           []*corev1.SlashCommandInfo
	slashExecuted  []string
	steering       []string
	followUp       []string
	forkPoints     []*corev1.SessionForkPoint
	resolveMu      sync.Mutex
	lastResolved   *contracts.ApprovalDecision
	copiedMessages []*contracts.StoredMessage
}

func (m *mockPiAdapterSession) ListSlashCommands(_ context.Context) ([]*corev1.SlashCommandInfo, error) {
	return m.cmds, nil
}

func (m *mockPiAdapterSession) ExecuteSlashCommand(_ context.Context, rawInput string) (bool, string, error) {
	m.slashExecuted = append(m.slashExecuted, rawInput)
	return false, "turn_slash_1", nil
}

func (m *mockPiAdapterSession) ClearQueue(_ context.Context) ([]string, []string, error) {
	s := append([]string(nil), m.steering...)
	f := append([]string(nil), m.followUp...)
	m.steering = nil
	m.followUp = nil
	return s, f, nil
}

func (m *mockPiAdapterSession) ListForkPoints(_ context.Context) ([]*corev1.SessionForkPoint, error) {
	return m.forkPoints, nil
}

func (m *mockPiAdapterSession) ForkSession(_ context.Context, entryID string) (*contracts.ForkSessionResult, error) {
	return &contracts.ForkSessionResult{
		NewExternalSessionID: "/tmp/forked-" + entryID + ".jsonl",
		ForkedPrompt:         "forked prompt draft",
		CopiedMessages:       m.copiedMessages,
	}, nil
}

func (m *mockPiAdapterSession) ResolveApproval(_ context.Context, _ string, d contracts.ApprovalDecision) error {
	cp := d
	m.resolveMu.Lock()
	m.lastResolved = &cp
	m.resolveMu.Unlock()
	return m.mockHarnessSession.ResolveApproval(context.Background(), "", d)
}

func (m *mockPiAdapterSession) getLastResolved() *contracts.ApprovalDecision {
	m.resolveMu.Lock()
	defer m.resolveMu.Unlock()
	if m.lastResolved == nil {
		return nil
	}
	cp := *m.lastResolved
	return &cp
}

type mockPiAdapterProvider struct {
	sess *mockPiAdapterSession
}

func (p *mockPiAdapterProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{
		Kind:        corev1.HarnessKind_HARNESS_KIND_PI,
		Id:          "pi",
		DisplayName: "Pi Coding Agent",
		Available:   true,
		Capabilities: &corev1.HarnessCapabilities{
			SupportsSteer:              true,
			SupportsFollowUp:           true,
			SupportsApprovalRewrite:    true,
			SupportsSessionResume:      true,
			SupportsStreaming:          true,
			SupportsToolApproval:       true,
			SupportsSessionFork:        true,
			SupportsQueueControl:       true,
			SupportsStructuredUiPrompt: true,
		},
	}}, nil
}

func (p *mockPiAdapterProvider) OpenSession(_ context.Context, _ contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	return p.sess, nil
}

func TestDaemonPiFeaturesForkQueueSlashAndApprovalValidation(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "daemon", "verdor.sqlite3")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	base := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_PI, &corev1.HarnessCapabilities{
		SupportsSteer:              true,
		SupportsFollowUp:           true,
		SupportsApprovalRewrite:    true,
		SupportsSessionResume:      true,
		SupportsStreaming:          true,
		SupportsToolApproval:       true,
		SupportsSessionFork:        true,
		SupportsQueueControl:       true,
		SupportsStructuredUiPrompt: true,
	})
	piSess := &mockPiAdapterSession{
		mockHarnessSession: base,
		cmds: []*corev1.SlashCommandInfo{
			// 刻意包含与内置重名的 /help 以验证内置命令优先级不可被覆盖。
			{Name: "/help", Description: "shadow", Source: "extension", Available: true},
			{Name: "/skill:demo", Description: "Demo Skill", Source: "skill", Available: true},
			{Name: "/review", Description: "Code Review", Source: "prompt", Available: true},
		},
		steering: []string{"s1", "s2"},
		followUp: []string{"f1"},
		forkPoints: []*corev1.SessionForkPoint{
			{EntryId: "u1", Text: "first prompt", IsActiveLeaf: false},
			{EntryId: "u2", Text: "second prompt", ParentId: "u1", IsActiveLeaf: true},
		},
		copiedMessages: []*contracts.StoredMessage{
			{
				TurnID: "t1",
				Role:   corev1.MessageRole_MESSAGE_ROLE_USER,
				Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "first prompt"}}}},
			},
			{
				TurnID: "t1",
				Role:   corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
				Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "first answer"}}}},
			},
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         &mockPiAdapterProvider{sess: piSess},
		DaemonEpoch:       "epoch-pi-features",
		HeartbeatInterval: 30 * time.Second,
		SubscriberBufSize: SessionSubscriberQueueSize,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	ctx := withClient(context.Background(), "desktop", "client-1")
	wsRoot := t.TempDir()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsRoot,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		Title:         "Source Pi Session",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	srcID := created.GetSession().GetSessionId()

	// 先绑定一个语义标签，验证分叉时继承源标签。
	tagDef, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name:       "pi-feature",
		Icon:       "tag",
		ColorToken: "green",
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition: %v", err)
	}
	if _, _, _, err := store.ReplaceUserSessionTags(ctx, srcID, []string{tagDef.TagID}); err != nil {
		t.Fatalf("ReplaceUserSessionTags: %v", err)
	}

	// 1. 验证斜杠命令合并（内置命令优先且带 Source="verdor"，含 /compact 与 Pi 动态指令）。
	mergedCmds, err := pool.ListCommandsForSession(ctx, srcID)
	if err != nil {
		t.Fatalf("ListCommandsForSession: %v", err)
	}
	byName := make(map[string]*corev1.SlashCommandInfo, len(mergedCmds))
	for _, c := range mergedCmds {
		byName[c.GetName()] = c
	}
	if byName["/help"].GetSource() != "verdor" || byName["/compact"].GetSource() != "verdor" || byName["/skill:demo"].GetSource() != "skill" {
		t.Fatalf("unexpected merged slash commands sources: help=%q compact=%q skill=%q",
			byName["/help"].GetSource(), byName["/compact"].GetSource(), byName["/skill:demo"].GetSource())
	}

	// 2. 验证 ClearQueue 正常返回且相同 ClientCmdId 幂等回放一致的清除内容。
	cqReq := &corev1.SendSessionCommandRequest{
		SessionId:   srcID,
		ClientCmdId: "cmd-clear-q-1",
		Command:     &corev1.SendSessionCommandRequest_ClearQueue{ClearQueue: &corev1.ClearQueueCommand{}},
	}
	cqResp, err := pool.SendSessionCommand(ctx, cqReq)
	if err != nil {
		t.Fatalf("ClearQueue failed: %v", err)
	}
	if !slices.Equal(cqResp.GetClearedSteering(), []string{"s1", "s2"}) || !slices.Equal(cqResp.GetClearedFollowUp(), []string{"f1"}) {
		t.Fatalf("unexpected ClearQueue response: steer=%v follow=%v", cqResp.GetClearedSteering(), cqResp.GetClearedFollowUp())
	}
	cqDup, err := pool.SendSessionCommand(ctx, cqReq)
	if err != nil || cqDup.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE {
		t.Fatalf("expected duplicate ack for repeated ClearQueue, got status=%v err=%v", cqDup.GetStatus(), err)
	}
	if !slices.Equal(cqDup.GetClearedSteering(), []string{"s1", "s2"}) || !slices.Equal(cqDup.GetClearedFollowUp(), []string{"f1"}) {
		t.Fatalf("duplicate ClearQueue replay lost cleared slices: %+v", cqDup)
	}

	// 3. 验证 ResolveApproval 先校验合法 JSON 对象：非法改写拒绝且保留审批 pending 状态。
	base.events <- contracts.CanonicalEvent{
		Kind:                   contracts.CanonicalEventApprovalRequested,
		TurnID:                 "turn-app",
		ApprovalID:             "app-select-1",
		ToolCallID:             "tc-select-1",
		ToolName:               "pi_extension_ui:select",
		InputJSON:              `{"options":["a","b"]}`,
		SupportsRewrite:        true,
		InteractionKind:        "select",
		InteractionOptions:     []string{"a", "b"},
		InteractionPlaceholder: "choose",
		InteractionPrefill:     "a",
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		pending, _ := store.ListPendingApprovals(ctx, srcID)
		if len(pending) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting approval recorded in store")
		}
		time.Sleep(15 * time.Millisecond)
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   srcID,
		ClientCmdId: "cmd-app-bad-json",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId:       "app-select-1",
				Decision:         corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
				UpdatedInputJson: `["array-not-object"]`,
			},
		},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument on array UpdatedInputJson, got %v", err)
	}
	stillPending, _ := store.ListPendingApprovals(ctx, srcID)
	if len(stillPending) != 1 {
		t.Fatalf("expected invalid JSON rewrite NOT to consume pending approval, got %d", len(stillPending))
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   srcID,
		ClientCmdId: "cmd-app-ok",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId:    "app-select-1",
				Decision:      corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
				SelectedValue: "b",
			},
		},
	}); err != nil {
		t.Fatalf("valid ResolveApproval failed: %v", err)
	}
	waitResolveDeadline := time.Now().Add(2 * time.Second)
	var resolved *contracts.ApprovalDecision
	for time.Now().Before(waitResolveDeadline) {
		resolved = piSess.getLastResolved()
		if resolved != nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if resolved == nil || resolved.SelectedValue != "b" {
		t.Fatalf("expected SelectedValue='b' passed to harness, got %+v", resolved)
	}

	// 4. 验证 ListSessionForkPoints 与 ForkSession 生成平行顶层兄弟会话并复制标签与消息。
	fpResp, err := pool.ListSessionForkPoints(ctx, &corev1.ListSessionForkPointsRequest{SessionId: srcID})
	if err != nil || len(fpResp.GetPoints()) != 2 {
		t.Fatalf("ListSessionForkPoints failed: pts=%d err=%v", len(fpResp.GetPoints()), err)
	}

	forkResp, err := pool.ForkSession(ctx, &corev1.ForkSessionRequest{
		SessionId: srcID,
		EntryId:   "u2",
	})
	if err != nil {
		t.Fatalf("ForkSession failed: %v", err)
	}
	forked := forkResp.GetSession()
	if forked.GetParentSessionId() != "" || forked.GetSubsessionDepth() != 0 {
		t.Fatalf("forked session MUST be top-level sibling, got parent=%q depth=%d", forked.GetParentSessionId(), forked.GetSubsessionDepth())
	}
	if forked.GetForkedFromSessionId() != srcID {
		t.Fatalf("expected forked_from_session_id=%q, got %q", srcID, forked.GetForkedFromSessionId())
	}
	if forkResp.GetForkedPromptText() != "forked prompt draft" {
		t.Fatalf("expected forked_prompt_text, got %q", forkResp.GetForkedPromptText())
	}
	if len(forked.GetTags()) != 1 || forked.GetTags()[0].GetTagId() != tagDef.TagID {
		t.Fatalf("expected forked session to inherit source tags, got %+v", forked.GetTags())
	}
	msgPage, err := store.ListSessionMessages(ctx, forked.GetSessionId(), 0, 20)
	if err != nil || len(msgPage.Messages) != 2 {
		t.Fatalf("expected 2 copied messages in forked session, got len=%d err=%v", len(msgPage.Messages), err)
	}
}

type mockPiModelSession struct {
	*mockHarnessSession
	mu         sync.Mutex
	configOpts []*corev1.SessionConfigOption
	turnInputs []contracts.TurnInput
}

func (m *mockPiModelSession) ConfigOptions() []*corev1.SessionConfigOption {
	m.mu.Lock()
	defer m.mu.Unlock()
	return contracts.CloneSessionConfigOptions(m.configOpts)
}

func (m *mockPiModelSession) SetConfigOption(_ context.Context, _, _ string, _, _ bool) ([]*corev1.SessionConfigOption, error) {
	return m.ConfigOptions(), nil
}

func (m *mockPiModelSession) StartTurn(ctx context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	m.mu.Lock()
	m.turnInputs = append(m.turnInputs, in)
	m.mu.Unlock()
	return m.mockHarnessSession.StartTurn(ctx, in)
}

type recordingPiModelProvider struct {
	mu       sync.Mutex
	openOpts []contracts.OpenSessionOptions
	sessions []*mockPiModelSession
	cfgOpts  []*corev1.SessionConfigOption
}

func (p *recordingPiModelProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return (&mockPiAdapterProvider{}).ListHarnesses(context.Background(), false)
}

func (p *recordingPiModelProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	base := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_PI, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
	})
	base.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
		emit(contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventTurnSettled,
			TurnID:     in.TurnID,
			TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
		})
	}
	sess := &mockPiModelSession{
		mockHarnessSession: base,
		configOpts:         contracts.CloneSessionConfigOptions(p.cfgOpts),
	}
	p.mu.Lock()
	p.openOpts = append(p.openOpts, opts)
	p.sessions = append(p.sessions, sess)
	p.mu.Unlock()
	return sess, nil
}

func TestDaemonPiCompositeModelNormalizationAtCreateAndSubmitTurn(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "daemon", "verdor.sqlite3")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	provider := &recordingPiModelProvider{
		cfgOpts: []*corev1.SessionConfigOption{{
			Id:           "model",
			Name:         "模型",
			Category:     "model",
			Kind:         "select",
			CurrentValue: "xlf-minimax/minimax-m4",
		}},
	}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		Config:            &stubSettingsConfig{settings: &contracts.SettingsConfig{DefaultProvider: "openai", DefaultModel: "gpt-4.1"}},
		DaemonEpoch:       "epoch-pi-model-norm",
		HeartbeatInterval: 30 * time.Second,
		SubscriberBufSize: SessionSubscriberQueueSize,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	ctx := withClient(context.Background(), "desktop", "client-1")
	wsRoot := t.TempDir()

	// 用例 1：建会仅传复合 model_id（未传 model_provider）不得被 Bamboo 默认值 openai 污染，应规范拆出 (xlf-minimax, minimax-m4)。
	created1, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsRoot,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		ModelId:       "xlf-minimax/minimax-m4",
		Title:         "Pi Composite Create",
	})
	if err != nil {
		t.Fatalf("CreateSession #1 failed: %v", err)
	}
	s1 := created1.GetSession()
	if s1.GetModelProvider() != "xlf-minimax" || s1.GetModelId() != "minimax-m4" {
		t.Fatalf("expected CreateSession #1 summary (xlf-minimax, minimax-m4), got (%q, %q)", s1.GetModelProvider(), s1.GetModelId())
	}

	provider.mu.Lock()
	open1 := provider.openOpts[0]
	sess1 := provider.sessions[0]
	provider.mu.Unlock()
	if open1.ModelProvider != "xlf-minimax" || open1.ModelID != "minimax-m4" {
		t.Fatalf("expected OpenSession #1 options (xlf-minimax, minimax-m4), got (%q, %q)", open1.ModelProvider, open1.ModelID)
	}

	// 用例 2：首轮与次轮 SubmitTurn 传入无 provider 复合值及双前缀复合值，均应归一化为单一 (xlf-minimax, minimax-m4)。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   s1.GetSessionId(),
		ClientCmdId: "cmd-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{
				Prompt:  "turn 1",
				ModelId: "xlf-minimax/minimax-m4",
			},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn #1 failed: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		snap, snapErr := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: s1.GetSessionId()})
		if snapErr == nil && snap.GetSession().GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_COMPLETED {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting turn 1 completion")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   s1.GetSessionId(),
		ClientCmdId: "cmd-turn-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{
				Prompt:        "turn 2",
				ModelProvider: "xlf-minimax",
				ModelId:       "xlf-minimax/minimax-m4",
			},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn #2 failed: %v", err)
	}

	sess1.mu.Lock()
	gotTurns := append([]contracts.TurnInput(nil), sess1.turnInputs...)
	sess1.mu.Unlock()
	if len(gotTurns) != 2 {
		t.Fatalf("expected 2 StartTurn calls, got %d", len(gotTurns))
	}
	for i, ti := range gotTurns {
		if ti.ModelProvider != "xlf-minimax" || ti.ModelID != "minimax-m4" {
			t.Fatalf("turn %d expected (xlf-minimax, minimax-m4), got (%q, %q)", i+1, ti.ModelProvider, ti.ModelID)
		}
	}

	// 用例 3：Pi 未传模型参数建会时不得回填 Bamboo 默认模型，且应从水合的 ConfigOptions 同步出 (xlf-minimax, minimax-m4)。
	created2, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsRoot,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		Title:         "Pi Empty Model Hydrate",
	})
	if err != nil {
		t.Fatalf("CreateSession #2 failed: %v", err)
	}
	provider.mu.Lock()
	open2 := provider.openOpts[1]
	provider.mu.Unlock()
	if open2.ModelProvider != "" || open2.ModelID != "" {
		t.Fatalf("expected Pi CreateSession with empty model not to inherit Bamboo defaults, got (%q, %q)", open2.ModelProvider, open2.ModelID)
	}
	s2 := created2.GetSession()
	if s2.GetModelProvider() != "xlf-minimax" || s2.GetModelId() != "minimax-m4" {
		t.Fatalf("expected CreateSession #2 summary hydrated from config options (xlf-minimax, minimax-m4), got (%q, %q)", s2.GetModelProvider(), s2.GetModelId())
	}
}
