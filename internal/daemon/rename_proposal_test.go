package daemon

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestBambooRenameProposalIsBoundToLiveMountAndSingleUse(t *testing.T) {
	ctx := context.Background()
	cfg, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.UpsertModelProvider(ctx, "local", contracts.ModelProviderConfig{API: config.APIOpenAICompletions, BaseURL: "http://127.0.0.1:1/v1", AuthOptional: true, Models: []contracts.ModelEntryConfig{{ID: "mini"}}}); err != nil {
		t.Fatal(err)
	}
	setEnabled := func(enabled bool) {
		t.Helper()
		_, err := cfg.UpdateSettings(ctx, contracts.SettingsPatch{BambooCapabilities: &contracts.BambooCapabilitiesConfig{Enabled: true, ProviderID: "local", ModelID: "mini", Features: map[string]bool{"project_rename": enabled}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	setEnabled(true)
	kind := corev1.HarnessKind_HARNESS_KIND_BAMBOO
	store := newMemStore()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "chat", ProjectID: "project", HarnessKind: kind}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateRegisteredRepo(ctx, &contracts.RegisteredRepoRecord{RepoID: "repo", Revision: 3, DisplayName: "原名"}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateProjectMount(ctx, &contracts.ProjectMountRecord{ProjectID: "project", RepoID: "repo", MountID: "mount", Status: contracts.MountStatusActive}, nil); err != nil {
		t.Fatal(err)
	}
	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Config: cfg}, WithRepoRenameProposals(platformai.NewRunner(cfg)))
	defer pool.Close(ctx)
	if pool.repoRenameTool("chat", "parent", kind) != nil || pool.repoRenameTool("chat", "", corev1.HarnessKind_HARNESS_KIND_PI) != nil {
		t.Fatal("exposed private tool outside primary Bamboo session")
	}
	propose := pool.repoRenameTool("chat", "", kind)
	if err := propose(ctx, "other", "越界"); err == nil {
		t.Fatal("allowed unmounted repo")
	}
	makeRequest := func() *corev1.ApplyRepoNameRequest {
		t.Helper()
		if err := propose(ctx, "repo", "候选名"); err != nil {
			t.Fatal(err)
		}
		pool.noticeBus.mu.Lock()
		defer pool.noticeBus.mu.Unlock()
		history := pool.noticeBus.history
		proposal := history[len(history)-1].GetRepoRenameProposal()
		if proposal.GetCurrentName() != "原名" || proposal.GetSuggestedName() != "候选名" || proposal.GetProposalId() == "" {
			t.Fatal("missing proposal")
		}
		return &corev1.ApplyRepoNameRequest{RepoId: "repo", DisplayName: "用户修改后的名称", ExpectedRevision: 3, ProposalId: proposal.ProposalId}
	}
	req := makeRequest()
	if err := pool.consumeRenameProposal(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := pool.consumeRenameProposal(ctx, req); err == nil {
		t.Fatal("accepted replay")
	}
	req = makeRequest()
	setEnabled(false)
	if err := pool.consumeRenameProposal(ctx, req); err == nil {
		t.Fatal("accepted revoked grant")
	}
	setEnabled(true)
	req = makeRequest()
	if err := store.UpdateProjectMountStatus(ctx, "mount", contracts.MountStatusDetached); err != nil {
		t.Fatal(err)
	}
	if err := pool.consumeRenameProposal(ctx, req); err == nil {
		t.Fatal("accepted proposal after detach")
	}
}

func TestRenameProposalCrossHarnessViaMCPBridge(t *testing.T) {
	ctx := context.Background()
	cfg, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.UpsertModelProvider(ctx, "local", contracts.ModelProviderConfig{
		API:          config.APIOpenAICompletions,
		BaseURL:      "http://127.0.0.1:1/v1",
		AuthOptional: true,
		Models:       []contracts.ModelEntryConfig{{ID: "mini"}},
	}); err != nil {
		t.Fatal(err)
	}
	setEnabled := func(enabled bool) {
		t.Helper()
		_, err := cfg.UpdateSettings(ctx, contracts.SettingsPatch{
			BambooCapabilities: &contracts.BambooCapabilitiesConfig{
				Enabled:    true,
				ProviderID: "local",
				ModelID:    "mini",
				Features:   map[string]bool{"project_rename": enabled},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	setEnabled(true)

	store := newMemStore()
	if err := store.CreateRegisteredRepo(ctx, &contracts.RegisteredRepoRecord{
		RepoID:      "repo-shared",
		Revision:    5,
		DisplayName: "旧展示名",
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateProjectMount(ctx, &contracts.ProjectMountRecord{
		ProjectID: "proj-1",
		RepoID:    "repo-shared",
		MountID:   "mount-1",
		Status:    contracts.MountStatusActive,
	}, nil); err != nil {
		t.Fatal(err)
	}

	// 覆盖多种非 Bamboo 外部主会话（Codex / Claude Code / Pi / Antigravity）与受限子会话。
	for _, rec := range []*contracts.SessionRecord{
		{SessionID: "sess-codex", ProjectID: "proj-1", HarnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX},
		{SessionID: "sess-claude", ProjectID: "proj-1", HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE},
		{SessionID: "sess-sub", ProjectID: "proj-1", ParentSessionID: "sess-codex", SubSessionDepth: 1, HarnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX},
		{SessionID: "sess-unmounted", ProjectID: "proj-empty", HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI},
	} {
		if err := store.CreateSession(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}

	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Config: cfg}, WithRepoRenameProposals(platformai.NewRunner(cfg)))
	defer pool.Close(ctx)

	prov, err := mcpbridge.NewRepoRenameToolProvider(pool.CanProposeRepoRename, pool.ProposeRepoRename)
	if err != nil {
		t.Fatalf("NewRepoRenameToolProvider: %v", err)
	}
	adapter := NewDaemonMCPToolAdapter(pool)
	adapter.SetRepoRenameToolRouter(prov)

	router := mcpbridge.NewRouter()
	if err := router.RegisterRepoRenameTools(pool.CanProposeRepoRename, pool.ProposeRepoRename); err != nil {
		t.Fatalf("RegisterRepoRenameTools: %v", err)
	}

	// 1. 子会话与无活跃挂载会话不可见该工具，直接调用 ProposeRepoRename 也必须被拒。
	for _, ineligible := range []string{"sess-sub", "sess-unmounted"} {
		if pool.CanProposeRepoRename(ctx, ineligible) {
			t.Fatalf("expected CanProposeRepoRename(%s)=false", ineligible)
		}
		if defs, err := router.ListTools(ctx, ineligible); err != nil || len(defs) != 0 {
			t.Fatalf("expected no rename tool for %s, got defs=%+v err=%v", ineligible, defs, err)
		}
		if err := pool.ProposeRepoRename(ctx, ineligible, "repo-shared", "越权改名"); err == nil {
			t.Fatalf("expected ProposeRepoRename rejected for %s", ineligible)
		}
	}

	// 2. 非 Bamboo 主会话（Codex via Router，Claude Code via DaemonMCPToolAdapter）均可提交提案并经人工确认凭证消费。
	for _, tc := range []struct {
		name      string
		sessionID string
		suggested string
		caller    contracts.MCPToolRouter
	}{
		{name: "codex-via-router", sessionID: "sess-codex", suggested: "核心后端", caller: router},
		{name: "claude-via-adapter", sessionID: "sess-claude", suggested: "桌面工作台", caller: adapter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defs, err := tc.caller.ListTools(ctx, tc.sessionID)
			if err != nil {
				t.Fatalf("ListTools: %v", err)
			}
			found := false
			for _, d := range defs {
				if d.Name == mcpbridge.ToolNameProposeProjectRename {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("expected %s visible for %s", mcpbridge.ToolNameProposeProjectRename, tc.sessionID)
			}

			res, err := tc.caller.CallTool(ctx, contracts.MCPToolCallRequest{
				SessionID:     tc.sessionID,
				ToolName:      mcpbridge.ToolNameProposeProjectRename,
				ArgumentsJSON: `{"repo_id":"repo-shared","suggested_name":"` + tc.suggested + `"}`,
			})
			if err != nil || res.IsError {
				t.Fatalf("CallTool failed: err=%v res=%+v", err, res)
			}
			if !strings.Contains(res.Content, "已向用户界面提交项目改名确认卡，等待用户确认后生效（未直接修改）") {
				t.Fatalf("unexpected tool output: %q", res.Content)
			}

			pool.noticeBus.mu.Lock()
			latest := pool.noticeBus.history[len(pool.noticeBus.history)-1].GetRepoRenameProposal()
			pool.noticeBus.mu.Unlock()
			if latest == nil || latest.GetSessionId() != tc.sessionID || latest.GetSuggestedName() != tc.suggested || latest.GetRevision() != 5 {
				t.Fatalf("unexpected proposal notice: %+v", latest)
			}

			applyReq := &corev1.ApplyRepoNameRequest{
				RepoId:           "repo-shared",
				DisplayName:      tc.suggested,
				ExpectedRevision: 5,
				ProposalId:       latest.GetProposalId(),
			}
			if err := pool.consumeRenameProposal(ctx, applyReq); err != nil {
				t.Fatalf("consumeRenameProposal failed: %v", err)
			}
			if err := pool.consumeRenameProposal(ctx, applyReq); err == nil {
				t.Fatal("expected single-use proposal replay to fail")
			}
		})
	}

	// 3. 关闭开关后立即在 ListTools 隐藏。
	setEnabled(false)
	if pool.CanProposeRepoRename(ctx, "sess-codex") {
		t.Fatal("expected CanProposeRepoRename=false when feature disabled")
	}
	if defs, err := router.ListTools(ctx, "sess-codex"); err != nil || len(defs) != 0 {
		t.Fatalf("expected tool hidden when disabled, got defs=%+v err=%v", defs, err)
	}
}

type stubCompactableBambooSession struct {
	*mockHarnessSession
	summary string
	cw      *contracts.ContextWindowSnapshot
	err     error
}

func (s *stubCompactableBambooSession) Compact(_ context.Context, _ string) (*contracts.ContextWindowSnapshot, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.cw.Clone(), nil
}

func (s *stubCompactableBambooSession) LastCompactionSummary() string {
	return s.summary
}

func TestCompactSlashCommandPersistsCompactionSummary(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "daemon", "compact-slash.sqlite3")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	const sessionID = "sess-slash-compact"
	rec := &contracts.SessionRecord{
		SessionID:     sessionID,
		Title:         "压缩落盘验证",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "openai",
		ModelID:       "gpt-4.1",
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	latestSeq, err := store.AppendEventTx(ctx, sessionID, &contracts.StoredEvent{
		SessionID:    sessionID,
		TurnID:       "t1",
		EventType:    "turn_settled",
		PayloadBytes: []byte{},
	}, nil, nil)
	if err != nil {
		t.Fatalf("AppendEventTx: %v", err)
	}
	rec.LatestSeq = latestSeq

	wantSummary := "核心进展：已完成第 1-2 轮设计讨论并确认接口边界。"
	stubHarness := &stubCompactableBambooSession{
		mockHarnessSession: newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{}),
		summary:            wantSummary,
		cw: &contracts.ContextWindowSnapshot{
			UsedTokens: 420,
			MaxTokens:  128000,
			Compacted:  true,
		},
	}

	actor := NewSessionActor(SessionActorConfig{
		Session: rec,
		Harness: stubHarness,
		Store:   store,
	})
	defer actor.Close(ctx)

	resp, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-compact-1",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{
				Name:     "/compact",
				RawInput: "/compact 保留接口边界",
			},
		},
	}, ClientIdentity{ID: "client-1"})
	if err != nil {
		t.Fatalf("SendCommand(/compact) failed: %v", err)
	}
	if !strings.Contains(resp.GetMessage(), "已完成上下文压缩") {
		t.Fatalf("unexpected slash output: %q", resp.GetMessage())
	}

	persisted, err := store.GetSession(ctx, sessionID)
	if err != nil {
		t.Fatalf("store.GetSession: %v", err)
	}
	if persisted.CompactedThroughSeq != latestSeq {
		t.Fatalf("CompactedThroughSeq = %d, want %d", persisted.CompactedThroughSeq, latestSeq)
	}
	if persisted.CompactionSummary != wantSummary {
		t.Fatalf("CompactionSummary = %q, want %q", persisted.CompactionSummary, wantSummary)
	}
}
