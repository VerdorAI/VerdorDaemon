package bamboo

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	bambootool "github.com/bamboo-services/bamboo-agent/tool"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

type bambooTestSessionResolver struct {
	mu       sync.RWMutex
	session  string
	project  string
	wsRoot   string
	turnID   string
}

func (r *bambooTestSessionResolver) ResolveArtifactSessionContext(_ context.Context, sessionID string) (*contracts.ArtifactSessionContext, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if sessionID != r.session {
		return nil, contracts.ErrNotFound
	}
	return &contracts.ArtifactSessionContext{
		SessionID:     r.session,
		ProjectID:     r.project,
		WorkspaceRoot: r.wsRoot,
		ActiveTurnID:  r.turnID,
	}, nil
}

// scriptArtifactBambooClient 在单轮 ReAct 中依次驱动：
// step 0: verdor_artifact_create
// step 1: verdor_artifact_update (读取上一步返回的 artifactId，以 base_version=1 局部编辑)
// step 2: verdor_comment_reply (向预创建的评论线程发表智能体回复)
// step 3: verdor_comment_resolve (解决该评论线程)
// step 4: 输出最终文本并结束回合
type scriptArtifactBambooClient struct {
	mu           sync.Mutex
	step         int
	createdArtID string
	threadID     string
	seenTools    []string
	onAfterCreate func(artID string) string
}

func (c *scriptArtifactBambooClient) Chat(_ context.Context, messages []bamboo.BambooMessage, _ string, cfg *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	c.mu.Lock()
	step := c.step
	c.step++
	if step == 0 && cfg != nil {
		for _, t := range cfg.Tools {
			c.seenTools = append(c.seenTools, t.Name)
		}
	}
	// 从上一轮 tool_result 解析创建的 artifactId。
	if step == 1 {
		for _, m := range messages {
			for _, blk := range m.Content {
				var trContent string
				switch b := blk.(type) {
				case bamboo.ToolResultBlock:
					if b.ToolUseID == "tu_art_create" {
						trContent = b.Content
					}
				case *bamboo.ToolResultBlock:
					if b != nil && b.ToolUseID == "tu_art_create" {
						trContent = b.Content
					}
				}
				if trContent != "" {
					var parsed struct {
						Artifact struct {
							ArtifactID string `json:"artifactId"`
						} `json:"artifact"`
					}
					if json.Unmarshal([]byte(trContent), &parsed) == nil && parsed.Artifact.ArtifactID != "" {
						c.createdArtID = parsed.Artifact.ArtifactID
					}
				}
			}
		}
		if c.createdArtID != "" && c.onAfterCreate != nil && c.threadID == "" {
			c.threadID = c.onAfterCreate(c.createdArtID)
		}
	}
	artID := c.createdArtID
	threadID := c.threadID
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

		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStart, Usage: &bamboo.Usage{InputTokens: 12}}
		switch step {
		case 0:
			emitToolUse("tu_art_create", mcpbridge.ToolNameArtifactCreate, map[string]any{
				"title":     "Bamboo Spec",
				"type_name": "document",
				"note":      "initial bamboo draft",
				"files": []map[string]any{{
					"path":    "document.md",
					"content": "# Bamboo Plan\n\nSection A: Draft content.\n",
				}},
			})
		case 1:
			emitToolUse("tu_art_update", mcpbridge.ToolNameArtifactUpdate, map[string]any{
				"artifact_id":  artID,
				"base_version": 1,
				"note":         "update section A",
				"edits": []map[string]any{{
					"path":     "document.md",
					"old_text": "Section A: Draft content.",
					"new_text": "Section A: Finalized content.",
				}},
			})
		case 2:
			emitToolUse("tu_cmt_reply", mcpbridge.ToolNameCommentReply, map[string]any{
				"thread_id": threadID,
				"body":      "Updated Section A per your review.",
			})
		case 3:
			emitToolUse("tu_cmt_resolve", mcpbridge.ToolNameCommentResolve, map[string]any{
				"thread_id": threadID,
				"resolved":  true,
			})
		default:
			ch <- bamboo.StreamEvent{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: "All artifact updates and comment resolution completed."}}
			ch <- bamboo.StreamEvent{Type: bamboo.EventMessageDelta, Delta: &bamboo.MessageDelta{StopReason: bamboo.FinishReasonEndTurn}}
			ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
		}
	}()
	return ch, nil
}

func (c *scriptArtifactBambooClient) Complete(context.Context, []bamboo.BambooMessage, string, *bamboo.RequestConfig) (*bamboo.Response, error) {
	return nil, errors.New("unused")
}

func TestBuildSessionToolsInjectsAll13ArtifactToolsAndConcurrencySafety(t *testing.T) {
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	svc, err := artifact.NewService(artifact.Config{
		DaemonID:     "daemon-bamboo-tools",
		ArtifactRepo: store,
		CommentRepo:  store,
		ArtifactsDir: filepath.Join(dir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}
	artProv, err := mcpbridge.NewArtifactToolProvider(mcpbridge.ArtifactToolProviderOptions{
		Service: svc,
	})
	if err != nil {
		t.Fatalf("NewArtifactToolProvider: %v", err)
	}

	tools := buildSessionTools(contracts.OpenSessionOptions{
		SessionID:     "sess_bamboo_tools",
		ArtifactTools: artProv,
	})

	byName := make(map[string]bambootool.Tool, len(tools))
	for _, tl := range tools {
		byName[tl.Info().Name] = tl
	}

	readOnlyExpected := []string{
		mcpbridge.ToolNameArtifactList,
		mcpbridge.ToolNameArtifactRead,
		mcpbridge.ToolNameArtifactVersions,
		mcpbridge.ToolNameArtifactListTypes,
		mcpbridge.ToolNameArtifactReadType,
		mcpbridge.ToolNameCommentRead,
	}
	writeExpected := []string{
		mcpbridge.ToolNameArtifactCreate,
		mcpbridge.ToolNameArtifactUpdate,
		mcpbridge.ToolNameArtifactDelete,
		mcpbridge.ToolNameArtifactRestore,
		mcpbridge.ToolNameCommentReply,
		mcpbridge.ToolNameCommentResolve,
		mcpbridge.ToolNameArtifactImport,
	}

	for _, name := range readOnlyExpected {
		tl, ok := byName[name]
		if !ok {
			t.Fatalf("missing read-only artifact tool %q in buildSessionTools", name)
		}
		cs, ok := tl.(bambootool.ConcurrencySafeTool)
		if !ok || !cs.IsConcurrencySafe(nil) {
			t.Fatalf("read-only tool %q must implement ConcurrencySafeTool and return true", name)
		}
	}
	for _, name := range writeExpected {
		tl, ok := byName[name]
		if !ok {
			t.Fatalf("missing write artifact tool %q in buildSessionTools", name)
		}
		if cs, ok := tl.(bambootool.ConcurrencySafeTool); ok && cs.IsConcurrencySafe(nil) {
			t.Fatalf("write tool %q must NOT be concurrency-safe", name)
		}
	}
}

func TestBambooSessionArtifactEndToEndCreateUpdateCommentResolve(t *testing.T) {
	ctx := context.Background()
	mgr := newSessionTestManager(t)
	dir := t.TempDir()

	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	const (
		sessionID = "sess_bamboo_art_e2e"
		projectID = "proj_bamboo_art"
		turnID    = "turn_bamboo_art_1"
	)
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sessionID,
		ProjectID:     projectID,
		Title:         "Bamboo Artifact E2E",
		WorkspaceRoot: dir,
		EffectiveCWD:  dir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: time.Now().UnixMilli(),
		UpdatedUnixMs: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	resolver := &bambooTestSessionResolver{
		session: sessionID,
		project: projectID,
		wsRoot:  dir,
		turnID:  turnID,
	}
	artSvc, err := artifact.NewService(artifact.Config{
		DaemonID:        "daemon-bamboo-e2e",
		ArtifactRepo:    store,
		CommentRepo:     store,
		ArtifactsDir:    filepath.Join(dir, "artifacts"),
		SessionResolver: resolver,
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}
	artProv, err := mcpbridge.NewArtifactToolProvider(mcpbridge.ArtifactToolProviderOptions{
		Service:  artSvc,
		Resolver: resolver,
	})
	if err != nil {
		t.Fatalf("NewArtifactToolProvider: %v", err)
	}

	llm := &scriptArtifactBambooClient{
		onAfterCreate: func(artID string) string {
			resp, cErr := artSvc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
				TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
				TargetId:         artID,
				CreatorSessionId: sessionID,
				Anchor:           &corev1.CommentAnchor{ArtifactId: artID, Version: 1, Path: "document.md"},
				Body:             "Please finalize Section A.",
			})
			if cErr != nil {
				t.Errorf("CreateCommentThread during turn: %v", cErr)
				return ""
			}
			return resp.GetThread().GetThreadId()
		},
	}

	// 特意在 "default" 权限模式下运行，验证 13 项产物与评论工具自动 PermissionAllow 不弹审批卡。
	sess := newBambooSession(mgr, func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return llm, nil
	}, contracts.OpenSessionOptions{
		SessionID:     sessionID,
		ProjectID:     projectID,
		WorkspaceRoot: dir,
		EffectiveCWD:  dir,
		ArtifactTools: artProv,
	}, "openai", "gpt-4.1", "", "default")
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(ctx, contracts.TurnInput{
		TurnID: turnID,
		Prompt: "Create the spec artifact, update Section A, reply to review comment, and resolve it.",
	}); err != nil {
		t.Fatalf("StartTurn: %v", err)
	}

	var toolResults []contracts.CanonicalEvent
	deadline := time.After(8 * time.Second)
	for {
		select {
		case ev := <-sess.Events():
			if ev.Kind == contracts.CanonicalEventApprovalRequested {
				t.Fatalf("artifact/comment tools must not trigger ApprovalRequested in default permission mode: %+v", ev)
			}
			if ev.Kind == contracts.CanonicalEventToolCallCompleted {
				toolResults = append(toolResults, ev)
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled {
				if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
					t.Fatalf("expected TURN_STATUS_COMPLETED, got %+v", ev)
				}
				goto settled
			}
		case <-deadline:
			t.Fatal("timed out waiting for Bamboo artifact E2E turn settlement")
		}
	}

settled:
	if len(toolResults) != 4 {
		t.Fatalf("expected 4 tool executions (create, update, reply, resolve), got %d", len(toolResults))
	}
	for _, tr := range toolResults {
		if tr.IsError {
			t.Fatalf("tool %s returned error: %s", tr.ToolName, tr.Output)
		}
	}

	// 验证模型可见全部 13 项产物与评论工具。
	llm.mu.Lock()
	seenSet := make(map[string]bool, len(llm.seenTools))
	for _, n := range llm.seenTools {
		seenSet[n] = true
	}
	artID := llm.createdArtID
	threadID := llm.threadID
	llm.mu.Unlock()

	if artID == "" || threadID == "" {
		t.Fatalf("expected non-empty artID and threadID, got artID=%q threadID=%q", artID, threadID)
	}
	for _, want := range []string{
		mcpbridge.ToolNameArtifactList,
		mcpbridge.ToolNameArtifactRead,
		mcpbridge.ToolNameArtifactCreate,
		mcpbridge.ToolNameArtifactUpdate,
		mcpbridge.ToolNameArtifactDelete,
		mcpbridge.ToolNameArtifactVersions,
		mcpbridge.ToolNameArtifactRestore,
		mcpbridge.ToolNameArtifactListTypes,
		mcpbridge.ToolNameArtifactReadType,
		mcpbridge.ToolNameCommentRead,
		mcpbridge.ToolNameCommentReply,
		mcpbridge.ToolNameCommentResolve,
		mcpbridge.ToolNameArtifactImport,
	} {
		if !seenSet[want] {
			t.Fatalf("tool %q was not exposed to Bamboo LLM client", want)
		}
	}

	// 核验落盘状态：产物已更新至 v2、文本已替换、评论线程有 Agent 回复且已 RESOLVED。
	gotArt, err := artSvc.GetArtifact(ctx, &corev1.GetArtifactRequest{ArtifactId: artID})
	if err != nil {
		t.Fatalf("GetArtifact: %v", err)
	}
	if gotArt.GetArtifact().GetHeadVersion() != 2 {
		t.Fatalf("expected head_version=2, got %d", gotArt.GetArtifact().GetHeadVersion())
	}
	docText, err := artSvc.GetArtifactFileText(ctx, artID, 2, "document.md")
	if err != nil || !strings.Contains(string(docText), "Section A: Finalized content.") {
		t.Fatalf("unexpected v2 document.md: text=%q err=%v", string(docText), err)
	}

	threadsResp, err := artSvc.ListCommentThreads(ctx, &corev1.ListCommentThreadsRequest{
		TargetKind:      corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:        artID,
		IncludeResolved: true,
	})
	if err != nil || len(threadsResp.GetThreads()) != 1 {
		t.Fatalf("ListCommentThreads: len=%d err=%v", len(threadsResp.GetThreads()), err)
	}
	th := threadsResp.GetThreads()[0]
	if th.GetStatus() != corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_RESOLVED {
		t.Fatalf("expected thread RESOLVED, got %v", th.GetStatus())
	}
	if len(th.GetEntries()) != 2 || th.GetEntries()[1].GetAuthorKind() != corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_AGENT {
		t.Fatalf("expected agent reply entry, got %+v", th.GetEntries())
	}
}
