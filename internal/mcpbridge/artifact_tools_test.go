package mcpbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type stubArtifactSessionResolver struct {
	mu       sync.RWMutex
	sessions map[string]*contracts.ArtifactSessionContext
}

func (r *stubArtifactSessionResolver) set(sc *contracts.ArtifactSessionContext) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sessions == nil {
		r.sessions = make(map[string]*contracts.ArtifactSessionContext)
	}
	cp := *sc
	r.sessions[sc.SessionID] = &cp
}

func (r *stubArtifactSessionResolver) ResolveArtifactSessionContext(_ context.Context, sessionID string) (*contracts.ArtifactSessionContext, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if sc, ok := r.sessions[sessionID]; ok {
		cp := *sc
		return &cp, nil
	}
	return nil, contracts.ErrNotFound
}

func openTestArtifactEnv(t *testing.T) (*ArtifactToolProvider, *artifact.Service, *stubArtifactSessionResolver, *time.Time, string) {
	t.Helper()
	dir := t.TempDir()
	wsDir := filepath.Join(dir, "workspace")
	if err := os.MkdirAll(wsDir, 0o700); err != nil {
		t.Fatalf("mkdir workspace: %v", err)
	}

	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	// 插入测试会话记录以便 artifact_session_links 外键满足约束。
	for _, sid := range []string{"sess_art_1", "sess_art_2"} {
		if err := store.CreateSession(context.Background(), &contracts.SessionRecord{
			SessionID:     sid,
			ProjectID:     "proj_art_1",
			Title:         "Artifact Test " + sid,
			WorkspaceRoot: wsDir,
			EffectiveCWD:  wsDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			CreatedUnixMs: time.Now().UnixMilli(),
			UpdatedUnixMs: time.Now().UnixMilli(),
		}); err != nil {
			t.Fatalf("CreateSession %s: %v", sid, err)
		}
	}

	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	resolver := &stubArtifactSessionResolver{}
	resolver.set(&contracts.ArtifactSessionContext{
		SessionID:     "sess_art_1",
		ProjectID:     "proj_art_1",
		WorkspaceRoot: wsDir,
		ActiveTurnID:  "turn_1",
		AuthorizedMounts: []contracts.ArtifactMountInfo{{
			MountID:          "mnt_main",
			RepoID:           "repo_main",
			MountAlias:       "main",
			ActiveTargetPath: wsDir,
		}},
	})
	resolver.set(&contracts.ArtifactSessionContext{
		SessionID:     "sess_art_2",
		ProjectID:     "proj_art_1",
		WorkspaceRoot: wsDir,
		ActiveTurnID:  "",
		AuthorizedMounts: []contracts.ArtifactMountInfo{{
			MountID:          "mnt_main",
			RepoID:           "repo_main",
			MountAlias:       "main",
			ActiveTargetPath: wsDir,
		}},
	})

	svc, err := artifact.NewService(artifact.Config{
		DaemonID:        "daemon-test-art",
		ArtifactRepo:    store,
		CommentRepo:     store,
		ArtifactsDir:    filepath.Join(dir, "artifacts"),
		SessionResolver: resolver,
		Clock:           clock,
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}

	prov, err := NewArtifactToolProvider(ArtifactToolProviderOptions{
		Service:  svc,
		Resolver: resolver,
		Clock:    clock,
	})
	if err != nil {
		t.Fatalf("NewArtifactToolProvider: %v", err)
	}
	return prov, svc, resolver, &now, wsDir
}

func TestArtifactToolProviderAll13ToolsLifecycleAndTurnLocks(t *testing.T) {
	ctx := context.Background()
	prov, svc, resolver, _, wsDir := openTestArtifactEnv(t)

	// 1. 校验 13 项工具完整注册与 ResolveTool O(1) 命中。
	defs, err := prov.ListTools(ctx, "sess_art_1")
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(defs) != 13 {
		t.Fatalf("expected 13 artifact/comment tools, got %d", len(defs))
	}
	expectedNames := []string{
		ToolNameArtifactList,
		ToolNameArtifactRead,
		ToolNameArtifactCreate,
		ToolNameArtifactUpdate,
		ToolNameArtifactDelete,
		ToolNameArtifactVersions,
		ToolNameArtifactRestore,
		ToolNameArtifactListTypes,
		ToolNameArtifactReadType,
		ToolNameCommentRead,
		ToolNameCommentReply,
		ToolNameCommentResolve,
		ToolNameArtifactImport,
	}
	for _, want := range expectedNames {
		if _, found, rErr := prov.ResolveTool(ctx, "sess_art_1", want); rErr != nil || !found {
			t.Fatalf("ResolveTool(%q) = (%v, %v), want found", want, found, rErr)
		}
	}

	// 订阅实时事件以核验 WritingProgress (live: true -> false) 与 Hold 锁事件。
	evCh, unsub := svc.SubscribeArtifactEvents(&corev1.WatchArtifactEventsRequest{})
	defer unsub()

	// 2. 类型渐进披露：list_types + read_type。
	resTypes, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactListTypes,
		ArgumentsJSON: `{}`,
	})
	if err != nil || resTypes.IsError || !strings.Contains(resTypes.Content, `"document"`) || !strings.Contains(resTypes.Content, `"web"`) {
		t.Fatalf("list_types failed: err=%v isError=%v content=%s", err, resTypes.IsError, resTypes.Content)
	}
	resGuide, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactReadType,
		ArgumentsJSON: `{"type_name":"document"}`,
	})
	if err != nil || resGuide.IsError || !strings.Contains(resGuide.Content, `"guidanceMarkdown"`) {
		t.Fatalf("read_type failed: err=%v isError=%v content=%s", err, resGuide.IsError, resGuide.Content)
	}

	// 3. 创建产物（带活跃回合 turn_1 -> 自动挂 Turn 锁 + 落笔事件）。
	longBody := "# Architecture Spec\n\n" + strings.Repeat("alpha-beta-gamma ", 50)
	createArgs, _ := json.Marshal(map[string]any{
		"title":     "Design Doc",
		"type_name": "document",
		"note":      "initial draft",
		"files": []map[string]any{{
			"path":    "document.md",
			"content": longBody,
		}},
	})
	resCreate, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactCreate,
		ArgumentsJSON: string(createArgs),
	})
	if err != nil || resCreate.IsError {
		t.Fatalf("create failed: err=%v isError=%v content=%s", err, resCreate.IsError, resCreate.Content)
	}
	var created struct {
		Artifact struct {
			ArtifactID  string `json:"artifactId"`
			HeadVersion string `json:"headVersion"`
		} `json:"artifact"`
	}
	if err := json.Unmarshal([]byte(resCreate.Content), &created); err != nil || created.Artifact.ArtifactID == "" {
		t.Fatalf("parse create response: err=%v content=%s", err, resCreate.Content)
	}
	artID := created.Artifact.ArtifactID

	// 验证活跃回合挂锁已生效：用户直编（session_id=""）被 ARTIFACT_HELD_BY_TURN 阻塞。
	if _, uErr := svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:  artID,
		BaseVersion: 1,
		SessionId:   "",
		Title:       "blocked direct edit",
	}); uErr == nil {
		t.Fatal("expected user direct edit to be blocked while turn_1 holds artifact lock")
	}

	// 4. 更新产物（edits 局部替换，同会话 turn_1 允许继续修改并发送 live=true / live=false）。
	resUpdate, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID: "sess_art_1",
		ToolName:  ToolNameArtifactUpdate,
		ArgumentsJSON: fmt.Sprintf(
			`{"artifact_id":%q,"base_version":1,"note":"refine title","edits":[{"path":"document.md","old_text":"# Architecture Spec","new_text":"# Final Architecture Spec"}]}`,
			artID,
		),
	})
	if err != nil || resUpdate.IsError || !strings.Contains(resUpdate.Content, `"headVersion":"2"`) {
		t.Fatalf("update failed: err=%v isError=%v content=%s", err, resUpdate.IsError, resUpdate.Content)
	}

	// 验证事件流中同时收到 writing(live=true) 与 writing(live=false) 以及 holdChanged(held=true)。
	var sawLiveTrue, sawLiveFalse, sawHeld bool
drainEvents:
	for {
		select {
		case ev := <-evCh:
			if w := ev.GetWriting(); w != nil && w.GetArtifactId() == artID {
				if w.GetLive() {
					sawLiveTrue = true
				} else {
					sawLiveFalse = true
				}
			}
			if h := ev.GetHoldChanged(); h != nil && h.GetArtifactId() == artID && h.GetHeld() {
				sawHeld = true
			}
		default:
			break drainEvents
		}
	}
	if !sawLiveTrue || !sawLiveFalse || !sawHeld {
		t.Fatalf("expected writing live=true/false and hold=true events, got liveTrue=%v liveFalse=%v held=%v", sawLiveTrue, sawLiveFalse, sawHeld)
	}

	// 5. 列表与分页截断读取（offset + max_chars）。
	resList, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactList,
		ArgumentsJSON: `{"scope":"project"}`,
	})
	if err != nil || resList.IsError || !strings.Contains(resList.Content, artID) {
		t.Fatalf("list failed: err=%v isError=%v content=%s", err, resList.IsError, resList.Content)
	}

	resReadPage1, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactRead,
		ArgumentsJSON: fmt.Sprintf(`{"artifact_id":%q,"offset":0,"max_chars":30}`, artID),
	})
	if err != nil || resReadPage1.IsError {
		t.Fatalf("read page1 failed: err=%v isError=%v content=%s", err, resReadPage1.IsError, resReadPage1.Content)
	}
	var readPage1 struct {
		Content    string `json:"content"`
		Truncated  bool   `json:"truncated"`
		NextOffset int    `json:"next_offset"`
		TotalChars int    `json:"total_chars"`
	}
	if err := json.Unmarshal([]byte(resReadPage1.Content), &readPage1); err != nil {
		t.Fatalf("unmarshal read page1: %v", err)
	}
	if !readPage1.Truncated || readPage1.NextOffset != 30 || !strings.HasPrefix(readPage1.Content, "# Final Architecture Spec") {
		t.Fatalf("unexpected page1 read result: %+v", readPage1)
	}

	// 6. 版本历史与恢复（v1 -> v3）。
	resVers, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactVersions,
		ArgumentsJSON: fmt.Sprintf(`{"artifact_id":%q}`, artID),
	})
	if err != nil || resVers.IsError || !strings.Contains(resVers.Content, `"version":"2"`) {
		t.Fatalf("versions failed: err=%v isError=%v content=%s", err, resVers.IsError, resVers.Content)
	}

	resRestore, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactRestore,
		ArgumentsJSON: fmt.Sprintf(`{"artifact_id":%q,"target_version":1,"base_version":2,"note":"rollback to v1"}`, artID),
	})
	if err != nil || resRestore.IsError || !strings.Contains(resRestore.Content, `"headVersion":"3"`) {
		t.Fatalf("restore failed: err=%v isError=%v content=%s", err, resRestore.IsError, resRestore.Content)
	}

	// 7. 统一评论闭环：CreateCommentThread -> verdor_comment_read -> verdor_comment_reply -> verdor_comment_resolve。
	cmtCreated, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:         artID,
		CreatorSessionId: "sess_art_1",
		Anchor:           &corev1.CommentAnchor{ArtifactId: artID, Version: 3, Path: "document.md", BlockIndex: 0},
		Body:             "Please clarify the rollout boundary.",
	})
	if err != nil {
		t.Fatalf("CreateCommentThread: %v", err)
	}
	threadID := cmtCreated.GetThread().GetThreadId()

	resCmtRead, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameCommentRead,
		ArgumentsJSON: fmt.Sprintf(`{"artifact_id":%q}`, artID),
	})
	if err != nil || resCmtRead.IsError || !strings.Contains(resCmtRead.Content, threadID) {
		t.Fatalf("comment_read failed: err=%v isError=%v content=%s", err, resCmtRead.IsError, resCmtRead.Content)
	}

	resCmtReply, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameCommentReply,
		ArgumentsJSON: fmt.Sprintf(`{"thread_id":%q,"body":"Clarified in section 2."}`, threadID),
	})
	if err != nil || resCmtReply.IsError || !strings.Contains(resCmtReply.Content, `"COMMENT_AUTHOR_KIND_AGENT"`) {
		t.Fatalf("comment_reply failed: err=%v isError=%v content=%s", err, resCmtReply.IsError, resCmtReply.Content)
	}

	resCmtResolve, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameCommentResolve,
		ArgumentsJSON: fmt.Sprintf(`{"thread_id":%q}`, threadID),
	})
	if err != nil || resCmtResolve.IsError || !strings.Contains(resCmtResolve.Content, `"COMMENT_THREAD_STATUS_RESOLVED"`) {
		t.Fatalf("comment_resolve failed: err=%v isError=%v content=%s", err, resCmtResolve.IsError, resCmtResolve.Content)
	}

	// 8. 工作区安全导入（verdor_artifact_import）：创建新产物与更新既有产物。
	srcRel := "reports/brief.md"
	srcAbs := filepath.Join(wsDir, filepath.FromSlash(srcRel))
	if err := os.MkdirAll(filepath.Dir(srcAbs), 0o700); err != nil {
		t.Fatalf("mkdir reports: %v", err)
	}
	if err := os.WriteFile(srcAbs, []byte("# Imported Report\n\nVerified via os.OpenRoot.\n"), 0o600); err != nil {
		t.Fatalf("write brief.md: %v", err)
	}
	resImport, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactImport,
		ArgumentsJSON: fmt.Sprintf(`{"source_path":%q,"source_mount_id":"mnt_main","title":"Imported Brief"}`, srcRel),
	})
	if err != nil || resImport.IsError || !strings.Contains(resImport.Content, `"importedBlobSha256"`) {
		t.Fatalf("import failed: err=%v isError=%v content=%s", err, resImport.IsError, resImport.Content)
	}

	// 9. 软删除（verdor_artifact_delete）。
	resDel, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactDelete,
		ArgumentsJSON: fmt.Sprintf(`{"artifact_id":%q}`, artID),
	})
	if err != nil || resDel.IsError || !strings.Contains(resDel.Content, `"deletedUnixMs"`) {
		t.Fatalf("delete failed: err=%v isError=%v content=%s", err, resDel.IsError, resDel.Content)
	}

	// 10. 无活跃回合（activeTurnID == ""）写入：执行乐观锁原子写入且绝不挂载悬挂锁！
	svc.ReleaseTurnLocks("sess_art_1", "turn_1", "test_cleanup")
	resolver.set(&contracts.ArtifactSessionContext{
		SessionID:     "sess_art_2",
		ProjectID:     "proj_art_1",
		WorkspaceRoot: wsDir,
		ActiveTurnID:  "",
	})
	resNoTurn, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_2",
		ToolName:      ToolNameArtifactCreate,
		ArgumentsJSON: `{"title":"No-Turn Doc","type_name":"document","content":"# No Turn Hold"}`,
	})
	if err != nil || resNoTurn.IsError {
		t.Fatalf("no-turn create failed: err=%v isError=%v content=%s", err, resNoTurn.IsError, resNoTurn.Content)
	}
	var noTurnResp struct {
		Artifact struct {
			ArtifactID string `json:"artifactId"`
		} `json:"artifact"`
	}
	_ = json.Unmarshal([]byte(resNoTurn.Content), &noTurnResp)
	gotArt, err := svc.GetArtifact(ctx, &corev1.GetArtifactRequest{ArtifactId: noTurnResp.Artifact.ArtifactID})
	if err != nil {
		t.Fatalf("GetArtifact no-turn: %v", err)
	}
	if gotArt.GetArtifact().GetActiveHold() != nil {
		t.Fatalf("expected NO dangling turn hold when activeTurnID is empty, got %+v", gotArt.GetArtifact().GetActiveHold())
	}
}

func TestArtifactToolProviderSizeGuardrailsAndRateLimit(t *testing.T) {
	ctx := context.Background()
	prov, _, _, nowPtr, _ := openTestArtifactEnv(t)

	// 1. 单文件内联超过 1 MiB 必须拒收并引导使用 source_path / verdor_artifact_import。
	overOneMiB := strings.Repeat("x", contracts.ArtifactInlineMaxBytes+64)
	argsOver1M, _ := json.Marshal(map[string]any{
		"title":     "Oversized File",
		"type_name": "document",
		"files": []map[string]any{{
			"path":    "document.md",
			"content": overOneMiB,
		}},
	})
	res1M, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactCreate,
		ArgumentsJSON: string(argsOver1M),
	})
	if err != nil || !res1M.IsError || !strings.Contains(res1M.Content, "source_path") {
		t.Fatalf("expected 1 MiB inline rejection guiding source_path, got err=%v isError=%v content=%s", err, res1M.IsError, res1M.Content)
	}

	// 2. 单次总载荷超过 3.5 MiB 必须立即拒收并引导使用 source_path。
	over35M := `{"title":"Big","type_name":"web","files":[{"path":"a.txt","content":"` + strings.Repeat("a", contracts.ArtifactMCPPayloadMaxBytes+128) + `"}]}`
	res35M, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactCreate,
		ArgumentsJSON: over35M,
	})
	if err != nil || !res35M.IsError || !strings.Contains(res35M.Content, "3.5 MiB") || !strings.Contains(res35M.Content, "source_path") {
		t.Fatalf("expected 3.5 MiB payload rejection guiding source_path, got err=%v isError=%v content=%s", err, res35M.IsError, res35M.Content)
	}

	// 3. 每会话每分钟 60 次写入限流（先跨过前述 1 MiB 校验窗口，验证恰好第 61 次被拦截，跨窗口 1 分钟后恢复，且不影响其他会话）。
	*nowPtr = nowPtr.Add(2 * time.Minute)
	for i := 0; i < contracts.ArtifactMaxWritesPerMinute; i++ {
		res, callErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     "sess_art_1",
			ToolName:      ToolNameArtifactCreate,
			ArgumentsJSON: fmt.Sprintf(`{"title":"Doc %d","type_name":"document","content":"# Doc %d"}`, i, i),
		})
		if callErr != nil || res.IsError {
			t.Fatalf("write #%d unexpectedly failed: err=%v isError=%v content=%s", i+1, callErr, res.IsError, res.Content)
		}
	}

	res61, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactCreate,
		ArgumentsJSON: `{"title":"Doc 61","type_name":"document","content":"# Over Limit"}`,
	})
	if err != nil || !res61.IsError || !strings.Contains(res61.Content, "rate limit") {
		t.Fatalf("expected 61st write to hit rate limit, got err=%v isError=%v content=%s", err, res61.IsError, res61.Content)
	}

	// 另一会话不受影响。
	resOther, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_2",
		ToolName:      ToolNameArtifactCreate,
		ArgumentsJSON: `{"title":"Other Session Doc","type_name":"document","content":"# Independent"}`,
	})
	if err != nil || resOther.IsError {
		t.Fatalf("other session write must not be blocked: err=%v isError=%v content=%s", err, resOther.IsError, resOther.Content)
	}

	// 推进时钟超过 1 分钟窗口后恢复可写。
	*nowPtr = nowPtr.Add(61 * time.Second)
	resRecovered, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_art_1",
		ToolName:      ToolNameArtifactCreate,
		ArgumentsJSON: `{"title":"Recovered","type_name":"document","content":"# Back online"}`,
	})
	if err != nil || resRecovered.IsError {
		t.Fatalf("expected write recovery after 1 minute window: err=%v isError=%v content=%s", err, resRecovered.IsError, resRecovered.Content)
	}
}

func TestArtifactToolProviderViaMCPBridgeHTTPServer(t *testing.T) {
	ctx := context.Background()
	prov, _, _, _, _ := openTestArtifactEnv(t)

	router := NewRouter()
	if err := router.RegisterProvider(ToolProviderEntry{
		Name:     "artifacts",
		Provider: prov,
		Executor: prov,
	}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}
	srv, err := NewServer(ServerOptions{Router: router})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	spec, err := srv.IssueSession("sess_art_1")
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}

	postRPC := func(method string, params any) map[string]any {
		t.Helper()
		raw, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  method,
			"params":  params,
		})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, spec.EndpointURL, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+spec.Token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("HTTP %s: %v", method, err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("HTTP %s status=%d body=%s", method, resp.StatusCode, string(body))
		}
		var out map[string]any
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("decode %s: %v", method, err)
		}
		return out
	}

	listResp := postRPC("tools/list", map[string]any{})
	resultMap, _ := listResp["result"].(map[string]any)
	toolsSlice, _ := resultMap["tools"].([]any)
	if len(toolsSlice) != 13 {
		t.Fatalf("expected 13 tools via MCP HTTP tools/list, got %d", len(toolsSlice))
	}

	callResp := postRPC("tools/call", map[string]any{
		"name": ToolNameArtifactCreate,
		"arguments": map[string]any{
			"title":     "HTTP Created Artifact",
			"type_name": "web",
			"files": []map[string]any{{
				"path":    "index.html",
				"content": "<!doctype html><html><body>Hello MCP</body></html>",
			}},
		},
	})
	resMap, _ := callResp["result"].(map[string]any)
	if isErr, _ := resMap["isError"].(bool); isErr {
		t.Fatalf("MCP HTTP create returned error: %+v", callResp)
	}
}
