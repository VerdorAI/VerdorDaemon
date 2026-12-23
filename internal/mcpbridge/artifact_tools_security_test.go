package mcpbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func setupP02MultiScopeEnv(t *testing.T) (*ArtifactToolProvider, *artifact.Service, *storage.SQLiteStore, string, string) {
	t.Helper()
	ctx := context.Background()
	base := t.TempDir()
	wsA := filepath.Join(base, "ws_a")
	wsB := filepath.Join(base, "ws_b")
	wsSolo := filepath.Join(base, "ws_solo")
	for _, d := range []string{wsA, wsB, wsSolo} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	store, err := storage.Open(filepath.Join(base, "p02.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	sessions := []struct {
		id, proj, ws string
	}{
		{"sess_a1", "proj_a", wsA},
		{"sess_a2", "proj_a", wsA},
		{"sess_b1", "proj_b", wsB},
		{"sess_solo_parent", "", wsSolo},
		{"sess_solo_fork", "", wsSolo},
		{"sess_solo_other", "", wsB},
	}
	for _, s := range sessions {
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:     s.id,
			ProjectID:     s.proj,
			WorkspaceRoot: s.ws,
			EffectiveCWD:  s.ws,
			Title:         s.id,
		}); err != nil {
			t.Fatalf("CreateSession(%s): %v", s.id, err)
		}
	}

	resolver := &stubArtifactSessionResolver{}
	resolver.set(&contracts.ArtifactSessionContext{
		SessionID:     "sess_a1",
		ProjectID:     "proj_a",
		WorkspaceRoot: wsA,
		ActiveTurnID:  "turn_a1",
		AuthorizedMounts: []contracts.ArtifactMountInfo{{
			MountID:          "mnt_a",
			RepoID:           "repo_a",
			MountAlias:       "repo-a",
			ActiveTargetPath: wsA,
		}},
	})
	resolver.set(&contracts.ArtifactSessionContext{
		SessionID:     "sess_a2",
		ProjectID:     "proj_a",
		WorkspaceRoot: wsA,
		AuthorizedMounts: []contracts.ArtifactMountInfo{{
			MountID:          "mnt_a",
			RepoID:           "repo_a",
			MountAlias:       "repo-a",
			ActiveTargetPath: wsA,
		}},
	})
	resolver.set(&contracts.ArtifactSessionContext{
		SessionID:     "sess_b1",
		ProjectID:     "proj_b",
		WorkspaceRoot: wsB,
		ActiveTurnID:  "turn_b1",
		AuthorizedMounts: []contracts.ArtifactMountInfo{{
			MountID:          "mnt_b",
			RepoID:           "repo_b",
			MountAlias:       "repo-b",
			ActiveTargetPath: wsB,
		}},
	})
	resolver.set(&contracts.ArtifactSessionContext{
		SessionID:     "sess_solo_parent",
		ProjectID:     "",
		WorkspaceRoot: wsSolo,
	})
	resolver.set(&contracts.ArtifactSessionContext{
		SessionID:     "sess_solo_fork",
		ProjectID:     "",
		WorkspaceRoot: wsSolo,
	})
	resolver.set(&contracts.ArtifactSessionContext{
		SessionID:     "sess_solo_other",
		ProjectID:     "",
		WorkspaceRoot: wsB,
	})

	svc, err := artifact.NewService(artifact.Config{
		DaemonID:        "daemon-p02",
		ArtifactRepo:    store,
		CommentRepo:     store,
		ArtifactsDir:    filepath.Join(base, "artifacts"),
		SessionResolver: resolver,
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}
	prov, err := NewArtifactToolProvider(ArtifactToolProviderOptions{
		Service:  svc,
		Resolver: resolver,
	})
	if err != nil {
		t.Fatalf("NewArtifactToolProvider: %v", err)
	}
	return prov, svc, store, wsA, wsB
}

func TestP02MCPArtifactToolsCrossProjectAndCrossSessionIsolation(t *testing.T) {
	ctx := context.Background()
	prov, svc, store, _, wsB := setupP02MultiScopeEnv(t)

	// 在 proj_a 创建目标产物，并推进到 v2 方便测试 versions / restore。
	artAResp, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId: "proj_a",
		SessionId: "sess_a1",
		Title:     "Secret Project A Plan",
		TypeName:  artifact.TypeDocument,
		Files:     []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Project A Secret\n")}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact proj_a: %v", err)
	}
	artAID := artAResp.GetArtifact().GetArtifactId()
	if _, err := svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:  artAID,
		BaseVersion: 1,
		SessionId:   "sess_a1",
		Edits:       []*corev1.ArtifactTextEdit{{Path: "document.md", OldText: "Secret", NewText: "TopSecret"}},
	}); err != nil {
		t.Fatalf("UpdateArtifact proj_a: %v", err)
	}

	// 在 wsB 放一个合法文件供 sess_b1 尝试经 verdor_artifact_import 覆盖 artAID。
	if err := os.WriteFile(filepath.Join(wsB, "inject.md"), []byte("# Hijacked\n"), 0o600); err != nil {
		t.Fatalf("write inject.md: %v", err)
	}

	// 1. proj_b 会话 sess_b1 对 proj_a 产物的 read / update / delete / versions / restore / import 全部必须拒绝。
	crossProjectCalls := []struct {
		tool string
		args string
	}{
		{ToolNameArtifactRead, fmt.Sprintf(`{"artifact_id":%q}`, artAID)},
		{ToolNameArtifactUpdate, fmt.Sprintf(`{"artifact_id":%q,"base_version":2,"title":"Hijacked"}`, artAID)},
		{ToolNameArtifactDelete, fmt.Sprintf(`{"artifact_id":%q}`, artAID)},
		{ToolNameArtifactVersions, fmt.Sprintf(`{"artifact_id":%q}`, artAID)},
		{ToolNameArtifactRestore, fmt.Sprintf(`{"artifact_id":%q,"target_version":1,"base_version":2}`, artAID)},
		{ToolNameArtifactImport, fmt.Sprintf(`{"source_path":"inject.md","source_mount_id":"mnt_b","artifact_id":%q,"base_version":2}`, artAID)},
	}
	for _, tc := range crossProjectCalls {
		res, callErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     "sess_b1",
			ToolName:      tc.tool,
			ArgumentsJSON: tc.args,
		})
		if callErr != nil || !res.IsError {
			t.Fatalf("cross-project %s must fail with IsError=true, got err=%v isError=%v content=%s", tc.tool, callErr, res.IsError, res.Content)
		}
	}
	// 确认 proj_a 产物毫发无损且未被 sess_b1 挂上 Turn 锁。
	gotA, err := svc.GetArtifact(ctx, &corev1.GetArtifactRequest{ArtifactId: artAID})
	if err != nil || gotA.GetArtifact().GetHeadVersion() != 2 || gotA.GetArtifact().GetDeletedUnixMs() != 0 || gotA.GetArtifact().GetActiveHold() != nil {
		t.Fatalf("proj_a artifact was tampered by cross-project attempts: %+v err=%v", gotA, err)
	}

	// 2. 单仓无项目会话隔离 + 分叉会话 artifact_session_links 放行。
	soloArtResp, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		SessionId: "sess_solo_parent",
		Title:     "Solo Worktree Doc",
		TypeName:  artifact.TypeDocument,
		Files:     []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Solo Content\n")}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact solo: %v", err)
	}
	soloArtID := soloArtResp.GetArtifact().GetArtifactId()
	if err := store.CopySessionArtifactLinks(ctx, "sess_solo_parent", "sess_solo_fork", time.Now().UnixMilli()); err != nil {
		t.Fatalf("CopySessionArtifactLinks: %v", err)
	}

	// 陌生单仓会话 sess_solo_other 无法读/改/删 soloArtID，也无法读 proj_a 的 artAID。
	for _, tc := range []struct {
		tool string
		args string
	}{
		{ToolNameArtifactRead, fmt.Sprintf(`{"artifact_id":%q}`, soloArtID)},
		{ToolNameArtifactUpdate, fmt.Sprintf(`{"artifact_id":%q,"base_version":1,"title":"Hack"}`, soloArtID)},
		{ToolNameArtifactDelete, fmt.Sprintf(`{"artifact_id":%q}`, soloArtID)},
		{ToolNameArtifactRead, fmt.Sprintf(`{"artifact_id":%q}`, artAID)},
	} {
		res, callErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     "sess_solo_other",
			ToolName:      tc.tool,
			ArgumentsJSON: tc.args,
		})
		if callErr != nil || !res.IsError {
			t.Fatalf("solo cross-session %s must be blocked, got err=%v isError=%v content=%s", tc.tool, callErr, res.IsError, res.Content)
		}
	}

	// 分叉会话 sess_solo_fork 通过 artifact_session_links 允许读取父会话产物。
	forkRead, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_solo_fork",
		ToolName:      ToolNameArtifactRead,
		ArgumentsJSON: fmt.Sprintf(`{"artifact_id":%q}`, soloArtID),
	})
	if err != nil || forkRead.IsError || !strings.Contains(forkRead.Content, "Solo Content") {
		t.Fatalf("forked single-repo session must be able to read linked artifact, got err=%v isError=%v content=%s", err, forkRead.IsError, forkRead.Content)
	}
}

func TestP02MCPCommentToolsNoGlobalLeakAndCrossScopeDenied(t *testing.T) {
	ctx := context.Background()
	prov, svc, _, wsA, wsB := setupP02MultiScopeEnv(t)

	// 创建 proj_a 产物和两条评论：一条 sess_a1 未发草稿、一条已发送线程。
	artA, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId: "proj_a",
		SessionId: "sess_a1",
		Title:     "Doc A",
		TypeName:  artifact.TypeDocument,
		Files:     []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Doc A\n")}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact: %v", err)
	}
	artAID := artA.GetArtifact().GetArtifactId()

	draftTh, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:         artAID,
		CreatorSessionId: "sess_a1",
		Body:             "Private unsent draft of sess_a1",
	})
	if err != nil {
		t.Fatalf("CreateCommentThread draft: %v", err)
	}
	draftTID := draftTh.GetThread().GetThreadId()

	sentTh, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:         artAID,
		CreatorSessionId: "sess_a1",
		Body:             "Published comment visible within proj_a",
	})
	if err != nil {
		t.Fatalf("CreateCommentThread sent: %v", err)
	}
	sentTID := sentTh.GetThread().GetThreadId()
	if _, err := svc.MarkCommentsSent(ctx, &corev1.MarkCommentsSentRequest{
		ThreadIds: []string{sentTID},
		SessionId: "sess_a1",
	}); err != nil {
		t.Fatalf("MarkCommentsSent: %v", err)
	}

	// 创建工作区文件评论：repo_a（proj_a 授权）与 wsB（proj_b 授权）。
	wsRepoATh, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE,
		TargetId:         "repo:repo_a:README.md",
		CreatorSessionId: "sess_a1",
		Body:             "Workspace README note for repo_a",
	})
	if err != nil {
		t.Fatalf("CreateCommentThread repo_a: %v", err)
	}
	wsRepoATID := wsRepoATh.GetThread().GetThreadId()
	_, _ = svc.MarkCommentsSent(ctx, &corev1.MarkCommentsSentRequest{ThreadIds: []string{wsRepoATID}, SessionId: "sess_a1"})

	sumA := sha256.Sum256([]byte(normalizeWorkspaceCommentRoot(wsA)))
	wsHashATarget := "ws:" + hex.EncodeToString(sumA[:])[:16] + ":NOTES.md"
	wsHashATh, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE,
		TargetId:         wsHashATarget,
		CreatorSessionId: "sess_a1",
		Body:             "Workspace ws-hash note for wsA",
	})
	if err != nil {
		t.Fatalf("CreateCommentThread wsHashA: %v", err)
	}
	_, _ = svc.MarkCommentsSent(ctx, &corev1.MarkCommentsSentRequest{ThreadIds: []string{wsHashATh.GetThread().GetThreadId()}, SessionId: "sess_a1"})

	sumB := sha256.Sum256([]byte(normalizeWorkspaceCommentRoot(wsB)))
	wsHashBTarget := "ws:" + hex.EncodeToString(sumB[:])[:16] + ":SECRET.md"
	wsHashBTh, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE,
		TargetId:         wsHashBTarget,
		CreatorSessionId: "sess_b1",
		Body:             "Secret wsB note",
	})
	if err != nil {
		t.Fatalf("CreateCommentThread wsHashB: %v", err)
	}
	wsHashBTID := wsHashBTh.GetThread().GetThreadId()
	_, _ = svc.MarkCommentsSent(ctx, &corev1.MarkCommentsSentRequest{ThreadIds: []string{wsHashBTID}, SessionId: "sess_b1"})

	// 1. verdor_comment_read({}) 严禁全库无筛选扫描，必须返回参数错误！
	resEmpty, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_b1",
		ToolName:      ToolNameCommentRead,
		ArgumentsJSON: `{}`,
	})
	if err != nil || !resEmpty.IsError || !strings.Contains(resEmpty.Content, "thread_id") {
		t.Fatalf("verdor_comment_read({}) must be rejected with clear parameter error, got err=%v isError=%v content=%s", err, resEmpty.IsError, resEmpty.Content)
	}

	// 2. 同项目另一会话 sess_a2 读取 artAID 评论：只返回已发线程，自动过滤 sess_a1 的未发草稿！
	resA2, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_a2",
		ToolName:      ToolNameCommentRead,
		ArgumentsJSON: fmt.Sprintf(`{"artifact_id":%q}`, artAID),
	})
	if err != nil || resA2.IsError {
		t.Fatalf("sess_a2 comment_read failed: err=%v isError=%v content=%s", err, resA2.IsError, resA2.Content)
	}
	if !strings.Contains(resA2.Content, sentTID) || strings.Contains(resA2.Content, draftTID) {
		t.Fatalf("expected sess_a2 to see sent thread %s and NOT foreign unsent draft %s, got %s", sentTID, draftTID, resA2.Content)
	}
	// sess_a2 精确按 thread_id 探测/回复/解决 sess_a1 的未发草稿同样被拒。
	for _, tc := range []struct {
		tool, args string
	}{
		{ToolNameCommentRead, fmt.Sprintf(`{"thread_id":%q}`, draftTID)},
		{ToolNameCommentReply, fmt.Sprintf(`{"thread_id":%q,"body":"peek"}`, draftTID)},
		{ToolNameCommentResolve, fmt.Sprintf(`{"thread_id":%q}`, draftTID)},
	} {
		res, callErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     "sess_a2",
			ToolName:      tc.tool,
			ArgumentsJSON: tc.args,
		})
		if callErr != nil || !res.IsError {
			t.Fatalf("sess_a2 %s on foreign unsent draft must be denied, got err=%v isError=%v content=%s", tc.tool, callErr, res.IsError, res.Content)
		}
	}

	// 3. 跨项目 sess_b1 读取/回复/解决 proj_a 产物评论或 repo_a 工作区评论一律拒绝。
	for _, tc := range []struct {
		tool, args string
	}{
		{ToolNameCommentRead, fmt.Sprintf(`{"artifact_id":%q}`, artAID)},
		{ToolNameCommentRead, fmt.Sprintf(`{"thread_id":%q}`, sentTID)},
		{ToolNameCommentRead, `{"target_id":"repo:repo_a:README.md"}`},
		{ToolNameCommentRead, fmt.Sprintf(`{"target_id":%q}`, wsHashATarget)},
		{ToolNameCommentReply, fmt.Sprintf(`{"thread_id":%q,"body":"hijack"}`, sentTID)},
		{ToolNameCommentResolve, fmt.Sprintf(`{"thread_id":%q}`, sentTID)},
		{ToolNameCommentReply, fmt.Sprintf(`{"thread_id":%q,"body":"hijack"}`, wsRepoATID)},
		{ToolNameCommentResolve, fmt.Sprintf(`{"thread_id":%q}`, wsRepoATID)},
	} {
		res, callErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     "sess_b1",
			ToolName:      tc.tool,
			ArgumentsJSON: tc.args,
		})
		if callErr != nil || !res.IsError {
			t.Fatalf("cross-project sess_b1 %s(%s) must be rejected, got err=%v isError=%v content=%s", tc.tool, tc.args, callErr, res.IsError, res.Content)
		}
	}

	// 4. 合法授权工作区评论（sess_a1 读 repo_a 和 wsHashA；sess_b1 读/回复/解决 wsHashB）均正常放行。
	if res, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_a1",
		ToolName:      ToolNameCommentRead,
		ArgumentsJSON: `{"target_id":"repo:repo_a:README.md"}`,
	}); err != nil || res.IsError || !strings.Contains(res.Content, wsRepoATID) {
		t.Fatalf("authorized repo_a comment_read failed: err=%v isError=%v content=%s", err, res.IsError, res.Content)
	}
	if res, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_a1",
		ToolName:      ToolNameCommentRead,
		ArgumentsJSON: fmt.Sprintf(`{"target_id":%q}`, wsHashATarget),
	}); err != nil || res.IsError || !strings.Contains(res.Content, wsHashATh.GetThread().GetThreadId()) {
		t.Fatalf("authorized wsHashA comment_read failed: err=%v isError=%v content=%s", err, res.IsError, res.Content)
	}
	if res, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_b1",
		ToolName:      ToolNameCommentReply,
		ArgumentsJSON: fmt.Sprintf(`{"thread_id":%q,"body":"Handled wsB note."}`, wsHashBTID),
	}); err != nil || res.IsError {
		t.Fatalf("authorized wsHashB comment_reply failed: err=%v isError=%v content=%s", err, res.IsError, res.Content)
	}
	if res, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_b1",
		ToolName:      ToolNameCommentResolve,
		ArgumentsJSON: fmt.Sprintf(`{"thread_id":%q,"resolved":true}`, wsHashBTID),
	}); err != nil || res.IsError {
		t.Fatalf("authorized wsHashB comment_resolve failed: err=%v isError=%v content=%s", err, res.IsError, res.Content)
	}
}
