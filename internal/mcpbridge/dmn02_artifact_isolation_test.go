package mcpbridge

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestDMN02_DefaultSessionListSameProjectWriteIsolationAndUnsentFollowupFilter(t *testing.T) {
	ctx := context.Background()
	prov, svc, store, wsA, _ := setupP02MultiScopeEnv(t)

	// 新增同项目下的分叉会话 sess_a_fork，验证分叉继承关联可写，而无关联同项目会话 sess_a2 禁改禁删。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_a_fork",
		ProjectID:     "proj_a",
		WorkspaceRoot: wsA,
		EffectiveCWD:  wsA,
		Title:         "sess_a_fork",
	}); err != nil {
		t.Fatalf("CreateSession(sess_a_fork): %v", err)
	}
	prov.resolver.(*stubArtifactSessionResolver).set(&contracts.ArtifactSessionContext{
		SessionID:     "sess_a_fork",
		ProjectID:     "proj_a",
		WorkspaceRoot: wsA,
		AuthorizedMounts: []contracts.ArtifactMountInfo{{
			MountID:          "mnt_a",
			RepoID:           "repo_a",
			MountAlias:       "repo-a",
			ActiveTargetPath: wsA,
		}},
	})

	art1Resp, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId: "proj_a",
		SessionId: "sess_a1",
		Title:     "Session A1 Spec",
		TypeName:  artifact.TypeDocument,
		Files:     []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# A1 v1\n")}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact A1: %v", err)
	}
	art1ID := art1Resp.GetArtifact().GetArtifactId()

	art2Resp, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId: "proj_a",
		SessionId: "sess_a2",
		Title:     "Session A2 Spec",
		TypeName:  artifact.TypeDocument,
		Files:     []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# A2 v1\n")}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact A2: %v", err)
	}
	art2ID := art2Resp.GetArtifact().GetArtifactId()

	if err := store.CopySessionArtifactLinks(ctx, "sess_a1", "sess_a_fork", time.Now().UnixMilli()); err != nil {
		t.Fatalf("CopySessionArtifactLinks: %v", err)
	}

	// 1. 默认 scope == "" 时仅列出当前会话（含分叉关联）的产物；显式 scope == "project" 才放宽列出同项目全部产物。
	listDefault, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_a1",
		ToolName:      ToolNameArtifactList,
		ArgumentsJSON: `{}`,
	})
	if err != nil || listDefault.IsError {
		t.Fatalf("default list failed: err=%v isError=%v content=%s", err, listDefault.IsError, listDefault.Content)
	}
	if !strings.Contains(listDefault.Content, art1ID) || strings.Contains(listDefault.Content, art2ID) {
		t.Fatalf("default scope list should contain only sess_a1 artifact %s (not %s): %s", art1ID, art2ID, listDefault.Content)
	}

	listProject, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_a1",
		ToolName:      ToolNameArtifactList,
		ArgumentsJSON: `{"scope":"project"}`,
	})
	if err != nil || listProject.IsError || !strings.Contains(listProject.Content, art1ID) || !strings.Contains(listProject.Content, art2ID) {
		t.Fatalf("scope=project list should contain both project artifacts, got err=%v content=%s", err, listProject.Content)
	}

	// 2. 同项目无关联会话 sess_a2 允许只读读取 art1ID，但严禁 update / delete / restore / import 覆盖！
	readA2, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_a2",
		ToolName:      ToolNameArtifactRead,
		ArgumentsJSON: fmt.Sprintf(`{"artifact_id":%q}`, art1ID),
	})
	if err != nil || readA2.IsError {
		t.Fatalf("same-project read should be allowed: err=%v content=%s", err, readA2.Content)
	}

	if err := os.WriteFile(filepath.Join(wsA, "hijack.md"), []byte("# Hijack\n"), 0o600); err != nil {
		t.Fatalf("write hijack.md: %v", err)
	}
	for _, tc := range []struct {
		tool string
		args string
	}{
		{ToolNameArtifactUpdate, fmt.Sprintf(`{"artifact_id":%q,"base_version":1,"title":"Tampered"}`, art1ID)},
		{ToolNameArtifactDelete, fmt.Sprintf(`{"artifact_id":%q}`, art1ID)},
		{ToolNameArtifactRestore, fmt.Sprintf(`{"artifact_id":%q,"target_version":1,"base_version":1}`, art1ID)},
		{ToolNameArtifactImport, fmt.Sprintf(`{"source_path":"hijack.md","source_mount_id":"mnt_a","artifact_id":%q,"base_version":1}`, art1ID)},
	} {
		res, callErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     "sess_a2",
			ToolName:      tc.tool,
			ArgumentsJSON: tc.args,
		})
		if callErr != nil || !res.IsError {
			t.Fatalf("same-project unlinked session sess_a2 %s must be denied, got err=%v isError=%v content=%s", tc.tool, callErr, res.IsError, res.Content)
		}
	}

	// 分叉会话 sess_a_fork 经 artifact_session_links 合法拥有写权限。
	forkUpd, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_a_fork",
		ToolName:      ToolNameArtifactUpdate,
		ArgumentsJSON: fmt.Sprintf(`{"artifact_id":%q,"base_version":1,"edits":[{"path":"document.md","old_text":"v1","new_text":"v2"}]}`, art1ID),
	})
	if err != nil || forkUpd.IsError {
		t.Fatalf("forked session update should succeed: err=%v isError=%v content=%s", err, forkUpd.IsError, forkUpd.Content)
	}

	// 3. 已发送评论线程内包含其他会话尚未发送的跟进草稿（SentUnixMs == 0）时，handleCommentRead 必须剥离他会话未发条目。
	thResp, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:         art1ID,
		CreatorSessionId: "sess_a1",
		Body:             "Published root comment",
	})
	if err != nil {
		t.Fatalf("CreateCommentThread: %v", err)
	}
	tid := thResp.GetThread().GetThreadId()
	if _, err := svc.MarkCommentsSent(ctx, &corev1.MarkCommentsSentRequest{
		ThreadIds: []string{tid},
		SessionId: "sess_a1",
	}); err != nil {
		t.Fatalf("MarkCommentsSent: %v", err)
	}
	// sess_a2 在该已发送线程下追加一条尚未发送的跟进草稿（SentUnixMs == 0）。
	if _, err := svc.ReplyCommentThread(ctx, &corev1.ReplyCommentThreadRequest{
		ThreadId:        tid,
		AuthorKind:      corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER,
		AuthorSessionId: "sess_a2",
		Body:            "SECRET_UNSENT_FOLLOWUP_FROM_A2",
	}); err != nil {
		t.Fatalf("ReplyCommentThread unsent draft: %v", err)
	}

	for _, args := range []string{
		fmt.Sprintf(`{"artifact_id":%q}`, art1ID),
		fmt.Sprintf(`{"thread_id":%q}`, tid),
	} {
		readByA1, rErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     "sess_a1",
			ToolName:      ToolNameCommentRead,
			ArgumentsJSON: args,
		})
		if rErr != nil || readByA1.IsError {
			t.Fatalf("sess_a1 comment_read(%s) failed: err=%v content=%s", args, rErr, readByA1.Content)
		}
		if !strings.Contains(readByA1.Content, "Published root comment") || strings.Contains(readByA1.Content, "SECRET_UNSENT_FOLLOWUP_FROM_A2") {
			t.Fatalf("sess_a1 must not see sess_a2 unsent follow-up draft in %s: %s", args, readByA1.Content)
		}
	}

	// sess_a1 按 only_unsent=true 查询时，因他会话未发跟进草稿被剥离，不应把无本会话草稿的已发线程误列出来。
	onlyUnsentA1, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_a1",
		ToolName:      ToolNameCommentRead,
		ArgumentsJSON: fmt.Sprintf(`{"artifact_id":%q,"only_unsent":true}`, art1ID),
	})
	if err != nil || onlyUnsentA1.IsError || strings.Contains(onlyUnsentA1.Content, tid) {
		t.Fatalf("only_unsent for sess_a1 should not return thread with only sess_a2 unsent draft: %s", onlyUnsentA1.Content)
	}
}
