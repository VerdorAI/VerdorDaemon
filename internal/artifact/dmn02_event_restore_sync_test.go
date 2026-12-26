package artifact_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestDMN02_SessionEventFilterOnEmptyThreadDeleteMultiSessionLinksAndRestoreSync(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	wsDir := filepath.Join(base, "ws")
	if err := os.MkdirAll(filepath.Join(wsDir, "docs"), 0o700); err != nil {
		t.Fatalf("mkdir ws/docs: %v", err)
	}

	store, err := storage.Open(filepath.Join(base, "dmn02.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	for _, sid := range []string{"sess_creator", "sess_fork", "sess_updater", "sess_unrelated"} {
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:     sid,
			ProjectID:     "proj_1",
			WorkspaceRoot: wsDir,
			EffectiveCWD:  wsDir,
			Title:         sid,
		}); err != nil {
			t.Fatalf("CreateSession(%s): %v", sid, err)
		}
	}

	var syncedPath string
	var syncedContent string
	svc, err := artifact.NewService(artifact.Config{
		DaemonID:     "daemon-dmn02",
		ArtifactRepo: store,
		CommentRepo:  store,
		ArtifactsDir: filepath.Join(base, "cas"),
		WorkspaceSyncer: func(_ context.Context, _, _, mountID, relPath, _ string, content []byte) (string, error) {
			syncedPath = mountID + ":" + relPath
			syncedContent = string(content)
			full := filepath.Join(wsDir, filepath.FromSlash(relPath))
			if err := os.WriteFile(full, content, 0o600); err != nil {
				return "", err
			}
			return "sha-ok", nil
		},
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}

	// 分别以单 session_id 订阅事件流。
	creatorCh, unsubCreator := svc.SubscribeArtifactEvents(&corev1.WatchArtifactEventsRequest{SessionId: "sess_creator"})
	defer unsubCreator()
	forkCh, unsubFork := svc.SubscribeArtifactEvents(&corev1.WatchArtifactEventsRequest{SessionId: "sess_fork"})
	defer unsubFork()
	unrelatedCh, unsubUnrelated := svc.SubscribeArtifactEvents(&corev1.WatchArtifactEventsRequest{SessionId: "sess_unrelated"})
	defer unsubUnrelated()

	// 1. 创建绑定了工作区 docs/plan.md 的 document 产物（v1），并拷贝关联至分叉会话 sess_fork。
	created, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId:          "proj_1",
		SessionId:          "sess_creator",
		Title:              "Linked Plan",
		TypeName:           artifact.TypeDocument,
		LinkedMountId:      "mnt_main",
		LinkedRelativePath: "docs/plan.md",
		Files:              []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Plan v1\n")}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact: %v", err)
	}
	artID := created.GetArtifact().GetArtifactId()
	if err := store.CopySessionArtifactLinks(ctx, "sess_creator", "sess_fork", time.Now().UnixMilli()); err != nil {
		t.Fatalf("CopySessionArtifactLinks: %v", err)
	}

	// 清空创建事件。
	drainArtifactEvents(creatorCh)
	drainArtifactEvents(forkCh)

	// 2. 由 sess_updater 推进至 v2：此时 LatestSessionId 变为 sess_updater，
	// 但按 sess_creator（CreatorSessionId）与 sess_fork（artifact_session_links）订阅的事件流均不得丢事件！
	if _, err := svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:  artID,
		BaseVersion: 1,
		SessionId:   "sess_updater",
		Files:       []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Plan v2\n")}},
	}); err != nil {
		t.Fatalf("UpdateArtifact v2: %v", err)
	}
	if !hasVersionAction(drainArtifactEvents(creatorCh), artID, "updated") {
		t.Fatal("creator session subscription missed updated VersionChanged event when updated by another session")
	}
	if !hasVersionAction(drainArtifactEvents(forkCh), artID, "updated") {
		t.Fatal("linked fork session subscription missed updated VersionChanged event")
	}
	if len(drainArtifactEvents(unrelatedCh)) != 0 {
		t.Fatal("unrelated session should not receive artifact events")
	}

	// 3. RestoreArtifactVersion 恢复至 v1：必须同步调用 WorkspaceSyncer 将磁盘 docs/plan.md 回写回 "# Plan v1\n"！
	if _, err := svc.RestoreArtifactVersion(ctx, &corev1.RestoreArtifactVersionRequest{
		ArtifactId:    artID,
		TargetVersion: 1,
		BaseVersion:   2,
		SessionId:     "sess_creator",
	}); err != nil {
		t.Fatalf("RestoreArtifactVersion: %v", err)
	}
	if syncedPath != "mnt_main:docs/plan.md" || syncedContent != "# Plan v1\n" {
		t.Fatalf("expected RestoreArtifactVersion to sync v1 back to workspace, got path=%q content=%q", syncedPath, syncedContent)
	}
	diskBytes, err := os.ReadFile(filepath.Join(wsDir, "docs", "plan.md"))
	if err != nil || string(diskBytes) != "# Plan v1\n" {
		t.Fatalf("expected disk docs/plan.md restored to '# Plan v1\\n', got %q err=%v", string(diskBytes), err)
	}
	drainArtifactEvents(creatorCh)

	// 4. 工作区文件评论草稿被 DeleteUnsentComment 删空级联移除线程时，按 CreatorSessionId 订阅的客户端必须收到删除事件！
	wsDraft, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE,
		TargetId:         "repo:repo_main:README.md",
		CreatorSessionId: "sess_creator",
		Body:             "Temporary unsent draft",
	})
	if err != nil {
		t.Fatalf("CreateCommentThread ws draft: %v", err)
	}
	drainArtifactEvents(creatorCh)
	cid := wsDraft.GetThread().GetEntries()[0].GetCommentId()
	tid := wsDraft.GetThread().GetThreadId()

	delResp, err := svc.DeleteUnsentComment(ctx, &corev1.DeleteUnsentCommentRequest{CommentId: cid})
	if err != nil || !delResp.GetDeleted() || !delResp.GetThreadDeleted() {
		t.Fatalf("DeleteUnsentComment failed: resp=%+v err=%v", delResp, err)
	}
	evts := drainArtifactEvents(creatorCh)
	var sawThreadDeleted bool
	for _, ev := range evts {
		if cc := ev.GetCommentChanged(); cc != nil && cc.GetAction() == "deleted" && cc.GetDeletedThreadId() == tid {
			sawThreadDeleted = true
		}
	}
	if !sawThreadDeleted {
		t.Fatalf("session-filtered WatchArtifactEvents missed empty-thread deletion event for %s, got %+v", tid, evts)
	}
}

func drainArtifactEvents(ch <-chan *corev1.WatchArtifactEventsResponse) []*corev1.WatchArtifactEventsResponse {
	var out []*corev1.WatchArtifactEventsResponse
	for {
		select {
		case ev := <-ch:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func hasVersionAction(evts []*corev1.WatchArtifactEventsResponse, artID, action string) bool {
	for _, ev := range evts {
		if vc := ev.GetVersionChanged(); vc != nil && vc.GetArtifact().GetArtifactId() == artID && vc.GetAction() == action {
			return true
		}
	}
	return false
}
