//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func readSnapshotDisplayName(t *testing.T, projectionDir string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(projectionDir, ".verdor-project.json"))
	if err != nil {
		t.Fatalf("read .verdor-project.json: %v", err)
	}
	var doc struct {
		DisplayName string `json:"display_name"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal .verdor-project.json: %v", err)
	}
	return doc.DisplayName
}

func waitForProjectRenamedNotice(t *testing.T, ch <-chan *corev1.NoticeFrame, wantProjectID string) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case frame := <-ch:
			if frame == nil {
				continue
			}
			topo := frame.GetProjectTopologyChanged()
			if topo != nil && topo.GetProjectId() == wantProjectID && topo.GetAction() == "renamed" {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for projectTopologyChanged(renamed) for project %q", wantProjectID)
		}
	}
}

func TestSessionTitleSyncsOwnedVirtualProjectAcrossAllRenamePaths(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	verdorRoot := filepath.Join(tmpDir, "verdor-home")
	daemonDir := filepath.Join(verdorRoot, "daemon")
	projectsDir := filepath.Join(daemonDir, "p")
	if err := os.MkdirAll(daemonDir, 0o700); err != nil {
		t.Fatal(err)
	}

	store, err := storage.Open(filepath.Join(daemonDir, "database.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	pm := project.NewManager(store, contracts.Paths{
		RootDir:     verdorRoot,
		DaemonDir:   daemonDir,
		ProjectsDir: projectsDir,
	}, nil)
	noticeBus := NewNoticeBus("epoch-title-sync", 30*time.Second)

	var lastHarness *mockHarnessSession
	harnesses := &mockHarnessProvider{
		factory: func(_ contracts.OpenSessionOptions) *mockHarnessSession {
			lastHarness = newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{
				SupportsStreaming: true,
			})
			return lastHarness
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Projects:  pm,
		Harnesses: harnesses,
		NoticeBus: noticeBus,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	noticeCh := make(chan *corev1.NoticeFrame, 64)
	noticeBus.SetPublishHook(func(frame *corev1.NoticeFrame) {
		select {
		case noticeCh <- frame:
		default:
		}
	})

	srv := NewSessionServer(pool)
	createResp, err := srv.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:          "拉取一下全部的最新代码",
		TitleIsPreview: true,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := createResp.GetSession().GetSessionId()
	projectID := createResp.GetSession().GetProjectId()
	if projectID == "" {
		t.Fatalf("expected non-empty project_id for created session")
	}

	projBefore, err := pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatalf("GetProject before: %v", err)
	}
	projDir := projBefore.Project.ProjectionDir
	if projBefore.Project.DisplayName != "拉取一下全部的最新代码" {
		t.Fatalf("initial project display_name = %q", projBefore.Project.DisplayName)
	}

	// 1. 外部引擎（Harness）自动推送标题 -> 独占虚拟项目 DB 与 .verdor-project.json 同步更新并广播 renamed。
	if lastHarness == nil {
		t.Fatalf("expected active mock harness")
	}
	lastHarness.events <- contracts.CanonicalEvent{
		Kind:         contracts.CanonicalEventSessionInfoUpdated,
		SessionTitle: "外部引擎自动标题",
	}
	waitForProjectRenamedNotice(t, noticeCh, projectID)
	projAfterHarness, err := pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatalf("GetProject after harness title: %v", err)
	}
	if projAfterHarness.Project.DisplayName != "外部引擎自动标题" {
		t.Fatalf("after harness rename display_name = %q, want %q", projAfterHarness.Project.DisplayName, "外部引擎自动标题")
	}
	if gotSnap := readSnapshotDisplayName(t, projDir); gotSnap != "外部引擎自动标题" {
		t.Fatalf("snapshot display_name = %q, want %q", gotSnap, "外部引擎自动标题")
	}

	// 2. Bamboo 平台内置 AI 自动精炼标题 -> 覆盖外部引擎标题并同步更新虚拟项目与快照。
	pool.applyAutoSessionTitle(ctx, sessionID, "拉取全部最新代码", "")
	waitForProjectRenamedNotice(t, noticeCh, projectID)
	projAfterAI, err := pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatalf("GetProject after AI title: %v", err)
	}
	if projAfterAI.Project.DisplayName != "拉取全部最新代码" {
		t.Fatalf("after AI rename display_name = %q, want %q", projAfterAI.Project.DisplayName, "拉取全部最新代码")
	}
	if gotSnap := readSnapshotDisplayName(t, projDir); gotSnap != "拉取全部最新代码" {
		t.Fatalf("snapshot display_name = %q, want %q", gotSnap, "拉取全部最新代码")
	}

	// 3. 用户手工修改标题（UpdateSessionMetadata）-> 同步更新虚拟项目、快照并广播 renamed。
	manualTitle := "用户手工命名标题"
	if _, err := pool.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId: sessionID,
		Title:     &manualTitle,
	}); err != nil {
		t.Fatalf("UpdateSessionMetadata(title): %v", err)
	}
	waitForProjectRenamedNotice(t, noticeCh, projectID)
	projAfterUser, err := pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatalf("GetProject after user title: %v", err)
	}
	if projAfterUser.Project.DisplayName != manualTitle {
		t.Fatalf("after user rename display_name = %q, want %q", projAfterUser.Project.DisplayName, manualTitle)
	}
	if gotSnap := readSnapshotDisplayName(t, projDir); gotSnap != manualTitle {
		t.Fatalf("snapshot display_name = %q, want %q", gotSnap, manualTitle)
	}

	// 4. 多会话共享同一虚拟项目（如 Fork 分支）时，单会话改名绝不覆写共享虚拟项目原名。
	nowMs := time.Now().UnixMilli()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:           "sess_fork_peer",
		ProjectID:           projectID,
		ForkedFromSessionID: sessionID,
		Title:               "分叉对话",
		EffectiveCWD:        projDir,
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs:       nowMs,
		UpdatedUnixMs:       nowMs,
	}); err != nil {
		t.Fatalf("CreateSession(fork peer): %v", err)
	}
	forkNewTitle := "分叉独自改名"
	if _, err := pool.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId: "sess_fork_peer",
		Title:     &forkNewTitle,
	}); err != nil {
		t.Fatalf("UpdateSessionMetadata(fork peer): %v", err)
	}
	projAfterForkRename, err := pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatalf("GetProject after fork rename: %v", err)
	}
	if projAfterForkRename.Project.DisplayName != manualTitle {
		t.Fatalf("shared project display_name was overwritten to %q, want %q", projAfterForkRename.Project.DisplayName, manualTitle)
	}
	if gotSnap := readSnapshotDisplayName(t, projDir); gotSnap != manualTitle {
		t.Fatalf("shared snapshot display_name was overwritten to %q, want %q", gotSnap, manualTitle)
	}
}
