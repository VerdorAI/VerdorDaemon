package app

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// pluginHostAdapter Git 历史投影与 Git HEAD/分支防抖事件桥接测试
// ==============================

type stubGitProjectManager struct {
	contracts.ProjectManager
	projectID string
	mount     *contracts.ProjectMountRecord
}

func (s *stubGitProjectManager) GetProject(_ context.Context, projectID string) (*contracts.ProjectDetails, error) {
	if projectID != s.projectID {
		return nil, contracts.ErrNotFound
	}
	return &contracts.ProjectDetails{
		Project: &contracts.ProjectRecord{ProjectID: s.projectID, DisplayName: "Demo"},
		Mounts:  []*contracts.ProjectMountRecord{s.mount},
	}, nil
}

func (s *stubGitProjectManager) ResolveAuthorizedMountPath(_ context.Context, rawPath string) (string, *contracts.ProjectMountRecord, string, error) {
	if filepath.Clean(rawPath) == filepath.Clean(s.mount.ActiveTargetPath) {
		return s.projectID, s.mount, "", nil
	}
	return "", nil, "", contracts.ErrPermissionDenied
}

func runAppTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Verdor Tester",
		"GIT_AUTHOR_EMAIL=secret-email@verdor.local",
		"GIT_COMMITTER_NAME=Verdor Tester",
		"GIT_COMMITTER_EMAIL=secret-email@verdor.local",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestPluginHostAdapterGitHistoryRedactionAndHeadDebounceEvents(t *testing.T) {
	ctx := context.Background()
	repoDir := t.TempDir()
	if resolved, err := filepath.EvalSymlinks(repoDir); err == nil {
		repoDir = resolved
	}
	runAppTestGit(t, repoDir, "init", "-b", "main")
	runAppTestGit(t, repoDir, "config", "commit.gpgsign", "false")

	if err := os.WriteFile(filepath.Join(repoDir, "hello.go"), []byte("package hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runAppTestGit(t, repoDir, "add", "hello.go")
	runAppTestGit(t, repoDir, "commit", "-m", "feat: initial hello")

	runAppTestGit(t, repoDir, "checkout", "-b", "feat/plugin-git")
	if err := os.WriteFile(filepath.Join(repoDir, "hello.go"), []byte("package hello\n\nfunc V2() {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runAppTestGit(t, repoDir, "add", "hello.go")
	headSHA := runAppTestGit(t, repoDir, "commit", "-m", "feat: v2 function")
	headSHA = runAppTestGit(t, repoDir, "rev-parse", "HEAD")
	_ = headSHA

	wsMgr := workspace.NewManager()
	defer wsMgr.Close()

	projMgr := &stubGitProjectManager{
		projectID: "proj-1",
		mount: &contracts.ProjectMountRecord{
			MountID:          "m-1",
			ProjectID:        "proj-1",
			MountAlias:       "verdor-repo",
			ActiveTargetPath: repoDir,
			Status:           "active",
		},
	}
	adapter := &pluginHostAdapter{
		runtime:    &Runtime{deps: RuntimeDeps{Workspace: wsMgr}},
		projectMgr: projMgr,
	}

	// 1. 验证 ListGitCommits / GetGitCommitDetail("HEAD") / GetGitCommitFileDiff("") / CompareGitRefs 投影且绝不泄露物理路径或邮箱。
	listResp, err := adapter.ListGitCommits(ctx, "proj-1", "m-1", "", "", "", 10)
	if err != nil || len(listResp.GetCommits()) != 2 {
		t.Fatalf("adapter.ListGitCommits failed: %+v err=%v", listResp, err)
	}
	if strings.Contains(listResp.String(), repoDir) || strings.Contains(listResp.String(), "secret-email@verdor.local") {
		t.Fatalf("physical path or author email leaked in ListGitCommits: %s", listResp.String())
	}

	detailResp, err := adapter.GetGitCommitDetail(ctx, "proj-1", "m-1", "HEAD")
	if err != nil || detailResp.GetCommit().GetChangedFilesCount() != 1 || detailResp.GetFiles()[0].GetRelativePath() != "hello.go" {
		t.Fatalf("adapter.GetGitCommitDetail(HEAD) failed: %+v err=%v", detailResp, err)
	}
	diffResp, err := adapter.GetGitCommitFileDiff(ctx, "proj-1", "m-1", "", "hello.go", 3, 65536)
	if err != nil || !strings.Contains(diffResp.GetUnifiedDiff(), "+func V2() {}") {
		t.Fatalf("adapter.GetGitCommitFileDiff('') failed: %+v err=%v", diffResp, err)
	}
	cmpResp, err := adapter.CompareGitRefs(ctx, "proj-1", "m-1", "main", "HEAD", 20)
	if err != nil || cmpResp.GetAheadCount() != 1 || len(cmpResp.GetFiles()) != 1 {
		t.Fatalf("adapter.CompareGitRefs failed: %+v err=%v", cmpResp, err)
	}

	// 2. 验证 pluginGitEventDebouncer 对高频 Git 变更通知合并防抖，并在切分支/新提交后投递脱敏 git_head_changed / git_branch_changed。
	var mu sync.Mutex
	var events []*pluginv1.PluginEventEnvelope
	router := plugin.NewPluginEventRouter(func(_ context.Context, _ *plugin.PluginSessionAuth, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error) {
		mu.Lock()
		events = append(events, req.GetEvents()...)
		mu.Unlock()
		return &pluginv1.OnEventResponse{Ok: true}, nil
	})
	defer func() { _ = router.Close() }()

	subAuth := &plugin.PluginSessionAuth{
		PluginID:           "git-watcher-probe",
		Manifest:           &plugin.Manifest{SchemaVersion: 1, ID: "git-watcher-probe", Abilities: plugin.AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostEvents}}, Permissions: []string{"events:workspace"}},
		GrantedPermissions: []string{"events:workspace"},
		Scope:              plugin.InvocationScope{ProjectID: "proj-1", AllowedMountIDs: []string{"m-1"}},
	}
	if _, err := router.UpdateSubscription(ctx, subAuth, &pluginv1.UpdateEventSubscriptionRequest{Domains: []string{"events:workspace"}}); err != nil {
		t.Fatalf("UpdateSubscription: %v", err)
	}

	debouncer := newPluginGitEventDebouncer(router, projMgr, wsMgr)
	defer debouncer.Close()

	// 连续快速发送 5 条通知应被防抖合并为 1 次 git_head_changed 基线投递。
	gitFrame := &corev1.NoticeFrame{
		Payload: &corev1.NoticeFrame_WorkspaceFsChanged{
			WorkspaceFsChanged: &corev1.WorkspaceFsChangedNotice{WorkspaceRoot: repoDir, GitChanged: true},
		},
	}
	for range 5 {
		debouncer.ObserveNoticeFrame(gitFrame)
	}
	waitForEvent := func(wantType string) *pluginv1.PluginEventEnvelope {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			for _, ev := range events {
				if ev.GetEventType() == wantType {
					mu.Unlock()
					return ev
				}
			}
			mu.Unlock()
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for event %q", wantType)
		return nil
	}
	headEv := waitForEvent("git_head_changed")
	if headEv.GetProjectId() != "proj-1" || headEv.GetMountId() != "m-1" || strings.Contains(headEv.GetPayloadJson(), repoDir) {
		t.Fatalf("unexpected git_head_changed event (or leaked path): %+v", headEv)
	}

	// 切换分支回 main 后触发通知，应产生 git_branch_changed 事件。
	runAppTestGit(t, repoDir, "checkout", "main")
	debouncer.ObserveNoticeFrame(gitFrame)
	branchEv := waitForEvent("git_branch_changed")
	if !strings.Contains(branchEv.GetPayloadJson(), `"branch":"main"`) || strings.Contains(branchEv.GetPayloadJson(), repoDir) {
		t.Fatalf("unexpected git_branch_changed payload: %s", branchEv.GetPayloadJson())
	}
}
