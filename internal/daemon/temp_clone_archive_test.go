package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 归档三路分流与 UnarchiveSession(reclone_temp_clones) 测试（design/0105 §2.6）
// ==============================

// TestArchiveTempClone_PreviewManualChoicesAndUnarchiveReclone 验证：
// 1. PreviewArchiveSession 三路分流：干净 temp_clone 返回 NOTICE/CLEANUP_IF_CLEAN，脏 temp_clone 返回 DANGER/KEEP_DIRECTORY 并抬升 HighestRisk；
// 2. 手动归档三选一：脏 temp_clone 选 CLEANUP_IF_CLEAN 返 ARCHIVE_TEMP_CLONE_DIRTY；选 KEEP_DIRECTORY 原位保目录；
//    选 FORCE_DISCARD_AND_CLEANUP 必须同时 confirm_discard_temp_clone=true 才清理并置 detached；
// 3. AI 归档请求强制丢弃被 ARCHIVE_AI_FORCE_FORBIDDEN 拦截；
// 4. UnarchiveSession(reclone_temp_clones=false) 保持 detached；reclone_temp_clones=true 按快照重新克隆。
func TestArchiveTempClone_PreviewManualChoicesAndUnarchiveReclone(t *testing.T) {
	ctx := t.Context()
	env := newTempCloneIntegrationEnv(t)

	sessResp, err := env.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "ArchiveTempCloneManual",
	})
	if err != nil {
		t.Fatal(err)
	}
	sessID := sessResp.GetSession().GetSessionId()
	projectID := sessResp.GetSession().GetProjectId()

	attachResp, err := env.projSrv.AttachTempCloneMount(ctx, &corev1.AttachTempCloneMountRequest{
		ProjectId: projectID,
		Spec: &corev1.TempCloneSpec{
			RemoteUrl:  env.remoteURL,
			MountAlias: "arch-repo",
			Depth:      1,
		},
	})
	if err != nil {
		t.Fatalf("AttachTempCloneMount: %v", err)
	}
	mountID := attachResp.GetMount().GetMountId()
	cloneDir := attachResp.GetMount().GetActiveTargetPath()

	// 1. 干净状态预检：NOTICE + CLEANUP_IF_CLEAN。
	cleanPreview, err := env.sessSrv.PreviewArchiveSession(ctx, &corev1.PreviewArchiveSessionRequest{SessionIds: []string{sessID}})
	if err != nil || len(cleanPreview.GetItems()) != 1 || len(cleanPreview.GetItems()[0].GetTempCloneMounts()) != 1 {
		t.Fatalf("clean PreviewArchiveSession = (%+v, %v)", cleanPreview, err)
	}
	tcPrev := cleanPreview.GetItems()[0].GetTempCloneMounts()[0]
	if tcPrev.GetHasUnsavedChanges() ||
		tcPrev.GetRiskLevel() != corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_NOTICE ||
		tcPrev.GetRecommendedAction() != corev1.ArchiveTempCloneAction_ARCHIVE_TEMP_CLONE_ACTION_CLEANUP_IF_CLEAN {
		t.Fatalf("unexpected clean preview: %+v", tcPrev)
	}

	// 2. 写脏后预检：DANGER + KEEP_DIRECTORY 且抬升 HighestRisk。
	if err := os.WriteFile(filepath.Join(cloneDir, "README.md"), []byte("dirty change\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	dirtyPreview, err := env.sessSrv.PreviewArchiveSession(ctx, &corev1.PreviewArchiveSessionRequest{SessionIds: []string{sessID}})
	if err != nil {
		t.Fatalf("dirty PreviewArchiveSession: %v", err)
	}
	item := dirtyPreview.GetItems()[0]
	if item.GetHighestRisk() != corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_DANGER ||
		item.GetTempCloneMounts()[0].GetRecommendedAction() != corev1.ArchiveTempCloneAction_ARCHIVE_TEMP_CLONE_ACTION_KEEP_DIRECTORY {
		t.Fatalf("unexpected dirty preview: %+v", item)
	}

	// 3. 手动归档：脏 temp_clone 走默认 CLEANUP_IF_CLEAN 应拒绝返回 ARCHIVE_TEMP_CLONE_DIRTY。
	_, err = env.sessSrv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: sessID})
	reason, _ := rpcerr.ExtractErrorReason(err)
	if status.Code(err) != codes.FailedPrecondition || reason != contracts.ReasonArchiveTempCloneDirty {
		t.Fatalf("dirty CLEANUP_IF_CLEAN got (%v, reason=%q), want %s", err, reason, contracts.ReasonArchiveTempCloneDirty)
	}

	// 4. 手动归档：FORCE_DISCARD_AND_CLEANUP 缺少 confirm_discard_temp_clone=true 仍拒绝。
	_, err = env.sessSrv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: sessID,
		MountTempCloneActions: map[string]corev1.ArchiveTempCloneAction{
			mountID: corev1.ArchiveTempCloneAction_ARCHIVE_TEMP_CLONE_ACTION_FORCE_DISCARD_AND_CLEANUP,
		},
	})
	reason, _ = rpcerr.ExtractErrorReason(err)
	if reason != contracts.ReasonArchiveTempCloneDirty {
		t.Fatalf("force without confirm got (%v, reason=%q), want %s", err, reason, contracts.ReasonArchiveTempCloneDirty)
	}

	// 5. AI 归档严禁强删 temp_clone（返回 ARCHIVE_AI_FORCE_FORBIDDEN）。
	_, aiErr := env.pool.ArchiveSession(withArchiveReason(ctx, "ai_requested"), &corev1.ArchiveSessionRequest{
		SessionId:               sessID,
		ConfirmDiscardTempClone: true,
		MountTempCloneActions: map[string]corev1.ArchiveTempCloneAction{
			mountID: corev1.ArchiveTempCloneAction_ARCHIVE_TEMP_CLONE_ACTION_FORCE_DISCARD_AND_CLEANUP,
		},
	})
	aiReason, _ := rpcerr.ExtractErrorReason(aiErr)
	if status.Code(aiErr) != codes.PermissionDenied || aiReason != contracts.ReasonArchiveAIForceForbidden {
		t.Fatalf("AI force temp_clone archive got (%v, reason=%q), want PermissionDenied/%s", aiErr, aiReason, contracts.ReasonArchiveAIForceForbidden)
	}

	// 6. 手动归档选 KEEP_DIRECTORY：归档成功且原目录完整保留，快照记录 DirectoryCleaned=false。
	keepResp, err := env.sessSrv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: sessID,
		MountTempCloneActions: map[string]corev1.ArchiveTempCloneAction{
			mountID: corev1.ArchiveTempCloneAction_ARCHIVE_TEMP_CLONE_ACTION_KEEP_DIRECTORY,
		},
	})
	if err != nil {
		t.Fatalf("ArchiveSession(KEEP_DIRECTORY): %v", err)
	}
	if len(keepResp.GetSnapshot().GetTempCloneMounts()) != 1 || keepResp.GetSnapshot().GetTempCloneMounts()[0].GetDirectoryCleaned() {
		t.Fatalf("expected DirectoryCleaned=false snapshot, got %+v", keepResp.GetSnapshot().GetTempCloneMounts())
	}
	if _, statErr := os.Stat(cloneDir); statErr != nil {
		t.Fatalf("expected temp_clone dir kept on disk: %v", statErr)
	}

	// 解档后改用 FORCE_DISCARD_AND_CLEANUP + confirm_discard_temp_clone=true 清理目录。
	if _, err := env.sessSrv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{SessionId: sessID}); err != nil {
		t.Fatalf("UnarchiveSession after KEEP_DIRECTORY: %v", err)
	}
	forceResp, err := env.sessSrv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId:               sessID,
		ConfirmDiscardTempClone: true,
		MountTempCloneActions: map[string]corev1.ArchiveTempCloneAction{
			mountID: corev1.ArchiveTempCloneAction_ARCHIVE_TEMP_CLONE_ACTION_FORCE_DISCARD_AND_CLEANUP,
		},
	})
	if err != nil {
		t.Fatalf("ArchiveSession(FORCE_DISCARD_AND_CLEANUP): %v", err)
	}
	if len(forceResp.GetSnapshot().GetTempCloneMounts()) != 1 || !forceResp.GetSnapshot().GetTempCloneMounts()[0].GetDirectoryCleaned() {
		t.Fatalf("expected DirectoryCleaned=true snapshot, got %+v", forceResp.GetSnapshot().GetTempCloneMounts())
	}
	if _, statErr := os.Lstat(cloneDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected temp_clone dir removed after FORCE_DISCARD_AND_CLEANUP, statErr=%v", statErr)
	}

	// 7. UnarchiveSession(reclone_temp_clones=false)：不重克，挂载保持 detached。
	if _, err := env.sessSrv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId:         sessID,
		RecloneTempClones: false,
	}); err != nil {
		t.Fatalf("UnarchiveSession(reclone=false): %v", err)
	}
	projNoReclone, err := env.pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(projNoReclone.Mounts) != 0 {
		t.Fatalf("expected 0 active mounts when reclone_temp_clones=false, got %d", len(projNoReclone.Mounts))
	}

	// 重新走干净清理并验证 UnarchiveSession(reclone_temp_clones=true) 按快照重克恢复。
	reAttached, err := env.projSrv.AttachTempCloneMount(ctx, &corev1.AttachTempCloneMountRequest{
		ProjectId: projectID,
		Spec: &corev1.TempCloneSpec{
			RemoteUrl:  env.remoteURL,
			MountAlias: "reclone-repo",
			Depth:      1,
		},
	})
	if err != nil {
		t.Fatalf("re-attach temp_clone: %v", err)
	}
	if _, err := env.sessSrv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: sessID,
	}); err != nil {
		t.Fatalf("ArchiveSession(clean CLEANUP_IF_CLEAN): %v", err)
	}
	if _, statErr := os.Lstat(reAttached.GetMount().GetActiveTargetPath()); !os.IsNotExist(statErr) {
		t.Fatalf("expected clean temp_clone cleaned on archive, statErr=%v", statErr)
	}

	if _, err := env.sessSrv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId:         sessID,
		RecloneTempClones: true,
	}); err != nil {
		t.Fatalf("UnarchiveSession(reclone=true): %v", err)
	}
	projRecloned, err := env.pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(projRecloned.Mounts) != 1 || !projRecloned.Mounts[0].IsTempClone() || projRecloned.Mounts[0].MountAlias != "reclone-repo" {
		t.Fatalf("expected recloned temp_clone mount, got %+v", projRecloned.Mounts)
	}
	if _, statErr := os.Stat(filepath.Join(projRecloned.Mounts[0].ActiveTargetPath, "README.md")); statErr != nil {
		t.Fatalf("expected recloned files present on disk: %v", statErr)
	}
}

// TestArchiveTempClone_AutoArchiveDowngradesDirtyToKeepDirectory 验证后台自动归档遇脏 temp_clone
// 自动降级为 KEEP_DIRECTORY，既顺利完成归档又绝不丢失用户未保存代码。
func TestArchiveTempClone_AutoArchiveDowngradesDirtyToKeepDirectory(t *testing.T) {
	ctx := t.Context()
	env := newTempCloneIntegrationEnv(t)

	sessResp, err := env.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "AutoArchiveDirtyTempClone",
	})
	if err != nil {
		t.Fatal(err)
	}
	sessID := sessResp.GetSession().GetSessionId()
	projectID := sessResp.GetSession().GetProjectId()

	attachResp, err := env.projSrv.AttachTempCloneMount(ctx, &corev1.AttachTempCloneMountRequest{
		ProjectId: projectID,
		Spec: &corev1.TempCloneSpec{
			RemoteUrl:  env.remoteURL,
			MountAlias: "auto-dirty",
			Depth:      1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cloneDir := attachResp.GetMount().GetActiveTargetPath()
	if err := os.WriteFile(filepath.Join(cloneDir, "unsaved.txt"), []byte("keep me\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 模拟后台定时自动归档上下文。
	resp, err := env.pool.ArchiveSession(withAutoArchive(ctx), &corev1.ArchiveSessionRequest{
		SessionId: sessID,
	})
	if err != nil {
		t.Fatalf("auto ArchiveSession with dirty temp_clone must downgrade safely, got err: %v", err)
	}
	if len(resp.GetSnapshot().GetTempCloneMounts()) != 1 || resp.GetSnapshot().GetTempCloneMounts()[0].GetDirectoryCleaned() {
		t.Fatalf("expected DirectoryCleaned=false after auto-archive safe downgrade, got %+v", resp.GetSnapshot().GetTempCloneMounts())
	}
	if data, rErr := os.ReadFile(filepath.Join(cloneDir, "unsaved.txt")); rErr != nil || string(data) != "keep me\n" {
		t.Fatalf("dirty temp_clone file lost after auto-archive: data=%q err=%v", string(data), rErr)
	}
}

type interceptArchiveStore struct {
	*storage.SQLiteStore
	failArchiveOnce   atomic.Bool
	failUnarchiveOnce atomic.Bool
	onArchive         func(snaps []*corev1.SessionArchiveSnapshot)
}

func (s *interceptArchiveStore) ArchiveSessions(ctx context.Context, snaps []*corev1.SessionArchiveSnapshot) error {
	if s.onArchive != nil {
		s.onArchive(snaps)
	}
	if s.failArchiveOnce.Swap(false) {
		return errors.New("injected ArchiveSessions failure")
	}
	return s.SQLiteStore.ArchiveSessions(ctx, snaps)
}

func (s *interceptArchiveStore) UnarchiveSession(ctx context.Context, sessionID string) error {
	if s.failUnarchiveOnce.Swap(false) {
		return errors.New("injected UnarchiveSession failure")
	}
	return s.SQLiteStore.UnarchiveSession(ctx, sessionID)
}

func newTempCloneEnvWithArchiveInterceptor(t *testing.T) (*tempCloneIntegrationEnv, *interceptArchiveStore) {
	t.Helper()
	root := t.TempDir()
	rawStore, err := storage.Open(filepath.Join(root, "it-intercept.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	wrapped := &interceptArchiveStore{SQLiteStore: rawStore}
	cfg := &archiveTestConfig{dir: root}
	ws := workspace.NewManager(workspace.WithDaemonDir(root))
	pm := project.NewManager(wrapped, cfg.Paths(), ws)
	bus := NewNoticeBus("epoch-tc-int", time.Hour)
	harnesses := &trackingBucketHarnessProvider{}

	env := &tempCloneIntegrationEnv{
		root:      root,
		userDir:   t.TempDir(),
		store:     rawStore,
		ws:        ws,
		pm:        pm,
		bus:       bus,
		harnesses: harnesses,
	}
	bus.SetPublishHook(func(frame *corev1.NoticeFrame) {
		env.mu.Lock()
		env.notices = append(env.notices, frame)
		env.mu.Unlock()
	})
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     wrapped,
		Config:    cfg,
		Projects:  pm,
		Workspace: ws,
		Harnesses: harnesses,
		NoticeBus: bus,
	})
	pm.SetMountHandleReleaseHook(pool.ReleaseProjectMountHandles)
	env.pool = pool
	env.projSrv = NewProjectServer(pm, bus, pool)
	env.sessSrv = NewSessionServer(pool)
	env.remoteURL, env.remoteSHA, env.remoteDir = startLocalGitHTTPRemote(t, filepath.Join(root, "git-http-bare"), "sample.git")
	t.Cleanup(func() {
		_ = pool.Close(context.Background())
		bus.Close()
		_ = rawStore.Close()
	})
	return env, wrapped
}

// TestArchiveTempClone_PostCommitCleanupAndNoPrematureDelete 验证 Q-03：
// ArchiveSessions 失败时绝不提前删除 temp_clone 目录；提交时先落盘 DirectoryCleaned=false，
// 提交成功后再执行物理清理并回写持久化快照 DirectoryCleaned=true。
func TestArchiveTempClone_PostCommitCleanupAndNoPrematureDelete(t *testing.T) {
	ctx := t.Context()
	env, interceptor := newTempCloneEnvWithArchiveInterceptor(t)

	sessResp, err := env.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "PostCommitTempClone",
	})
	if err != nil {
		t.Fatal(err)
	}
	sessID := sessResp.GetSession().GetSessionId()
	projectID := sessResp.GetSession().GetProjectId()

	attachResp, err := env.projSrv.AttachTempCloneMount(ctx, &corev1.AttachTempCloneMountRequest{
		ProjectId: projectID,
		Spec: &corev1.TempCloneSpec{
			RemoteUrl:  env.remoteURL,
			MountAlias: "post-commit-repo",
			Depth:      1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cloneDir := attachResp.GetMount().GetActiveTargetPath()

	// 1. 注入 ArchiveSessions 写库失败：temp_clone 目录与挂载必须完好无损。
	interceptor.failArchiveOnce.Store(true)
	if _, err := env.sessSrv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: sessID}); err == nil {
		t.Fatal("expected ArchiveSession to fail when store.ArchiveSessions fails")
	}
	if _, statErr := os.Stat(cloneDir); statErr != nil {
		t.Fatalf("temp_clone directory was prematurely deleted before archive commit: %v", statErr)
	}
	if proj, gErr := env.pm.GetProject(ctx, projectID); gErr != nil || len(proj.Mounts) != 1 {
		t.Fatalf("expected temp_clone mount preserved after failed archive commit, got (%+v, %v)", proj, gErr)
	}

	// 2. 正常归档：验证 ArchiveSessions 提交瞬间 DirectoryCleaned=false 且目录仍在盘上，返回后已清理并回写 true。
	var sawPreCommitFalse, sawDirPresentAtCommit bool
	interceptor.onArchive = func(snaps []*corev1.SessionArchiveSnapshot) {
		if len(snaps) > 0 && len(snaps[0].GetTempCloneMounts()) == 1 {
			sawPreCommitFalse = !snaps[0].GetTempCloneMounts()[0].GetDirectoryCleaned()
		}
		if _, sErr := os.Stat(cloneDir); sErr == nil {
			sawDirPresentAtCommit = true
		}
	}
	resp, err := env.sessSrv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: sessID})
	if err != nil {
		t.Fatalf("ArchiveSession: %v", err)
	}
	if !sawPreCommitFalse || !sawDirPresentAtCommit {
		t.Fatalf("expected DirectoryCleaned=false & dir present during ArchiveSessions commit, got preCommitFalse=%v dirPresent=%v",
			sawPreCommitFalse, sawDirPresentAtCommit)
	}
	if !resp.GetSnapshot().GetTempCloneMounts()[0].GetDirectoryCleaned() {
		t.Fatalf("expected response snapshot DirectoryCleaned=true after post-commit finalize, got %+v", resp.GetSnapshot().GetTempCloneMounts())
	}
	persisted, err := env.store.GetSessionArchiveSnapshot(ctx, sessID)
	if err != nil {
		t.Fatal(err)
	}
	if len(persisted.GetTempCloneMounts()) != 1 || !persisted.GetTempCloneMounts()[0].GetDirectoryCleaned() || persisted.GetTempCloneMounts()[0].GetCleanupError() != "" {
		t.Fatalf("expected persisted archive snapshot updated to DirectoryCleaned=true, got %+v", persisted.GetTempCloneMounts())
	}
	if _, statErr := os.Lstat(cloneDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected temp_clone dir cleaned on disk after commit, statErr=%v", statErr)
	}
}

// TestUnarchiveTempClone_RollbackIdempotentRetryAndSHAFallbackLabel 验证 Q-07 与 Q-13：
// 1. UnarchiveSession 写库失败时回滚新重克挂载与项目投影，且不提前广播 attach_temp_clone 拓扑通知；
// 2. 重试解档时若同别名同远端活跃 temp_clone 已存在则幂等复用，不重复克隆出 repo-2；
// 3. 原归档提交 SHA 不在远端而发生降级时，ContextDelta 写入清晰用户可读提示。
func TestUnarchiveTempClone_RollbackIdempotentRetryAndSHAFallbackLabel(t *testing.T) {
	ctx := t.Context()
	env, interceptor := newTempCloneEnvWithArchiveInterceptor(t)

	sessResp, err := env.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "UnarchiveRollbackAndFallback",
	})
	if err != nil {
		t.Fatal(err)
	}
	sessID := sessResp.GetSession().GetSessionId()
	projectID := sessResp.GetSession().GetProjectId()

	if _, err := env.projSrv.AttachTempCloneMount(ctx, &corev1.AttachTempCloneMountRequest{
		ProjectId: projectID,
		Spec: &corev1.TempCloneSpec{
			RemoteUrl:  env.remoteURL,
			MountAlias: "reclone-idem",
			Depth:      1,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.sessSrv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: sessID}); err != nil {
		t.Fatal(err)
	}

	// 清空历史通知便于精准断言提交前不提前广播。
	env.mu.Lock()
	env.notices = nil
	env.mu.Unlock()

	// 1. 注入 store.UnarchiveSession 失败：必须回滚新重克的 temp_clone 且不广播 attach_temp_clone。
	interceptor.failUnarchiveOnce.Store(true)
	if _, err := env.sessSrv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId:         sessID,
		RecloneTempClones: true,
	}); err == nil {
		t.Fatal("expected UnarchiveSession to fail when store.UnarchiveSession fails")
	}
	projAfterFail, err := env.pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(projAfterFail.Mounts) != 0 {
		t.Fatalf("expected newly recloned temp_clone rolled back on UnarchiveSession failure, got %+v", projAfterFail.Mounts)
	}
	if projAfterFail.Project.ArchivedUnixMs == 0 {
		t.Fatal("expected project projection rolled back to archived state")
	}
	env.mu.Lock()
	for _, f := range env.notices {
		if n := f.GetProjectTopologyChanged(); n != nil && n.GetAction() == contracts.MountRevisionActionAttachTempClone {
			env.mu.Unlock()
			t.Fatalf("must not broadcast attach_temp_clone before UnarchiveSession commits: %+v", n)
		}
	}
	env.mu.Unlock()

	// 2. 预置同别名同远端活跃 temp_clone 后再次 UnarchiveSession：必须幂等复用而不生成 reclone-idem-2。
	if err := env.pm.RestoreProjectProjection(ctx, projectID, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := env.projSrv.AttachTempCloneMount(ctx, &corev1.AttachTempCloneMountRequest{
		ProjectId: projectID,
		Spec: &corev1.TempCloneSpec{
			RemoteUrl:  env.remoteURL,
			MountAlias: "reclone-idem",
			Depth:      1,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.sessSrv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId:         sessID,
		RecloneTempClones: true,
	}); err != nil {
		t.Fatalf("idempotent UnarchiveSession failed: %v", err)
	}
	projIdem, err := env.pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(projIdem.Mounts) != 1 || projIdem.Mounts[0].MountAlias != "reclone-idem" {
		t.Fatalf("expected idempotent reuse with single mount reclone-idem (no -2), got %+v", projIdem.Mounts)
	}

	// 3. Q-13：模拟归档时记录的 HeadCommitSha 已不在远端，验证降级重克写入清晰可读的 ContextDelta 说明。
	if _, err := env.sessSrv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: sessID}); err != nil {
		t.Fatal(err)
	}
	snap, err := env.store.GetSessionArchiveSnapshot(ctx, sessID)
	if err != nil || len(snap.GetTempCloneMounts()) != 1 {
		t.Fatalf("GetSessionArchiveSnapshot = (%+v, %v)", snap, err)
	}
	snap.TempCloneMounts[0].HeadCommitSha = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"
	if err := env.store.UpdateSessionArchiveSnapshot(ctx, snap); err != nil {
		t.Fatalf("UpdateSessionArchiveSnapshot: %v", err)
	}
	if _, err := env.sessSrv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId:         sessID,
		RecloneTempClones: true,
	}); err != nil {
		t.Fatalf("UnarchiveSession with SHA fallback: %v", err)
	}
	deltas, err := env.store.ListPendingContextDeltas(ctx, sessID)
	if err != nil {
		t.Fatalf("ListPendingContextDeltas: %v", err)
	}
	wantSubstr := "「reclone-idem」归档时的原提交已不在远端，已恢复至最新可用版本"
	foundFallbackDelta := false
	for _, d := range deltas {
		if d != nil && strings.Contains(d.DisplayLabel, wantSubstr) {
			foundFallbackDelta = true
			break
		}
	}
	if !foundFallbackDelta {
		t.Fatalf("expected ContextDelta containing %q, got %+v", wantSubstr, deltas)
	}
}
