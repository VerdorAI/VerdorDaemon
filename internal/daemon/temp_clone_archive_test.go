package daemon

import (
	"os"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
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
