package daemon

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 5 个新 ProjectService RPC、Promote 差异迁移与编辑路径校准
// ==============================

// TestTempCloneRPCs_PromoteEditDiffAndPathCalibration 端到端验证：
// 1. AttachTempCloneMount / InspectTempCloneMount / PromoteTempCloneMount / UpdateProjectMountOptions / DiscoverProjectWorktrees；
// 2. session_edit_diff_paths 针对 temp_clone 不双叠 <mount_alias>；
// 3. PromoteTempCloneMount 触发 editDiff.MigrateSessionRepoRoot 保留转正前差异（不因换链 EvalSymlinks 短路）；
// 4. 转正后同一会话继续留守隔离桶（HasTempCloneMount=true），而新会话挂载已转正项目库条目走公共池（HasTempCloneMount=false）。
func TestTempCloneRPCs_PromoteEditDiffAndPathCalibration(t *testing.T) {
	ctx := t.Context()
	env := newTempCloneIntegrationEnv(t)

	// 1. 创建空白会话并获取其虚拟项目，调用 AttachTempCloneMount RPC。
	sessResp, err := env.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "TempCloneRPCs",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessID := sessResp.GetSession().GetSessionId()
	projectID := sessResp.GetSession().GetProjectId()

	attachResp, err := env.projSrv.AttachTempCloneMount(ctx, &corev1.AttachTempCloneMountRequest{
		ProjectId:         projectID,
		ClientOperationId: "op-attach-1",
		Spec: &corev1.TempCloneSpec{
			RemoteUrl:  env.remoteURL,
			MountAlias: "upstream",
			Depth:      1,
		},
	})
	if err != nil {
		t.Fatalf("AttachTempCloneMount: %v", err)
	}
	if !attachResp.GetInsecureTransport() || attachResp.GetHeadCommitSha() != env.remoteSHA || attachResp.GetMount().GetMountKind() != contracts.MountKindTempClone {
		t.Fatalf("unexpected AttachTempCloneMountResponse: %+v", attachResp)
	}
	mountID := attachResp.GetMount().GetMountId()
	cloneDir := attachResp.GetMount().GetActiveTargetPath()

	// 校验实时进度通知与拓扑通知已广播。
	env.mu.Lock()
	var sawProgress, sawAttachTopo bool
	for _, f := range env.notices {
		if n := f.GetTempCloneProgress(); n != nil && n.GetClientOperationId() == "op-attach-1" {
			sawProgress = true
		}
		if n := f.GetProjectTopologyChanged(); n != nil &&
			n.GetAction() == contracts.MountRevisionActionAttachTempClone &&
			n.GetMountKind() == contracts.MountKindTempClone {
			sawAttachTopo = true
		}
	}
	env.mu.Unlock()
	if !sawProgress || !sawAttachTopo {
		t.Fatalf("missing notices: sawProgress=%v sawAttachTopo=%v", sawProgress, sawAttachTopo)
	}

	// 2. 写入本地未提交修改，验证 InspectTempCloneMount 与 session_edit_diff_paths 路径不双叠。
	if err := os.WriteFile(filepath.Join(cloneDir, "README.md"), []byte("v1-edited\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	inspResp, err := env.projSrv.InspectTempCloneMount(ctx, &corev1.InspectTempCloneMountRequest{
		ProjectId: projectID,
		MountId:   mountID,
	})
	if err != nil {
		t.Fatalf("InspectTempCloneMount: %v", err)
	}
	if !inspResp.GetHasUnsavedChanges() || inspResp.GetDirtyFileCount() == 0 {
		t.Fatalf("expected dirty inspect result, got %+v", inspResp)
	}

	// 验证 resolveVirtualProjectEditTarget 对 temp_clone 返回单层 RepoRoot + 仓内相对路径 "README.md"（绝不双叠 "upstream/README.md"）。
	projBefore, err := env.pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatal(err)
	}
	target, ok := resolveVirtualProjectEditTarget(ctx, env.pm, projectID, projBefore.Project.ProjectionDir, filepath.Join(cloneDir, "README.md"))
	if !ok {
		t.Fatal("resolveVirtualProjectEditTarget returned ok=false for temp_clone file")
	}
	if target.RelPath != "README.md" || !sameCleanPath(target.RepoRoot, cloneDir) {
		t.Fatalf("temp_clone edit target double-nested or wrong: repoRoot=%q relPath=%q (want %q / README.md)", target.RepoRoot, target.RelPath, cloneDir)
	}

	// 写入一条模拟会话编辑差异记录，验证转正换链后 MigrateSessionRepoRoot 保留差异记录且迁移到新物理路径。
	oldKey := normalizeRepoKeyFast(cloneDir)
	if err := env.store.UpsertSessionEditedFiles(ctx, []contracts.SessionEditedFileUpsert{{
		SessionID:         sessID,
		RepoRoot:          oldKey,
		RelPath:           "README.md",
		MountKey:          mountID,
		BaseSource:        contracts.SessionEditedBaseSourcePreTurn,
		BaseHeadSHA:       env.remoteSHA,
		BaseBlobSHA:       "blob-1",
		LastEditedBlobSHA: "blob-2",
		LastTurnID:        "turn-1",
		EditedUnixMs:      time.Now().UnixMilli(),
	}}); err != nil {
		t.Fatalf("UpsertSessionEditedFiles: %v", err)
	}

	// 3. 调用 PromoteTempCloneMount 转正入项目库（目标父目录位于 DaemonDir 外且已存在）。
	promoteParent := filepath.Join(env.userDir, "promoted")
	if err := os.MkdirAll(promoteParent, 0o755); err != nil {
		t.Fatal(err)
	}
	promoteDest := filepath.Join(promoteParent, "upstream-repo")
	promoResp, err := env.projSrv.PromoteTempCloneMount(ctx, &corev1.PromoteTempCloneMountRequest{
		ProjectId:      projectID,
		MountId:        mountID,
		TargetRootPath: promoteDest,
		DisplayName:    "UpstreamPromoted",
	})
	if err != nil {
		t.Fatalf("PromoteTempCloneMount: %v", err)
	}
	if promoResp.GetMount().GetMountKind() != contracts.MountKindRepoLink || promoResp.GetRepo().GetRepoId() == "" {
		t.Fatalf("unexpected promote response: %+v", promoResp)
	}

	// 验证差异记录已无损迁移到新物理路径（尽管旧路径现在已是软链指向 promoteDest）。
	rows, err := env.store.ListActiveEditedFilesBySession(ctx, sessID)
	if err != nil {
		t.Fatal(err)
	}
	wantNewKey := normalizeRepoKeyFast(promoResp.GetRepo().GetOriginRootPath())
	if len(rows) != 1 || rows[0].RepoRoot != wantNewKey || rows[0].RelPath != "README.md" {
		t.Fatalf("expected migrated edit diff at %q, got %+v", wantNewKey, rows)
	}

	// 4. 验证原项目（含 promote_temp_clone 历史）HasTempCloneMount 仍为 true；新会话挂载该已转正项目库条目 HasTempCloneMount 为 false。
	if !env.pool.projectHasTempCloneMountOrHistory(ctx, projectID, nil) {
		t.Fatal("expected original project with promote_temp_clone history to stay in isolated bucket")
	}
	freshSess, err := env.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		RepoIds:     []string{promoResp.GetRepo().GetRepoId()},
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "FreshAfterPromote",
	})
	if err != nil {
		t.Fatalf("CreateSession fresh after promote: %v", err)
	}
	if env.pool.projectHasTempCloneMountOrHistory(ctx, freshSess.GetSession().GetProjectId(), nil) {
		t.Fatal("expected new project mounting promoted repo to NOT be flagged HasTempCloneMount")
	}

	// 5. 验证 UpdateProjectMountOptions 与 DiscoverProjectWorktrees RPC。
	optResp, err := env.projSrv.UpdateProjectMountOptions(ctx, &corev1.UpdateProjectMountOptionsRequest{
		ProjectId:              projectID,
		MountId:                mountID,
		AutoAttachNewWorktrees: true,
	})
	if err != nil || !optResp.GetMount().GetAutoAttachNewWorktrees() {
		t.Fatalf("UpdateProjectMountOptions = (%+v, %v)", optResp, err)
	}
	extWT := filepath.Join(env.userDir, "wt-discover", "feat-disc")
	runBridgeTestGit(t, promoResp.GetRepo().GetOriginRootPath(), "worktree", "add", "-b", "feat/disc", extWT, "main")

	discResp, err := env.projSrv.DiscoverProjectWorktrees(ctx, &corev1.DiscoverProjectWorktreesRequest{ProjectId: projectID})
	if err != nil {
		t.Fatalf("DiscoverProjectWorktrees: %v", err)
	}
	foundCandidate := false
	for _, it := range discResp.GetCandidates() {
		if it.GetBranch() == "feat/disc" && !it.GetAlreadyMounted() {
			foundCandidate = true
		}
	}
	if !foundCandidate {
		t.Fatalf("expected discovered worktree feat/disc in %+v", discResp.GetCandidates())
	}
}

// ==============================
// 建会流进度、pool_tags 防护与 DeleteSession 回收
// ==============================

// TestCreateSessionStream_InitialTempClone_PoolTags_And_DeleteSession 验证：
// 1. CreateSessionStream 携带 initial_mounts(temp_clone) 实时推送 BootstrapStepEvent(phase="temp_clone:<alias>") 并以 HasTempCloneMount=true 打开 Harness；
// 2. UpdateSessionMetadata(update_mounted_repos) 同步 repo_ids 时显式跳过并保留现有 temp_clone；
// 3. DeleteSession 对脏 temp_clone 返回 ReasonProjectTempCloneDirty，干净 temp_clone 自动清理目录；
// 4. canSafelyRemoveSessionWorktree 拒绝删除非受管外部 worktree 目录。
func TestCreateSessionStream_InitialTempClone_PoolTags_And_DeleteSession(t *testing.T) {
	ctx := t.Context()
	env := newTempCloneIntegrationEnv(t)

	repoDir := initBridgeTestRepo(t, filepath.Join(env.userDir, "local-repo"))
	repo, err := env.pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir, DisplayName: "local-repo"})
	if err != nil {
		t.Fatal(err)
	}

	stream := &tempCloneCreateStream{ctx: ctx}
	err = env.sessSrv.CreateSessionStream(&corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "StreamTempClone",
		InitialMounts: []*corev1.ProjectMountSpec{
			{
				MountAlias: "cloned-init",
				TempClone: &corev1.TempCloneSpec{
					RemoteUrl:  env.remoteURL,
					MountAlias: "cloned-init",
					Depth:      1,
				},
			},
		},
	}, stream)
	if err != nil {
		t.Fatalf("CreateSessionStream: %v", err)
	}

	var (
		sawTempCloneStep bool
		readySession     *corev1.SessionSummary
	)
	for _, f := range stream.frames {
		if step := f.GetStep(); step != nil && strings.HasPrefix(step.GetPhase(), "temp_clone:") {
			sawTempCloneStep = true
		}
		if r := f.GetReady(); r != nil {
			readySession = r.GetSession()
		}
	}
	if !sawTempCloneStep || readySession == nil {
		t.Fatalf("expected temp_clone bootstrap step and ready frame: sawStep=%v ready=%v", sawTempCloneStep, readySession)
	}
	openOpts := env.harnesses.recordedOpenOpts()
	if len(openOpts) == 0 || !openOpts[len(openOpts)-1].HasTempCloneMount {
		t.Fatalf("expected OpenSessionOptions.HasTempCloneMount=true, got %+v", openOpts)
	}

	sessID := readySession.GetSessionId()
	projectID := readySession.GetProjectId()
	proj, err := env.pm.GetProject(ctx, projectID)
	if err != nil || len(proj.Mounts) != 1 || !proj.Mounts[0].IsTempClone() {
		t.Fatalf("unexpected initial mounts: %+v %v", proj, err)
	}
	cloneDir := proj.Mounts[0].ActiveTargetPath

	// pool_tags.go：编辑会话关联项目（新增本地 repo_id）必须跳过并保留现有 temp_clone。
	if _, err := env.sessSrv.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
		SessionId:          sessID,
		UpdateMountedRepos: true,
		RepoIds:            []string{repo.RepoID},
	}); err != nil {
		t.Fatalf("UpdateSessionMetadata(update_mounted_repos): %v", err)
	}
	projAfterTag, err := env.pm.GetProject(ctx, projectID)
	if err != nil {
		t.Fatal(err)
	}
	var keptTempClone, attachedLocal bool
	for _, m := range projAfterTag.Mounts {
		if m.IsTempClone() && m.MountAlias == "cloned-init" {
			keptTempClone = true
		}
		if m.RepoID == repo.RepoID {
			attachedLocal = true
		}
	}
	if !keptTempClone || !attachedLocal {
		t.Fatalf("expected temp_clone preserved and local repo attached: kept=%v local=%v", keptTempClone, attachedLocal)
	}

	// 验证 canSafelyRemoveSessionWorktree 拒绝外部非受管 worktree 路径。
	extWT := filepath.Join(env.userDir, "user-external-wt")
	runBridgeTestGit(t, repoDir, "worktree", "add", "-b", "feat/ext-safe", extWT, "main")
	if env.pool.canSafelyRemoveSessionWorktree(ctx, sessID, &contracts.SessionRecord{
		SessionID:     sessID,
		WorkspaceRoot: repoDir,
		WorktreePath:  extWT,
	}) {
		t.Fatal("canSafelyRemoveSessionWorktree must reject external unmanaged worktree path")
	}

	// DeleteSession：存在脏改动且未传强制标志时返回 ReasonProjectTempCloneDirty，目录必须保留。
	dirtyFile := filepath.Join(cloneDir, "dirty.txt")
	if err := os.WriteFile(dirtyFile, []byte("unsaved\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, delErr := env.sessSrv.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sessID})
	reason, _ := rpcerr.ExtractErrorReason(delErr)
	if status.Code(delErr) != codes.FailedPrecondition || reason != contracts.ReasonProjectTempCloneDirty {
		t.Fatalf("DeleteSession on dirty temp_clone got (%v, reason=%q), want FailedPrecondition/%s", delErr, reason, contracts.ReasonProjectTempCloneDirty)
	}
	if _, statErr := os.Stat(cloneDir); statErr != nil {
		t.Fatalf("dirty temp_clone dir should not be deleted: %v", statErr)
	}

	// 清理脏文件使之干净后再次 DeleteSession，实体克隆目录应被彻底清理不留孤儿。
	if err := os.Remove(dirtyFile); err != nil {
		t.Fatal(err)
	}
	if _, err := env.sessSrv.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sessID}); err != nil {
		t.Fatalf("DeleteSession on clean temp_clone: %v", err)
	}
	if _, statErr := os.Lstat(cloneDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected clean temp_clone dir removed on DeleteSession, statErr=%v", statErr)
	}
}

// TestProjectServer_SubSessionAttachRejectsUnsupportedFieldsAndDeleteProjectGate 验证 Q-05b 与 Q-02b：
// 1. SubSession 调用 AttachProjectMount 传入 create_branch / base_ref / auto_attach_new_worktrees / parent_mount_id
//    必须显式返回 FailedPrecondition，绝不静默丢弃并退化挂入主仓；
// 2. DeleteProject(archive_only=false) 须获取绑定会话的 archiveGate 独占门禁。
func TestProjectServer_SubSessionAttachRejectsUnsupportedFieldsAndDeleteProjectGate(t *testing.T) {
	ctx := t.Context()
	env := newTempCloneIntegrationEnv(t)

	repoDir := initBridgeTestRepo(t, filepath.Join(env.userDir, "sub-reject-repo"))
	repo, err := env.pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir, DisplayName: "sub-reject"})
	if err != nil {
		t.Fatal(err)
	}
	parentResp, err := env.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		RepoIds:     []string{repo.RepoID},
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "ParentSess",
	})
	if err != nil {
		t.Fatal(err)
	}
	parentSID := parentResp.GetSession().GetSessionId()
	parentProjID := parentResp.GetSession().GetProjectId()

	subProj, err := env.pm.CreateProject(ctx, "SubProject", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:       "sub-attach-reject-1",
		ParentSessionID: parentSID,
		SubSessionDepth: 1,
		ProjectID:       subProj.Project.ProjectID,
		Title:           "SubSess",
	}); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		req  *corev1.AttachProjectMountRequest
	}{
		{
			name: "create_branch",
			req:  &corev1.AttachProjectMountRequest{ProjectId: subProj.Project.ProjectID, RepoId: repo.RepoID, CreateBranch: "feat/no-silent"},
		},
		{
			name: "base_ref",
			req:  &corev1.AttachProjectMountRequest{ProjectId: subProj.Project.ProjectID, RepoId: repo.RepoID, BaseRef: "main"},
		},
		{
			name: "auto_attach_new_worktrees",
			req:  &corev1.AttachProjectMountRequest{ProjectId: subProj.Project.ProjectID, RepoId: repo.RepoID, AutoAttachNewWorktrees: true},
		},
		{
			name: "parent_mount_id",
			req:  &corev1.AttachProjectMountRequest{ProjectId: subProj.Project.ProjectID, RepoId: repo.RepoID, ParentMountId: "mt-parent"},
		},
	}
	for _, tc := range cases {
		if _, err := env.projSrv.AttachProjectMount(ctx, tc.req); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("%s: expected codes.FailedPrecondition, got %v", tc.name, err)
		}
	}
	afterSub, err := env.pm.GetProject(ctx, subProj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterSub.Mounts) != 0 {
		t.Fatalf("expected 0 mounts on subsession project after rejected requests, got %+v", afterSub.Mounts)
	}

	// 验证 DeleteProject(archive_only=false) 获取会话 archiveGate 独占门禁。
	leave, gateErr := env.pool.archiveGate.enter(parentSID, true)
	if gateErr != nil {
		t.Fatalf("archiveGate.enter: %v", gateErr)
	}
	if _, delErr := env.projSrv.DeleteProject(ctx, &corev1.DeleteProjectRequest{
		ProjectId:   parentProjID,
		ArchiveOnly: false,
	}); delErr == nil {
		leave()
		t.Fatal("expected DeleteProject(archive_only=false) to be blocked while session archiveGate is held")
	}
	leave()

	if delResp, delErr := env.projSrv.DeleteProject(ctx, &corev1.DeleteProjectRequest{
		ProjectId:   parentProjID,
		ArchiveOnly: false,
	}); delErr != nil || !delResp.GetDeleted() {
		t.Fatalf("DeleteProject after gate release = (%+v, %v)", delResp, delErr)
	}
}
