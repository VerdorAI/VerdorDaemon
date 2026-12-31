package project

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 临时克隆生命周期、锁外 I/O、安全守卫与转正自愈测试（design/0105）
// ==============================

type failingPromoteStore struct {
	contracts.Store
	promoteErr error
}

func (s *failingPromoteStore) PromoteTempCloneMountTx(context.Context, *contracts.RegisteredRepoRecord, []string, string, string, string, string, int64, int64, *contracts.ProjectMountRevisionRecord) error {
	return s.promoteErr
}
func (s *failingPromoteStore) UpdateProjectMountOptions(ctx context.Context, pid, mid string, v bool) error {
	return s.Store.(contracts.TempCloneProjectStore).UpdateProjectMountOptions(ctx, pid, mid, v)
}

func assertCodedReason(t *testing.T, err error, want contracts.ErrorReason) *contracts.CodedError {
	t.Helper()
	var ce *contracts.CodedError
	if !errors.As(err, &ce) || ce.Reason != want {
		t.Fatalf("got err=%v, want CodedError reason %q", err, want)
	}
	return ce
}

func mustAttachTempClone(t *testing.T, env *testEnv, projectID, remoteURL string) *contracts.AttachTempCloneMountResult {
	t.Helper()
	res, err := env.mgr.AttachTempCloneMount(context.Background(), contracts.AttachTempCloneMountInput{
		ProjectID: projectID,
		Spec:      contracts.TempCloneSpec{RemoteURL: remoteURL},
	})
	if err != nil {
		t.Fatalf("AttachTempCloneMount(%s): %v", remoteURL, err)
	}
	return res
}

// TestTempClone_AttachInspectProgressAndLockFree 验证锁外克隆、进度透传、在途目录保护与 Inspect 回填。
func TestTempClone_AttachInspectProgressAndLockFree(t *testing.T) {
	ctx := context.Background()
	env, fakeWS := newTempCloneTestEnv(t)
	proj, err := env.mgr.CreateProject(ctx, "CloneTarget", nil)
	if err != nil {
		t.Fatal(err)
	}

	entered, release := make(chan string, 1), make(chan struct{})
	baseClone := fakeWS.cloneFn
	fakeWS.cloneFn = func(c context.Context, req contracts.CloneRemoteRepoInput) (*contracts.CloneRemoteRepoResult, error) {
		entered <- req.TargetDir
		<-release
		return baseClone(c, req)
	}

	var mu sync.Mutex
	var stages []string
	type result struct {
		res *contracts.AttachTempCloneMountResult
		err error
	}
	done := make(chan result, 1)
	go func() {
		r, e := env.mgr.AttachTempCloneMount(ctx, contracts.AttachTempCloneMountInput{
			ProjectID: proj.Project.ProjectID, ClientOperationID: "op-1",
			Spec: contracts.TempCloneSpec{RemoteURL: "http://git.internal.local/org/upstream-ref.git", CloneRef: "release/v2", Depth: 1},
			OnProgress: func(ev contracts.TempCloneProgressEvent) {
				mu.Lock()
				stages = append(stages, ev.Stage)
				mu.Unlock()
			},
		})
		done <- result{r, e}
	}()

	tmpDir := <-entered
	if !strings.HasPrefix(filepath.Base(tmpDir), tempCloneStagingPrefix) {
		t.Fatalf("unexpected staging dir %q", tmpDir)
	}
	// 锁外验证：克隆阻塞期间 RenameProject 不阻塞 topoMu，且在途 .clone-tmp-* 不可被清扫。
	renameErr := make(chan error, 1)
	go func() { _, e := env.mgr.RenameProject(ctx, proj.Project.ProjectID, "RenamedWhileCloning"); renameErr <- e }()
	select {
	case e := <-renameErr:
		if e != nil {
			t.Fatalf("RenameProject during clone: %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RenameProject deadlocked on topoMu during clone")
	}
	_ = os.MkdirAll(tmpDir, 0o700)
	assertCodedReason(t, env.mgr.cleanupProjectionDirSafe(proj.Project.ProjectionDir, nil), contracts.ReasonProjectTempCloneBusy)
	_ = os.Remove(tmpDir)

	close(release)
	out := <-done
	if out.err != nil {
		t.Fatalf("AttachTempCloneMount: %v", out.err)
	}
	res := out.res
	if !res.InsecureTransport || !res.Mount.IsTempClone() || res.Mount.RepoID != "" || res.Mount.MountAlias != "upstream-ref" || strings.Contains(res.Mount.GitCommonDir, tempCloneStagingPrefix) {
		t.Fatalf("unexpected result: %+v %+v", res, res.Mount)
	}
	if linfo, err := os.Lstat(res.Mount.ActiveTargetPath); err != nil || !linfo.IsDir() || linfo.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("expected real entity dir, got (%v, %v)", linfo, err)
	}
	snapRaw, err := os.ReadFile(filepath.Join(proj.Project.ProjectionDir, projectSnapshotFilename))
	if err != nil {
		t.Fatal(err)
	}
	var snap projectSnapshotFile
	if err := json.Unmarshal(snapRaw, &snap); err != nil || len(snap.Mounts) != 1 || snap.Mounts[0].MountKind != contracts.MountKindTempClone || snap.Mounts[0].RemoteURL != res.Mount.RemoteURL {
		t.Fatalf("snapshot mismatch: %v %+v", err, snap.Mounts)
	}
	mu.Lock()
	if len(stages) < 3 || stages[0] != "validating" || stages[len(stages)-1] != "ready" {
		t.Fatalf("stages = %v", stages)
	}
	mu.Unlock()
	if insp, err := env.mgr.InspectTempCloneMount(ctx, proj.Project.ProjectID, res.Mount.MountID); err != nil || insp.MountID != res.Mount.MountID || insp.RemoteURL != res.Mount.RemoteURL {
		t.Fatalf("InspectTempCloneMount = (%+v, %v)", insp, err)
	}
}

// TestTempClone_DetachForceTOCTOUAndArchiveCleanup 验证 force 与脏检解耦、TOCTOU 二次复检与归档清理。
func TestTempClone_DetachForceTOCTOUAndArchiveCleanup(t *testing.T) {
	ctx := context.Background()
	env, fakeWS := newTempCloneTestEnv(t)
	proj, err := env.mgr.CreateProject(ctx, "Detach", nil)
	if err != nil {
		t.Fatal(err)
	}
	mt := mustAttachTempClone(t, env, proj.Project.ProjectID, "https://github.com/verdor/demo.git").Mount

	// 1. 脏 temp_clone：force=true 绝不跳过脏检；DeleteProject 也拒删。
	fakeWS.setInspect(func(context.Context, string) (*contracts.TempCloneInspectResult, error) {
		return &contracts.TempCloneInspectResult{DirtyFileCount: 2, HasUnsavedChanges: true}, nil
	})
	_, detachErr := env.mgr.DetachProjectMount(ctx, proj.Project.ProjectID, mt.MountID, true)
	if ce := assertCodedReason(t, detachErr, contracts.ReasonProjectTempCloneDirty); ce.Metadata["mount_alias"] != mt.MountAlias {
		t.Fatalf("missing mount_alias metadata: %+v", ce.Metadata)
	}
	_, delErr := env.mgr.DeleteProject(ctx, proj.Project.ProjectID, false)
	assertCodedReason(t, delErr, contracts.ReasonProjectTempCloneDirty)

	// 2. TOCTOU 复检：首次干净、释放句柄后二次复检变脏必须拦截。
	var hookCalls, inspectSeq atomic.Int32
	env.mgr.SetMountHandleReleaseHook(func(context.Context, string, string, string) error { hookCalls.Add(1); return nil })
	fakeWS.setInspect(func(context.Context, string) (*contracts.TempCloneInspectResult, error) {
		if inspectSeq.Add(1) == 1 {
			return &contracts.TempCloneInspectResult{HasUnsavedChanges: false}, nil
		}
		return &contracts.TempCloneInspectResult{UnpushedCommitCount: 1, HasUnsavedChanges: true}, nil
	})
	_, toctouErr := env.mgr.DetachProjectMountWithOptions(ctx, proj.Project.ProjectID, mt.MountID, false, false)
	assertCodedReason(t, toctouErr, contracts.ReasonProjectTempCloneDirty)
	if hookCalls.Load() != 1 {
		t.Fatalf("handleReleaseHook calls = %d, want 1", hookCalls.Load())
	}
	if _, err := os.Stat(mt.ActiveTargetPath); err != nil {
		t.Fatalf("dir should survive TOCTOU block: %v", err)
	}

	// 3. confirmDiscardTempClone=true 允许清理；RemoveTempCloneForArchive 清理干净临时克隆并置 detached。
	if details, err := env.mgr.DetachProjectMountWithOptions(ctx, proj.Project.ProjectID, mt.MountID, false, true); err != nil || len(details.Mounts) != 0 {
		t.Fatalf("DetachWithOptions(confirm=true) = (%+v, %v)", details, err)
	}
	if _, err := os.Lstat(mt.ActiveTargetPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected dir removed: %v", err)
	}
	mt2 := mustAttachTempClone(t, env, proj.Project.ProjectID, "https://github.com/verdor/archive-clean.git").Mount
	fakeWS.setInspect(func(context.Context, string) (*contracts.TempCloneInspectResult, error) {
		return &contracts.TempCloneInspectResult{ActiveBranch: "main", HeadCommitSHA: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, nil
	})
	if res, err := env.mgr.RemoveTempCloneForArchive(ctx, proj.Project.ProjectID, mt2.MountID, false); err != nil || res.MountID != mt2.MountID || res.HasUnsavedChanges {
		t.Fatalf("RemoveTempCloneForArchive = (%+v, %v)", res, err)
	}
	if stored, err := env.store.GetProjectMount(ctx, mt2.MountID); err != nil || stored.Status != contracts.MountStatusDetached {
		t.Fatalf("expected detached mount, got (%+v, %v)", stored, err)
	}
}

// TestTempClone_SecurityGuardsAndSwitchForbidden 验证 SwitchMountWorktree 拦截与五重安全删除守卫。
func TestTempClone_SecurityGuardsAndSwitchForbidden(t *testing.T) {
	ctx := context.Background()
	env, _ := newTempCloneTestEnv(t)
	repoDir := initTestGitRepo(t, filepath.Join(env.reposBase, "SafeRepo"), "keep.txt", "precious\n")
	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir, DisplayName: "SafeRepo"})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := env.mgr.CreateProject(ctx, "Guards", []string{reg.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	tempMount := mustAttachTempClone(t, env, proj.Project.ProjectID, "https://github.com/verdor/guarded.git").Mount

	_, _, swErr := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{ProjectID: proj.Project.ProjectID, MountID: tempMount.MountID, CreateBranch: "feat/no"})
	assertCodedReason(t, swErr, contracts.ReasonProjectTempCloneSwitchForbidden)

	if err := removeMountLinkSafe(tempMount.ActiveTargetPath); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("removeMountLinkSafe(real dir) = %v", err)
	}
	if err := removeTempCloneDirSafe(env.paths.ProjectsDir, proj.Project, proj.Mounts[0]); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("removeTempCloneDirSafe(repo_link) = %v", err)
	}
	badProj := *proj.Project
	badProj.ProjectHash = "deadbeefdeadbeef"
	if err := removeTempCloneDirSafe(env.paths.ProjectsDir, &badProj, tempMount); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("removeTempCloneDirSafe(bad hash) = %v", err)
	}

	// 内部软链指向外部资产：删除绝不追随，外部文件 100% 完好。
	extDir := filepath.Join(env.root, "ext-secret")
	_ = os.MkdirAll(extDir, 0o700)
	secret := filepath.Join(extDir, "keep.txt")
	_ = os.WriteFile(secret, []byte("survive\n"), 0o600)
	_ = os.Symlink(extDir, filepath.Join(tempMount.ActiveTargetPath, "escape"))
	if err := removeTempCloneDirSafe(env.paths.ProjectsDir, proj.Project, tempMount); err != nil {
		t.Fatalf("removeTempCloneDirSafe: %v", err)
	}
	assertFileContains(t, secret, "survive")
	assertFileContains(t, filepath.Join(repoDir, "keep.txt"), "precious")

	// 路径被篡改为软链拒删；cleanupProjectionDirSafe 清残留但拒未知实目录。
	_ = os.Symlink(extDir, tempMount.ActiveTargetPath)
	if err := removeTempCloneDirSafe(env.paths.ProjectsDir, proj.Project, tempMount); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected symlinked temp_clone refused: %v", err)
	}
	_ = os.Remove(tempMount.ActiveTargetPath)
	staleClone := filepath.Join(proj.Project.ProjectionDir, ".clone-tmp-stale")
	unknownDir := filepath.Join(proj.Project.ProjectionDir, "unmanaged-user-dir")
	_ = os.MkdirAll(staleClone, 0o700)
	_ = os.MkdirAll(unknownDir, 0o700)
	if err := env.mgr.cleanupProjectionDirSafe(proj.Project.ProjectionDir, nil); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected unknown real dir refused: %v", err)
	}
	if _, err := os.Lstat(staleClone); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected stale .clone-tmp-* cleaned: %v", err)
	}
	_ = os.Remove(unknownDir)
}

// TestTempClone_PromoteSameCrossRollbackAndRecovery 验证同盘/跨盘转正、事务回滚与崩溃残留自愈。
func TestTempClone_PromoteSameCrossRollbackAndRecovery(t *testing.T) {
	ctx := context.Background()
	env, _ := newTempCloneTestEnv(t)
	proj, err := env.mgr.CreateProject(ctx, "PromoteProj", nil)
	if err != nil {
		t.Fatal(err)
	}
	tagDef, err := env.store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{Name: "go", Icon: contracts.DefaultTagIcon, ColorToken: contracts.DefaultTagColorToken})
	if err != nil {
		t.Fatal(err)
	}
	var libEvents []string
	var releaseCalls int
	env.mgr.SetRepoLibraryNotifier(ctx, func(repoID, action string) { libEvents = append(libEvents, action+":"+repoID) })
	env.mgr.SetMountHandleReleaseHook(func(context.Context, string, string, string) error { releaseCalls++; return nil })

	// 1. 非法目标拦截 + 同盘转正。
	tc1 := mustAttachTempClone(t, env, proj.Project.ProjectID, "https://github.com/verdor/same-dev.git")
	_ = os.WriteFile(filepath.Join(tc1.Mount.ActiveTargetPath, "work.txt"), []byte("local-work\n"), 0o600)
	nonEmpty := filepath.Join(env.reposBase, "non-empty")
	_ = os.MkdirAll(nonEmpty, 0o700)
	_ = os.WriteFile(filepath.Join(nonEmpty, "a"), []byte("x"), 0o600)
	for _, bad := range []string{"rel/path", filepath.Join(env.paths.RootDir, "in-verdor"), nonEmpty, filepath.Join(env.reposBase, "no-parent", "leaf")} {
		_, pErr := env.mgr.PromoteTempCloneMount(ctx, contracts.PromoteTempCloneInput{ProjectID: proj.Project.ProjectID, MountID: tc1.Mount.MountID, TargetRootPath: bad})
		assertCodedReason(t, pErr, contracts.ReasonProjectPromoteTargetInvalid)
	}
	emptyDest := filepath.Join(env.reposBase, "promoted-same")
	_ = os.MkdirAll(emptyDest, 0o700)
	oldNorm := NormalizePathKey(tc1.Mount.ActiveTargetPath)
	p1, err := env.mgr.PromoteTempCloneMount(ctx, contracts.PromoteTempCloneInput{
		ProjectID: proj.Project.ProjectID, MountID: tc1.Mount.MountID, TargetRootPath: emptyDest, DisplayName: "SameDev", TagIDs: []string{tagDef.TagID},
	})
	if err != nil || p1.OldNormalizedTargetPath != oldNorm || p1.Mount.IsTempClone() || len(p1.Repo.TagRefs) != 1 || releaseCalls != 1 || len(libEvents) != 1 {
		t.Fatalf("same-device promote mismatch: res=%+v err=%v calls=%d events=%v", p1, err, releaseCalls, libEvents)
	}
	if isLink, _ := isMountLink(filepath.Join(proj.Project.ProjectionDir, tc1.Mount.MountAlias)); !isLink {
		t.Fatal("expected symlink in place after promote")
	}
	assertFileContains(t, filepath.Join(emptyDest, "work.txt"), "local-work")

	// 2. 跨盘模拟：事务失败回滚复原 + 正常跨盘原位换链并清 .promote-bak-*。
	env.mgr.simulateCrossDevicePromote = true
	tc2 := mustAttachTempClone(t, env, proj.Project.ProjectID, "https://github.com/verdor/cross-dev.git")
	_ = os.WriteFile(filepath.Join(tc2.Mount.ActiveTargetPath, "payload.txt"), []byte("cross-ok\n"), 0o600)
	crossDest := filepath.Join(env.reposBase, "promoted-cross")
	broken := NewManager(&failingPromoteStore{Store: env.store, promoteErr: fmt.Errorf("tx fail")}, env.paths, env.ws)
	broken.simulateCrossDevicePromote = true
	if _, err := broken.PromoteTempCloneMount(ctx, contracts.PromoteTempCloneInput{ProjectID: proj.Project.ProjectID, MountID: tc2.Mount.MountID, TargetRootPath: crossDest}); err == nil {
		t.Fatal("expected promote tx error")
	}
	assertFileContains(t, filepath.Join(tc2.Mount.ActiveTargetPath, "payload.txt"), "cross-ok")
	if _, err := os.Lstat(crossDest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed crossDest not cleaned: %v", err)
	}
	if p2, err := env.mgr.PromoteTempCloneMount(ctx, contracts.PromoteTempCloneInput{ProjectID: proj.Project.ProjectID, MountID: tc2.Mount.MountID, TargetRootPath: crossDest}); err != nil || p2.Mount.IsTempClone() {
		t.Fatalf("cross-device promote = (%+v, %v)", p2, err)
	}
	bak2 := filepath.Join(proj.Project.ProjectionDir, promoteBackupPrefix+tc2.Mount.MountAlias)
	if _, err := os.Lstat(bak2); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("backup %q not deleted", bak2)
	}
	assertFileContains(t, filepath.Join(crossDest, "payload.txt"), "cross-ok")

	// 3. 崩溃残留幂等自愈（已升格清残留备份 + 未提交自动还原备份）。
	_ = os.MkdirAll(bak2, 0o700)
	if _, err := env.mgr.GetProject(ctx, proj.Project.ProjectID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(bak2); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("stale backup not self-healed on GetProject")
	}
	tc3 := mustAttachTempClone(t, env, proj.Project.ProjectID, "https://github.com/verdor/crash-heal.git")
	bak3 := filepath.Join(proj.Project.ProjectionDir, promoteBackupPrefix+tc3.Mount.MountAlias)
	if err := os.Rename(tc3.Mount.ActiveTargetPath, bak3); err != nil {
		t.Fatal(err)
	}
	if issues, err := env.mgr.CheckMountsHealth(ctx, proj.Project.ProjectID); err != nil || len(issues) != 0 {
		t.Fatalf("CheckMountsHealth self-heal = (%+v, %v)", issues, err)
	}
	if _, err := os.Stat(tc3.Mount.ActiveTargetPath); err != nil {
		t.Fatalf("orig not restored from backup: %v", err)
	}
}

// TestTempClone_TranslatorHealthAndSubSessionArbiter 验证路径脱敏、真根放行、Lstat 巡检与 SubSession 拒绝。
func TestTempClone_TranslatorHealthAndSubSessionArbiter(t *testing.T) {
	ctx := context.Background()
	env, _ := newTempCloneTestEnv(t)
	repoDir := initTestGitRepo(t, filepath.Join(env.reposBase, "MainLib"), "main.go", "package main\n")
	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir, DisplayName: "MainLib"})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := env.mgr.CreateProject(ctx, "Parent", []string{reg.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	env.advanceClock(1000)
	tBeforePromote := env.clock.UnixMilli()
	tc := mustAttachTempClone(t, env, parent.Project.ProjectID, "https://github.com/verdor/upstream-sdk.git")

	absTempFile := filepath.Join(parent.Project.ProjectionDir, tc.Mount.MountAlias, "pkg", "client.go")
	if v2r, err := env.mgr.TranslateVirtualToReal(ctx, parent.Project.ProjectID, absTempFile, 0); err != nil || !v2r.Matched || v2r.TranslatedPath != "upstream-sdk/pkg/client.go" || strings.Contains(v2r.TranslatedPath, parent.Project.ProjectHash) {
		t.Fatalf("TranslateVirtualToReal = (%+v, %v)", v2r, err)
	}
	if batch, err := env.mgr.TranslateProjectPaths(ctx, parent.Project.ProjectID, corev1.PathTranslateDirection_PATH_TRANSLATE_DIRECTION_VIRTUAL_TO_REAL, []string{absTempFile}, 0); err != nil || len(batch) != 1 || batch[0].TranslatedPath != "upstream-sdk/pkg/client.go" {
		t.Fatalf("TranslateProjectPaths = (%+v, %v)", batch, err)
	}
	if pid, mt, rel, err := env.mgr.ResolveAuthorizedMountPath(ctx, absTempFile); err != nil || pid != parent.Project.ProjectID || mt.MountID != tc.Mount.MountID || rel != "pkg/client.go" {
		t.Fatalf("ResolveAuthorizedMountPath = (%q, %+v, %q, %v)", pid, mt, rel, err)
	}
	if _, _, _, err := env.mgr.ResolveAuthorizedMountPath(ctx, filepath.Join(parent.Project.ProjectionDir, ".clone-tmp-x", "a.go")); err == nil {
		t.Fatal("expected .clone-tmp-* blocked")
	}

	sub, err := env.mgr.CreateProject(ctx, "Sub", nil)
	if err != nil {
		t.Fatal(err)
	}
	arb := NewScopeArbiter(env.mgr, env.store)
	for _, req := range []contracts.SubSessionMountEvalRequest{
		{ParentProjectID: parent.Project.ProjectID, SubProjectID: sub.Project.ProjectID, Action: contracts.MountRevisionActionAttachTempClone},
		{ParentProjectID: parent.Project.ProjectID, SubProjectID: sub.Project.ProjectID, Action: contracts.MountRevisionActionAttach, MountID: tc.Mount.MountID},
	} {
		dec, err := arb.EvaluateSubSessionMount(ctx, req)
		if dec == nil || dec.Kind != contracts.ScopeDecisionDenied || !errors.Is(err, contracts.ErrPermissionDenied) {
			t.Fatalf("subsession temp_clone req %+v = (%+v, %v)", req, dec, err)
		}
		assertCodedReason(t, err, contracts.ReasonProjectTempCloneSubSessionForbidden)
	}

	env.advanceClock(5000)
	promotedDest := filepath.Join(env.reposBase, "upstream-sdk-promoted")
	if _, err := env.mgr.PromoteTempCloneMount(ctx, contracts.PromoteTempCloneInput{ProjectID: parent.Project.ProjectID, MountID: tc.Mount.MountID, TargetRootPath: promotedDest}); err != nil {
		t.Fatal(err)
	}
	if hist, err := env.mgr.TranslateVirtualToReal(ctx, parent.Project.ProjectID, absTempFile, tBeforePromote+500); err != nil || hist.TranslatedPath != "upstream-sdk/pkg/client.go" {
		t.Fatalf("historical temp_clone = (%+v, %v)", hist, err)
	}
	if nowRes, err := env.mgr.TranslateVirtualToReal(ctx, parent.Project.ProjectID, absTempFile, 0); err != nil || nowRes.TranslatedPath != filepath.Join(promotedDest, "pkg", "client.go") {
		t.Fatalf("realtime promoted = (%+v, %v)", nowRes, err)
	}

	tcH := mustAttachTempClone(t, env, parent.Project.ProjectID, "https://github.com/verdor/health.git")
	_ = removeTempCloneDirPlatform(tcH.Mount.ActiveTargetPath)
	_ = os.Symlink(repoDir, tcH.Mount.ActiveTargetPath)
	if issues, err := env.mgr.CheckMountsHealth(ctx, parent.Project.ProjectID); err != nil || len(issues) != 1 || issues[0].MountID != tcH.Mount.MountID || issues[0].Status != contracts.MountStatusMissing {
		t.Fatalf("expected symlinked temp_clone missing, got (%+v, %v)", issues, err)
	}
}
