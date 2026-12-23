//go:build unix

package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

func TestP07AppLinkedWorkspaceSyncAuthorizationAndOptimisticLock(t *testing.T) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("/tmp", "zart-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	repoADir := filepath.Join(tmpDir, "repo-a")
	repoBDir := filepath.Join(tmpDir, "repo-b")
	for _, d := range []string{repoADir, repoBDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	cfgMgr := newStubConfigManager(t, filepath.Join(tmpDir, "daemon-home"))
	cfgMgr.paths.ProjectsDir = filepath.Join(tmpDir, "projects")
	store, err := storage.Open(filepath.Join(tmpDir, "verdor.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	wsMgr := workspace.NewManager()
	projMgr := project.NewManager(store, cfgMgr.Paths(), wsMgr)

	repoA, err := projMgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoADir,
		DisplayName:    "Repo A",
	})
	if err != nil {
		t.Fatalf("RegisterRepo A: %v", err)
	}
	repoB, err := projMgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoBDir,
		DisplayName:    "Repo B",
	})
	if err != nil {
		t.Fatalf("RegisterRepo B: %v", err)
	}

	projA, err := projMgr.CreateProject(ctx, "Project A", []string{repoA.RepoID})
	if err != nil {
		t.Fatalf("CreateProject A: %v", err)
	}
	projB, err := projMgr.CreateProject(ctx, "Project B", []string{repoB.RepoID})
	if err != nil {
		t.Fatalf("CreateProject B: %v", err)
	}
	mountAID := projA.Mounts[0].MountID
	mountBID := projB.Mounts[0].MountID

	parentR, parentW := io.Pipe()
	defer func() { _ = parentW.Close() }()

	rt, err := NewRuntime(RuntimeDeps{
		Config:                   cfgMgr,
		Store:                    store,
		Workspace:                wsMgr,
		Projects:                 projMgr,
		Harnesses:                &stubHarnessProvider{},
		Ephemeral:                true,
		SocketPath:               filepath.Join(tmpDir, "art.sock"),
		ParentWatchReader:        parentR,
		DisableParentPIDWatch:    true,
		DisableModelCatalogFetch: true,
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- rt.Run(runCtx)
	}()
	select {
	case <-rt.Ready():
	case err := <-runErrCh:
		t.Fatalf("Runtime exited early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Runtime.Ready")
	}
	defer func() {
		cancel()
		_ = rt.Shutdown()
		<-runErrCh
	}()

	artSvc := rt.ArtifactService()
	if artSvc == nil {
		t.Fatal("expected ArtifactService initialized in Runtime")
	}

	// 1. 项目 A 创建关联 mountA 的 document 产物 -> 真实写回 repoADir/docs/design.md。
	v1Text := "# Design v1\n\nSynced via production WorkspaceSyncer.\n"
	created, err := artSvc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId:          projA.Project.ProjectID,
		Title:              "Linked Design",
		TypeName:           artifact.TypeDocument,
		LinkedMountId:      mountAID,
		LinkedRelativePath: "docs/design.md",
		Files:              []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte(v1Text)}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact linked to mountA failed: %v", err)
	}
	artID := created.GetArtifact().GetArtifactId()

	diskPathA := filepath.Join(repoADir, "docs", "design.md")
	gotDisk, err := os.ReadFile(diskPathA)
	if err != nil || string(gotDisk) != v1Text {
		t.Fatalf("expected linked file written to %s with %q, got %q err=%v", diskPathA, v1Text, string(gotDisk), err)
	}

	// 2. 携带正确 linked_expected_sha256 更新 -> 原子写回 v2。
	v1Sum := sha256.Sum256([]byte(v1Text))
	v1SHA := hex.EncodeToString(v1Sum[:])
	v2Text := "# Design v2\n\nUpdated with optimistic lock.\n"
	updOK, err := artSvc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:           artID,
		BaseVersion:          1,
		LinkedExpectedSha256: v1SHA,
		Files:                []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte(v2Text)}},
	})
	if err != nil || updOK.GetConflict() || updOK.GetArtifact().GetHeadVersion() != 2 {
		t.Fatalf("UpdateArtifact with matching expected_sha256 failed: resp=%+v err=%v", updOK, err)
	}
	gotDisk2, err := os.ReadFile(diskPathA)
	if err != nil || string(gotDisk2) != v2Text {
		t.Fatalf("expected v2 synced to disk, got %q err=%v", string(gotDisk2), err)
	}

	// 3. 外部直接修改磁盘后携带旧 SHA 更新 -> ForceOverwrite=false 触发 ReasonArtifactVersionConflict，且 DB 保持 v2。
	if err := os.WriteFile(diskPathA, []byte("# External Edit\n"), 0o644); err != nil {
		t.Fatalf("external edit: %v", err)
	}
	v2Sum := sha256.Sum256([]byte(v2Text))
	v2SHA := hex.EncodeToString(v2Sum[:])
	_, driftErr := artSvc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:           artID,
		BaseVersion:          2,
		LinkedExpectedSha256: v2SHA,
		Files:                []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Should Fail\n")}},
	})
	if driftErr == nil {
		t.Fatal("expected external drift conflict error")
	}
	if reason, _ := rpcerr.ExtractErrorReason(driftErr); reason != contracts.ReasonArtifactVersionConflict {
		t.Fatalf("expected ReasonArtifactVersionConflict on disk drift, got %q (err=%v)", reason, driftErr)
	}
	afterDrift, err := artSvc.GetArtifact(ctx, &corev1.GetArtifactRequest{ArtifactId: artID})
	if err != nil || afterDrift.GetArtifact().GetHeadVersion() != 2 {
		t.Fatalf("expected DB head_version unchanged at 2 after disk drift, got %+v err=%v", afterDrift, err)
	}

	// 4. 跨项目挂载归属鉴权：项目 A 产物严禁绑定项目 B 的 mountBID！
	if _, err := artSvc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId:          projA.Project.ProjectID,
		Title:              "Cross-Project Mount Escape",
		TypeName:           artifact.TypeDocument,
		LinkedMountId:      mountBID,
		LinkedRelativePath: "docs/stolen.md",
		Files:              []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Hijack\n")}},
	}); err == nil {
		t.Fatal("expected cross-project linked_mount_id to be rejected")
	}
	if _, statErr := os.Stat(filepath.Join(repoBDir, "docs", "stolen.md")); !os.IsNotExist(statErr) {
		t.Fatalf("cross-project mount target must NOT be written, statErr=%v", statErr)
	}

	// 5. 经会话作用域（SessionID -> CorePool.ResolveArtifactSessionContext）验证授权挂载写回与跨项目挂载拒止。
	sessResp, err := rt.CorePool().CreateSession(ctx, &corev1.CreateSessionRequest{
		ProjectId:   projA.Project.ProjectID,
		Title:       "Proj A Session",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	})
	if err != nil {
		t.Fatalf("CreateSession projA: %v", err)
	}
	sessAID := sessResp.GetSession().GetSessionId()

	if _, err := artSvc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		SessionId:          sessAID,
		Title:              "Session Linked Doc",
		TypeName:           artifact.TypeDocument,
		LinkedMountId:      mountAID,
		LinkedRelativePath: "docs/from-session.md",
		Files:              []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Session Synced\n")}},
	}); err != nil {
		t.Fatalf("CreateArtifact via session authorized mount failed: %v", err)
	}
	if raw, rErr := os.ReadFile(filepath.Join(repoADir, "docs", "from-session.md")); rErr != nil || string(raw) != "# Session Synced\n" {
		t.Fatalf("expected session linked doc synced to repoADir, got %q err=%v", string(raw), rErr)
	}
	if _, err := artSvc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		SessionId:          sessAID,
		Title:              "Session Cross-Project Escape",
		TypeName:           artifact.TypeDocument,
		LinkedMountId:      mountBID,
		LinkedRelativePath: "docs/session-stolen.md",
		Files:              []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Hijack\n")}},
	}); err == nil {
		t.Fatal("expected session referencing mount of another project to be rejected")
	}
	if _, statErr := os.Stat(filepath.Join(repoBDir, "docs", "session-stolen.md")); !os.IsNotExist(statErr) {
		t.Fatalf("cross-project session mount target must NOT be written, statErr=%v", statErr)
	}
}
