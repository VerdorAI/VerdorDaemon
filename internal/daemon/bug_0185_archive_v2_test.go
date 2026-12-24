package daemon

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

func openArchiveV2TestPool(t *testing.T, root string) (*DaemonCorePool, *archiveTestConfig, func()) {
	t.Helper()
	s, err := storage.Open(filepath.Join(root, "test.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	cfg := &archiveTestConfig{dir: root}
	ws := workspace.NewManager(workspace.WithDaemonDir(root))
	pm := project.NewManager(s, cfg.Paths(), ws)
	bg := background.NewBackgroundManager(background.ManagerConfig{})
	p := NewDaemonCorePool(CorePoolConfig{Store: s, Config: cfg, Projects: pm, Workspace: ws, Background: bg})
	return p, cfg, func() {
		if err := p.Close(context.Background()); err != nil {
			t.Error(err)
		}
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}
}

func makeMergeConflictWorktree(t *testing.T, base, name string) (origin, wt string) {
	t.Helper()
	origin = filepath.Join(base, name)
	initBug0165GitRepo(t, origin, "", "")
	wt = filepath.Join(base, ".verdor-worktrees", name+"-conflict")
	bug0162Git(t, origin, "worktree", "add", "-b", "feat/conflict", wt)
	if err := os.WriteFile(filepath.Join(origin, "README.md"), []byte("main-side\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, origin, "commit", "-am", "main edit")
	if err := os.WriteFile(filepath.Join(wt, "README.md"), []byte("wt-side\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, wt, "commit", "-am", "wt edit")
	_ = exec.CommandContext(t.Context(), "git", "-C", wt, "merge", "main").Run()
	return origin, wt
}

func TestBug0185MainRepoExemptAcrossExtremeStates(t *testing.T) {
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p, _, closePool := openArchiveV2TestPool(t, t.TempDir())
	defer closePool()
	srv := NewSessionServer(p)

	cases := []struct {
		name            string
		setup           func(dir string)
		wantDirty       bool
		wantUnavailable bool
		checkFile       string
		checkContent    string
	}{
		{
			name: "over-20mib-dirty",
			setup: func(dir string) {
				initBug0165GitRepo(t, dir, "", "")
				if err := os.WriteFile(filepath.Join(dir, "huge.dat"), []byte(strings.Repeat("A", 21<<20)), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			wantDirty: true, checkFile: "README.md", checkContent: "base\n",
		},
		{
			name: "merge-conflict",
			setup: func(dir string) {
				initBug0165GitRepo(t, dir, "", "")
				bug0162Git(t, dir, "checkout", "-b", "side")
				_ = os.WriteFile(filepath.Join(dir, "README.md"), []byte("side\n"), 0o600)
				bug0162Git(t, dir, "commit", "-am", "side")
				bug0162Git(t, dir, "checkout", "main")
				_ = os.WriteFile(filepath.Join(dir, "README.md"), []byte("main\n"), 0o600)
				bug0162Git(t, dir, "commit", "-am", "main")
				_ = exec.CommandContext(ctx, "git", "-C", dir, "merge", "side").Run()
			},
			wantDirty: true,
		},
		{
			name: "nested-repo",
			setup: func(dir string) {
				initBug0165GitRepo(t, dir, "", "")
				initBug0165GitRepo(t, filepath.Join(dir, "nested"), "stay.txt", "nested\n")
			},
			wantDirty: true, checkFile: "nested/stay.txt", checkContent: "nested\n",
		},
		{
			name: "unborn-head",
			setup: func(dir string) {
				_ = os.MkdirAll(dir, 0o700)
				bug0162Git(t, dir, "init", "-b", "main")
				_ = os.WriteFile(filepath.Join(dir, "draft.txt"), []byte("draft\n"), 0o600)
			},
			wantDirty: true, checkFile: "draft.txt", checkContent: "draft\n",
		},
		{name: "missing-dir", setup: func(string) {}, wantUnavailable: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repoDir := filepath.Join(base, "main-"+tc.name)
			tc.setup(repoDir)
			sid := "sess-main-" + tc.name
			if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
				SessionID: sid, Title: tc.name, WorkspaceRoot: repoDir, EffectiveCWD: repoDir,
			}); err != nil {
				t.Fatal(err)
			}

			prev, err := srv.PreviewArchiveSession(ctx, &corev1.PreviewArchiveSessionRequest{SessionIds: []string{sid}})
			if err != nil || len(prev.Items) != 1 {
				t.Fatalf("PreviewArchiveSession failed: resp=%+v err=%v", prev, err)
			}
			item := prev.Items[0]
			if len(item.Worktrees) != 0 || len(item.MainRepos) != 1 ||
				item.MainRepos[0].IsDirty != tc.wantDirty || item.MainRepos[0].StatusUnavailable != tc.wantUnavailable {
				t.Fatalf("unexpected main repo preview: %+v", item)
			}

			archived, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: sid})
			if err != nil || len(archived.Snapshot.GitMounts) != 0 || len(archived.Snapshot.MainRepoNotices) != 1 {
				t.Fatalf("main repo archive mismatch: resp=%+v err=%v", archived, err)
			}
			if _, statErr := os.Stat(filepath.Join(repoDir, ".git", "refs", "verdor")); !os.IsNotExist(statErr) {
				t.Fatalf("main repo refs/verdor must not exist, statErr=%v", statErr)
			}
			if _, statErr := os.Stat(filepath.Join(p.archiveRoot(), sid)); !os.IsNotExist(statErr) {
				t.Fatalf("archive patch dir must not exist for main repo, statErr=%v", statErr)
			}
			if tc.checkFile != "" {
				if got, err := os.ReadFile(filepath.Join(repoDir, filepath.FromSlash(tc.checkFile))); err != nil || string(got) != tc.checkContent {
					t.Fatalf("main repo file modified: got=%q err=%v", got, err)
				}
			}
			if _, err := srv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{SessionId: sid}); err != nil {
				t.Fatalf("UnarchiveSession main repo failed: %v", err)
			}
		})
	}
}

func TestBug0185WorktreeRegularGitignoreSnapshotRemoveAndThreeModeRestore(t *testing.T) {
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(base, "app")
	initBug0165GitRepo(t, origin, "", "")
	_ = os.WriteFile(filepath.Join(origin, ".gitignore"), []byte("node_modules/\ndist/\n"), 0o600)
	bug0162Git(t, origin, "add", ".gitignore")
	bug0162Git(t, origin, "commit", "-m", "add gitignore")

	p, _, closePool := openArchiveV2TestPool(t, t.TempDir())
	defer closePool()
	srv := NewSessionServer(p)

	setupWT := func(sid, branch string) string {
		wt := filepath.Join(base, ".verdor-worktrees", "app-"+branch)
		bug0162Git(t, origin, "worktree", "add", "-b", branch, wt)
		_ = os.WriteFile(filepath.Join(wt, "committed.txt"), []byte("v1\n"), 0o600)
		bug0162Git(t, wt, "add", "committed.txt")
		bug0162Git(t, wt, "commit", "-m", "feat commit")
		_ = os.WriteFile(filepath.Join(wt, "dirty.txt"), []byte("uncommitted\n"), 0o600)
		nm := filepath.Join(wt, "node_modules", "pkg")
		_ = os.MkdirAll(nm, 0o700)
		_ = os.WriteFile(filepath.Join(nm, "bundle.js"), []byte(strings.Repeat("x", (2<<20)+512)), 0o600)
		if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID: sid, Title: sid, WorkspaceRoot: origin, EffectiveCWD: wt, WorktreePath: wt, WorktreeBranch: branch,
		}); err != nil {
			t.Fatal(err)
		}
		return wt
	}

	wt1 := setupWT("sess-wt-exact", "t1")
	prev, err := srv.PreviewArchiveSession(ctx, &corev1.PreviewArchiveSessionRequest{SessionIds: []string{"sess-wt-exact"}})
	if err != nil || prev.SnapshotRetentionDays != 30 || len(prev.Items[0].Worktrees) != 1 {
		t.Fatalf("unexpected preview: %+v err=%v", prev, err)
	}
	wp := prev.Items[0].Worktrees[0]
	if !wp.CanSnapshot || !wp.CanForceRemove || wp.RecommendedAction != corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE {
		t.Fatalf("unexpected worktree preview: %+v", wp)
	}

	archived, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "sess-wt-exact", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE,
	})
	if err != nil || !archived.WorktreeReclaimed {
		t.Fatalf("expected snapshot+remove success, resp=%+v err=%v", archived, err)
	}
	if _, statErr := os.Stat(wt1); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected worktree dir removed including node_modules, statErr=%v", statErr)
	}
	wantExp := archived.Snapshot.ArchivedUnixMs + 30*archiveDayMs
	if archived.Snapshot.SnapshotExpiresUnixMs != wantExp || archived.Snapshot.GitMounts[0].SnapshotExpiresUnixMs != wantExp {
		t.Fatalf("expected +30d expiry %d, got snap=%d mount=%d", wantExp, archived.Snapshot.SnapshotExpiresUnixMs, archived.Snapshot.GitMounts[0].SnapshotExpiresUnixMs)
	}

	// 三模恢复：1:1 精确还原、主分支迁移重建、直切主分支。
	r1, err := srv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId: "sess-wt-exact", RecoveryMode: corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RESTORE_EXACT_SNAPSHOT_WORKTREE,
	})
	if err != nil {
		t.Fatalf("exact restore failed: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(r1.RecoveredWorktreePath, "dirty.txt")); err != nil || string(got) != "uncommitted\n" {
		t.Fatalf("exact restore missing dirty.txt: %q err=%v", got, err)
	}

	_ = setupWT("sess-wt-main", "t2")
	if _, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "sess-wt-main", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE,
	}); err != nil {
		t.Fatal(err)
	}
	r2, err := srv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId: "sess-wt-main", RecoveryMode: corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RECREATE_ON_MAIN_WITH_SNAPSHOT,
	})
	if err != nil {
		t.Fatalf("recreate on main failed: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(r2.RecoveredWorktreePath, "dirty.txt")); err != nil || string(got) != "uncommitted\n" {
		t.Fatalf("recreate restore missing dirty.txt: %q err=%v", got, err)
	}

	_ = setupWT("sess-wt-attach", "t3")
	if _, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "sess-wt-attach", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE,
	}); err != nil {
		t.Fatal(err)
	}
	r3, err := srv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId: "sess-wt-attach", RecoveryMode: corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_ATTACH_MAIN_BRANCH_DIRECTLY,
	})
	if err != nil || !sameCleanPath(r3.RecoveredWorktreePath, origin) || r3.Session.WorktreePath != "" {
		t.Fatalf("attach main directly failed: resp=%+v err=%v", r3, err)
	}
}

func TestBug0185WorktreeAbnormalForceRemoveAndFourRedLines(t *testing.T) {
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p, _, closePool := openArchiveV2TestPool(t, t.TempDir())
	defer closePool()
	srv := NewSessionServer(p)

	cOrigin, cWT := makeMergeConflictWorktree(t, base, "c-repo")
	bigOrigin := filepath.Join(base, "big-repo")
	initBug0165GitRepo(t, bigOrigin, "", "")
	bigWT := filepath.Join(base, ".verdor-worktrees", "big-repo-wt")
	bug0162Git(t, bigOrigin, "worktree", "add", "-b", "feat/big", bigWT)
	_ = os.WriteFile(filepath.Join(bigWT, "giant.txt"), []byte(strings.Repeat("B", (16<<20)+2048)), 0o600)
	bug0162Git(t, bigWT, "add", "giant.txt")

	unbornOrigin := filepath.Join(base, "unborn-repo")
	initBug0165GitRepo(t, unbornOrigin, "", "")
	unbornWT := filepath.Join(base, ".verdor-worktrees", "unborn-repo-wt")
	bug0162Git(t, unbornOrigin, "worktree", "add", "--orphan", "-b", "feat/unborn", unbornWT)
	goneWT := filepath.Join(base, ".verdor-worktrees", "big-repo-gone")

	for _, rec := range []*contracts.SessionRecord{
		{SessionID: "s-conflict", WorkspaceRoot: cOrigin, EffectiveCWD: cWT, WorktreePath: cWT, WorktreeBranch: "feat/conflict"},
		{SessionID: "s-big", WorkspaceRoot: bigOrigin, EffectiveCWD: bigWT, WorktreePath: bigWT, WorktreeBranch: "feat/big"},
		{SessionID: "s-unborn", WorkspaceRoot: unbornOrigin, EffectiveCWD: unbornWT, WorktreePath: unbornWT, WorktreeBranch: "feat/unborn"},
		{SessionID: "s-gone", WorkspaceRoot: bigOrigin, EffectiveCWD: goneWT, WorktreePath: goneWT, WorktreeBranch: "feat/gone"},
	} {
		if err := p.store.CreateSession(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}

	prev, err := srv.PreviewArchiveSession(ctx, &corev1.PreviewArchiveSessionRequest{
		SessionIds: []string{"s-conflict", "s-big", "s-unborn", "s-gone"},
	})
	if err != nil || len(prev.Items) != 4 {
		t.Fatalf("preview failed: %+v err=%v", prev, err)
	}
	wantReasons := []string{"MERGE_CONFLICT", "PATCH_TOO_LARGE", "UNBORN_HEAD", "MISSING_DIR"}
	for i, wantCode := range wantReasons {
		wp := prev.Items[i].Worktrees[0]
		if wp.CanSnapshot || wp.RiskReasonCode != wantCode {
			t.Fatalf("item %d: got canSnap=%v code=%q want %q", i, wp.CanSnapshot, wp.RiskReasonCode, wantCode)
		}
		if i < 3 && (wp.RiskLevel != corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_DANGER || !wp.CanForceRemove) {
			t.Fatalf("item %d: expected DANGER + CanForceRemove, got %+v", i, wp)
		}
		if i == 3 && (!wp.DirMissing || wp.RiskLevel != corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_SAFE) {
			t.Fatalf("missing dir: expected SAFE + DirMissing, got %+v", wp)
		}
	}

	goneResp, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "s-gone", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE,
	})
	if err != nil || goneResp.Snapshot.GitMounts[0].CurrentWorktreeState != archiveRemovedNoSnapshot || goneResp.Snapshot.GitMounts[0].SnapshotSkipReason != "MISSING_DIR" {
		t.Fatalf("unexpected missing dir archive: %+v err=%v", goneResp, err)
	}

	// 缺确认位与自动归档均拒绝无快照强删。
	_, err = srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "s-conflict", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT,
	})
	if extractErrorInfo(t, err).GetReason() != string(contracts.ReasonArchiveForceConfirmRequired) {
		t.Fatalf("expected ARCHIVE_FORCE_CONFIRM_REQUIRED, got %v", err)
	}
	_, err = p.ArchiveSession(withAutoArchive(ctx), &corev1.ArchiveSessionRequest{
		SessionId: "s-conflict", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT, ConfirmDiscardUntrackedOrUnsnapshotable: true,
	})
	if extractErrorInfo(t, err).GetReason() != string(contracts.ReasonArchiveForceConfirmRequired) {
		t.Fatalf("expected auto-archive force remove rejected, got %v", err)
	}

	// 勾选确认后成功强删并落盘 REMOVED_WITHOUT_SNAPSHOT；KEEP_WORKTREE 保留目录并记原因码。
	forced, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "s-conflict", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT, ConfirmDiscardUntrackedOrUnsnapshotable: true,
	})
	if err != nil || !forced.WorktreeReclaimed || forced.Snapshot.GitMounts[0].CurrentWorktreeState != archiveRemovedNoSnapshot || forced.Snapshot.GitMounts[0].SnapshotSkipReason != "FORCE_REMOVED" {
		t.Fatalf("expected force remove success, resp=%+v err=%v", forced, err)
	}
	if _, statErr := os.Stat(cWT); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected conflicted worktree deleted, statErr=%v", statErr)
	}
	kept, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "s-unborn", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE,
	})
	if err != nil || kept.Snapshot.GitMounts[0].CurrentWorktreeState != archivePresent || kept.Snapshot.GitMounts[0].SnapshotSkipReason != "UNBORN_HEAD" {
		t.Fatalf("expected keep worktree with UNBORN_HEAD skip reason, resp=%+v err=%v", kept, err)
	}

	// 四道红线：含注册仓 / 主仓 / 共享工作树 100% 拒绝强删。
	subReg := filepath.Join(bigWT, "inner-registered")
	initBug0165GitRepo(t, subReg, "", "")
	if _, err := p.projectManager().RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: subReg, DisplayName: "inner-reg"}); err != nil {
		t.Fatal(err)
	}
	_, err = srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "s-big", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT, ConfirmDiscardUntrackedOrUnsnapshotable: true,
	})
	if extractErrorInfo(t, err).GetReason() != string(contracts.ReasonArchiveWorktreeContainsRepo) {
		t.Fatalf("expected ARCHIVE_WORKTREE_CONTAINS_REPO, got %v", err)
	}
	_ = p.store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "s-main-only", WorkspaceRoot: cOrigin, EffectiveCWD: cOrigin})
	_, err = srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "s-main-only", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT, ConfirmDiscardUntrackedOrUnsnapshotable: true,
	})
	if extractErrorInfo(t, err).GetReason() != string(contracts.ReasonArchiveWorktreeUnmanaged) {
		t.Fatalf("expected ARCHIVE_WORKTREE_UNMANAGED on main repo, got %v", err)
	}
	sharedWT := filepath.Join(base, ".verdor-worktrees", "c-repo-shared")
	bug0162Git(t, cOrigin, "worktree", "add", "-b", "feat/shared", sharedWT)
	for _, sid := range []string{"s-share-1", "s-share-2"} {
		_ = p.store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID: sid, WorkspaceRoot: cOrigin, EffectiveCWD: sharedWT, WorktreePath: sharedWT, WorktreeBranch: "feat/shared",
		})
	}
	_, err = srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "s-share-1", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT, ConfirmDiscardUntrackedOrUnsnapshotable: true,
	})
	if extractErrorInfo(t, err).GetReason() != string(contracts.ReasonArchiveWorktreeShared) {
		t.Fatalf("expected ARCHIVE_WORKTREE_SHARED, got %v", err)
	}
	if _, statErr := os.Stat(sharedWT); statErr != nil {
		t.Fatalf("shared worktree must remain intact: %v", statErr)
	}
}
