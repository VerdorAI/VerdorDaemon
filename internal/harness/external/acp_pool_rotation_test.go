package external

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestACPMuxConnectionExceededRotationBudget(t *testing.T) {
	conn := &acpMuxConnection{
		createdAt: time.Now().Add(-10 * time.Minute),
	}
	if conn.exceededRotationBudget(24, 30*time.Minute) {
		t.Fatal("fresh empty connection should not exceed rotation budget")
	}

	// 达到累计会话上限后必须触发轮转标记，避免单一外部子进程长跑泄漏句柄。
	conn.openedSessions = 24
	if !conn.exceededRotationBudget(24, 30*time.Minute) {
		t.Fatal("expected connection at cumulative session budget to trigger rotation")
	}

	// 未达会话上限但存在已开会话且超过最大生命周期时，也应触发滚动换代。
	conn.openedSessions = 3
	conn.createdAt = time.Now().Add(-35 * time.Minute)
	if !conn.exceededRotationBudget(24, 30*time.Minute) {
		t.Fatal("expected aged connection with opened sessions to trigger rotation")
	}

	// 空预热未开过会话的连接不按 maxAge 淘汰，由 IdleBucketTTL 统一负责。
	conn.openedSessions = 0
	if conn.exceededRotationBudget(24, 30*time.Minute) {
		t.Fatal("connection with zero opened sessions should not trip maxAge rotation")
	}
}

func TestPrepareACPAdditionalDirsPrunesSystemTempDirAndRedundantRepoGit(t *testing.T) {
	base := t.TempDir()
	repoMain := filepath.Join(base, "VerdorDaemon")
	repoMainGit := filepath.Join(repoMain, ".git")
	worktree := filepath.Join(base, "wt-fix")
	externalGit := filepath.Join(base, "VerdorDesktop", ".git")

	got := prepareACPAdditionalDirs([]string{
		os.TempDir(),
		repoMain,
		repoMainGit,
		worktree,
		externalGit,
	}, true)

	want := []string{repoMain, worktree, externalGit}
	if !slices.Equal(got, want) {
		t.Fatalf("prepareACPAdditionalDirs mismatch:\n got: %v\nwant: %v", got, want)
	}
}

func TestResolveWorkspaceBucketScopeAndHashIsolation(t *testing.T) {
	wsA := t.TempDir()
	wsB := t.TempDir()

	// 同虚拟项目即便工作目录不同也归入同一桶（支持同项目主/子会话共享进程），跨项目严格分桶。
	if got := resolveWorkspaceBucketScope("proj-1", wsA, wsA); got != "project:proj-1" {
		t.Fatalf("unexpected project scope: %q", got)
	}
	if resolveWorkspaceBucketScope("proj-1", wsA, wsA) != resolveWorkspaceBucketScope("proj-1", wsB, wsB) {
		t.Fatal("same project with different effective dirs should share project scope")
	}
	if resolveWorkspaceBucketScope("proj-1", wsA, wsA) == resolveWorkspaceBucketScope("proj-2", wsA, wsA) {
		t.Fatal("different projects must not share workspace scope")
	}

	// 非虚拟项目按规范化 WorkspaceRoot 分桶。
	scopeA := resolveWorkspaceBucketScope("", wsA, "")
	scopeB := resolveWorkspaceBucketScope("", wsB, "")
	if scopeA == "" || scopeB == "" || scopeA == scopeB {
		t.Fatalf("expected distinct workspace scopes, got A=%q B=%q", scopeA, scopeB)
	}

	keyA := ACPBucketKey{ProviderID: "antigravity", WorkspaceScope: scopeA}
	keyB := ACPBucketKey{ProviderID: "antigravity", WorkspaceScope: scopeB}
	if keyA.Hash() == keyB.Hash() {
		t.Fatal("distinct WorkspaceScope values must yield distinct ACPBucketKey hashes")
	}
}
