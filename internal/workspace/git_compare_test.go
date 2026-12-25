package workspace

import (
	"context"
	"errors"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// CompareGitRefs 引用三点对比与安全边界测试
// ==============================

func TestCompareGitRefsAheadBehindFilesAndSecurityGuards(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	defer m.Close()

	root := initBareHistoryRepo(t, "main")
	commitFileWithTime(t, root, "README.md", "base line\n", "Alice", "alice@verdor.local", "chore: initial main", 1700000100)
	baseGo := "package old\n\n// Line A\n// Line B\n// Line C\n// Line D\n"
	commitFileWithTime(t, root, "old.go", baseGo, "Alice", "alice@verdor.local", "feat: add old.go", 1700000200)

	// 从 main 切出 feature 分支：重命名 old.go -> renamed.go、追加函数并修改 README.md。
	testGit(t, root, "", "checkout", "-b", "feat/review")
	testGit(t, root, "", "mv", "old.go", "renamed.go")
	writeFixture(t, root, "renamed.go", []byte(baseGo+"\nfunc Hello() {}\n"))
	testGit(t, root, "", "add", "renamed.go")
	commitWithAuthor(t, root, "Bob", "bob@verdor.local", "refactor: rename old.go")
	featHead := commitFileWithTime(t, root, "README.md", "base line\nfeature line\n", "Bob", "bob@verdor.local", "docs: update readme", 1700000400)

	// 回到 main 前进 1 个独立提交，制造 behind=1、ahead=2 的真实分叉拓扑。
	testGit(t, root, "", "checkout", "main")
	mainHead := commitFileWithTime(t, root, "main_only.txt", "main divergence\n", "Alice", "alice@verdor.local", "fix: hotfix on main", 1700000500)

	// 挂载一个内部归档快照隐藏引用 refs/verdor/*，验证绝不泄露到提交装饰且直接查询被拒。
	testGit(t, root, "", "update-ref", "refs/verdor/checkpoints/cp-secret", featHead)
	testGit(t, root, "", "checkout", "feat/review")

	// 1. headRef 为空时自动默认 "HEAD"，返回准确的 behind=1、ahead=2、提交列表与重命名文件统计。
	cmp, err := m.CompareGitRefs(ctx, root, "main", "", 0)
	if err != nil {
		t.Fatalf("CompareGitRefs(main...HEAD) failed: %v", err)
	}
	if cmp.BaseRef != "main" || cmp.HeadRef != "HEAD" {
		t.Fatalf("unexpected normalized refs: base=%q head=%q", cmp.BaseRef, cmp.HeadRef)
	}
	if cmp.BehindCount != 1 || cmp.AheadCount != 2 {
		t.Fatalf("expected behind=1 ahead=2, got behind=%d ahead=%d", cmp.BehindCount, cmp.AheadCount)
	}
	if len(cmp.Commits) != 2 || cmp.Commits[0].GetHash() != featHead {
		t.Fatalf("expected 2 ahead commits starting with %s, got %+v", featHead, cmp.Commits)
	}
	for _, c := range cmp.Commits {
		if c.GetHash() == mainHead {
			t.Fatalf("base-only commit %s must not appear in base..head commit list", mainHead)
		}
		for _, r := range c.GetRefs() {
			if isProtectedVerdorRef(r.GetFullRef()) {
				t.Fatalf("protected refs/verdor decoration leaked: %+v", r)
			}
		}
	}

	fileByPath := make(map[string]string, len(cmp.Files))
	var sawRenameStats bool
	for _, f := range cmp.Files {
		fileByPath[f.GetPath()] = f.GetStatus()
		if f.GetPath() == "renamed.go" && f.GetStatus() == "R" && f.GetOldPath() == "old.go" && f.GetHasStats() && f.GetAdditions() == 2 {
			sawRenameStats = true
		}
	}
	if fileByPath["README.md"] != "M" || !sawRenameStats {
		t.Fatalf("expected README.md=M and renamed.go=R(old.go,+2), got files=%+v", cmp.Files)
	}

	// 2. maxCommits 限制生效（仅截取最新 1 条提交，但 aheadCount 仍保持完整计数 2）。
	limited, err := m.CompareGitRefs(ctx, root, "main", "feat/review", 1)
	if err != nil {
		t.Fatalf("CompareGitRefs with maxCommits=1 failed: %v", err)
	}
	if limited.AheadCount != 2 || len(limited.Commits) != 1 {
		t.Fatalf("expected aheadCount=2 with 1 returned commit, got ahead=%d len=%d", limited.AheadCount, len(limited.Commits))
	}

	// 3. 安全硬拦截：refs/verdor/* 必须返回 ErrPermissionDenied + ReasonPluginGitRefForbidden。
	for _, protectedRef := range []string{
		"refs/verdor/checkpoints/cp-secret",
		"refs/verdor",
		"verdor/checkpoints/cp-secret",
	} {
		_, err := m.CompareGitRefs(ctx, root, protectedRef, "HEAD", 10)
		if !errors.Is(err, contracts.ErrPermissionDenied) {
			t.Fatalf("baseRef=%q expected ErrPermissionDenied, got %v", protectedRef, err)
		}
		var ce *contracts.CodedError
		if !errors.As(err, &ce) || ce.Reason != contracts.ReasonPluginGitRefForbidden {
			t.Fatalf("baseRef=%q expected ReasonPluginGitRefForbidden, got %+v", protectedRef, err)
		}

		_, err = m.CompareGitRefs(ctx, root, "main", protectedRef, 10)
		if !errors.Is(err, contracts.ErrPermissionDenied) {
			t.Fatalf("headRef=%q expected ErrPermissionDenied, got %v", protectedRef, err)
		}
	}

	// 4. 安全硬拦截：选项注入（- 前缀）、空 baseRef、范围注入（..）与不存在分支。
	for _, invalidRef := range []string{"", "--output=/tmp/pwn", "-n1", "main..HEAD", "bad\x00ref"} {
		if _, err := m.CompareGitRefs(ctx, root, invalidRef, "HEAD", 10); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("invalid baseRef=%q expected ErrInvalidArgument, got %v", invalidRef, err)
		}
	}
	if _, err := m.CompareGitRefs(ctx, root, "nonexistent-branch", "HEAD", 10); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("missing ref expected ErrNotFound, got %v", err)
	}
}
