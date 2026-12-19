package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func initBareHistoryRepo(t *testing.T, initialBranch string) string {
	t.Helper()
	root := t.TempDir()
	testGit(t, root, "", "init", "-b", initialBranch)
	testGit(t, root, "", "config", "user.name", "History Tester")
	testGit(t, root, "", "config", "user.email", "tester@verdor.local")
	testGit(t, root, "", "config", "commit.gpgsign", "false")
	testGit(t, root, "", "config", "core.hooksPath", t.TempDir())
	return root
}

func commitWithAuthor(t *testing.T, root, authorName, authorEmail, msg string) string {
	t.Helper()
	cmd := exec.Command("git", "-C", root, "commit", "--allow-empty-message", "-m", msg)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME="+authorName,
		"GIT_AUTHOR_EMAIL="+authorEmail,
		"GIT_COMMITTER_NAME="+authorName,
		"GIT_COMMITTER_EMAIL="+authorEmail,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git commit %q: %v\n%s", msg, err, out)
	}
	return testGit(t, root, "", "rev-parse", "HEAD")
}

func commitFileWithTime(t *testing.T, root, rel, content, authorName, authorEmail, msg string, unixSec int64) string {
	t.Helper()
	writeFixture(t, root, rel, []byte(content))
	testGit(t, root, "", "add", "--", rel)
	ts := fmt.Sprintf("@%d +0000", unixSec)
	cmd := exec.Command("git", "-C", root, "commit", "-m", msg)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME="+authorName,
		"GIT_AUTHOR_EMAIL="+authorEmail,
		"GIT_AUTHOR_DATE="+ts,
		"GIT_COMMITTER_NAME="+authorName,
		"GIT_COMMITTER_EMAIL="+authorEmail,
		"GIT_COMMITTER_DATE="+ts,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git commit %q: %v\n%s", msg, err, out)
	}
	return testGit(t, root, "", "rev-parse", "HEAD")
}

func TestGitHistoryNonRepoAndUnbornAndOrphan(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	defer m.Close()

	t.Run("non-git directory", func(t *testing.T) {
		dir := t.TempDir()
		resp, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: dir})
		if err != nil {
			t.Fatalf("ListGitCommits on non-git dir: %v", err)
		}
		if resp.GetIsGitRepo() {
			t.Fatalf("expected IsGitRepo=false, got true")
		}
		if _, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
			WorkspaceRoot: dir,
			CommitHash:    "0123456",
		}); !errors.Is(err, contracts.ErrPreconditionFailed) {
			t.Fatalf("expected ErrPreconditionFailed for detail, got %v", err)
		}
		if _, err := m.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
			WorkspaceRoot: dir,
			CommitHash:    "0123456",
			RelativePath:  "a.txt",
		}); !errors.Is(err, contracts.ErrPreconditionFailed) {
			t.Fatalf("expected ErrPreconditionFailed for diff, got %v", err)
		}
	})

	t.Run("truly empty unborn HEAD repo", func(t *testing.T) {
		root := initBareHistoryRepo(t, "main")
		resp, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: root})
		if err != nil {
			t.Fatalf("ListGitCommits on empty repo: %v", err)
		}
		if !resp.GetIsGitRepo() || resp.GetHeadCommit() != "" || resp.GetCurrentBranch() != "main" {
			t.Fatalf("unexpected empty repo metadata: %+v", resp)
		}
		if len(resp.GetCommits()) != 0 || resp.GetHasMore() {
			t.Fatalf("expected 0 commits, got %d (hasMore=%v)", len(resp.GetCommits()), resp.GetHasMore())
		}
		headResp, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{
			WorkspaceRoot: root,
			RefFilter:     "HEAD",
		})
		if err != nil || len(headResp.GetCommits()) != 0 {
			t.Fatalf("HEAD ref_filter on unborn repo: resp=%+v err=%v", headResp, err)
		}
	})

	t.Run("orphan branch with existing main commits", func(t *testing.T) {
		root := initBareHistoryRepo(t, "main")
		mainHash := commitFileWithTime(t, root, "main.txt", "main\n", "Alice", "alice@example.test", "main initial", 1700000000)
		testGit(t, root, "", "checkout", "--orphan", "orphan-draft")
		testGit(t, root, "", "rm", "-rf", ".")

		resp, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: root})
		if err != nil {
			t.Fatalf("ListGitCommits on orphan branch: %v", err)
		}
		if !resp.GetIsGitRepo() || resp.GetHeadCommit() != "" || resp.GetCurrentBranch() != "orphan-draft" {
			t.Fatalf("unexpected orphan metadata: %+v", resp)
		}
		if len(resp.GetCommits()) != 1 || resp.GetCommits()[0].GetHash() != mainHash {
			t.Fatalf("expected main commit %s visible from orphan branch, got %+v", mainHash, resp.GetCommits())
		}
	})
}

func TestGitHistoryGraphMergeOctopusAndParents(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	defer m.Close()

	root := initBareHistoryRepo(t, "main")
	base := commitFileWithTime(t, root, "base.txt", "base\n", "Alice", "alice@example.test", "root commit\n\nDetailed body line.", 1700000100)

	// 校验根提交详情与 parent_index 约束
	rootDetail, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: root,
		CommitHash:    base,
		ParentIndex:   0,
	})
	if err != nil {
		t.Fatalf("GetGitCommitDetail root: %v", err)
	}
	if len(rootDetail.GetCommit().GetParentHashes()) != 0 || !strings.Contains(rootDetail.GetBody(), "Detailed body line.") {
		t.Fatalf("unexpected root detail: %+v", rootDetail)
	}
	if len(rootDetail.GetFiles()) != 1 || rootDetail.GetFiles()[0].GetStatus() != "A" || rootDetail.GetFiles()[0].GetPath() != "base.txt" || !rootDetail.GetFiles()[0].GetHasStats() {
		t.Fatalf("unexpected root files: %+v", rootDetail.GetFiles())
	}
	if _, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: root,
		CommitHash:    base,
		ParentIndex:   1,
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for root parent_index=1, got %v", err)
	}
	rootDiff, err := m.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
		WorkspaceRoot: root,
		CommitHash:    base,
		RelativePath:  "base.txt",
	})
	if err != nil || !strings.Contains(rootDiff.GetUnifiedDiff(), "+base") || rootDiff.GetAdditions() != 1 {
		t.Fatalf("unexpected root file diff: resp=%+v err=%v", rootDiff, err)
	}

	// 线性提交 + 三分支 Octopus Merge
	testGit(t, root, "", "checkout", "-b", "feat-a", base)
	commitA := commitFileWithTime(t, root, "a.txt", "alpha\n", "Alice", "alice@example.test", "feat a", 1700000200)
	testGit(t, root, "", "checkout", "-b", "feat-b", base)
	commitB := commitFileWithTime(t, root, "b.txt", "beta\n", "Bob", "bob@example.test", "feat b", 1700000300)
	testGit(t, root, "", "checkout", "-b", "feat-c", base)
	commitC := commitFileWithTime(t, root, "c.txt", "gamma\n", "Carol", "carol@example.test", "feat c", 1700000400)

	testGit(t, root, "", "checkout", "main")
	testGit(t, root, "", "merge", "--no-ff", "-m", "octopus merge", "feat-a", "feat-b", "feat-c")
	mergeHash := testGit(t, root, "", "rev-parse", "HEAD")

	detailP1, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: root,
		CommitHash:    mergeHash,
		ParentIndex:   1,
	})
	if err != nil {
		t.Fatalf("GetGitCommitDetail octopus parent_index=1: %v", err)
	}
	if !reflect.DeepEqual(detailP1.GetCommit().GetParentHashes(), []string{base, commitA, commitB, commitC}) {
		t.Fatalf("unexpected octopus parents: %v", detailP1.GetCommit().GetParentHashes())
	}
	p1Paths := make(map[string]bool)
	for _, f := range detailP1.GetFiles() {
		p1Paths[f.GetPath()] = true
	}
	if p1Paths["a.txt"] || !p1Paths["b.txt"] || !p1Paths["c.txt"] {
		t.Fatalf("parent_index=1 (relative to feat-a) should list b.txt and c.txt only, got %+v", detailP1.GetFiles())
	}
	if _, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: root,
		CommitHash:    mergeHash,
		ParentIndex:   4,
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for out-of-range parent_index=4, got %v", err)
	}

	diffP2, err := m.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
		WorkspaceRoot: root,
		CommitHash:    mergeHash,
		RelativePath:  "a.txt",
		ParentIndex:   2,
	})
	if err != nil || !strings.Contains(diffP2.GetUnifiedDiff(), "+alpha") {
		t.Fatalf("expected a.txt added relative to parent_index=2 (feat-b), got %+v err=%v", diffP2, err)
	}

	// 普通两父合并
	testGit(t, root, "", "checkout", "-b", "side", base)
	sideHash := commitFileWithTime(t, root, "side.txt", "side\n", "Dave", "dave@example.test", "side work", 1700000500)
	testGit(t, root, "", "checkout", "main")
	testGit(t, root, "", "merge", "--no-ff", "-m", "normal merge", "side")
	twoMerge := testGit(t, root, "", "rev-parse", "HEAD")

	twoDetail, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: root,
		CommitHash:    twoMerge,
		ParentIndex:   1,
	})
	if err != nil {
		t.Fatalf("two-parent merge detail: %v", err)
	}
	if !reflect.DeepEqual(twoDetail.GetCommit().GetParentHashes(), []string{mergeHash, sideHash}) {
		t.Fatalf("unexpected two-parent merge parents: %v", twoDetail.GetCommit().GetParentHashes())
	}
	foundBase := false
	for _, f := range twoDetail.GetFiles() {
		if f.GetPath() == "a.txt" {
			foundBase = true
		}
	}
	if !foundBase {
		t.Fatalf("expected a.txt in diff against side parent, got %+v", twoDetail.GetFiles())
	}
}

func TestGitHistoryShallowCloneAndMissingParent(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	defer m.Close()

	upstream := initBareHistoryRepo(t, "main")
	commitFileWithTime(t, upstream, "old.txt", "old\n", "Alice", "alice@example.test", "first", 1700000000)
	head := commitFileWithTime(t, upstream, "new.txt", "new\n", "Alice", "alice@example.test", "second", 1700000100)

	shallowDir := filepath.Join(t.TempDir(), "shallow")
	cmd := exec.Command("git", "clone", "--depth=1", "file://"+upstream, shallowDir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git clone --depth=1: %v\n%s", err, out)
	}

	resp, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: shallowDir})
	if err != nil {
		t.Fatalf("ListGitCommits shallow: %v", err)
	}
	if !resp.GetIsShallow() || len(resp.GetCommits()) != 1 || resp.GetCommits()[0].GetHash() != head {
		t.Fatalf("unexpected shallow list response: %+v", resp)
	}

	// 标准浅克隆边界提交通过 .git/shallow graft 后 parent_hashes 为空，可按 --root 正常查看
	detail, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: shallowDir,
		CommitHash:    head,
	})
	if err != nil || len(detail.GetFiles()) == 0 {
		t.Fatalf("shallow boundary detail failed: %+v err=%v", detail, err)
	}

	// 移除 .git/shallow 后提交对象头仍保留缺失的父哈希，应返回 ErrPreconditionFailed
	if err := os.Remove(filepath.Join(shallowDir, ".git", "shallow")); err != nil {
		t.Fatalf("remove .git/shallow: %v", err)
	}
	m.gitCache.evictRoot(shallowDir)
	if resolved, err := filepath.EvalSymlinks(shallowDir); err == nil {
		m.gitCache.evictRoot(resolved)
	}
	if _, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: shallowDir,
		CommitHash:    head,
		ParentIndex:   0,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for missing parent object, got %v", err)
	}
	if _, err := m.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
		WorkspaceRoot: shallowDir,
		CommitHash:    head,
		RelativePath:  "new.txt",
		ParentIndex:   0,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for diff with missing parent object, got %v", err)
	}
}

func TestGitHistoryFiltersHiddenRefsStashAndAvailableRefs(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	defer m.Close()

	remote := t.TempDir()
	testGit(t, remote, "", "init", "--bare", "-b", "main")

	root := initBareHistoryRepo(t, "main")
	mainHash := commitFileWithTime(t, root, "app.txt", "v1\n", "Alice", "alice@example.test", "main commit", 1700000100)
	testGit(t, root, "", "tag", "-a", "v1,beta", "-m", "comma tag")
	testGit(t, root, "", "remote", "add", "origin", "file://"+remote)
	testGit(t, root, "", "push", "-u", "origin", "main")
	testGit(t, root, "", "remote", "set-head", "origin", "main")

	// 创建一个仅被 refs/verdor/checkpoints/* 引用的孤立提交，以及一个指向 main 的隐藏引用
	testGit(t, root, "", "checkout", "--orphan", "tmp-hidden")
	testGit(t, root, "", "rm", "-rf", ".")
	hiddenHash := commitFileWithTime(t, root, "cp.txt", "secret\n", "Verdor", "verdor@local", "checkpoint snapshot", 1700000200)
	testGit(t, root, "", "update-ref", "refs/verdor/checkpoints/cp1", hiddenHash)
	testGit(t, root, "", "update-ref", "refs/verdor/checkpoints/main-shadow", mainHash)
	testGit(t, root, "", "checkout", "main")
	testGit(t, root, "", "branch", "-D", "tmp-hidden")

	// 创建一个 stash 提交
	writeFixture(t, root, "app.txt", []byte("stashed change\n"))
	testGit(t, root, "", "stash", "push", "-m", "wip stash")
	stashHash := testGit(t, root, "", "rev-parse", "refs/stash")

	resp, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: root})
	if err != nil {
		t.Fatalf("ListGitCommits: %v", err)
	}
	if len(resp.GetCommits()) != 1 || resp.GetCommits()[0].GetHash() != mainHash {
		t.Fatalf("expected only main commit, got %+v", resp.GetCommits())
	}
	for _, c := range resp.GetCommits() {
		if c.GetHash() == hiddenHash || c.GetHash() == stashHash {
			t.Fatalf("hidden or stash commit leaked: %s", c.GetHash())
		}
		for _, ref := range c.GetRefs() {
			if strings.Contains(ref.GetFullRef(), "refs/verdor/") || strings.Contains(ref.GetFullRef(), "refs/stash") {
				t.Fatalf("hidden ref decoration leaked: %+v", ref)
			}
		}
	}

	// 验证含逗号标签未被误拆
	foundCommaTag := false
	for _, ref := range resp.GetCommits()[0].GetRefs() {
		if ref.GetKind() == "tag" && ref.GetName() == "v1,beta" {
			foundCommaTag = true
		}
	}
	if !foundCommaTag {
		t.Fatalf("expected comma tag v1,beta intact, got %+v", resp.GetCommits()[0].GetRefs())
	}

	// 验证 available_refs 在 skip=0 填充、过滤 refs/verdor/* 且跳过 refs/remotes/origin/HEAD symref
	var sawBranch, sawRemote, sawTag bool
	for _, ref := range resp.GetAvailableRefs() {
		if strings.Contains(ref.GetFullRef(), "refs/verdor/") {
			t.Fatalf("available_refs leaked hidden ref: %+v", ref)
		}
		if ref.GetFullRef() == "refs/remotes/origin/HEAD" {
			t.Fatalf("available_refs leaked symref origin/HEAD: %+v", ref)
		}
		switch {
		case ref.GetFullRef() == "refs/heads/main" && ref.GetIsCurrent() && ref.GetKind() == "branch":
			sawBranch = true
		case ref.GetFullRef() == "refs/remotes/origin/main" && ref.GetKind() == "remote":
			sawRemote = true
		case ref.GetFullRef() == "refs/tags/v1,beta" && ref.GetKind() == "tag":
			sawTag = true
		}
	}
	if !sawBranch || !sawRemote || !sawTag {
		t.Fatalf("available_refs missing expected entries (branch=%v remote=%v tag=%v): %+v",
			sawBranch, sawRemote, sawTag, resp.GetAvailableRefs())
	}

	// skip > 0 不填充 available_refs
	page2, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: root, Skip: 1})
	if err != nil {
		t.Fatalf("ListGitCommits skip=1: %v", err)
	}
	if len(page2.GetAvailableRefs()) != 0 {
		t.Fatalf("expected empty available_refs when skip > 0, got %+v", page2.GetAvailableRefs())
	}

	// 显式 ref_filter 拒绝保留命名空间与非法输入
	for _, badRef := range []string{
		"refs/verdor/checkpoints/cp1",
		"refs/verdor",
		"verdor/checkpoints/cp1",
		"--all",
		"main..HEAD",
		"main\x00bad",
		"main\nbad",
		"bad ref name",
	} {
		if _, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{
			WorkspaceRoot: root,
			RefFilter:     badRef,
		}); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("ref_filter=%q expected ErrInvalidArgument, got %v", badRef, err)
		}
	}

	// 直测 splitGitDecorations 含 ", " 空格逗号标签场景
	tokens := splitGitDecorations("HEAD -> refs/heads/main, tag: refs/tags/v1, beta, tag: refs/tags/v2, HEADLINES, refs/remotes/origin/main")
	want := []string{
		"HEAD -> refs/heads/main",
		"tag: refs/tags/v1, beta",
		"tag: refs/tags/v2, HEADLINES",
		"refs/remotes/origin/main",
	}
	if !reflect.DeepEqual(tokens, want) {
		t.Fatalf("splitGitDecorations mismatch:\ngot:  %#v\nwant: %#v", tokens, want)
	}
}

func TestGitHistoryMonorepoRenameBracketsSearchAndPagination(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	defer m.Close()

	root := initBareHistoryRepo(t, "main")
	baseRoute := strings.Join([]string{
		"export function RouteHeader() { return 'Header' }",
		"export function RouteMeta() { return 'Meta' }",
		"export function RouteBody() { return 'Body' }",
		"export function RouteFooter() { return 'Footer' }",
		"export default function Page() { return 1 }",
		"",
	}, "\n")
	c1 := commitFileWithTime(t, root, "packages/web/app/[id].tsx", baseRoute, "Alice", "alice@example.test", "add dynamic route", 1700000100)
	// 重命名且修改少量内容，保持相似度高于 Git 默认 50% 重命名阈值
	if err := os.MkdirAll(filepath.Join(root, "packages/web/pages"), 0o755); err != nil {
		t.Fatal(err)
	}
	testGit(t, root, "", "mv", "--", "packages/web/app/[id].tsx", "packages/web/pages/[slug].tsx")
	updatedRoute := strings.Replace(baseRoute, "return 1", "return 2", 1) + "// extra line\n"
	writeFixture(t, root, "packages/web/pages/[slug].tsx", []byte(updatedRoute))
	testGit(t, root, "", "add", "-A")
	c2 := commitWithAuthor(t, root, "Feed Author", "feed-author@example.test", "rename route")
	c3 := commitFileWithTime(t, root, "packages/web/feed.txt", "rss\n", "Carol", "carol@example.test", "wire rss feed reader", 1700000300)
	c4 := commitFileWithTime(t, root, "packages/web/blob.bin", string([]byte{0, 1, 2, 0xff, 0xfe}), "Dave", "dave@example.test", "add binary asset", 1700000400)
	c5 := commitFileWithTime(t, root, "packages/web/big.txt", strings.Repeat("line content\n", 200), "Eve", "eve@example.test", "add large text", 1700000500)

	// 1. Monorepo 子目录挂载坐标与仓根一致
	subDir := filepath.Join(root, "packages", "web")
	subList, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: subDir})
	if err != nil {
		t.Fatalf("monorepo subdir ListGitCommits: %v", err)
	}
	if len(subList.GetCommits()) != 5 {
		t.Fatalf("expected 5 commits, got %d", len(subList.GetCommits()))
	}

	// 2. 分页连续无重漏
	var paged []string
	var skip uint32
	for {
		p, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{
			WorkspaceRoot: subDir,
			PageSize:      2,
			Skip:          skip,
		})
		if err != nil {
			t.Fatalf("ListGitCommits page skip=%d: %v", skip, err)
		}
		for _, c := range p.GetCommits() {
			paged = append(paged, c.GetHash())
		}
		if !p.GetHasMore() {
			break
		}
		skip = p.GetNextSkip()
	}
	wantOrder := []string{c5, c4, c3, c2, c1}
	if !reflect.DeepEqual(paged, wantOrder) {
		t.Fatalf("paged order mismatch:\ngot:  %v\nwant: %v", paged, wantOrder)
	}

	// 3. 方括号文件名 Diff
	bracketDiff, err := m.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
		WorkspaceRoot: subDir,
		CommitHash:    c1,
		RelativePath:  "packages/web/app/[id].tsx",
	})
	if err != nil || !strings.Contains(bracketDiff.GetUnifiedDiff(), "+export default function Page() { return 1 }") {
		t.Fatalf("bracket filename diff failed: %+v err=%v", bracketDiff, err)
	}

	// 4. 重命名 R 详情与带 old_relative_path 的 Diff
	renDetail, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: subDir,
		CommitHash:    c2,
	})
	if err != nil || len(renDetail.GetFiles()) != 1 {
		t.Fatalf("rename detail failed: %+v err=%v", renDetail, err)
	}
	rf := renDetail.GetFiles()[0]
	if rf.GetStatus() != "R" || rf.GetOldPath() != "packages/web/app/[id].tsx" || rf.GetPath() != "packages/web/pages/[slug].tsx" || !rf.GetHasStats() {
		t.Fatalf("unexpected rename file entry: %+v", rf)
	}
	renDiff, err := m.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
		WorkspaceRoot:   subDir,
		CommitHash:      c2,
		RelativePath:    rf.GetPath(),
		OldRelativePath: rf.GetOldPath(),
	})
	if err != nil || !strings.Contains(renDiff.GetUnifiedDiff(), "rename from packages/web/app/[id].tsx") {
		t.Fatalf("rename diff failed: %+v err=%v", renDiff, err)
	}

	// 5. search_query 标题/作者/十六进制词 "feed" OR 匹配 + 哈希前缀 OR 匹配
	feedResp, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{
		WorkspaceRoot: root,
		SearchQuery:   "feed",
	})
	if err != nil {
		t.Fatalf("search_query=feed: %v", err)
	}
	feedHits := make(map[string]bool)
	for _, c := range feedResp.GetCommits() {
		feedHits[c.GetHash()] = true
	}
	if !feedHits[c2] || !feedHits[c3] {
		t.Fatalf("expected OR search 'feed' to match author commit %s and subject commit %s, got %+v", c2, c3, feedResp.GetCommits())
	}
	hashPrefix := strings.ToUpper(c4[:6])
	prefixResp, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{
		WorkspaceRoot: root,
		SearchQuery:   hashPrefix,
	})
	if err != nil {
		t.Fatalf("search_query hash prefix: %v", err)
	}
	foundPrefix := false
	for _, c := range prefixResp.GetCommits() {
		if c.GetHash() == c4 {
			foundPrefix = true
		}
	}
	if !foundPrefix {
		t.Fatalf("expected hash prefix %q to match %s, got %+v", hashPrefix, c4, prefixResp.GetCommits())
	}

	// 6. 二进制与 max_bytes 截断
	binDetail, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: root,
		CommitHash:    c4,
	})
	if err != nil || len(binDetail.GetFiles()) != 1 || !binDetail.GetFiles()[0].GetIsBinary() || !binDetail.GetFiles()[0].GetHasStats() {
		t.Fatalf("expected binary file stats in detail, got %+v err=%v", binDetail, err)
	}
	binDiff, err := m.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
		WorkspaceRoot: root,
		CommitHash:    c4,
		RelativePath:  "packages/web/blob.bin",
	})
	if err != nil || !binDiff.GetIsBinary() {
		t.Fatalf("expected binary diff, got %+v err=%v", binDiff, err)
	}
	truncDiff, err := m.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
		WorkspaceRoot: root,
		CommitHash:    c5,
		RelativePath:  "packages/web/big.txt",
		MaxBytes:      128,
	})
	if err != nil || !truncDiff.GetTruncated() || len(truncDiff.GetUnifiedDiff()) > 128 {
		t.Fatalf("expected truncated diff <= 128 bytes, got len=%d truncated=%v err=%v",
			len(truncDiff.GetUnifiedDiff()), truncDiff.GetTruncated(), err)
	}

	// 7. 非法参数与路径穿越拒绝
	if _, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{
		WorkspaceRoot: root,
		Skip:          gitHistoryMaxSkip + 1,
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for excessive skip, got %v", err)
	}
	if _, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{
		WorkspaceRoot: root,
		SearchQuery:   strings.Repeat("a", gitHistoryMaxSearchRunes+1),
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for overly long search_query, got %v", err)
	}
	for _, badHash := range []string{"abc123", "not-a-hash", "0123456;rm"} {
		if _, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
			WorkspaceRoot: root,
			CommitHash:    badHash,
		}); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("bad hash %q expected ErrInvalidArgument, got %v", badHash, err)
		}
	}
	treeHash := testGit(t, root, "", "rev-parse", c1+"^{tree}")
	if _, err := m.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: root,
		CommitHash:    treeHash,
	}); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("tree hash expected ErrNotFound, got %v", err)
	}
	for _, badPath := range []string{"", "/etc/passwd", "../secret", "a/../b", "a\\b", "a\x00b"} {
		if _, err := m.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
			WorkspaceRoot: root,
			CommitHash:    c1,
			RelativePath:  badPath,
		}); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("bad relative_path %q expected ErrInvalidArgument, got %v", badPath, err)
		}
	}
	if _, err := m.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
		WorkspaceRoot:   root,
		CommitHash:      c1,
		RelativePath:    "packages/web/app/[id].tsx",
		OldRelativePath: "../escape",
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("bad old_relative_path expected ErrInvalidArgument, got %v", err)
	}
}

func TestGitHistoryCachesInvalidationAndLRU(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	defer m.Close()

	// 1. 首页缓存命中 + CommitWorkspaceChanges 立即失效
	root := initBareHistoryRepo(t, "main")
	c1 := commitFileWithTime(t, root, "a.txt", "1\n", "Alice", "alice@example.test", "first", 1700000100)
	first, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: root})
	if err != nil || first.GetHeadCommit() != c1 {
		t.Fatalf("first ListGitCommits: %+v err=%v", first, err)
	}

	writeFixture(t, root, "b.txt", []byte("2\n"))
	if _, err := m.StageWorkspaceFiles(ctx, root, []string{"b.txt"}, false); err != nil {
		t.Fatal(err)
	}
	c2, _, err := m.CommitWorkspaceChanges(ctx, root, "second commit", false)
	if err != nil {
		t.Fatal(err)
	}
	after, err := m.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: root})
	if err != nil || after.GetHeadCommit() != c2 || len(after.GetCommits()) != 2 {
		t.Fatalf("expected commit home cache invalidated after commit c2=%s, got %+v err=%v", c2, after, err)
	}

	// 2. singleflight 合并并发首页请求
	var cache gitCache
	defer cache.close()
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	homeKey := gitCommitHomeKey{topLevel: "/repo", pageSize: 80, sortOrder: corev1.GitCommitSortOrder_GIT_COMMIT_SORT_ORDER_TOPO}
	var wg sync.WaitGroup
	results := make([]*corev1.ListGitCommitsResponse, 2)
	errs := make([]error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		results[0], errs[0] = cache.getCommitHome(ctx, homeKey, func(callCtx context.Context) (*corev1.ListGitCommitsResponse, error) {
			if calls.Add(1) == 1 {
				close(started)
				<-release
			}
			return &corev1.ListGitCommitsResponse{IsGitRepo: true, HeadCommit: "abc1234"}, nil
		})
	}()
	<-started
	go func() {
		defer wg.Done()
		results[1], errs[1] = cache.getCommitHome(ctx, homeKey, func(context.Context) (*corev1.ListGitCommitsResponse, error) {
			calls.Add(1)
			return &corev1.ListGitCommitsResponse{IsGitRepo: true, HeadCommit: "should-not-run"}, nil
		})
	}()
	time.Sleep(15 * time.Millisecond)
	close(release)
	wg.Wait()
	if errs[0] != nil || errs[1] != nil || calls.Load() != 1 {
		t.Fatalf("expected singleflight calls=1, got calls=%d errs=%v", calls.Load(), errs)
	}
	results[0].HeadCommit = "mutated"
	again, err := cache.getCommitHome(ctx, homeKey, func(context.Context) (*corev1.ListGitCommitsResponse, error) {
		calls.Add(1)
		return &corev1.ListGitCommitsResponse{IsGitRepo: true, HeadCommit: "unexpected"}, nil
	})
	if err != nil || again.GetHeadCommit() != "abc1234" || calls.Load() != 1 {
		t.Fatalf("expected cloned cached home hit, got %+v calls=%d err=%v", again, calls.Load(), err)
	}

	// 3. 不可变 LRU 上限 64 与克隆防篡改
	for i := 0; i < gitCommitImmutableMaxEntries+5; i++ {
		k := gitCommitDetailKey{topLevel: "/repo", commitHash: fmt.Sprintf("%07d", i)}
		cache.storeCommitDetail(k, &corev1.GetGitCommitDetailResponse{Body: fmt.Sprintf("body-%d", i)})
	}
	if _, hit := cache.lookupCommitDetail(gitCommitDetailKey{topLevel: "/repo", commitHash: "0000000"}); hit {
		t.Fatal("expected oldest LRU entry evicted")
	}
	latestKey := gitCommitDetailKey{topLevel: "/repo", commitHash: fmt.Sprintf("%07d", gitCommitImmutableMaxEntries+4)}
	got, hit := cache.lookupCommitDetail(latestKey)
	if !hit || got.GetBody() != fmt.Sprintf("body-%d", gitCommitImmutableMaxEntries+4) {
		t.Fatalf("expected latest LRU entry hit, got %+v hit=%v", got, hit)
	}
	got.Body = "mutated"
	got2, hit2 := cache.lookupCommitDetail(latestKey)
	if !hit2 || got2.GetBody() == "mutated" {
		t.Fatalf("expected LRU clone isolation, got %+v", got2)
	}
}

func TestWorkspaceServiceHandlerGitHistoryValidation(t *testing.T) {
	ctx := context.Background()
	nilHandler := NewWorkspaceServiceHandler(nil, nil)
	if _, err := nilHandler.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: "/tmp"}); status.Code(err) != codes.Internal {
		t.Fatalf("expected Internal on nil manager, got %v", err)
	}

	h := NewWorkspaceServiceHandler(NewManager(), nil)
	if _, err := h.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument missing workspace_root, got %v", err)
	}
	if _, err := h.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{WorkspaceRoot: "/tmp"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument missing commit_hash, got %v", err)
	}
	if _, err := h.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{WorkspaceRoot: "/tmp", CommitHash: "0123456"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument missing relative_path, got %v", err)
	}
}
