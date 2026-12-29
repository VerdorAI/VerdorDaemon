package workspace

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func initTestGitRepo(t *testing.T, withInitialCommit bool) string {
	t.Helper()
	dir := t.TempDir()
	if realDir, err := filepath.EvalSymlinks(dir); err == nil {
		dir = realDir
	}
	runTestGitCmd(t, dir, nil, "init", "-q", "-b", "main")
	if withInitialCommit {
		writeTestFile(t, dir, "base.txt", "line1\nline2\nline3\n")
		runTestGitCmd(t, dir, nil, "add", "base.txt")
		runTestGitCmd(t, dir, nil, "commit", "-q", "-m", "initial")
	}
	return dir
}

func writeTestFile(t *testing.T, dir, rel, content string) {
	t.Helper()
	full := filepath.Join(dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", full, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
}

func patchByPath(patches []contracts.SessionEditedFileReconcilePatch) map[string]contracts.SessionEditedFileReconcilePatch {
	out := make(map[string]contracts.SessionEditedFileReconcilePatch, len(patches))
	for _, p := range patches {
		out[p.RelPath] = p
	}
	return out
}

func TestReconcileRepoEditedFilesCleanAndUnbornAndCommitLifecycle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// 场景 1 & 2：Unborn HEAD 空仓新建文件（绝不触发 git diff HEAD exit 128）。
	unbornDir := initTestGitRepo(t, false)
	writeTestFile(t, unbornDir, "hello.go", "package main\nfunc main() {}\n")
	unbornPatches, err := ReconcileRepoEditedFiles(ctx, unbornDir, []contracts.SessionEditedFileRecord{{
		SessionID: "s1", RepoRoot: unbornDir, RelPath: "hello.go", Status: contracts.SessionEditedFileStatusActive,
	}})
	if err != nil || len(unbornPatches) != 1 || unbornPatches[0].Status != contracts.SessionEditedFileStatusActive || unbornPatches[0].LastAdditions != 2 || unbornPatches[0].LastDeletions != 0 {
		t.Fatalf("unborn repo reconcile failed: %+v err=%v", unbornPatches, err)
	}

	// 场景 1：干净仓新建 / 修改 / 删除 + 场景 5 & 6：提交核销及提交后外部再改不复活。
	dir := initTestGitRepo(t, true)
	writeTestFile(t, dir, "del.txt", "d1\nd2\n")
	runTestGitCmd(t, dir, nil, "add", "del.txt")
	runTestGitCmd(t, dir, nil, "commit", "-q", "-m", "add del.txt")

	headSHA, headBlobs, err := LookupHeadBlobSHAs(ctx, dir, []string{"base.txt", "del.txt"})
	if err != nil || headSHA == "" {
		t.Fatalf("LookupHeadBlobSHAs: %v", err)
	}

	writeTestFile(t, dir, "new.txt", "n1\nn2\nn3\n")
	writeTestFile(t, dir, "base.txt", "line1\nline2-mod\nline3\nline4\n")
	if err := os.Remove(filepath.Join(dir, "del.txt")); err != nil {
		t.Fatalf("remove del.txt: %v", err)
	}
	editedBaseSHA := ComputeGitBlobSHA1([]byte("line1\nline2-mod\nline3\nline4\n"))

	recs := []contracts.SessionEditedFileRecord{
		{SessionID: "s1", RepoRoot: dir, RelPath: "new.txt", Status: contracts.SessionEditedFileStatusActive, BaseHeadSHA: headSHA},
		{SessionID: "s1", RepoRoot: dir, RelPath: "base.txt", Status: contracts.SessionEditedFileStatusActive, BaseHeadSHA: headSHA, BaseHeadBlobSHA: headBlobs["base.txt"], BaseBlobSHA: headBlobs["base.txt"], LastEditedBlobSHA: editedBaseSHA},
		{SessionID: "s1", RepoRoot: dir, RelPath: "del.txt", Status: contracts.SessionEditedFileStatusActive, BaseHeadSHA: headSHA, BaseHeadBlobSHA: headBlobs["del.txt"], BaseBlobSHA: headBlobs["del.txt"]},
	}
	pm := patchByPath(mustReconcile(t, ctx, dir, recs))
	if pm["new.txt"].LastAdditions != 3 || pm["base.txt"].LastAdditions != 2 || pm["base.txt"].LastDeletions != 1 || pm["del.txt"].LastDeletions != 2 {
		t.Fatalf("clean repo stats mismatch: %+v", pm)
	}

	// 场景 5：全量 git commit 核销。
	runTestGitCmd(t, dir, nil, "add", "-A")
	runTestGitCmd(t, dir, nil, "commit", "-q", "-m", "commit session edits")
	pmCommit := patchByPath(mustReconcile(t, ctx, dir, recs))
	for _, p := range []string{"new.txt", "base.txt", "del.txt"} {
		if pmCommit[p].Status != contracts.SessionEditedFileStatusSettled {
			t.Fatalf("expected %s settled after commit, got %+v", p, pmCommit[p])
		}
	}

	// 场景 6：提交后外部再次修改 base.txt，命中 D2（HEAD:base.txt == LastEditedBlobSHA）仍核销不复活。
	writeTestFile(t, dir, "base.txt", "line1\nexternal-change\n")
	pmAfterExt := patchByPath(mustReconcile(t, ctx, dir, []contracts.SessionEditedFileRecord{recs[1]}))
	if pmAfterExt["base.txt"].Status != contracts.SessionEditedFileStatusSettled {
		t.Fatalf("expected D2 settle when HEAD matches LastEditedBlobSHA, got %+v", pmAfterExt["base.txt"])
	}
}

func TestReconcileRepoEditedFilesPreDirtyPartialCommitAndRestore(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := initTestGitRepo(t, true)
	headSHA, headBlobs, _ := LookupHeadBlobSHAs(ctx, dir, []string{"base.txt"})

	// 场景 3：预脏文件（会话前已有 +2 脏行），会话再加 +1 行 -> 净增量仅 +1 -0。
	preDirtyContent := "line1\nline2\nline3\npre1\npre2\n"
	preDirtySHA, err := WriteBlobObjectFromBytes(ctx, dir, []byte(preDirtyContent))
	if err != nil {
		t.Fatalf("WriteBlobObjectFromBytes: %v", err)
	}
	writeTestFile(t, dir, "base.txt", preDirtyContent+"sess1\n")

	preDirtyRec := contracts.SessionEditedFileRecord{
		SessionID:       "s2",
		RepoRoot:        dir,
		RelPath:         "base.txt",
		Status:          contracts.SessionEditedFileStatusActive,
		BaseHeadSHA:     headSHA,
		BaseHeadBlobSHA: headBlobs["base.txt"],
		BaseBlobSHA:     preDirtySHA,
	}
	pm := patchByPath(mustReconcile(t, ctx, dir, []contracts.SessionEditedFileRecord{preDirtyRec}))
	if pm["base.txt"].LastAdditions != 1 || pm["base.txt"].LastDeletions != 0 {
		t.Fatalf("pre-dirty net diff expected +1 -0, got %+v", pm["base.txt"])
	}

	// 场景 4：同仓提交无关文件 other.txt，HEAD 变但 base.txt 的 HEAD Blob 未变 -> 不误触发 D6，仍保持 +1 -0。
	writeTestFile(t, dir, "other.txt", "unrelated\n")
	runTestGitCmd(t, dir, nil, "add", "other.txt")
	runTestGitCmd(t, dir, nil, "commit", "-q", "-m", "unrelated commit")
	pmUnrel := patchByPath(mustReconcile(t, ctx, dir, []contracts.SessionEditedFileRecord{preDirtyRec}))
	if pmUnrel["base.txt"].LastAdditions != 1 || pmUnrel["base.txt"].LastDeletions != 0 {
		t.Fatalf("unrelated commit must not distort pre-dirty net diff, got %+v", pmUnrel["base.txt"])
	}

	// 场景 7：部分提交（模拟 git add -p 仅提交前半部分，工作区保留剩余 +2 行）-> 精准收敛为 +2 -0。
	writeTestFile(t, dir, "part.txt", "a\nb\n")
	runTestGitCmd(t, dir, nil, "add", "part.txt")
	runTestGitCmd(t, dir, nil, "commit", "-q", "-m", "add part.txt")
	hPart, blobsPart, _ := LookupHeadBlobSHAs(ctx, dir, []string{"part.txt"})

	partialStaged := []byte("a\nb\ns1\ns2\n")
	fullWorktree := "a\nb\ns1\ns2\ns3\ns4\n"
	writeTestFile(t, dir, "part.txt", fullWorktree)
	partRec := contracts.SessionEditedFileRecord{
		SessionID:         "s2",
		RepoRoot:          dir,
		RelPath:           "part.txt",
		Status:            contracts.SessionEditedFileStatusActive,
		BaseHeadSHA:       hPart,
		BaseHeadBlobSHA:   blobsPart["part.txt"],
		BaseBlobSHA:       blobsPart["part.txt"],
		LastEditedBlobSHA: ComputeGitBlobSHA1([]byte(fullWorktree)),
	}
	partialBlob := strings.TrimSpace(runTestGitCmd(t, dir, partialStaged, "hash-object", "-w", "--stdin"))
	runTestGitCmd(t, dir, nil, "update-index", "--cacheinfo", "100644,"+partialBlob+",part.txt")
	runTestGitCmd(t, dir, nil, "commit", "-q", "-m", "partial commit")
	pmPart := patchByPath(mustReconcile(t, ctx, dir, []contracts.SessionEditedFileRecord{partRec}))
	if pmPart["part.txt"].Status != contracts.SessionEditedFileStatusActive || pmPart["part.txt"].LastAdditions != 2 || pmPart["part.txt"].LastDeletions != 0 {
		t.Fatalf("partial commit expected +2 -0 active, got %+v", pmPart["part.txt"])
	}

	// 场景 8：CRLF 文件撤销回基线归零 + git restore 归零。
	writeTestFile(t, dir, "crlf.txt", "r1\nr2\n")
	runTestGitCmd(t, dir, nil, "add", "crlf.txt")
	runTestGitCmd(t, dir, nil, "commit", "-q", "-m", "add crlf")
	hCrlf, blobsCrlf, _ := LookupHeadBlobSHAs(ctx, dir, []string{"crlf.txt"})
	writeTestFile(t, dir, "crlf.txt", "r1\r\nr2\r\n")
	crlfRec := contracts.SessionEditedFileRecord{
		SessionID:       "s2",
		RepoRoot:        dir,
		RelPath:         "crlf.txt",
		Status:          contracts.SessionEditedFileStatusActive,
		BaseHeadSHA:     hCrlf,
		BaseHeadBlobSHA: blobsCrlf["crlf.txt"],
		BaseBlobSHA:     blobsCrlf["crlf.txt"],
	}
	pmCrlf := patchByPath(mustReconcile(t, ctx, dir, []contracts.SessionEditedFileRecord{crlfRec}))
	if pmCrlf["crlf.txt"].Status != contracts.SessionEditedFileStatusSettled {
		t.Fatalf("CRLF normalized revert should settle, got %+v", pmCrlf["crlf.txt"])
	}
}

func TestPinEditBaseBlobsGuardsHiddenFromCommitsAndNestedBranchWatcher(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := initTestGitRepo(t, true)

	// 场景 9：二进制与软链文件守卫。
	writeTestFile(t, dir, "img.bin", "PNG\x00\x01\x02")
	guardRecs := []contracts.SessionEditedFileRecord{
		{SessionID: "s3", RepoRoot: dir, RelPath: "img.bin", Status: contracts.SessionEditedFileStatusActive},
	}
	if runtime.GOOS != "windows" {
		if err := os.Symlink("base.txt", filepath.Join(dir, "sym.link")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		guardRecs = append(guardRecs, contracts.SessionEditedFileRecord{
			SessionID: "s3", RepoRoot: dir, RelPath: "sym.link", Status: contracts.SessionEditedFileStatusActive,
		})
	}
	pmGuard := patchByPath(mustReconcile(t, ctx, dir, guardRecs))
	if pmGuard["img.bin"].Status != contracts.SessionEditedFileStatusActive || !pmGuard["img.bin"].IsBinary {
		t.Fatalf("binary file guard failed: %+v", pmGuard["img.bin"])
	}
	if runtime.GOOS != "windows" && (pmGuard["sym.link"].Status != contracts.SessionEditedFileStatusActive || !pmGuard["sym.link"].IsBinary) {
		t.Fatalf("symlink guard must stay active binary without false deletion settle: %+v", pmGuard["sym.link"])
	}

	// 场景 10 & 11：嵌套路径 a/b/c.go 预脏基线 mktree 钉扎不崩溃、对 ListGitCommits 隐身、清空即删。
	preBlob, err := WriteBlobObjectFromBytes(ctx, dir, []byte("nested-dirty-content\n"))
	if err != nil {
		t.Fatalf("write preBlob: %v", err)
	}
	ref, err := PinEditBaseBlobs(ctx, dir, "sess-nested", "mount/a/b", []string{preBlob})
	if err != nil || !strings.HasPrefix(ref, "refs/verdor/edit-bases/sess-nested/") {
		t.Fatalf("PinEditBaseBlobs failed: ref=%q err=%v", ref, err)
	}

	mgr := NewManager()
	defer func() { _ = mgr.Close() }()
	commitsResp, err := mgr.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{WorkspaceRoot: dir})
	if err != nil {
		t.Fatalf("ListGitCommits: %v", err)
	}
	for _, r := range commitsResp.GetAvailableRefs() {
		if strings.HasPrefix(r.GetFullRef(), "refs/verdor/") {
			t.Fatalf("hidden edit-bases ref leaked into ListGitCommits: %+v", r)
		}
	}
	for _, c := range commitsResp.GetCommits() {
		for _, r := range c.GetRefs() {
			if strings.HasPrefix(r.GetFullRef(), "refs/verdor/") {
				t.Fatalf("hidden edit-bases ref leaked into commit decorations: %+v", r)
			}
		}
	}
	// 空集合自动删除引用。
	clearedRef, err := PinEditBaseBlobs(ctx, dir, "sess-nested", "mount/a/b", nil)
	if err != nil || clearedRef != "" {
		t.Fatalf("empty PinEditBaseBlobs should clear ref, got ref=%q err=%v", clearedRef, err)
	}
	if err := PruneEditBaseRefs(ctx, "sess-nested", []string{dir}); err != nil {
		t.Fatalf("PruneEditBaseRefs: %v", err)
	}

	// 场景 12：feat/sub/branch 嵌套斜杠分支暂存后再提交，Watcher 必须触发 GitChanged=true。
	runTestGitCmd(t, dir, nil, "checkout", "-q", "-b", "feat/sub/branch")
	writeTestFile(t, dir, "nested.txt", "v1\n")
	runTestGitCmd(t, dir, nil, "add", "nested.txt")

	var (
		mu         sync.Mutex
		gitChanged bool
	)
	notifyCh := make(chan struct{}, 4)
	mgr.SetNoticePublisher(func(n *corev1.WorkspaceFsChangedNotice) {
		if n != nil && n.GetGitChanged() {
			mu.Lock()
			gitChanged = true
			mu.Unlock()
			select {
			case notifyCh <- struct{}{}:
			default:
			}
		}
	})
	if _, err := mgr.WatchWorkspaceDirs(ctx, dir, []string{"."}, true); err != nil {
		t.Fatalf("WatchWorkspaceDirs: %v", err)
	}
	time.Sleep(150 * time.Millisecond)

	// 仅执行 git commit（文件此前已暂存，测试 logs/HEAD 与 COMMIT_EDITMSG 捕获）。
	runTestGitCmd(t, dir, nil, "commit", "-q", "-m", "commit on nested branch")

	select {
	case <-notifyCh:
	case <-time.After(4 * time.Second):
		mu.Lock()
		got := gitChanged
		mu.Unlock()
		if !got {
			t.Fatalf("expected Watcher GitChanged=true on nested branch feat/sub/branch commit")
		}
	}
}

func mustReconcile(t *testing.T, ctx context.Context, dir string, recs []contracts.SessionEditedFileRecord) []contracts.SessionEditedFileReconcilePatch {
	t.Helper()
	patches, err := ReconcileRepoEditedFiles(ctx, dir, recs)
	if err != nil {
		t.Fatalf("ReconcileRepoEditedFiles: %v", err)
	}
	return patches
}
