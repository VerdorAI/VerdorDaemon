package workspace

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出会话级差异核销与按需防 GC 钉扎（design/0098 §5.2–5.3）
// ==============================

const (
	editBaseRefPrefix  = "refs/verdor/edit-bases"
	editDiffGitTimeout = 4 * time.Second

	// verifiedDeletedSentinel 与 verifiedOpaqueSentinel 区分「从未核销」与「已核销删除/不透明文件」。
	verifiedDeletedSentinel = "__deleted__"
	verifiedOpaqueSentinel  = "__opaque__"
)

// EditBaseRefName 按 design/0098 §5.2 规则生成会话编辑基线隐藏保护引用名，
// 尾部附加 sha256(mountKey)[:8] 防止 sanitizeRefSegment 冲突。
func EditBaseRefName(sessionID, mountKey string) string {
	sid := sanitizeRefSegment(sessionID)
	if sid == "" {
		return ""
	}
	mkey := strings.TrimSpace(mountKey)
	if mkey == "" {
		mkey = "primary"
	}
	mseg := sanitizeRefSegment(mkey)
	if mseg == "" {
		mseg = "primary"
	}
	sum := sha256.Sum256([]byte(mkey))
	return fmt.Sprintf("%s/%s/%s-%s", editBaseRefPrefix, sid, mseg, hex.EncodeToString(sum[:4]))
}

// ResolveGitRepoDirs 解析给定目录所属的规范化 Git 工作树顶层、gitDir 与 gitCommonDir。
// 所有调用强制使用 --no-optional-locks；非 Git 目录返回 isGit=false, err=nil。
func ResolveGitRepoDirs(ctx context.Context, dir string) (isGit bool, topLevel, gitDir, gitCommonDir string, err error) {
	trimmed := strings.TrimSpace(dir)
	if trimmed == "" {
		return false, "", "", "", nil
	}
	if ctx != nil && ctx.Err() != nil {
		return false, "", "", "", ctx.Err()
	}
	out, _, runErr := runEditDiffGit(ctx, "", trimmed, nil, "--no-optional-locks", "rev-parse", "--is-inside-work-tree", "--show-toplevel", "--git-dir", "--git-common-dir")
	if runErr != nil {
		if (ctx != nil && ctx.Err() != nil) || errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded) {
			return false, "", "", "", runErr
		}
		return false, "", "", "", nil
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) < 4 || strings.TrimSpace(lines[0]) != "true" {
		return false, "", "", "", nil
	}
	resolveRel := func(p string) string {
		p = strings.TrimSpace(p)
		if p == "" {
			return ""
		}
		if !filepath.IsAbs(p) {
			p = filepath.Join(trimmed, p)
		}
		if realP, rErr := filepath.EvalSymlinks(p); rErr == nil {
			return filepath.Clean(realP)
		}
		return filepath.Clean(p)
	}
	return true, resolveRel(lines[1]), resolveRel(lines[2]), resolveRel(lines[3]), nil
}

// PinEditBaseBlobs 按需将指定会话在单仓内的预脏松散基线 Blob 集合钉扎至 refs/verdor/edit-bases/*。
//
// 严格遵循 design/0098 §5.2 与 BUG 0162 主仓零无谓写 ref 原则：
//   - 调用方仅传入满足 base_blob_sha != ” && base_blob_sha != base_head_blob_sha 的预脏松散基线；
//   - 当去重有效集合为空时，不创建引用并在旧引用存在时自动执行 update-ref -d 摘除；
//   - 合成扁平树条目名采用无斜杠的 "b_<sha>"，杜绝 git mktree 含斜杠路径崩溃。
func PinEditBaseBlobs(ctx context.Context, repoRoot, sessionID, mountKey string, preDirtyBlobSHAs []string) (string, error) {
	refName := EditBaseRefName(sessionID, mountKey)
	if refName == "" || strings.TrimSpace(repoRoot) == "" {
		return "", nil
	}
	gitCommonDir := resolveCommonDirForRefOp(ctx, repoRoot)
	if gitCommonDir == "" {
		return "", nil
	}

	uniqueSHAs := dedupeHexObjectIDs(preDirtyBlobSHAs)
	if len(uniqueSHAs) == 0 {
		deleteGitRefIfPresent(ctx, gitCommonDir, refName)
		return "", nil
	}

	// 过滤已被外部激进 git gc 清理的缺失对象，避免单条缺失阻断其余基线钉扎。
	existingSHAs := filterExistingBlobs(ctx, gitCommonDir, uniqueSHAs)
	if len(existingSHAs) == 0 {
		deleteGitRefIfPresent(ctx, gitCommonDir, refName)
		return "", nil
	}

	var treeBuf bytes.Buffer
	for _, sha := range existingSHAs {
		fmt.Fprintf(&treeBuf, "100644 blob %s\tb_%s\n", sha, sha)
	}

	treeOut, stderr, err := runEditDiffGit(ctx, gitCommonDir, "", &treeBuf, "mktree")
	if err != nil {
		return "", fmt.Errorf("git mktree edit-bases: %w (%s)", err, strings.TrimSpace(stderr))
	}
	treeSHA := strings.TrimSpace(treeOut)
	if treeSHA == "" {
		return "", fmt.Errorf("git mktree returned empty tree sha")
	}

	commitOut, stderr, err := runEditDiffGit(ctx, gitCommonDir, "", nil, "commit-tree", treeSHA, "-m", "verdor edit diff base pin")
	if err != nil {
		return "", fmt.Errorf("git commit-tree edit-bases: %w (%s)", err, strings.TrimSpace(stderr))
	}
	commitSHA := strings.TrimSpace(commitOut)
	if commitSHA == "" {
		return "", fmt.Errorf("git commit-tree returned empty commit sha")
	}

	if _, stderr, err := runEditDiffGit(ctx, gitCommonDir, "", nil, "update-ref", refName, commitSHA); err != nil {
		return "", fmt.Errorf("git update-ref %s: %w (%s)", refName, err, strings.TrimSpace(stderr))
	}
	return refName, nil
}

// PruneEditBaseRefs 清理指定会话在所有关联仓库（支持工作树路径或直接传入 gitCommonDir）下的
// 全部 refs/verdor/edit-bases/<sanitized_sid>/* 隐藏保护引用。
func PruneEditBaseRefs(ctx context.Context, sessionID string, repoRoots []string) error {
	sid := sanitizeRefSegment(sessionID)
	if sid == "" || len(repoRoots) == 0 {
		return nil
	}
	refPrefix := fmt.Sprintf("%s/%s", editBaseRefPrefix, sid)

	seenCommon := make(map[string]struct{}, len(repoRoots))
	var errs []error
	for _, root := range repoRoots {
		commonDir := resolveCommonDirForRefOp(ctx, root)
		if commonDir == "" {
			continue
		}
		if _, dup := seenCommon[commonDir]; dup {
			continue
		}
		seenCommon[commonDir] = struct{}{}

		out, _, err := runEditDiffGit(ctx, commonDir, "", nil, "--no-optional-locks", "for-each-ref", "--format=%(refname)", refPrefix)
		if err != nil {
			continue
		}
		var delBuf bytes.Buffer
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			ref := strings.TrimSpace(line)
			if strings.HasPrefix(ref, refPrefix+"/") {
				fmt.Fprintf(&delBuf, "delete %s\n", ref)
			}
		}
		if delBuf.Len() == 0 {
			continue
		}
		if _, stderr, err := runEditDiffGit(ctx, commonDir, "", &delBuf, "update-ref", "--stdin"); err != nil {
			errs = append(errs, fmt.Errorf("prune edit-base refs in %s: %w (%s)", commonDir, err, strings.TrimSpace(stderr)))
		}
	}
	return errors.Join(errs...)
}

// LookupTreeBlobSHA 从指定树对象中查询单个相对路径对应的精确 Blob SHA；不存在或非 blob 时返回空串。
func LookupTreeBlobSHA(ctx context.Context, gitCommonDir, treeSHA, relPath string) (string, error) {
	cleanRel, ok := sanitizeEditDiffRelPath(relPath)
	if !ok || strings.TrimSpace(gitCommonDir) == "" || strings.TrimSpace(treeSHA) == "" {
		return "", nil
	}
	out, _, err := runEditDiffGit(ctx, gitCommonDir, "", nil, "--no-optional-locks", "ls-tree", treeSHA, "--", cleanRel)
	if err != nil || strings.TrimSpace(out) == "" {
		return "", nil
	}
	// 输出格式：<mode> <type> <object>\t<file>
	line := strings.SplitN(strings.TrimSpace(out), "\n", 2)[0]
	meta, _, hasTab := strings.Cut(line, "\t")
	if !hasTab {
		return "", nil
	}
	fields := strings.Fields(meta)
	if len(fields) >= 3 && fields[1] == "blob" {
		return fields[2], nil
	}
	return "", nil
}

// LookupHeadBlobSHAs 批量查询指定仓库当前 HEAD 提交 SHA 及各相对路径在 HEAD 中的 Blob SHA。
// 空仓（Unborn HEAD）时返回 headSHA=""、空 map 与 nil 错误。
func LookupHeadBlobSHAs(ctx context.Context, repoRoot string, relPaths []string) (headSHA string, headBlobs map[string]string, err error) {
	headBlobs = make(map[string]string)
	if strings.TrimSpace(repoRoot) == "" {
		return "", headBlobs, nil
	}
	out, _, revErr := runEditDiffGit(ctx, "", repoRoot, nil, "--no-optional-locks", "rev-parse", "--verify", "-q", "HEAD")
	if revErr != nil {
		if ctx != nil && ctx.Err() != nil {
			return "", headBlobs, ctx.Err()
		}
		return "", headBlobs, nil
	}
	headSHA = strings.TrimSpace(out)
	if headSHA == "" || len(relPaths) == 0 {
		return headSHA, headBlobs, nil
	}

	unique := make([]string, 0, len(relPaths))
	seen := make(map[string]struct{}, len(relPaths))
	for _, p := range relPaths {
		clean, ok := sanitizeEditDiffRelPath(p)
		if !ok {
			continue
		}
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		unique = append(unique, clean)
	}
	if len(unique) == 0 {
		return headSHA, headBlobs, nil
	}

	var stdinBuf bytes.Buffer
	for _, p := range unique {
		fmt.Fprintf(&stdinBuf, "HEAD:%s\n", p)
	}
	batchOut, _, batchErr := runEditDiffGit(
		ctx, "", repoRoot, &stdinBuf,
		"--no-optional-locks", "cat-file", "--batch-check=%(objecttype) %(objectname)",
	)
	if batchErr != nil {
		if ctx != nil && ctx.Err() != nil {
			return headSHA, headBlobs, ctx.Err()
		}
		return headSHA, headBlobs, nil
	}
	lines := strings.Split(strings.TrimRight(batchOut, "\n"), "\n")
	for i := 0; i < len(unique) && i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if strings.HasPrefix(line, "blob ") {
			headBlobs[unique[i]] = strings.TrimSpace(strings.TrimPrefix(line, "blob "))
		}
	}
	return headSHA, headBlobs, nil
}

// WriteBlobObjectFromBytes 将内存字节写入目标仓库 Git 对象库并返回精确 Blob SHA。
// 仅应在无回合检查点（pre_tool）且写工具成功完成、确认属预脏基线时调用（design/0098 §5.1）。
func WriteBlobObjectFromBytes(ctx context.Context, repoRoot string, data []byte) (string, error) {
	if strings.TrimSpace(repoRoot) == "" {
		return "", fmt.Errorf("repoRoot is required")
	}
	out, stderr, err := runEditDiffGit(ctx, "", repoRoot, bytes.NewReader(data), "hash-object", "-w", "--stdin")
	if err != nil {
		return "", fmt.Errorf("git hash-object -w: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(out), nil
}

// ReconcileRepoEditedFiles 按 design/0098 §5.3 的 D1–D6 状态机批量核销单仓库内全部活跃追踪记录，
// 并返回需要原子写回 SQLite 的补丁切片。
func ReconcileRepoEditedFiles(
	ctx context.Context,
	repoRoot string,
	records []contracts.SessionEditedFileRecord,
) ([]contracts.SessionEditedFileReconcilePatch, error) {
	if len(records) == 0 || strings.TrimSpace(repoRoot) == "" {
		return nil, nil
	}
	isGit, topLevel, gitDir, gitCommonDir, err := ResolveGitRepoDirs(ctx, repoRoot)
	if err != nil {
		return nil, err
	}
	if !isGit {
		return nil, nil
	}

	// 收集合法去重相对路径集合。
	validRecords := make([]contracts.SessionEditedFileRecord, 0, len(records))
	pathSet := make(map[string]struct{}, len(records))
	activePaths := make([]string, 0, len(records))
	for _, r := range records {
		clean, ok := sanitizeEditDiffRelPath(r.RelPath)
		if !ok {
			continue
		}
		r.RelPath = clean
		validRecords = append(validRecords, r)
		if _, dup := pathSet[clean]; !dup {
			pathSet[clean] = struct{}{}
			activePaths = append(activePaths, clean)
		}
	}
	if len(validRecords) == 0 {
		return nil, nil
	}
	sort.Strings(activePaths)

	// 1. 批量获取 curHeadSHA 与 curHeadBlobs（Unborn HEAD 允许 curHeadSHA==""）。
	curHeadSHA, curHeadBlobs, err := LookupHeadBlobSHAs(ctx, repoRoot, activePaths)
	if err != nil {
		return nil, err
	}

	// 2. 路径限定只读 status --porcelain=v2 -z，识别相对 HEAD 仍脏的路径集合 dirtySet。
	relPrefix := ""
	if topLevel != "" {
		if rel, rErr := filepath.Rel(topLevel, repoRoot); rErr == nil && rel != "." && !strings.HasPrefix(rel, "..") {
			relPrefix = filepath.ToSlash(rel) + "/"
		}
	}
	statusArgs := make([]string, 0, len(activePaths)+6)
	statusArgs = append(statusArgs, "--no-optional-locks", "status", "--porcelain=v2", "-z", "--untracked-files=all", "--")
	statusArgs = append(statusArgs, activePaths...)
	statusOut, stderr, statusErr := runEditDiffGit(ctx, "", repoRoot, nil, statusArgs...)
	if statusErr != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("git status for edit diff reconcile: %w (%s)", statusErr, strings.TrimSpace(stderr))
	}
	dirtySet := parsePorcelainV2DirtySet(statusOut, relPrefix)

	hasGitAttrs := repoHasGitAttributes(repoRoot, topLevel, gitDir)

	type diskProbeResult struct {
		rawSHA    string
		content   []byte
		isBinary  bool
		exists    bool
		err       error
		gitSHA    string
		gitSHARun bool
	}
	diskCache := make(map[string]*diskProbeResult, len(activePaths))
	probeDisk := func(relPath string) *diskProbeResult {
		if cached, ok := diskCache[relPath]; ok {
			return cached
		}
		rawSHA, content, isBin, exists, pErr := HashWorktreeFileBlob(repoRoot, relPath, DefaultEditDiffMaxFileBytes)
		res := &diskProbeResult{
			rawSHA:   rawSHA,
			content:  content,
			isBinary: isBin,
			exists:   exists,
			err:      pErr,
		}
		diskCache[relPath] = res
		return res
	}

	type pendingDiffKind int
	const (
		pendingDiffCleanHead pendingDiffKind = iota + 1
		pendingDiffPreDirty
		pendingDiffPartialCommit
	)
	type pendingDiffItem struct {
		rec         contracts.SessionEditedFileRecord
		probe       *diskProbeResult
		verifiedKey string
		curHeadBlob string
		kind        pendingDiffKind
	}

	patches := make([]contracts.SessionEditedFileReconcilePatch, 0, len(validRecords))
	var pendingDiffs []pendingDiffItem
	cleanHeadPathSet := make(map[string]struct{})
	needBlobSet := make(map[string]struct{})

	for _, rec := range validRecords {
		// D1：不再处于相对 HEAD 的脏集合中 -> 已提交或已按 .gitattributes 还原回 HEAD。
		if !dirtySet[rec.RelPath] {
			patches = append(patches, contracts.SessionEditedFileReconcilePatch{
				SessionID:                rec.SessionID,
				RepoRoot:                 rec.RepoRoot,
				RelPath:                  rec.RelPath,
				Status:                   contracts.SessionEditedFileStatusSettled,
				ExpectedLastEditedUnixMs: rec.LastEditedUnixMs,
			})
			continue
		}

		curHeadBlob := curHeadBlobs[rec.RelPath]

		// D2：HEAD 前进且 HEAD:<path> 恰好等于本会话最近写入的 Blob -> 本会话改动已提交进 HEAD，当前脏态属外部后续修改。
		if curHeadSHA != "" && curHeadSHA != rec.BaseHeadSHA && rec.LastEditedBlobSHA != "" && curHeadBlob == rec.LastEditedBlobSHA {
			patches = append(patches, contracts.SessionEditedFileReconcilePatch{
				SessionID:                rec.SessionID,
				RepoRoot:                 rec.RepoRoot,
				RelPath:                  rec.RelPath,
				Status:                   contracts.SessionEditedFileStatusSettled,
				ExpectedLastEditedUnixMs: rec.LastEditedUnixMs,
			})
			continue
		}

		// D3：磁盘 Lstat + 纯 Go SHA-1 现态采样。
		probe := probeDisk(rec.RelPath)
		if probe.err != nil {
			continue
		}

		// D4：磁盘内容已撤销回首次编辑前基线（含新建文件被删、CRLF 归一化与 .gitattributes 只读 hash-object）。
		if !probe.exists {
			if rec.BaseBlobSHA == "" {
				patches = append(patches, contracts.SessionEditedFileReconcilePatch{
					SessionID:                rec.SessionID,
					RepoRoot:                 rec.RepoRoot,
					RelPath:                  rec.RelPath,
					Status:                   contracts.SessionEditedFileStatusSettled,
					LastVerifiedBlobSHA:      verifiedDeletedSentinel,
					ExpectedLastEditedUnixMs: rec.LastEditedUnixMs,
				})
				continue
			}
		} else if rec.BaseBlobSHA != "" && probe.rawSHA != "" {
			reverted := probe.rawSHA == rec.BaseBlobSHA
			if !reverted && !probe.isBinary && bytes.Contains(probe.content, []byte("\r\n")) {
				reverted = ComputeNormalizedLFBlobSHA1(probe.content) == rec.BaseBlobSHA
			}
			if !reverted && !probe.isBinary && hasGitAttrs {
				if !probe.gitSHARun {
					probe.gitSHARun = true
					probe.gitSHA = computeGitAttributesBlobSHA(ctx, repoRoot, rec.RelPath, probe.content)
				}
				reverted = probe.gitSHA != "" && probe.gitSHA == rec.BaseBlobSHA
			}
			if reverted {
				patches = append(patches, contracts.SessionEditedFileReconcilePatch{
					SessionID:                rec.SessionID,
					RepoRoot:                 rec.RepoRoot,
					RelPath:                  rec.RelPath,
					Status:                   contracts.SessionEditedFileStatusSettled,
					LastVerifiedBlobSHA:      probe.rawSHA,
					ExpectedLastEditedUnixMs: rec.LastEditedUnixMs,
				})
				continue
			}
		}

		verifiedKey := probe.rawSHA
		if !probe.exists {
			verifiedKey = verifiedDeletedSentinel
		} else if verifiedKey == "" {
			verifiedKey = verifiedOpaqueSentinel
		}

		// D5：磁盘原始哈希与 HEAD 均未变化 -> 缓存命中，零 Diff 重算。
		if verifiedKey != "" && verifiedKey == rec.LastVerifiedBlobSHA && curHeadSHA == rec.BaseHeadSHA {
			patches = append(patches, contracts.SessionEditedFileReconcilePatch{
				SessionID:                rec.SessionID,
				RepoRoot:                 rec.RepoRoot,
				RelPath:                  rec.RelPath,
				Status:                   contracts.SessionEditedFileStatusActive,
				LastVerifiedBlobSHA:      verifiedKey,
				LastAdditions:            rec.LastAdditions,
				LastDeletions:            rec.LastDeletions,
				IsBinary:                 rec.IsBinary,
				ExpectedLastEditedUnixMs: rec.LastEditedUnixMs,
			})
			continue
		}

		// 磁盘侧为二进制、超 2 MiB、软链或子模块 -> 保持 active 但行差置 0。
		if probe.exists && probe.isBinary {
			patches = append(patches, contracts.SessionEditedFileReconcilePatch{
				SessionID:                rec.SessionID,
				RepoRoot:                 rec.RepoRoot,
				RelPath:                  rec.RelPath,
				Status:                   contracts.SessionEditedFileStatusActive,
				LastVerifiedBlobSHA:      verifiedKey,
				LastAdditions:            0,
				LastDeletions:            0,
				IsBinary:                 true,
				ExpectedLastEditedUnixMs: rec.LastEditedUnixMs,
			})
			continue
		}

		// Unborn HEAD 或新建文件：严禁调用 git diff HEAD --numstat，直接走纯 Go 行数统计。
		if curHeadSHA == "" || rec.BaseBlobSHA == "" {
			add, del, isBin := ComputeLineDiffStats(nil, probe.content)
			patches = append(patches, contracts.SessionEditedFileReconcilePatch{
				SessionID:                rec.SessionID,
				RepoRoot:                 rec.RepoRoot,
				RelPath:                  rec.RelPath,
				Status:                   contracts.SessionEditedFileStatusActive,
				LastVerifiedBlobSHA:      verifiedKey,
				LastAdditions:            add,
				LastDeletions:            del,
				IsBinary:                 isBin,
				ExpectedLastEditedUnixMs: rec.LastEditedUnixMs,
			})
			continue
		}

		// D6：仅当 HEAD 移动且该文件在 HEAD 中的 Blob 实际发生变化时，才判定为涉及本文件的部分提交。
		isPartialCommit := curHeadSHA != "" && curHeadSHA != rec.BaseHeadSHA && curHeadBlob != rec.BaseHeadBlobSHA
		if isPartialCommit {
			if curHeadBlob != "" {
				needBlobSet[curHeadBlob] = struct{}{}
			}
			needBlobSet[rec.BaseBlobSHA] = struct{}{}
			pendingDiffs = append(pendingDiffs, pendingDiffItem{
				rec:         rec,
				probe:       probe,
				verifiedKey: verifiedKey,
				curHeadBlob: curHeadBlob,
				kind:        pendingDiffPartialCommit,
			})
			continue
		}

		// 常规干净起点（base_blob_sha == HEAD:path）：合并至单次批量 git diff HEAD --numstat。
		if curHeadBlob != "" && rec.BaseBlobSHA == curHeadBlob {
			cleanHeadPathSet[rec.RelPath] = struct{}{}
			// 同时预备回退读取（以防罕见模式下 numstat 未返回条目）。
			pendingDiffs = append(pendingDiffs, pendingDiffItem{
				rec:         rec,
				probe:       probe,
				verifiedKey: verifiedKey,
				curHeadBlob: curHeadBlob,
				kind:        pendingDiffCleanHead,
			})
			continue
		}

		// 预脏起点（base_blob_sha != HEAD:path）：批量 cat-file 读 base_blob 后跑纯 Go Myers。
		needBlobSet[rec.BaseBlobSHA] = struct{}{}
		if curHeadBlob != "" {
			needBlobSet[curHeadBlob] = struct{}{}
		}
		pendingDiffs = append(pendingDiffs, pendingDiffItem{
			rec:         rec,
			probe:       probe,
			verifiedKey: verifiedKey,
			curHeadBlob: curHeadBlob,
			kind:        pendingDiffPreDirty,
		})
	}

	if len(pendingDiffs) == 0 {
		return patches, nil
	}

	// 3. 批量执行干净起点 git diff HEAD --numstat -z。
	var cleanStats map[string]gitNumstatEntry
	if len(cleanHeadPathSet) > 0 {
		cleanPaths := make([]string, 0, len(cleanHeadPathSet))
		for p := range cleanHeadPathSet {
			cleanPaths = append(cleanPaths, p)
		}
		sort.Strings(cleanPaths)
		diffArgs := make([]string, 0, len(cleanPaths)+6)
		diffArgs = append(diffArgs, "--no-optional-locks", "diff", "HEAD", "--numstat", "-z", "--")
		diffArgs = append(diffArgs, cleanPaths...)
		if diffOut, _, dErr := runEditDiffGit(ctx, "", repoRoot, nil, diffArgs...); dErr == nil {
			cleanStats = parseGitNumstatZ(diffOut, relPrefix)
		}
		// 若有干净起点路径未在 numstat 中命中（如特殊过滤器），纳入 cat-file 回退集合。
		for _, item := range pendingDiffs {
			if item.kind == pendingDiffCleanHead {
				if _, hit := cleanStats[item.rec.RelPath]; !hit && item.curHeadBlob != "" {
					needBlobSet[item.curHeadBlob] = struct{}{}
				}
			}
		}
	}

	// 4. 批量读取所需基线/HEAD Blob 字节（单次 git cat-file --batch）。
	blobContents := make(map[string]fetchedBlob)
	if len(needBlobSet) > 0 && gitCommonDir != "" {
		shas := make([]string, 0, len(needBlobSet))
		for sha := range needBlobSet {
			shas = append(shas, sha)
		}
		sort.Strings(shas)
		blobContents = batchReadBlobs(ctx, gitCommonDir, shas)
	}

	// 5. 生成最终补丁。
	for _, item := range pendingDiffs {
		curBytes := item.probe.content
		if !item.probe.exists {
			curBytes = nil
		}

		switch item.kind {
		case pendingDiffCleanHead:
			if st, ok := cleanStats[item.rec.RelPath]; ok {
				patches = append(patches, contracts.SessionEditedFileReconcilePatch{
					SessionID:                item.rec.SessionID,
					RepoRoot:                 item.rec.RepoRoot,
					RelPath:                  item.rec.RelPath,
					Status:                   contracts.SessionEditedFileStatusActive,
					LastVerifiedBlobSHA:      item.verifiedKey,
					LastAdditions:            st.additions,
					LastDeletions:            st.deletions,
					IsBinary:                 st.isBinary,
					ExpectedLastEditedUnixMs: item.rec.LastEditedUnixMs,
				})
				continue
			}
			// 兜底：直接用纯 Go 对比 HEAD Blob 与当前文件。
			add, del, isBin := diffAgainstFetchedBlob(blobContents[item.curHeadBlob], curBytes)
			patches = append(patches, contracts.SessionEditedFileReconcilePatch{
				SessionID:                item.rec.SessionID,
				RepoRoot:                 item.rec.RepoRoot,
				RelPath:                  item.rec.RelPath,
				Status:                   contracts.SessionEditedFileStatusActive,
				LastVerifiedBlobSHA:      item.verifiedKey,
				LastAdditions:            add,
				LastDeletions:            del,
				IsBinary:                 isBin,
				ExpectedLastEditedUnixMs: item.rec.LastEditedUnixMs,
			})

		case pendingDiffPreDirty:
			baseBlob := blobContents[item.rec.BaseBlobSHA]
			if !baseBlob.found {
				slog.Warn("edit diff base blob missing from git object store; falling back to HEAD",
					"repo_root", repoRoot,
					"session_id", item.rec.SessionID,
					"rel_path", item.rec.RelPath,
					"base_blob_sha", item.rec.BaseBlobSHA,
				)
				baseBlob = blobContents[item.curHeadBlob]
			}
			add, del, isBin := diffAgainstFetchedBlob(baseBlob, curBytes)
			patches = append(patches, contracts.SessionEditedFileReconcilePatch{
				SessionID:                item.rec.SessionID,
				RepoRoot:                 item.rec.RepoRoot,
				RelPath:                  item.rec.RelPath,
				Status:                   contracts.SessionEditedFileStatusActive,
				LastVerifiedBlobSHA:      item.verifiedKey,
				LastAdditions:            add,
				LastDeletions:            del,
				IsBinary:                 isBin,
				ExpectedLastEditedUnixMs: item.rec.LastEditedUnixMs,
			})

		case pendingDiffPartialCommit:
			var remAdd, remDel uint32
			var remBin bool
			if item.curHeadBlob == "" {
				remAdd, remDel, remBin = ComputeLineDiffStats(nil, curBytes)
			} else {
				remAdd, remDel, remBin = diffAgainstFetchedBlob(blobContents[item.curHeadBlob], curBytes)
			}

			baseBlob := blobContents[item.rec.BaseBlobSHA]
			if baseBlob.found {
				baseAdd, baseDel, baseBin := diffAgainstFetchedBlob(baseBlob, curBytes)
				if baseBin || remBin {
					remBin = true
					remAdd, remDel = 0, 0
				} else {
					if baseAdd < remAdd {
						remAdd = baseAdd
					}
					if baseDel < remDel {
						remDel = baseDel
					}
				}
			}

			patches = append(patches, contracts.SessionEditedFileReconcilePatch{
				SessionID:                item.rec.SessionID,
				RepoRoot:                 item.rec.RepoRoot,
				RelPath:                  item.rec.RelPath,
				Status:                   contracts.SessionEditedFileStatusActive,
				LastVerifiedBlobSHA:      item.verifiedKey,
				LastAdditions:            remAdd,
				LastDeletions:            remDel,
				IsBinary:                 remBin,
				ExpectedLastEditedUnixMs: item.rec.LastEditedUnixMs,
			})
		}
	}

	return patches, nil
}

// ==============================
// 私有 Git 批量读写、解析与属性辅助
// ==============================

type fetchedBlob struct {
	found    bool
	isBinary bool
	data     []byte
}

func diffAgainstFetchedBlob(b fetchedBlob, curBytes []byte) (uint32, uint32, bool) {
	if !b.found {
		return ComputeLineDiffStats(nil, curBytes)
	}
	if b.isBinary {
		return 0, 0, true
	}
	return ComputeLineDiffStats(b.data, curBytes)
}

func batchReadBlobs(ctx context.Context, gitCommonDir string, shas []string) map[string]fetchedBlob {
	out := make(map[string]fetchedBlob, len(shas))
	if len(shas) == 0 || strings.TrimSpace(gitCommonDir) == "" {
		return out
	}
	if ctx == nil {
		ctx = context.Background()
	}
	callCtx, cancel := context.WithTimeout(ctx, editDiffGitTimeout)
	defer cancel()

	var stdinBuf bytes.Buffer
	for _, sha := range shas {
		stdinBuf.WriteString(sha)
		stdinBuf.WriteByte('\n')
	}

	cmd := utility.NewHiddenCommandContext(callCtx, "git", "-c", "core.longpaths=true", "--no-optional-locks", "cat-file", "--batch")
	cmd.Dir = gitCommonDir
	cmd.Env = buildEditDiffGitEnv(gitCommonDir, "")
	cmd.Stdin = &stdinBuf

	var stdoutBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	if err := cmd.Run(); err != nil {
		return out
	}

	br := bufio.NewReader(&stdoutBuf)
	for _, requestedSHA := range shas {
		headerLine, err := br.ReadString('\n')
		if err != nil {
			break
		}
		trimmed := strings.TrimRight(headerLine, "\r\n")
		if strings.HasSuffix(trimmed, " missing") {
			out[requestedSHA] = fetchedBlob{found: false}
			continue
		}
		parts := strings.Fields(trimmed)
		if len(parts) < 3 {
			break
		}
		objType := parts[1]
		size, pErr := strconv.ParseInt(parts[2], 10, 64)
		if pErr != nil || size < 0 {
			break
		}
		if objType != "blob" || size > DefaultEditDiffMaxFileBytes {
			if _, cErr := io.CopyN(io.Discard, br, size+1); cErr != nil {
				break
			}
			out[requestedSHA] = fetchedBlob{found: true, isBinary: true}
			continue
		}
		buf := make([]byte, size)
		if _, rErr := io.ReadFull(br, buf); rErr != nil {
			break
		}
		_, _ = br.ReadByte() // 消费记录尾部的 '\n'
		if isBinaryBuffer(buf) {
			out[requestedSHA] = fetchedBlob{found: true, isBinary: true}
		} else {
			out[requestedSHA] = fetchedBlob{found: true, data: buf}
		}
	}
	return out
}

func parsePorcelainV2DirtySet(stdout, relPrefix string) map[string]bool {
	dirty := make(map[string]bool)
	entries := strings.Split(stdout, "\x00")
	for i := 0; i < len(entries); i++ {
		entry := entries[i]
		if entry == "" {
			continue
		}
		var rawPath string
		switch {
		case strings.HasPrefix(entry, "1 "):
			fields := strings.SplitN(entry, " ", 9)
			if len(fields) == 9 {
				rawPath = fields[8]
			}
		case strings.HasPrefix(entry, "2 "):
			fields := strings.SplitN(entry, " ", 10)
			if len(fields) == 10 {
				rawPath = fields[9]
			}
			// -z 模式下重命名条目紧随一个 origPath NUL 段。
			if i+1 < len(entries) {
				i++
				if orig := trimRelPrefix(entries[i], relPrefix); orig != "" {
					dirty[orig] = true
				}
			}
		case strings.HasPrefix(entry, "u "):
			fields := strings.SplitN(entry, " ", 11)
			if len(fields) == 11 {
				rawPath = fields[10]
			}
		case strings.HasPrefix(entry, "? "):
			rawPath = strings.TrimPrefix(entry, "? ")
		}
		if cleaned := trimRelPrefix(rawPath, relPrefix); cleaned != "" {
			dirty[cleaned] = true
		}
	}
	return dirty
}

func trimRelPrefix(p, relPrefix string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if relPrefix != "" {
		p = strings.TrimPrefix(p, relPrefix)
	}
	clean, ok := sanitizeEditDiffRelPath(p)
	if !ok {
		return ""
	}
	return clean
}

func repoHasGitAttributes(repoRoot, topLevel, gitDir string) bool {
	candidates := []string{
		filepath.Join(repoRoot, ".gitattributes"),
	}
	if topLevel != "" && topLevel != repoRoot {
		candidates = append(candidates, filepath.Join(topLevel, ".gitattributes"))
	}
	if gitDir != "" {
		candidates = append(candidates, filepath.Join(gitDir, "info", "attributes"))
	}
	for _, p := range candidates {
		if info, err := os.Stat(p); err == nil && info.Mode().IsRegular() {
			return true
		}
	}
	return false
}

func computeGitAttributesBlobSHA(ctx context.Context, repoRoot, relPath string, content []byte) string {
	// 严格只读（禁止带 -w），按 .gitattributes clean 过滤器计算规范化对象哈希。
	out, _, err := runEditDiffGit(
		ctx, "", repoRoot, bytes.NewReader(content),
		"--no-optional-locks", "hash-object", "--path="+relPath, "--stdin",
	)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(out)
}

func resolveCommonDirForRefOp(ctx context.Context, dir string) string {
	trimmed := strings.TrimSpace(dir)
	if trimmed == "" {
		return ""
	}
	if isGit, _, _, commonDir, err := ResolveGitRepoDirs(ctx, trimmed); err == nil && isGit && commonDir != "" {
		return commonDir
	}
	// 当工作树已被移除但调用方传入的是主仓 .git 或裸库目录时，允许直接探测 HEAD。
	if info, err := os.Stat(filepath.Join(trimmed, "HEAD")); err == nil && info.Mode().IsRegular() {
		if realP, rErr := filepath.EvalSymlinks(trimmed); rErr == nil {
			return filepath.Clean(realP)
		}
		return filepath.Clean(trimmed)
	}
	return ""
}

func deleteGitRefIfPresent(ctx context.Context, gitCommonDir, refName string) {
	if gitCommonDir == "" || refName == "" {
		return
	}
	// 先只读检查引用是否存在，不存在时避免任何写操作（严守 BUG 0162 干净主仓零无谓写 ref）。
	if _, _, err := runEditDiffGit(ctx, gitCommonDir, "", nil, "--no-optional-locks", "show-ref", "--verify", "--quiet", refName); err != nil {
		return
	}
	_, _, _ = runEditDiffGit(ctx, gitCommonDir, "", nil, "update-ref", "-d", refName)
}

func filterExistingBlobs(ctx context.Context, gitCommonDir string, shas []string) []string {
	var stdinBuf bytes.Buffer
	for _, sha := range shas {
		stdinBuf.WriteString(sha)
		stdinBuf.WriteByte('\n')
	}
	out, _, err := runEditDiffGit(ctx, gitCommonDir, "", &stdinBuf, "--no-optional-locks", "cat-file", "--batch-check=%(objecttype)")
	if err != nil {
		return shas
	}
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	keep := make([]string, 0, len(shas))
	for i := 0; i < len(shas) && i < len(lines); i++ {
		if strings.TrimSpace(lines[i]) == "blob" {
			keep = append(keep, shas[i])
		}
	}
	return keep
}

func dedupeHexObjectIDs(raw []string) []string {
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, s := range raw {
		trimmed := strings.ToLower(strings.TrimSpace(s))
		if len(trimmed) < 40 || len(trimmed) > 64 {
			continue
		}
		valid := true
		for i := 0; i < len(trimmed); i++ {
			c := trimmed[i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
				valid = false
				break
			}
		}
		if !valid {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	sort.Strings(out)
	return out
}

func runEditDiffGit(ctx context.Context, gitDir, workTree string, stdin io.Reader, args ...string) (string, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callCtx, cancel := context.WithTimeout(ctx, editDiffGitTimeout)
	defer cancel()

	cmdArgs := make([]string, 0, len(args)+4)
	cmdArgs = append(cmdArgs, "-c", "core.longpaths=true")
	if workTree != "" && gitDir == "" {
		cmdArgs = append(cmdArgs, "-C", workTree)
	}
	cmdArgs = append(cmdArgs, args...)
	cmd := utility.NewHiddenCommandContext(callCtx, "git", cmdArgs...)
	if workTree != "" {
		cmd.Dir = workTree
	} else if gitDir != "" {
		cmd.Dir = gitDir
	}
	cmd.Env = buildEditDiffGitEnv(gitDir, workTree)
	cmd.Stdin = stdin

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if callCtx.Err() != nil {
		err = callCtx.Err()
	}
	return stdout.String(), stderr.String(), err
}

func buildEditDiffGitEnv(gitDir, workTree string) []string {
	env := make([]string, 0, len(os.Environ())+10)
	for _, kv := range os.Environ() {
		switch {
		case strings.HasPrefix(kv, "GIT_DIR="),
			strings.HasPrefix(kv, "GIT_WORK_TREE="),
			strings.HasPrefix(kv, "GIT_INDEX_FILE="),
			strings.HasPrefix(kv, "GIT_OBJECT_DIRECTORY="),
			strings.HasPrefix(kv, "GIT_ALTERNATE_OBJECT_DIRECTORIES="):
			continue
		default:
			env = append(env, kv)
		}
	}
	env = append(env,
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
		"GIT_AUTHOR_NAME=Verdor",
		"GIT_AUTHOR_EMAIL=edit-diff@verdor.local",
		"GIT_COMMITTER_NAME=Verdor",
		"GIT_COMMITTER_EMAIL=edit-diff@verdor.local",
	)
	if gitDir != "" {
		env = append(env, "GIT_DIR="+gitDir)
	}
	if workTree != "" && gitDir != "" {
		env = append(env, "GIT_WORK_TREE="+workTree)
	}
	return env
}
