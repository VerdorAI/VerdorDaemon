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
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出单文件全量差异原文查询接口（design/0103）
// ==============================

const (
	// maxDiffContentsSideBytes 为双栏模式单侧原文硬上限（1.5 MiB）。
	maxDiffContentsSideBytes = 1536 * 1024
	// maxConflictSideBytes 为三栏冲突模式单侧原文硬上限（768 KiB）。
	maxConflictSideBytes = 768 * 1024
	// maxTotalDiffContentsBytes 为整包响应累计文本总字节硬上限（3.0 MiB，留出 Connect-Web ProtoJSON 转义安全余量）。
	maxTotalDiffContentsBytes = 3 * 1024 * 1024
)

// GetFileDiffContents 读取单文件双侧（或未合并冲突三阶段 `:1:`/`:2:`/`:3:`）完整 UTF-8 原文与元信息，
// 专供 JetBrains 风格双栏连接带与三栏合并解决器使用（design/0103）。
//
// 安全与内存红线：
//   - 工作树路径经 [Manager.openWorkspaceForRelative] + [os.Root] 沙盒校验并拒绝符号链接；
//   - Git 对象先经 `ls-files --stage -z` / `ls-tree -z` 拦截 `120000` 符号链接与 `160000` 子模块；
//   - 所有对象体通过 `git cat-file --batch`（stdin 喂入）预检头大小，超限即终止子进程返回 Truncated=true，O(1) 零 OOM；
//   - 每侧正文校验 `isBinaryBuffer || !utf8.Valid`，非 UTF-8 直接标 IsBinary=true，杜绝 Proto3 序列化崩溃；
//   - 本方法无状态且不写入 gitCache LRU，避免 3 MiB 大对象抬高常驻 RSS 与导致 new_sha256 过期。
func (m *Manager) GetFileDiffContents(ctx context.Context, req *corev1.GetFileDiffContentsRequest) (*corev1.GetFileDiffContentsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" || strings.TrimSpace(req.GetRelativePath()) == "" {
		return nil, fmt.Errorf("%w: workspace_root and relative_path are required", contracts.ErrInvalidArgument)
	}

	commitHashRaw := strings.TrimSpace(req.GetCommitHash())
	if commitHashRaw != "" {
		return m.getCommitFileDiffContents(ctx, req, commitHashRaw)
	}
	return m.getWorkspaceFileDiffContents(ctx, req)
}

// ==============================
// 私有实现：历史提交与工作区差异原文读取
// ==============================

func (m *Manager) getCommitFileDiffContents(
	ctx context.Context,
	req *corev1.GetFileDiffContentsRequest,
	commitHashRaw string,
) (*corev1.GetFileDiffContentsResponse, error) {
	commitHash, err := validateCommitHash(commitHashRaw)
	if err != nil {
		return nil, err
	}
	relPath, err := validateCommitDiffPath(req.GetRelativePath())
	if err != nil {
		return nil, err
	}
	oldRelPath := relPath
	if rawOld := strings.TrimSpace(req.GetOldRelativePath()); rawOld != "" {
		oldRelPath, err = validateCommitDiffPath(rawOld)
		if err != nil {
			return nil, err
		}
	}

	rootPath, err := m.ValidateRoot(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, err
	}
	ok, topLevel := m.isGitRepoCached(ctx, rootPath)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !ok {
		return nil, newNotGitRepoError(rootPath)
	}
	if topLevel == "" {
		topLevel = rootPath
	}

	relPrefix := computeTopLevelRelPrefix(topLevel, rootPath)
	topNewPath := joinTopLevelRel(relPrefix, relPath)
	topOldPath := joinTopLevelRel(relPrefix, oldRelPath)

	parents, err := readCommitParentHashes(ctx, topLevel, commitHash)
	if err != nil {
		return nil, err
	}
	parentHash, err := selectCommitParent(parents, req.GetParentIndex())
	if err != nil {
		return nil, err
	}

	sideLimit := clampDiffSideBytes(req.GetMaxSideBytes(), maxDiffContentsSideBytes)
	resp := &corev1.GetFileDiffContentsResponse{
		OldLabel: shortCommitHash(parentHash),
		NewLabel: shortCommitHash(commitHash),
	}

	var oldRes, newRes boundedBlobResult
	if parentHash == "" {
		resp.OldMissing = true
	} else {
		oldRes, err = readGitTreeBlobBounded(ctx, topLevel, parentHash, topOldPath, sideLimit)
		if err != nil {
			return nil, err
		}
		resp.OldMissing = oldRes.missing
	}

	newRes, err = readGitTreeBlobBounded(ctx, topLevel, commitHash, topNewPath, sideLimit)
	if err != nil {
		return nil, err
	}
	resp.NewMissing = newRes.missing

	if oldRes.isBinary || newRes.isBinary {
		resp.IsBinary = true
		return resp, nil
	}
	if oldRes.truncated || newRes.truncated || len(oldRes.data)+len(newRes.data) > maxTotalDiffContentsBytes {
		resp.Truncated = true
		return resp, nil
	}

	resp.OldContent = string(oldRes.data)
	resp.NewContent = string(newRes.data)
	return resp, nil
}

func (m *Manager) getWorkspaceFileDiffContents(
	ctx context.Context,
	req *corev1.GetFileDiffContentsRequest,
) (*corev1.GetFileDiffContentsResponse, error) {
	root, resolvedRel, _, err := m.openWorkspaceForRelative(ctx, req.GetWorkspaceRoot(), req.GetRelativePath(), false)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	ok, topLevel := m.isGitRepoCached(ctx, root.Name())
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !ok {
		return nil, newNotGitRepoError(req.GetWorkspaceRoot())
	}
	if topLevel == "" {
		topLevel = root.Name()
	}

	paths, err := validateGitFiles(root, []string{resolvedRel})
	if err != nil {
		return nil, err
	}
	rel := paths[0]
	relPrefix := computeTopLevelRelPrefix(topLevel, root.Name())
	topRel := joinTopLevelRel(relPrefix, rel)

	statusResp, err := m.GitStatus(ctx, root.Name())
	if err != nil {
		return nil, err
	}
	if !statusResp.GetIsGitRepo() {
		return nil, newNotGitRepoError(req.GetWorkspaceRoot())
	}

	change := findMatchingGitChange(statusResp.GetChanges(), rel, req.GetStaged())
	if change == nil {
		if fresh, freshErr := m.gitStatusFresh(ctx, root.Name()); freshErr == nil && fresh.GetIsGitRepo() {
			change = findMatchingGitChange(fresh.GetChanges(), rel, req.GetStaged())
		}
	}

	// 未合并冲突分支：!staged 且状态为 UU/AA/UD/DU/AU/UA/DD
	if !req.GetStaged() && change != nil && isUnmergedStatus(change.GetStatus()) {
		return readConflictDiffContents(ctx, root, topLevel, rel, topRel, change.GetStatus(), req.GetMaxSideBytes())
	}

	sideLimit := clampDiffSideBytes(req.GetMaxSideBytes(), maxDiffContentsSideBytes)

	// 已暂存分支（HEAD vs Index :0:）：强制只读，new_sha256 必须留空
	if req.GetStaged() {
		oldRel := rel
		if rawOld := strings.TrimSpace(req.GetOldRelativePath()); rawOld != "" {
			oldRel, err = validateCommitDiffPath(rawOld)
			if err != nil {
				return nil, err
			}
		} else if change != nil && strings.TrimSpace(change.GetOldPath()) != "" {
			oldRel, err = validateCommitDiffPath(change.GetOldPath())
			if err != nil {
				return nil, err
			}
		}
		oldTopRel := joinTopLevelRel(relPrefix, oldRel)

		resp := &corev1.GetFileDiffContentsResponse{
			OldLabel: "HEAD",
			NewLabel: "Index",
		}

		headCommit, err := readHeadCommit(ctx, topLevel)
		if err != nil {
			return nil, err
		}

		var oldRes boundedBlobResult
		if headCommit == "" {
			resp.OldMissing = true
		} else {
			oldRes, err = readGitTreeBlobBounded(ctx, topLevel, "HEAD", oldTopRel, sideLimit)
			if err != nil {
				return nil, err
			}
			resp.OldMissing = oldRes.missing
		}

		stages, err := readGitIndexStages(ctx, topLevel, topRel)
		if err != nil {
			return nil, err
		}
		newRes, err := readGitIndexStageBlobBounded(ctx, topLevel, topRel, 0, stages, sideLimit)
		if err != nil {
			return nil, err
		}
		resp.NewMissing = newRes.missing

		if oldRes.isBinary || newRes.isBinary {
			resp.IsBinary = true
			return resp, nil
		}
		if oldRes.truncated || newRes.truncated || len(oldRes.data)+len(newRes.data) > maxTotalDiffContentsBytes {
			resp.Truncated = true
			return resp, nil
		}

		resp.OldContent = string(oldRes.data)
		resp.NewContent = string(newRes.data)
		return resp, nil
	}

	// 统一工作区视图（HEAD vs Worktree 磁盘文件）：自动解析未暂存重命名原路径并提供 new_sha256 供乐观锁校验
	oldRel := rel
	if rawOld := strings.TrimSpace(req.GetOldRelativePath()); rawOld != "" {
		oldRel, err = validateCommitDiffPath(rawOld)
		if err != nil {
			return nil, err
		}
	} else if change != nil && strings.TrimSpace(change.GetOldPath()) != "" {
		oldRel, err = validateCommitDiffPath(change.GetOldPath())
		if err != nil {
			return nil, err
		}
	}
	oldTopRel := joinTopLevelRel(relPrefix, oldRel)

	resp := &corev1.GetFileDiffContentsResponse{
		OldLabel: "HEAD",
		NewLabel: "Worktree",
	}

	headCommit, err := readHeadCommit(ctx, topLevel)
	if err != nil {
		return nil, err
	}

	var oldRes boundedBlobResult
	if headCommit == "" {
		resp.OldMissing = true
	} else {
		oldRes, err = readGitTreeBlobBounded(ctx, topLevel, headCommit, oldTopRel, sideLimit)
		if err != nil {
			return nil, err
		}
		resp.OldMissing = oldRes.missing
	}

	newRes, newSha, err := readWorktreeFileBounded(root, rel, sideLimit)
	if err != nil {
		return nil, err
	}
	resp.NewMissing = newRes.missing

	if oldRes.isBinary || newRes.isBinary {
		resp.IsBinary = true
		return resp, nil
	}
	if oldRes.truncated || newRes.truncated || len(oldRes.data)+len(newRes.data) > maxTotalDiffContentsBytes {
		resp.Truncated = true
		return resp, nil
	}

	resp.OldContent = string(oldRes.data)
	resp.NewContent = string(newRes.data)
	resp.NewSha256 = newSha
	return resp, nil
}

func readConflictDiffContents(
	ctx context.Context,
	root *os.Root,
	topLevel, rel, topRel, conflictStatus string,
	reqMaxSide uint32,
) (*corev1.GetFileDiffContentsResponse, error) {
	sideLimit := clampDiffSideBytes(reqMaxSide, maxConflictSideBytes)
	resp := &corev1.GetFileDiffContentsResponse{
		IsConflict:     true,
		ConflictStatus: conflictStatus,
		OldLabel:       "HEAD",
		NewLabel:       "Worktree",
	}

	stages, err := readGitIndexStages(ctx, topLevel, topRel)
	if err != nil {
		return nil, err
	}

	baseRes, err := readGitIndexStageBlobBounded(ctx, topLevel, topRel, 1, stages, sideLimit)
	if err != nil {
		return nil, err
	}
	oursRes, err := readGitIndexStageBlobBounded(ctx, topLevel, topRel, 2, stages, sideLimit)
	if err != nil {
		return nil, err
	}
	theirsRes, err := readGitIndexStageBlobBounded(ctx, topLevel, topRel, 3, stages, sideLimit)
	if err != nil {
		return nil, err
	}
	workRes, workSha, err := readWorktreeFileBounded(root, rel, sideLimit)
	if err != nil {
		return nil, err
	}

	resp.BaseMissing = baseRes.missing
	resp.OursMissing = oursRes.missing
	resp.TheirsMissing = theirsRes.missing
	resp.NewMissing = workRes.missing

	if baseRes.isBinary || oursRes.isBinary || theirsRes.isBinary || workRes.isBinary {
		resp.IsBinary = true
		return resp, nil
	}

	totalBytes := len(baseRes.data) + len(oursRes.data) + len(theirsRes.data) + len(workRes.data)
	if baseRes.truncated || oursRes.truncated || theirsRes.truncated || workRes.truncated || totalBytes > maxTotalDiffContentsBytes {
		resp.Truncated = true
		return resp, nil
	}

	// is_conflict = true 时明确保持 OldContent 为空，避免与 OursContent 重复翻倍载荷
	resp.BaseContent = string(baseRes.data)
	resp.OursContent = string(oursRes.data)
	resp.TheirsContent = string(theirsRes.data)
	resp.NewContent = string(workRes.data)
	resp.NewSha256 = workSha
	return resp, nil
}

// ==============================
// 私有实现：安全有界 Git 对象与工作树文件读取器
// ==============================

type boundedBlobResult struct {
	data      []byte
	missing   bool
	isBinary  bool
	truncated bool
}

type gitIndexStageEntry struct {
	mode string
	oid  string
}

func clampDiffSideBytes(requested uint32, ceiling int) int {
	if requested == 0 || int(requested) > ceiling {
		return ceiling
	}
	return int(requested)
}

func computeTopLevelRelPrefix(topLevel, rootPath string) string {
	if topLevel == "" || rootPath == "" {
		return ""
	}
	prefix, err := filepath.Rel(topLevel, rootPath)
	if err != nil || prefix == "." || prefix == "" || strings.HasPrefix(prefix, "..") {
		return ""
	}
	return filepath.ToSlash(prefix)
}

func joinTopLevelRel(relPrefix, rel string) string {
	cleanRel := strings.TrimPrefix(filepath.ToSlash(rel), "./")
	if relPrefix == "" {
		return cleanRel
	}
	return path.Join(relPrefix, cleanRel)
}

func shortCommitHash(hash string) string {
	if len(hash) > 8 {
		return hash[:8]
	}
	return hash
}

func findMatchingGitChange(changes []*corev1.GitFileChange, rel string, staged bool) *corev1.GitFileChange {
	var fallback *corev1.GitFileChange
	for _, ch := range changes {
		if ch == nil || ch.GetPath() != rel {
			continue
		}
		if ch.GetStaged() == staged {
			return ch
		}
		if fallback == nil {
			fallback = ch
		}
	}
	return fallback
}

func isUnsupportedGitMode(mode string) bool {
	return mode == "120000" || mode == "160000" || mode == "040000"
}

func isBinaryOrInvalidUTF8(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	if isBinaryBuffer(data) {
		return true
	}
	return !utf8.Valid(data)
}

func readCommitParentHashes(ctx context.Context, topLevel, commitHash string) ([]string, error) {
	stdout, stderr, err := runGit(ctx, topLevel, "--no-optional-locks", "rev-list", "--parents", "-n", "1", commitHash, "--")
	if err != nil {
		return nil, fmt.Errorf("%w: commit %q not found (%s)", contracts.ErrNotFound, commitHash, strings.TrimSpace(stderr))
	}
	fields := strings.Fields(strings.TrimSpace(stdout))
	if len(fields) <= 1 {
		return nil, nil
	}
	return fields[1:], nil
}

// readGitIndexStages 通过 `git ls-files --stage -z -- <topRel>` 精确读取各阶段（0/1/2/3）的 mode 与 oid。
func readGitIndexStages(ctx context.Context, topLevel, topRel string) (map[int]gitIndexStageEntry, error) {
	stdout, stderr, err := runGit(ctx, topLevel, "--no-optional-locks", "ls-files", "--stage", "-z", "--", topRel)
	if err != nil {
		return nil, fmt.Errorf("git ls-files --stage failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	stages := make(map[int]gitIndexStageEntry)
	for _, record := range strings.Split(stdout, "\x00") {
		if record == "" {
			continue
		}
		meta, filePath, ok := strings.Cut(record, "\t")
		if !ok || filePath != topRel {
			continue
		}
		fields := strings.Fields(meta)
		if len(fields) < 3 {
			continue
		}
		stageNum, convErr := strconv.Atoi(fields[2])
		if convErr != nil {
			continue
		}
		stages[stageNum] = gitIndexStageEntry{
			mode: fields[0],
			oid:  fields[1],
		}
	}
	return stages, nil
}

// readGitTreeBlobBounded 先以 `ls-tree -z` 校验对象类型与模式（拦截软链 120000 与子模块 160000），
// 再经 `cat-file --batch` 预检头大小后安全读取正文。
func readGitTreeBlobBounded(
	ctx context.Context,
	topLevel, rev, topRel string,
	maxBytes int,
) (boundedBlobResult, error) {
	stdout, stderr, err := runGit(ctx, topLevel, "--no-optional-locks", "ls-tree", "-z", rev, "--", topRel)
	if err != nil {
		return boundedBlobResult{}, fmt.Errorf("git ls-tree failed: %w (%s)", err, strings.TrimSpace(stderr))
	}
	for _, record := range strings.Split(stdout, "\x00") {
		if record == "" {
			continue
		}
		meta, filePath, ok := strings.Cut(record, "\t")
		if !ok || filePath != topRel {
			continue
		}
		fields := strings.Fields(meta)
		if len(fields) < 3 {
			continue
		}
		mode, objType, oid := fields[0], fields[1], fields[2]
		if isUnsupportedGitMode(mode) || objType != "blob" {
			return boundedBlobResult{isBinary: true}, nil
		}
		return gitCatFileBatchBounded(ctx, topLevel, oid, maxBytes)
	}
	return boundedBlobResult{missing: true}, nil
}

func readGitIndexStageBlobBounded(
	ctx context.Context,
	topLevel, topRel string,
	stage int,
	stages map[int]gitIndexStageEntry,
	maxBytes int,
) (boundedBlobResult, error) {
	entry, exists := stages[stage]
	if !exists {
		return boundedBlobResult{missing: true}, nil
	}
	if isUnsupportedGitMode(entry.mode) {
		return boundedBlobResult{isBinary: true}, nil
	}
	spec := entry.oid
	if spec == "" {
		spec = fmt.Sprintf(":%d:%s", stage, topRel)
	}
	return gitCatFileBatchBounded(ctx, topLevel, spec, maxBytes)
}

// gitCatFileBatchBounded 通过 `git cat-file --batch`（经 stdin 传入对象标识）在读取正文前先校验
// `<oid> <type> <size>` 头部大小；超过 maxBytes 立即取消子进程，杜绝超大对象导致 Daemon OOM。
func gitCatFileBatchBounded(
	ctx context.Context,
	topLevel, objectSpec string,
	maxBytes int,
) (boundedBlobResult, error) {
	if strings.ContainsAny(objectSpec, "\r\n\x00") {
		return boundedBlobResult{}, fmt.Errorf("%w: invalid git object spec", contracts.ErrInvalidArgument)
	}

	cmdCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	cmd := exec.CommandContext(cmdCtx, "git", "--no-optional-locks", "cat-file", "--batch")
	cmd.Dir = topLevel
	cmd.Stdin = strings.NewReader(objectSpec + "\n")

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return boundedBlobResult{}, fmt.Errorf("git cat-file pipe failed: %w", err)
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		return boundedBlobResult{}, fmt.Errorf("git cat-file start failed: %w", err)
	}

	reader := bufio.NewReader(stdoutPipe)
	headerLine, readErr := reader.ReadString('\n')
	if readErr != nil {
		cancel()
		_ = stdoutPipe.Close()
		_ = cmd.Wait()
		if ctx.Err() != nil {
			return boundedBlobResult{}, ctx.Err()
		}
		return boundedBlobResult{}, fmt.Errorf("git cat-file header read failed: %w (%s)", readErr, strings.TrimSpace(stderrBuf.String()))
	}

	header := strings.TrimRight(headerLine, "\r\n")
	if strings.HasSuffix(header, " missing") {
		_ = stdoutPipe.Close()
		_ = cmd.Wait()
		return boundedBlobResult{missing: true}, nil
	}

	parts := strings.Fields(header)
	if len(parts) < 3 {
		cancel()
		_ = stdoutPipe.Close()
		_ = cmd.Wait()
		return boundedBlobResult{}, fmt.Errorf("unexpected git cat-file header %q", header)
	}

	objType := parts[1]
	objSize, convErr := strconv.ParseInt(parts[2], 10, 64)
	if convErr != nil || objSize < 0 {
		cancel()
		_ = stdoutPipe.Close()
		_ = cmd.Wait()
		return boundedBlobResult{}, fmt.Errorf("invalid git cat-file size in header %q", header)
	}

	if objType != "blob" {
		cancel()
		_ = stdoutPipe.Close()
		_ = cmd.Wait()
		return boundedBlobResult{isBinary: true}, nil
	}

	if objSize > int64(maxBytes) {
		cancel()
		_ = stdoutPipe.Close()
		_ = cmd.Wait()
		return boundedBlobResult{truncated: true}, nil
	}

	buf := make([]byte, int(objSize))
	if objSize > 0 {
		if _, err := io.ReadFull(reader, buf); err != nil {
			cancel()
			_ = stdoutPipe.Close()
			_ = cmd.Wait()
			return boundedBlobResult{}, fmt.Errorf("git cat-file body read failed: %w", err)
		}
	}

	_ = stdoutPipe.Close()
	if waitErr := cmd.Wait(); waitErr != nil && ctx.Err() != nil {
		return boundedBlobResult{}, ctx.Err()
	}

	if isBinaryOrInvalidUTF8(buf) {
		return boundedBlobResult{isBinary: true}, nil
	}
	return boundedBlobResult{data: buf}, nil
}

// readWorktreeFileBounded 经 os.Root 安全读取工作树磁盘常规文件（拒绝符号链接），
// 先校验 Lstat 大小再以 io.LimitReader 读取并计算 SHA-256。
func readWorktreeFileBounded(root *os.Root, rel string, maxBytes int) (boundedBlobResult, string, error) {
	info, err := root.Lstat(rel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return boundedBlobResult{missing: true}, "", nil
		}
		return boundedBlobResult{}, "", workspacePathError(err)
	}
	if !info.Mode().IsRegular() {
		return boundedBlobResult{isBinary: true}, "", nil
	}
	if info.Size() > int64(maxBytes) {
		return boundedBlobResult{truncated: true}, "", nil
	}

	file, err := root.Open(rel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return boundedBlobResult{missing: true}, "", nil
		}
		return boundedBlobResult{}, "", workspacePathError(err)
	}
	defer file.Close()

	buf, err := io.ReadAll(io.LimitReader(file, int64(maxBytes)+1))
	if err != nil {
		return boundedBlobResult{}, "", fmt.Errorf("read worktree file %q failed: %w", rel, err)
	}
	if len(buf) > maxBytes {
		return boundedBlobResult{truncated: true}, "", nil
	}
	if isBinaryOrInvalidUTF8(buf) {
		return boundedBlobResult{isBinary: true}, "", nil
	}

	sum := sha256.Sum256(buf)
	return boundedBlobResult{data: buf}, hex.EncodeToString(sum[:]), nil
}
