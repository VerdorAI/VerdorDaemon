package workspace

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/git-pkgs/gitignore"
)

// ==============================
// 导出文件系统查询
// ==============================

// ListDirectory 返回相对目录的单层条目，按目录优先与名称排序，最多返回 2,000 条。
// 空 relativeDir 表示工作区根。includeIgnored 控制是否保留带忽略标记的条目。
func (m *Manager) ListDirectory(ctx context.Context, workspaceRoot, relativeDir string, includeIgnored bool) (*corev1.ListDirectoryResponse, error) {
	root, dir, mountPrefix, err := m.openWorkspaceForRelative(ctx, workspaceRoot, relativeDir, true)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	entries, err := readWorkspaceDirectory(root, dir)
	if err != nil {
		return nil, err
	}
	matcher, err := m.directoryIgnoreMatcherCached(root, dir)
	if err != nil {
		return nil, err
	}
	// ListDirectory 与完整 GitStatus 解耦：仅消费已有只读祖先徽标快照（零同步 git fork、零重复冒泡）。
	// 若当前目录处于健康 Git watcher 下且快照缺失或已过期，仅非阻塞触发一次后台异步预热。
	gitStatuses, hit, stale := m.gitCache.peekStatusSnapshot(root.Name())
	if (!hit || stale) && m.isRootWatched(root.Name()) {
		watchedRoot := root.Name()
		m.gitCache.warmIfIdle(watchedRoot, func(warmCtx context.Context) (*corev1.GetGitStatusResponse, error) {
			return m.computeGitStatus(warmCtx, watchedRoot)
		})
	}

	type resolvedEntry struct {
		name  string
		rel   string
		info  fs.FileInfo
		isDir bool
	}
	resolved := make([]resolvedEntry, 0, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !utf8.ValidString(entry.Name()) {
			continue
		}
		rel := path.Join(dir, entry.Name())
		info, err := root.Lstat(rel)
		if err != nil {
			// 单条目遇瞬时消失、无权、I/O 或软链环路错误时局部跳过，绝不中断整层目录列举（design/0102）。
			if isSkippableDirEntryError(err) {
				continue
			}
			return nil, workspacePathError(err)
		}
		isDir := info.IsDir()
		// 若条目为相对符号链接且目标经 os.Root 沙盒校验仍落在当前授权根内的目录，则按目录返回以支持文件树展开。
		// 若符号链接悬空或指向工作区外（os.Root 返回越界错误），不中断目录列举，维持 isDir=false 并在读取时由沙盒拦截。
		if !isDir && info.Mode()&os.ModeSymlink != 0 {
			if targetInfo, statErr := root.Stat(rel); statErr == nil && targetInfo.IsDir() {
				isDir = true
			}
		}
		resolved = append(resolved, resolvedEntry{
			name:  entry.Name(),
			rel:   rel,
			info:  info,
			isDir: isDir,
		})
	}

	sort.Slice(resolved, func(i, j int) bool {
		first, second := resolved[i], resolved[j]
		if first.isDir != second.isDir {
			return first.isDir
		}
		firstName, secondName := strings.ToLower(first.name), strings.ToLower(second.name)
		if firstName == secondName {
			return first.name < second.name
		}
		return firstName < secondName
	})

	resp := &corev1.ListDirectoryResponse{}
	for _, item := range resolved {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ignored := isIgnoredWorkspacePath(matcher, item.rel, item.isDir)
		if ignored && !includeIgnored {
			continue
		}
		if len(resp.Entries) == maxDirectoryEntries {
			resp.Truncated = true
			break
		}

		entryPath := item.rel
		if mountPrefix != "" {
			entryPath = path.Join(mountPrefix, item.rel)
		}
		resp.Entries = append(resp.Entries, &corev1.DirectoryEntry{
			Name: item.name, Path: entryPath, IsDir: item.isDir,
			SizeBytes: uint64(item.info.Size()), ModTimeUnixMs: item.info.ModTime().UnixMilli(),
			IsIgnored: ignored, GitStatus: gitStatuses[item.rel],
		})
	}
	return resp, nil
}

// ReadWorkspaceFile 读取常规文件的 SHA-256 与预览内容。文本按字节偏移分页，
// 每页最多 256 KiB；启用 allowBinaryImage 时可返回不超过 2 MiB 的完整白名单位图。
// 其余二进制文件仅返回元数据。文本页尾停在完整 UTF-8 字符处。
func (m *Manager) ReadWorkspaceFile(ctx context.Context, workspaceRoot, relativePath string, offsetBytes, maxBytes uint32, allowBinaryImage bool) (*corev1.ReadWorkspaceFileResponse, error) {
	root, rel, _, err := m.openWorkspaceForRelative(ctx, workspaceRoot, relativePath, false)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	file, err := openRegularWorkspaceFile(root, rel)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	return readRegularFilePreview(ctx, file, rel, offsetBytes, maxBytes, allowBinaryImage)
}

// WriteWorkspaceFile 在工作区边界内将 UTF-8 文本原子写回常规文件。
//
// 严格通过 os.OpenRoot 限制边界、拒绝符号链接与目录，并按规范化物理目标路径加进程内互斥锁，
// 确保多挂载别名或软链根指向同一真实文件时的并发写回严格串行执行。
// 在锁内复核目标存在性与 expectedSHA256 乐观锁：
//   - 当目标不存在时，仅在 opts.CreateIfMissing 且（expectedSHA256 为空或 opts.ForceOverwrite）时允许新建；
//   - 当目标已存在且 !opts.ForceOverwrite，若 expectedSHA256 不匹配（或 CreateIfMissing 并发创建时目标已被他人抢先创建），
//     返回 conflict=true 及最新磁盘文本与摘要而不覆盖文件；
//   - 写盘采用同目录临时文件 Write + Sync + Close + Rename 原子替换，任何失败均清理临时文件。
func (m *Manager) WriteWorkspaceFile(
	ctx context.Context,
	workspaceRoot, relativePath, textContent, expectedSHA256 string,
	opts contracts.WriteWorkspaceFileOptions,
) (*corev1.WriteWorkspaceFileResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	payload := []byte(textContent)
	if len(payload) > maxWriteTextBytes {
		return nil, fmt.Errorf("%w: file content exceeds %d bytes limit", contracts.ErrInvalidArgument, maxWriteTextBytes)
	}
	if !utf8.Valid(payload) || bytes.IndexByte(payload, 0) >= 0 {
		return nil, fmt.Errorf("%w: file content must be valid UTF-8 text without NUL bytes", contracts.ErrInvalidArgument)
	}

	root, rel, _, err := m.openWorkspaceForRelative(ctx, workspaceRoot, relativePath, false)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	realRoot, evalErr := filepath.EvalSymlinks(root.Name())
	if evalErr != nil {
		realRoot = filepath.Clean(root.Name())
	}
	lockKey := filepath.Join(realRoot, filepath.FromSlash(rel))
	unlock := m.fileWrites.lock(lockKey)
	defer unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// 校验所有已存在祖先目录段不得为符号链接或非目录，阻断借道父软链写入。
	parentDir := path.Dir(rel)
	if parentDir != "." {
		var cur string
		for _, seg := range strings.Split(parentDir, "/") {
			cur = path.Join(cur, seg)
			pinfo, perr := root.Lstat(cur)
			if errors.Is(perr, os.ErrNotExist) {
				break
			}
			if perr != nil {
				return nil, workspacePathError(perr)
			}
			if pinfo.Mode()&os.ModeSymlink != 0 {
				return nil, fmt.Errorf("%w: refusing to write through symlink directory %q", os.ErrPermission, cur)
			}
			if !pinfo.IsDir() {
				return nil, fmt.Errorf("%w: parent path %q is not a directory", contracts.ErrInvalidArgument, cur)
			}
		}
	}

	expected := strings.ToLower(strings.TrimSpace(expectedSHA256))
	var (
		existed bool
		perm    fs.FileMode = 0o644
	)

	linfo, err := root.Lstat(rel)
	if errors.Is(err, os.ErrNotExist) {
		if !opts.CreateIfMissing || (expected != "" && !opts.ForceOverwrite) {
			return nil, workspacePathError(err)
		}
		if parentDir != "." {
			if mkErr := root.MkdirAll(parentDir, 0o755); mkErr != nil {
				return nil, workspacePathError(mkErr)
			}
		}
	} else if err != nil {
		return nil, workspacePathError(err)
	} else {
		if linfo.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("%w: refusing to write through symlink %q", os.ErrPermission, rel)
		}
		if !linfo.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: %q is not a regular file", contracts.ErrInvalidArgument, rel)
		}
		existed = true
		if existingPerm := linfo.Mode().Perm(); existingPerm != 0 {
			perm = existingPerm
		}

		if !opts.ForceOverwrite && (expected != "" || opts.CreateIfMissing) {
			existingFile, openErr := root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
			if openErr != nil {
				return nil, workspacePathError(openErr)
			}
			actualInfo, statErr := existingFile.Stat()
			if statErr != nil {
				_ = existingFile.Close()
				return nil, workspacePathError(statErr)
			}
			if !actualInfo.Mode().IsRegular() || !os.SameFile(linfo, actualInfo) {
				_ = existingFile.Close()
				return nil, fmt.Errorf("%w: refusing to write target %q after concurrent file replacement", os.ErrPermission, rel)
			}
			currentHash, currentBytes, latestText, readErr := readWorkspaceFileForConflict(ctx, existingFile)
			_ = existingFile.Close()
			if readErr != nil {
				return nil, readErr
			}
			if expected == "" || strings.ToLower(currentHash) != expected {
				return &corev1.WriteWorkspaceFileResponse{
					TotalBytes:        uint64(currentBytes),
					Sha256:            currentHash,
					ModTimeUnixMs:     actualInfo.ModTime().UnixMilli(),
					Conflict:          true,
					LatestTextContent: latestText,
					LatestSha256:      currentHash,
				}, nil
			}
		}
	}

	tmpRel, err := workspaceTempSiblingPath(rel)
	if err != nil {
		return nil, err
	}
	tmpFile, err := root.OpenFile(tmpRel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return nil, workspacePathError(err)
	}
	renamed := false
	defer func() {
		if !renamed {
			_ = root.Remove(tmpRel)
		}
	}()

	if existed {
		if err := tmpFile.Chmod(perm); err != nil {
			_ = tmpFile.Close()
			return nil, workspacePathError(err)
		}
	}
	if _, err := tmpFile.Write(payload); err != nil {
		_ = tmpFile.Close()
		return nil, workspacePathError(err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return nil, workspacePathError(err)
	}
	if err := tmpFile.Close(); err != nil {
		return nil, workspacePathError(err)
	}
	if err := root.Rename(tmpRel, rel); err != nil {
		return nil, workspacePathError(err)
	}
	renamed = true

	var modTimeUnixMs int64
	if statInfo, statErr := root.Lstat(rel); statErr == nil {
		modTimeUnixMs = statInfo.ModTime().UnixMilli()
	}

	m.gitCache.invalidateStatus(root.Name())
	m.NotifyDiffChanged(WorkspaceDiffChangeEvent{
		WorkspaceRoot: root.Name(),
		ChangedPaths:  []string{rel},
		GitChanged:    true,
	})
	m.notifyLocalMutation(root.Name())

	sum := sha256.Sum256(payload)
	return &corev1.WriteWorkspaceFileResponse{
		TotalBytes:    uint64(len(payload)),
		Sha256:        hex.EncodeToString(sum[:]),
		ModTimeUnixMs: modTimeUnixMs,
		Conflict:      false,
	}, nil
}

// ReadExternalFile 读取选中工作区之外外部常规文件的受控只读预览与元数据。
// 支持宿主机绝对路径与 ~/ 家目录展开，严格校验目标为常规文件（拒绝目录、设备与 FIFO 等），
// 并沿用与 ReadWorkspaceFile 一致的 256 KiB UTF-8 安全分页与 2 MiB 白名单位图上限。
func (m *Manager) ReadExternalFile(ctx context.Context, targetPath string, offsetBytes, maxBytes uint32, allowBinaryImage bool) (*corev1.ReadExternalFileResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resolved, err := resolveExternalRegularFilePath(targetPath)
	if err != nil {
		return nil, err
	}

	parentRoot, err := os.OpenRoot(filepath.Dir(resolved))
	if err != nil {
		return nil, workspacePathError(err)
	}
	defer parentRoot.Close()

	file, err := openRegularWorkspaceFile(parentRoot, filepath.Base(resolved))
	if err != nil {
		return nil, err
	}
	defer file.Close()

	preview, err := readRegularFilePreview(ctx, file, filepath.Base(resolved), offsetBytes, maxBytes, allowBinaryImage)
	if err != nil {
		return nil, err
	}
	return &corev1.ReadExternalFileResponse{
		TextContent:  preview.TextContent,
		BinaryData:   preview.BinaryData,
		Truncated:    preview.Truncated,
		IsBinary:     preview.IsBinary,
		DetectedMime: preview.DetectedMime,
		TotalBytes:   preview.TotalBytes,
		Sha256:       preview.Sha256,
		ResolvedPath: filepath.ToSlash(resolved),
	}, nil
}

func readRegularFilePreview(ctx context.Context, file *os.File, fileName string, offsetBytes, maxBytes uint32, allowBinaryImage bool) (*corev1.ReadWorkspaceFileResponse, error) {
	var probe [512]byte
	probeSize, err := file.ReadAt(probe[:], 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	prefix := probe[:probeSize]
	mime := http.DetectContentType(prefix)
	isImage := safeBitmapMIME(mime)
	isSVG := strings.EqualFold(path.Ext(fileName), ".svg") &&
		(strings.HasPrefix(mime, "text/") || mime == "application/octet-stream")

	hash, total, validText, err := inspectWorkspaceFile(ctx, file, !isImage && (isSVG || strings.HasPrefix(mime, "text/")))
	if err != nil {
		return nil, err
	}
	if isSVG && validText {
		mime = "image/svg+xml"
	}
	resp := &corev1.ReadWorkspaceFileResponse{
		DetectedMime: mime, TotalBytes: uint64(total), Sha256: hash, IsBinary: !validText,
	}
	if resp.IsBinary {
		if allowBinaryImage && isImage && total <= maxImageBytes {
			resp.BinaryData = make([]byte, total)
			if _, err := file.ReadAt(resp.BinaryData, 0); err != nil {
				return nil, err
			}
			if !safeBitmapMIME(http.DetectContentType(resp.BinaryData)) {
				return nil, fmt.Errorf("%w: image changed during preview", contracts.ErrPreconditionFailed)
			}
		} else if allowBinaryImage && isImage {
			resp.Truncated = true
		}
		return resp, nil
	}

	offset := int64(offsetBytes)
	if offset >= total {
		return resp, nil
	}
	page := make([]byte, min(total-offset, int64(byteLimit(maxBytes, maxTextBytes))))
	if _, err := file.ReadAt(page, offset); err != nil {
		return nil, err
	}
	for offset > 0 && len(page) > 0 && !utf8.RuneStart(page[0]) {
		page = page[1:]
		offset++
	}
	size := utility.CompleteUTF8Prefix(page)
	resp.Truncated = offset+int64(size) < total
	if !utf8.Valid(page[:size]) || bytes.IndexByte(page, 0) >= 0 {
		resp.IsBinary = true
		return resp, nil
	}
	resp.TextContent = string(page[:size])
	return resp, nil
}

func resolveExternalRegularFilePath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, '\x00') {
		return "", fmt.Errorf("%w: external file path is required", contracts.ErrInvalidArgument)
	}
	if trimmed == "~" || strings.HasPrefix(trimmed, "~/") || strings.HasPrefix(trimmed, "~\\") {
		homeDir, err := os.UserHomeDir()
		if err != nil || strings.TrimSpace(homeDir) == "" {
			return "", fmt.Errorf("%w: resolve user home directory: %v", contracts.ErrInvalidArgument, err)
		}
		if trimmed == "~" {
			trimmed = homeDir
		} else {
			trimmed = filepath.Join(homeDir, filepath.FromSlash(trimmed[2:]))
		}
	} else if strings.HasPrefix(trimmed, "~") {
		return "", fmt.Errorf("%w: unsupported tilde syntax in path %q", contracts.ErrInvalidArgument, raw)
	}

	cleaned := filepath.Clean(trimmed)
	if !filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("%w: external file path %q must be absolute", contracts.ErrInvalidArgument, raw)
	}
	resolved, err := filepath.EvalSymlinks(cleaned)
	if err != nil {
		return "", workspacePathError(err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", workspacePathError(err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%w: %q is not a regular file", contracts.ErrInvalidArgument, resolved)
	}
	return resolved, nil
}

// ==============================
// 私有路径边界与文件预览辅助
// ==============================

const (
	maxDirectoryEntries = 2_000
	maxTextBytes        = 256 * 1024
	maxWriteTextBytes   = 8 * 1024 * 1024
	maxImageBytes       = 2 * 1024 * 1024
	maxIgnoreFileBytes  = 1024 * 1024
)

func workspacePath(rel string, allowRoot bool) (string, error) {
	if allowRoot && (rel == "" || rel == ".") {
		return ".", nil
	}
	if rel == "" || strings.ContainsAny(rel, "\\\x00") || strings.HasPrefix(rel, "/") {
		return "", fmt.Errorf("%w: invalid workspace-relative path %q", contracts.ErrInvalidArgument, rel)
	}
	// 纯词法归一化仓内相对路径（支持 "./a/b"、"a/sub/../b"），但只要向上越出工作区根即立刻拒绝。
	var stack []string
	for _, seg := range strings.Split(rel, "/") {
		switch seg {
		case "", ".":
			continue
		case "..":
			if len(stack) == 0 {
				return "", fmt.Errorf("%w: invalid workspace-relative path %q", contracts.ErrInvalidArgument, rel)
			}
			stack = stack[:len(stack)-1]
		default:
			stack = append(stack, seg)
		}
	}
	if len(stack) == 0 {
		if allowRoot {
			return ".", nil
		}
		return "", fmt.Errorf("%w: invalid workspace-relative path %q", contracts.ErrInvalidArgument, rel)
	}
	cleaned := strings.Join(stack, "/")
	if !fs.ValidPath(cleaned) || !filepath.IsLocal(cleaned) {
		return "", fmt.Errorf("%w: invalid workspace-relative path %q", contracts.ErrInvalidArgument, rel)
	}
	return cleaned, nil
}

func (m *Manager) openWorkspace(ctx context.Context, workspaceRoot string) (*os.Root, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return nil, err
	}
	handle, err := os.OpenRoot(root)
	return handle, workspacePathError(err)
}

// openWorkspaceForRelative 解析虚拟投影路径并针对目标真实挂载根独立开启 os.OpenRoot，
// 返回真实根句柄、规范化后的仓内相对路径与可选的挂载别名前缀。
func (m *Manager) openWorkspaceForRelative(
	ctx context.Context,
	workspaceRoot string,
	relativePath string,
	allowRoot bool,
) (*os.Root, string, string, error) {
	realRoot, rel, mountPrefix, err := m.resolveAuthorizedTarget(ctx, workspaceRoot, relativePath, allowRoot)
	if err != nil {
		return nil, "", "", err
	}
	handle, err := os.OpenRoot(realRoot)
	if err != nil {
		return nil, "", "", workspacePathError(err)
	}
	return handle, rel, mountPrefix, nil
}

// openWorkspaceForRelativeList 支持一次操作多个相对路径（如 Stage/Discard/Watch）：
// 若 workspaceRoot 指向虚拟投影父目录，则校验所有相对路径同属单一已授权活跃挂载并剥离别名前缀，
// 再对目标真实根独立开启 os.OpenRoot。
func (m *Manager) openWorkspaceForRelativeList(
	ctx context.Context,
	workspaceRoot string,
	relPaths []string,
	allowRoot bool,
) (*os.Root, []string, error) {
	if len(relPaths) == 0 {
		root, err := m.openWorkspace(ctx, workspaceRoot)
		return root, nil, err
	}
	var (
		sharedRealRoot string
		adjusted       = make([]string, 0, len(relPaths))
	)
	for _, p := range relPaths {
		realRoot, rel, _, err := m.resolveAuthorizedTarget(ctx, workspaceRoot, p, allowRoot)
		if err != nil {
			return nil, nil, err
		}
		if sharedRealRoot == "" {
			sharedRealRoot = realRoot
		} else if sharedRealRoot != realRoot {
			return nil, nil, fmt.Errorf("%w: paths span multiple mounted repositories", contracts.ErrInvalidArgument)
		}
		adjusted = append(adjusted, rel)
	}
	handle, err := os.OpenRoot(sharedRealRoot)
	if err != nil {
		return nil, nil, workspacePathError(err)
	}
	return handle, adjusted, nil
}

// os.Root 的边界错误没有导出的哨兵，保留原错误并统一映射为权限拒绝。
func workspacePathError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("%w: %w", contracts.ErrNotFound, err)
	case errors.Is(err, syscall.ENOTDIR), errors.Is(err, syscall.ELOOP):
		return fmt.Errorf("%w: %w", contracts.ErrInvalidArgument, err)
	case strings.Contains(err.Error(), "path escapes from parent"):
		return fmt.Errorf("%w: %w", os.ErrPermission, err)
	default:
		return err
	}
}

func openRegularWorkspaceFile(root *os.Root, rel string) (*os.File, error) {
	info, err := root.Stat(rel)
	if err != nil {
		return nil, workspacePathError(err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %q is not a regular file", contracts.ErrInvalidArgument, rel)
	}
	file, err := root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, workspacePathError(err)
	}
	actual, err := file.Stat()
	if err != nil || !actual.Mode().IsRegular() {
		file.Close()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %q is not a regular file", contracts.ErrInvalidArgument, rel)
	}
	return file, nil
}

func readWorkspaceDirectory(root *os.Root, rel string) ([]fs.DirEntry, error) {
	file, err := root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, workspacePathError(err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: %q is not a directory", contracts.ErrInvalidArgument, rel)
	}
	return file.ReadDir(-1)
}

type ignoreFileStamp struct {
	rel     string
	exists  bool
	size    int64
	modNano int64
}

type ignoreMatcherEntry struct {
	stamps  []ignoreFileStamp
	matcher *gitignore.Matcher
}

// ignoreMatcherCache 缓存每个 (workspaceRoot, relativeDir) 编译后的并发安全 *gitignore.Matcher，
// 仅在相关 .gitignore / .git/info/exclude 文件指纹变动时重新读取并编译规则。
type ignoreMatcherCache struct {
	mu      sync.Mutex
	entries map[string]ignoreMatcherEntry
}

const maxIgnoreMatcherCacheEntries = 512

func (c *ignoreMatcherCache) lookup(key string, stamps []ignoreFileStamp) (*gitignore.Matcher, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok || len(entry.stamps) != len(stamps) {
		return nil, false
	}
	for i := range stamps {
		if entry.stamps[i] != stamps[i] {
			return nil, false
		}
	}
	return entry.matcher, true
}

func (c *ignoreMatcherCache) store(key string, stamps []ignoreFileStamp, matcher *gitignore.Matcher) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]ignoreMatcherEntry)
	}
	if len(c.entries) >= maxIgnoreMatcherCacheEntries {
		clear(c.entries)
	}
	c.entries[key] = ignoreMatcherEntry{
		stamps:  stamps,
		matcher: matcher,
	}
}

func (c *ignoreMatcherCache) evictRoot(root string) {
	if root == "" {
		return
	}
	prefix := root + "\x00"
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.entries {
		if strings.HasPrefix(key, prefix) {
			delete(c.entries, key)
		}
	}
}

func (m *Manager) directoryIgnoreMatcherCached(root *os.Root, dir string) (*gitignore.Matcher, error) {
	// 先轻量探测候选 ignore 文件的 Lstat 指纹；若命中缓存直接复用并发安全的 matcher。
	candidates := make([]string, 0, 4)
	if info, err := root.Lstat(".git"); err == nil && info.IsDir() {
		candidates = append(candidates, ".git/info/exclude")
	}
	candidates = append(candidates, ".gitignore")
	if dir != "." {
		var scope string
		for _, part := range strings.Split(dir, "/") {
			scope = path.Join(scope, part)
			candidates = append(candidates, path.Join(scope, ".gitignore"))
		}
	}

	stamps := make([]ignoreFileStamp, 0, len(candidates))
	for _, rel := range candidates {
		info, err := root.Lstat(rel)
		if errors.Is(err, os.ErrNotExist) || isSkippableDirEntryError(err) {
			stamps = append(stamps, ignoreFileStamp{rel: rel, exists: false})
			continue
		}
		if err != nil {
			return nil, workspacePathError(err)
		}
		if !info.Mode().IsRegular() || info.Size() > maxIgnoreFileBytes {
			stamps = append(stamps, ignoreFileStamp{rel: rel, exists: false})
			continue
		}
		stamps = append(stamps, ignoreFileStamp{
			rel:     rel,
			exists:  true,
			size:    info.Size(),
			modNano: info.ModTime().UnixNano(),
		})
	}

	cacheKey := root.Name() + "\x00" + dir
	if cached, ok := m.ignoreCache.lookup(cacheKey, stamps); ok {
		return cached, nil
	}
	matcher, err := directoryIgnoreMatcher(root, dir)
	if err != nil {
		return nil, err
	}
	m.ignoreCache.store(cacheKey, stamps, matcher)
	return matcher, nil
}

// isSkippableDirEntryError 判断单条目 Lstat 或 .gitignore 读取错误是否可局部跳过而不中断列举（design/0102）。
func isSkippableDirEntryError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, os.ErrNotExist) ||
		errors.Is(err, os.ErrPermission) ||
		errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.EPERM) ||
		errors.Is(err, syscall.EIO) ||
		errors.Is(err, syscall.ELOOP) ||
		errors.Is(err, syscall.ENOENT)
}

func directoryIgnoreMatcher(root *os.Root, dir string) (*gitignore.Matcher, error) {
	matcher := gitignore.New("")
	load := func(name, scope string) error {
		info, err := root.Lstat(name)
		if errors.Is(err, os.ErrNotExist) || isSkippableDirEntryError(err) {
			return nil
		}
		if err != nil {
			return workspacePathError(err)
		}
		if !info.Mode().IsRegular() || info.Size() > maxIgnoreFileBytes {
			return nil
		}
		file, err := openRegularWorkspaceFile(root, name)
		if errors.Is(err, contracts.ErrNotFound) || isSkippableDirEntryError(err) {
			return nil
		}
		if err != nil {
			return err
		}
		defer file.Close()
		data, exceeded, err := utility.ReadLimited(file, maxIgnoreFileBytes)
		if err != nil {
			if isSkippableDirEntryError(err) {
				return nil
			}
			return err
		}
		if !exceeded {
			matcher.AddPatterns(data, scope)
		}
		return nil
	}

	if info, err := root.Lstat(".git"); err == nil && info.IsDir() {
		if err := load(".git/info/exclude", ""); err != nil {
			return nil, err
		}
	}
	if err := load(".gitignore", ""); err != nil {
		return nil, err
	}
	if dir != "." {
		var scope string
		for _, part := range strings.Split(dir, "/") {
			scope = path.Join(scope, part)
			if isIgnoredWorkspacePath(matcher, scope, true) {
				break
			}
			if err := load(path.Join(scope, ".gitignore"), scope); err != nil {
				return nil, err
			}
		}
	}
	return matcher, nil
}

func isIgnoredWorkspacePath(matcher *gitignore.Matcher, rel string, isDir bool) bool {
	parts := strings.Split(rel, "/")
	var current string
	for i, part := range parts {
		current = path.Join(current, part)
		directory := i < len(parts)-1 || isDir
		_, skipped := skippedDirs[part]
		if part == ".git" || (directory && skipped) || matcher.MatchPath(current, directory) {
			return true
		}
	}
	return false
}

func directoryGitStatuses(changes []*corev1.GitFileChange) map[string]string {
	statuses := make(map[string]string)
	priority := map[string]int{"??": 1, "A": 2, "C": 3, "T": 4, "M": 5, "R": 6, "D": 7, "UU": 8}
	for _, change := range changes {
		code := strings.Trim(change.GetStatus(), ".")
		if isUnmergedStatus(code) {
			code = "UU"
		} else if code != "??" && len(code) > 1 {
			code = code[:1]
		}
		for rel := strings.TrimSuffix(change.GetPath(), "/"); rel != "." && rel != ""; rel = path.Dir(rel) {
			if priority[code] > priority[statuses[rel]] {
				statuses[rel] = code
			}
		}
	}
	return statuses
}

func safeBitmapMIME(mime string) bool {
	switch mime {
	case "image/png", "image/jpeg", "image/webp", "image/gif", "image/x-icon", "image/vnd.microsoft.icon":
		return true
	default:
		return false
	}
}

func byteLimit(requested, maximum uint32) uint32 {
	if requested == 0 {
		return maximum
	}
	return min(requested, maximum)
}

// inspectWorkspaceFile 流式校验文本并计算整文件摘要，保留跨缓冲区的 UTF-8 字符前缀。
func inspectWorkspaceFile(ctx context.Context, file *os.File, validText bool) (string, int64, bool, error) {
	hash := sha256.New()
	buf := make([]byte, 32*1024)
	var total int64
	var carry int
	for {
		if err := ctx.Err(); err != nil {
			return "", 0, false, err
		}
		n, err := file.Read(buf[carry:])
		hash.Write(buf[carry : carry+n])
		total += int64(n)
		if validText {
			data := buf[:carry+n]
			end := utility.CompleteUTF8Prefix(data)
			validText = utf8.Valid(data[:end]) && bytes.IndexByte(data, 0) < 0
			carry = copy(buf, data[end:])
		}
		if errors.Is(err, io.EOF) {
			return hex.EncodeToString(hash.Sum(nil)), total, validText && carry == 0, nil
		}
		if err != nil {
			return "", 0, false, err
		}
	}
}

type keyedWriteLockEntry struct {
	mu   sync.Mutex
	refs int
}

// keyedWriteLocks 按规范化物理目标路径维护带引用计数的进程内互斥锁，
// 在最后一个等待者释放后自动回收条目，避免长生命周期进程内 map 无限增长。
type keyedWriteLocks struct {
	mu    sync.Mutex
	locks map[string]*keyedWriteLockEntry
}

func (l *keyedWriteLocks) lock(key string) func() {
	l.mu.Lock()
	if l.locks == nil {
		l.locks = make(map[string]*keyedWriteLockEntry)
	}
	entry, ok := l.locks[key]
	if !ok {
		entry = &keyedWriteLockEntry{}
		l.locks[key] = entry
	}
	entry.refs++
	l.mu.Unlock()

	entry.mu.Lock()
	return func() {
		l.mu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(l.locks, key)
		}
		l.mu.Unlock()
		entry.mu.Unlock()
	}
}

func workspaceTempSiblingPath(rel string) (string, error) {
	var randBuf [8]byte
	if _, err := rand.Read(randBuf[:]); err != nil {
		return "", fmt.Errorf("generate temporary file suffix: %w", err)
	}
	suffix := hex.EncodeToString(randBuf[:])
	dir := path.Dir(rel)
	base := path.Base(rel)
	var tmpName string
	if len(base) > 180 {
		tmpName = fmt.Sprintf(".verdor-tmp-%s", suffix)
	} else {
		tmpName = fmt.Sprintf(".%s.verdor-tmp-%s", base, suffix)
	}
	if dir == "." {
		return tmpName, nil
	}
	return path.Join(dir, tmpName), nil
}

// readWorkspaceFileForConflict 流式计算当前文件 SHA-256 与总字节数，并在其为不超过上限的有效 UTF-8 文本时回传正文。
func readWorkspaceFileForConflict(ctx context.Context, file *os.File) (hashHex string, total int64, latestText string, err error) {
	hasher := sha256.New()
	buf := make([]byte, 32*1024)
	var (
		captured []byte
		exceeded bool
	)
	for {
		if err := ctx.Err(); err != nil {
			return "", 0, "", err
		}
		n, readErr := file.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			hasher.Write(chunk)
			total += int64(n)
			if !exceeded {
				if len(captured)+n > maxWriteTextBytes {
					exceeded = true
					captured = nil
				} else {
					captured = append(captured, chunk...)
				}
			}
		}
		if errors.Is(readErr, io.EOF) {
			if !exceeded && utf8.Valid(captured) && bytes.IndexByte(captured, 0) < 0 {
				latestText = string(captured)
			}
			return hex.EncodeToString(hasher.Sum(nil)), total, latestText, nil
		}
		if readErr != nil {
			return "", 0, "", readErr
		}
	}
}
