package workspace

import (
	"bytes"
	"context"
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
	"syscall"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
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
	matcher, err := directoryIgnoreMatcher(root, dir)
	if err != nil {
		return nil, err
	}
	status, err := m.GitStatus(ctx, root.Name())
	if err != nil {
		return nil, err
	}
	gitStatuses := directoryGitStatuses(status.GetChanges())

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
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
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
	size := completeUTF8Prefix(page)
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

func directoryIgnoreMatcher(root *os.Root, dir string) (*gitignore.Matcher, error) {
	matcher := gitignore.New("")
	load := func(name, scope string) error {
		info, err := root.Lstat(name)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return workspacePathError(err)
		}
		if !info.Mode().IsRegular() || info.Size() > maxIgnoreFileBytes {
			return nil
		}
		file, err := openRegularWorkspaceFile(root, name)
		if errors.Is(err, contracts.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		defer file.Close()
		data, err := io.ReadAll(io.LimitReader(file, maxIgnoreFileBytes+1))
		if err == nil && len(data) <= maxIgnoreFileBytes {
			matcher.AddPatterns(data, scope)
		}
		return err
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

func completeUTF8Prefix(data []byte) int {
	for start := len(data) - 1; start >= 0 && len(data)-start <= utf8.UTFMax; start-- {
		if utf8.RuneStart(data[start]) {
			if !utf8.FullRune(data[start:]) {
				return start
			}
			break
		}
	}
	return len(data)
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
			end := completeUTF8Prefix(data)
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
