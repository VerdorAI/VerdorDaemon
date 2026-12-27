package plugin

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出插件沙盒静态资源读取入口与错误哨兵
// ==============================

var (
	// ErrPluginAssetTooLarge 表示请求的插件静态资源超出 ReadPluginAssetChunk 单文件 64 MiB 硬上限（design/0091）。
	ErrPluginAssetTooLarge = errors.New("plugin asset exceeds 64 MiB size limit")
	// ErrPluginAssetForbidden 表示请求的路径未命中只读外部静态包的精确文件名白名单。
	ErrPluginAssetForbidden = errors.New("plugin asset path is not in allowed allowlist")
)

// ReadSandboxedAsset 基于 os.Root 安全读取 `<pluginDir>/ui/<assetPath>` 下的静态文件。
//
// 该函数严格拒绝 `..` 路径穿越、反斜杠、空字节、符号链接以及非常规文件，
// 强制限制单文件体积不超过 [MaxPluginAssetBytes]（5 MiB），并依据 manifestHash
// 协商 ETag（命中时返回 NotModified=true 且不读取文件内容）。
func ReadSandboxedAsset(pluginDir, manifestHash, assetPath, ifNoneMatch string) (*corev1.ReadPluginAssetResponse, error) {
	etag := formatAssetETag(manifestHash)
	if etag != "" && matchesETag(ifNoneMatch, etag) {
		return &corev1.ReadPluginAssetResponse{
			NotModified: true,
			Etag:        etag,
		}, nil
	}

	relPath, err := sanitizeAssetRelPath(assetPath)
	if err != nil {
		return nil, err
	}

	uiDir := filepath.Join(pluginDir, "ui")
	root, err := os.OpenRoot(uiDir)
	if err != nil {
		return nil, fmt.Errorf("open plugin ui root: %w", err)
	}
	defer root.Close()

	info, err := root.Lstat(relPath)
	if err != nil {
		return nil, fmt.Errorf("stat plugin asset %q: %w", relPath, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("symlinks inside plugin ui/ directory are forbidden")
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("plugin asset %q is not a regular file", relPath)
	}
	if info.Size() > MaxPluginAssetBytes {
		return nil, fmt.Errorf("plugin asset %q exceeds %d byte limit (%d bytes)", relPath, MaxPluginAssetBytes, info.Size())
	}

	f, err := root.Open(relPath)
	if err != nil {
		return nil, fmt.Errorf("open plugin asset %q: %w", relPath, err)
	}
	defer f.Close()

	data, exceeded, err := utility.ReadLimited(f, MaxPluginAssetBytes)
	if err != nil {
		return nil, fmt.Errorf("read plugin asset %q: %w", relPath, err)
	}
	if exceeded {
		return nil, fmt.Errorf("plugin asset %q exceeds %d byte limit", relPath, MaxPluginAssetBytes)
	}

	ct := detectAssetContentType(relPath, data)
	return &corev1.ReadPluginAssetResponse{
		NotModified: false,
		ContentType: ct,
		Etag:        etag,
		Content:     data,
	}, nil
}

// ReadSandboxedAssetFS 从只读嵌入式文件系统 assetsFS 中安全读取 `ui/<assetPath>` 静态资源，
// 强制执行与 [ReadSandboxedAsset] 等价的路径清洗、5 MiB 体积上限与 ETag 协商。
func ReadSandboxedAssetFS(assetsFS fs.FS, manifestHash, assetPath, ifNoneMatch string) (*corev1.ReadPluginAssetResponse, error) {
	if assetsFS == nil {
		return nil, os.ErrNotExist
	}
	etag := formatAssetETag(manifestHash)
	if etag != "" && matchesETag(ifNoneMatch, etag) {
		return &corev1.ReadPluginAssetResponse{
			NotModified: true,
			Etag:        etag,
		}, nil
	}

	relPath, err := sanitizeAssetRelPath(assetPath)
	if err != nil {
		return nil, err
	}
	fullRel := path.Join("ui", relPath)
	info, err := fs.Stat(assetsFS, fullRel)
	if err != nil {
		return nil, fmt.Errorf("stat embedded plugin asset %q: %w", relPath, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("embedded plugin asset %q is not a regular file", relPath)
	}
	if info.Size() > MaxPluginAssetBytes {
		return nil, fmt.Errorf("embedded plugin asset %q exceeds %d byte limit (%d bytes)", relPath, MaxPluginAssetBytes, info.Size())
	}

	f, err := assetsFS.Open(fullRel)
	if err != nil {
		return nil, fmt.Errorf("open embedded plugin asset %q: %w", relPath, err)
	}
	defer func() { _ = f.Close() }()

	data, exceeded, err := utility.ReadLimited(f, MaxPluginAssetBytes)
	if err != nil {
		return nil, fmt.Errorf("read embedded plugin asset %q: %w", relPath, err)
	}
	if exceeded {
		return nil, fmt.Errorf("embedded plugin asset %q exceeds %d byte limit", relPath, MaxPluginAssetBytes)
	}
	return &corev1.ReadPluginAssetResponse{
		NotModified: false,
		ContentType: detectAssetContentType(relPath, data),
		Etag:        etag,
		Content:     data,
	}, nil
}

// ReadSandboxedAssetChunk 基于 os.OpenRoot 安全分片读取 `<pluginDir>/ui/<assetPath>` 下的大体积静态资源（design/0091）。
//
// 严格拒绝 `..` 路径穿越、反斜杠、空字节、符号链接（含任意中间目录段与目标文件）及非常规文件；
// 单片 maxBytes 钳制在 [1, MaxPluginAssetChunkBytes]（默认 1 MiB），文件体积上限 [MaxPluginAssetChunkFileBytes]（64 MiB），
// 超限时返回 [ErrPluginAssetTooLarge]；流式计算全文件 SHA-256 并基于 manifestHash 协商 ETag。
func ReadSandboxedAssetChunk(
	pluginDir, manifestHash, assetPath string,
	offset uint64,
	maxBytes uint32,
	ifNoneMatch string,
) (*corev1.ReadPluginAssetChunkResponse, error) {
	return ReadSandboxedAssetChunkFromDir(filepath.Join(pluginDir, "ui"), manifestHash, assetPath, nil, offset, maxBytes, ifNoneMatch)
}

// ReadSandboxedAssetChunkFromDir 基于 os.OpenRoot 从指定 baseDir 安全分片读取静态资源，
// 当 allowedFiles 非 nil 时强制校验清洗后的相对路径必须精确命中白名单（用于只读外部静态包零拷贝暴露）。
func ReadSandboxedAssetChunkFromDir(
	baseDir, manifestHash, assetPath string,
	allowedFiles map[string]struct{},
	offset uint64,
	maxBytes uint32,
	ifNoneMatch string,
) (*corev1.ReadPluginAssetChunkResponse, error) {
	relPath, err := sanitizeAssetRelPath(assetPath)
	if err != nil {
		return nil, err
	}
	if allowedFiles != nil {
		if _, ok := allowedFiles[relPath]; !ok {
			return nil, fmt.Errorf("%w: %q", ErrPluginAssetForbidden, relPath)
		}
	}

	etag := formatAssetETag(manifestHash)
	if etag != "" && matchesETag(ifNoneMatch, etag) {
		return &corev1.ReadPluginAssetChunkResponse{
			NotModified: true,
			Etag:        etag,
		}, nil
	}

	root, err := openNoSymlinkAssetRoot(baseDir)
	if err != nil {
		return nil, fmt.Errorf("open plugin asset root: %w", err)
	}
	defer func() { _ = root.Close() }()

	info, err := statRegularNoSymlinkInRoot(root, relPath)
	if err != nil {
		return nil, err
	}
	if info.Size() > MaxPluginAssetChunkFileBytes {
		return nil, fmt.Errorf("%w: %q (%d bytes)", ErrPluginAssetTooLarge, relPath, info.Size())
	}

	f, err := root.Open(relPath)
	if err != nil {
		return nil, fmt.Errorf("open plugin asset %q: %w", relPath, err)
	}
	defer func() { _ = f.Close() }()

	fdInfo, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat opened plugin asset %q: %w", relPath, err)
	}
	if !fdInfo.Mode().IsRegular() || !os.SameFile(info, fdInfo) {
		return nil, fmt.Errorf("plugin asset %q changed concurrently during open", relPath)
	}
	if fdInfo.Size() > MaxPluginAssetChunkFileBytes {
		return nil, fmt.Errorf("%w: %q (%d bytes)", ErrPluginAssetTooLarge, relPath, fdInfo.Size())
	}
	return readAssetChunkStream(f, relPath, etag, offset, clampAssetChunkBytes(maxBytes))
}

// ReadSandboxedAssetChunkFS 从嵌入式只读文件系统 assetsFS 安全分片读取 `ui/<assetPath>` 静态资源，
// 遵循与 [ReadSandboxedAssetChunk] 完全一致的 1 MiB 分片、64 MiB 体积上限、SHA-256 与 ETag 协商契约。
func ReadSandboxedAssetChunkFS(
	assetsFS fs.FS,
	manifestHash, assetPath string,
	offset uint64,
	maxBytes uint32,
	ifNoneMatch string,
) (*corev1.ReadPluginAssetChunkResponse, error) {
	if assetsFS == nil {
		return nil, os.ErrNotExist
	}
	relPath, err := sanitizeAssetRelPath(assetPath)
	if err != nil {
		return nil, err
	}

	etag := formatAssetETag(manifestHash)
	if etag != "" && matchesETag(ifNoneMatch, etag) {
		return &corev1.ReadPluginAssetChunkResponse{
			NotModified: true,
			Etag:        etag,
		}, nil
	}

	fullRel := path.Join("ui", relPath)
	info, err := fs.Stat(assetsFS, fullRel)
	if err != nil {
		return nil, fmt.Errorf("stat embedded plugin asset %q: %w", relPath, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("embedded plugin asset %q is not a regular file", relPath)
	}
	if info.Size() > MaxPluginAssetChunkFileBytes {
		return nil, fmt.Errorf("%w: %q (%d bytes)", ErrPluginAssetTooLarge, relPath, info.Size())
	}

	f, err := assetsFS.Open(fullRel)
	if err != nil {
		return nil, fmt.Errorf("open embedded plugin asset %q: %w", relPath, err)
	}
	defer func() { _ = f.Close() }()
	return readAssetChunkStream(f, relPath, etag, offset, clampAssetChunkBytes(maxBytes))
}

// ReadSandboxedStaticViewJSON 基于 os.OpenRoot 安全读取 `<pluginDir>/ui/<relViewPath>` 下的声明式视图 JSON 字节（上限 1 MiB）。
func ReadSandboxedStaticViewJSON(pluginDir, relViewPath string) ([]byte, error) {
	trimmed := strings.TrimSpace(relViewPath)
	trimmed = strings.TrimPrefix(strings.TrimPrefix(trimmed, "./"), "ui/")
	relPath, err := sanitizeAssetRelPath(trimmed)
	if err != nil {
		return nil, err
	}
	root, err := openNoSymlinkAssetRoot(filepath.Join(pluginDir, "ui"))
	if err != nil {
		return nil, fmt.Errorf("open plugin ui root: %w", err)
	}
	defer func() { _ = root.Close() }()

	info, err := statRegularNoSymlinkInRoot(root, relPath)
	if err != nil {
		return nil, err
	}
	if info.Size() > MaxPluginAssetChunkBytes {
		return nil, fmt.Errorf("static view %q exceeds %d byte limit", relPath, MaxPluginAssetChunkBytes)
	}
	f, err := root.Open(relPath)
	if err != nil {
		return nil, fmt.Errorf("open static view %q: %w", relPath, err)
	}
	defer func() { _ = f.Close() }()

	fdInfo, err := f.Stat()
	if err != nil || !fdInfo.Mode().IsRegular() || !os.SameFile(info, fdInfo) {
		return nil, fmt.Errorf("static view %q changed concurrently during open", relPath)
	}
	raw, exceeded, err := utility.ReadLimited(f, MaxPluginAssetChunkBytes)
	if err != nil {
		return nil, err
	}
	if exceeded {
		return nil, fmt.Errorf("static view %q exceeds %d byte limit", relPath, MaxPluginAssetChunkBytes)
	}
	return raw, nil
}

// maxPluginBundleFileBytes 限制单次只读预览插件包内文本文档的体积上限（256 KiB）。
const maxPluginBundleFileBytes = 256 * 1024

// ReadSandboxedBundleFile 基于 os.OpenRoot 安全读取已安装插件目录内的只读 UTF-8 文档
// （如 README.md、skills/*/SKILL.md、commands/*.md、agents/*.md、hooks/hooks.json）。
//
// 严格拒绝路径穿越、符号链接、非常规文件、隐藏凭据文件（secrets* / .env*）与二进制内容；
// 当 relPath 为空时自动按 README.md -> readme.md -> OVERVIEW.md 顺序定位。
func ReadSandboxedBundleFile(pluginDir, relPath string) (*corev1.ReadPluginBundleFileResponse, error) {
	if strings.TrimSpace(pluginDir) == "" {
		return nil, errors.New("plugin directory unavailable")
	}
	root, err := os.OpenRoot(pluginDir)
	if err != nil {
		return nil, fmt.Errorf("open plugin root: %w", err)
	}
	defer func() { _ = root.Close() }()

	trimmed := strings.TrimSpace(relPath)
	var targetRel string
	if trimmed == "" {
		for _, candidate := range []string{"README.md", "readme.md", "OVERVIEW.md", "overview.md"} {
			if st, sErr := root.Lstat(candidate); sErr == nil && st.Mode()&os.ModeSymlink == 0 && st.Mode().IsRegular() {
				targetRel = candidate
				break
			}
		}
		if targetRel == "" {
			return nil, os.ErrNotExist
		}
	} else {
		cleanRel, cErr := sanitizeBundleFileRelPath(trimmed)
		if cErr != nil {
			return nil, cErr
		}
		targetRel = cleanRel
	}

	info, err := root.Lstat(targetRel)
	if err != nil {
		return nil, fmt.Errorf("stat plugin bundle file %q: %w", targetRel, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("symlinks inside plugin bundle are forbidden")
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("plugin bundle file %q is not a regular file", targetRel)
	}

	f, err := root.Open(targetRel)
	if err != nil {
		return nil, fmt.Errorf("open plugin bundle file %q: %w", targetRel, err)
	}
	defer func() { _ = f.Close() }()

	data, truncated, err := utility.ReadLimited(f, maxPluginBundleFileBytes)
	if err != nil {
		return nil, fmt.Errorf("read plugin bundle file %q: %w", targetRel, err)
	}
	if truncated {
		// 避免截断多字节 UTF-8 字符末尾。
		for len(data) > 0 && !utf8.Valid(data) {
			data = data[:len(data)-1]
		}
	}
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("plugin bundle file %q is not valid UTF-8 text", targetRel)
	}
	return &corev1.ReadPluginBundleFileResponse{
		RelPath:   targetRel,
		Content:   string(data),
		Truncated: truncated,
	}, nil
}

// ReadSandboxedBundleFileFS 从只读嵌入式文件系统 assetsFS 中安全读取内置插件包内的 UTF-8 文档，
// 遵循与 [ReadSandboxedBundleFile] 一致的默认定位顺序、敏感文件名黑名单、扩展名白名单与 256 KiB 体积上限。
func ReadSandboxedBundleFileFS(assetsFS fs.FS, relPath string) (*corev1.ReadPluginBundleFileResponse, error) {
	if assetsFS == nil {
		return nil, os.ErrNotExist
	}
	trimmed := strings.TrimSpace(relPath)
	var targetRel string
	if trimmed == "" {
		for _, candidate := range []string{"README.md", "readme.md", "OVERVIEW.md", "overview.md"} {
			if st, err := fs.Stat(assetsFS, candidate); err == nil && st.Mode().IsRegular() {
				targetRel = candidate
				break
			}
		}
		if targetRel == "" {
			return nil, os.ErrNotExist
		}
	} else {
		cleanRel, err := sanitizeBundleFileRelPath(trimmed)
		if err != nil {
			return nil, err
		}
		targetRel = cleanRel
	}

	info, err := fs.Stat(assetsFS, targetRel)
	if err != nil {
		return nil, fmt.Errorf("stat embedded bundle file %q: %w", targetRel, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("embedded bundle file %q is not a regular file", targetRel)
	}

	f, err := assetsFS.Open(targetRel)
	if err != nil {
		return nil, fmt.Errorf("open embedded bundle file %q: %w", targetRel, err)
	}
	defer func() { _ = f.Close() }()

	data, truncated, err := utility.ReadLimited(f, maxPluginBundleFileBytes)
	if err != nil {
		return nil, fmt.Errorf("read embedded bundle file %q: %w", targetRel, err)
	}
	if truncated {
		for len(data) > 0 && !utf8.Valid(data) {
			data = data[:len(data)-1]
		}
	}
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("embedded bundle file %q is not valid UTF-8 text", targetRel)
	}
	return &corev1.ReadPluginBundleFileResponse{
		RelPath:   targetRel,
		Content:   string(data),
		Truncated: truncated,
	}, nil
}

// findEmbeddedReadmeRelPath 在嵌入式文件系统根目录按标准顺序探测内置插件说明文档路径。
func findEmbeddedReadmeRelPath(assetsFS fs.FS) string {
	if assetsFS == nil {
		return ""
	}
	for _, candidate := range []string{"README.md", "readme.md", "OVERVIEW.md", "overview.md"} {
		if st, err := fs.Stat(assetsFS, candidate); err == nil && st.Mode().IsRegular() {
			return candidate
		}
	}
	return ""
}

func sanitizeBundleFileRelPath(raw string) (string, error) {
	if strings.ContainsRune(raw, '\x00') || strings.Contains(raw, "\\") {
		return "", errors.New("invalid characters in bundle file path")
	}
	if idx := strings.IndexAny(raw, "?#"); idx >= 0 {
		raw = raw[:idx]
	}
	for _, seg := range strings.Split(raw, "/") {
		if seg == ".." {
			return "", errors.New("path traversal ('..') is forbidden in bundle file path")
		}
	}
	cleaned := strings.TrimPrefix(path.Clean("/"+raw), "/")
	if cleaned == "" || cleaned == "." || strings.HasPrefix(cleaned, "..") {
		return "", errors.New("invalid bundle file path")
	}
	base := strings.ToLower(path.Base(cleaned))
	if strings.Contains(base, "secret") || strings.HasPrefix(base, ".env") {
		return "", fmt.Errorf("access to sensitive file %q is forbidden", cleaned)
	}
	ext := strings.ToLower(path.Ext(cleaned))
	switch ext {
	case ".md", ".markdown", ".txt", ".json", ".toml", ".yaml", ".yml":
		return cleaned, nil
	default:
		return "", fmt.Errorf("unsupported bundle preview file type %q", ext)
	}
}

// ==============================
// 私有路径规范化、ETag 匹配与 MIME 探测
// ==============================

func sanitizeAssetRelPath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "/" {
		return "index.html", nil
	}
	if strings.ContainsRune(trimmed, '\x00') || strings.Contains(trimmed, "\\") {
		return "", errors.New("invalid characters in plugin asset path")
	}
	// 当调用方传入类 URL 路径时，剥离 query 与 fragment 参数。
	if idx := strings.IndexAny(trimmed, "?#"); idx >= 0 {
		trimmed = trimmed[:idx]
	}
	// 在路径清洗前提前拦截原始 `..` 穿越分段。
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return "", errors.New("path traversal ('..') is forbidden in plugin asset path")
		}
	}
	cleaned := strings.TrimPrefix(path.Clean("/"+trimmed), "/")
	if cleaned == "" || cleaned == "." || strings.HasPrefix(cleaned, "..") {
		return "", errors.New("invalid plugin asset path")
	}
	return cleaned, nil
}

func formatAssetETag(manifestHash string) string {
	h := strings.TrimSpace(manifestHash)
	if h == "" {
		return ""
	}
	return fmt.Sprintf(`"%s"`, h)
}

func matchesETag(header, etag string) bool {
	if strings.TrimSpace(header) == "" || etag == "" {
		return false
	}
	norm := func(s string) string {
		s = strings.TrimSpace(s)
		s = strings.TrimPrefix(s, "W/")
		return strings.TrimSpace(s)
	}
	target := norm(etag)
	for _, part := range strings.Split(header, ",") {
		if norm(part) == target || strings.TrimSpace(part) == "*" {
			return true
		}
	}
	return false
}

func detectAssetContentType(relPath string, data []byte) string {
	ext := strings.ToLower(path.Ext(relPath))
	switch ext {
	case ".html", ".htm":
		return "text/html; charset=utf-8"
	case ".js", ".mjs":
		return "text/javascript; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".json":
		return "application/json; charset=utf-8"
	case ".svg":
		return "image/svg+xml"
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".webp":
		return "image/webp"
	case ".wasm":
		return "application/wasm"
	case ".woff2":
		return "font/woff2"
	case ".woff":
		return "font/woff"
	}
	if ct := mime.TypeByExtension(ext); ct != "" {
		return ct
	}
	if len(data) > 0 {
		return http.DetectContentType(data)
	}
	return "application/octet-stream"
}

func clampAssetChunkBytes(maxBytes uint32) uint64 {
	if maxBytes == 0 || maxBytes > MaxPluginAssetChunkBytes {
		return MaxPluginAssetChunkBytes
	}
	return uint64(maxBytes)
}

func openNoSymlinkAssetRoot(baseDir string) (*os.Root, error) {
	clean := strings.TrimSpace(baseDir)
	if clean == "" {
		return nil, os.ErrNotExist
	}
	info, err := os.Lstat(clean)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("symlinks inside plugin asset root are forbidden")
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("plugin asset root %q is not a directory", clean)
	}
	return os.OpenRoot(clean)
}

func statRegularNoSymlinkInRoot(root *os.Root, relPath string) (os.FileInfo, error) {
	segs := strings.Split(relPath, "/")
	cur := ""
	var leafInfo os.FileInfo
	for i, seg := range segs {
		if cur == "" {
			cur = seg
		} else {
			cur = cur + "/" + seg
		}
		st, err := root.Lstat(cur)
		if err != nil {
			return nil, fmt.Errorf("stat plugin asset %q: %w", relPath, err)
		}
		if st.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("symlinks inside plugin ui/ directory are forbidden")
		}
		if i < len(segs)-1 {
			if !st.IsDir() {
				return nil, fmt.Errorf("plugin asset parent %q is not a directory", cur)
			}
		} else {
			if !st.Mode().IsRegular() {
				return nil, fmt.Errorf("plugin asset %q is not a regular file", relPath)
			}
			leafInfo = st
		}
	}
	if leafInfo == nil {
		return nil, fmt.Errorf("invalid plugin asset %q", relPath)
	}
	return leafInfo, nil
}

func readAssetChunkStream(r io.Reader, relPath, etag string, offset, maxChunk uint64) (*corev1.ReadPluginAssetChunkResponse, error) {
	hasher := sha256.New()
	var sniffBuf [512]byte
	sniffLen := 0

	chunkEnd := offset + maxChunk
	var chunk []byte
	var total uint64

	buf := make([]byte, 32*1024)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			part := buf[:n]
			nextTotal := total + uint64(n)
			if nextTotal > MaxPluginAssetChunkFileBytes {
				return nil, fmt.Errorf("%w: %q", ErrPluginAssetTooLarge, relPath)
			}
			_, _ = hasher.Write(part)

			if sniffLen < len(sniffBuf) {
				copied := copy(sniffBuf[sniffLen:], part)
				sniffLen += copied
			}

			if nextTotal > offset && total < chunkEnd {
				startInPart := uint64(0)
				if offset > total {
					startInPart = offset - total
				}
				endInPart := uint64(n)
				if nextTotal > chunkEnd {
					endInPart = chunkEnd - total
				}
				if endInPart > startInPart {
					chunk = append(chunk, part[startInPart:endInPart]...)
				}
			}
			total = nextTotal
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("read plugin asset %q: %w", relPath, err)
		}
	}

	if offset > total {
		return nil, fmt.Errorf("offset %d exceeds plugin asset %q size %d", offset, relPath, total)
	}

	return &corev1.ReadPluginAssetChunkResponse{
		NotModified: false,
		ContentType: detectAssetContentType(relPath, sniffBuf[:sniffLen]),
		Etag:        etag,
		FileSha256:  hex.EncodeToString(hasher.Sum(nil)),
		TotalBytes:  total,
		Chunk:       chunk,
		Eof:         offset+uint64(len(chunk)) >= total,
	}, nil
}
