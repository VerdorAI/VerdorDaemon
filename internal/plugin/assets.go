package plugin

import (
	"errors"
	"fmt"
	"mime"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出插件沙盒静态资源读取入口
// ==============================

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
