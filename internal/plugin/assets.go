package plugin

import (
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
)

// ReadSandboxedAsset safely reads a static file from `<pluginDir>/ui/<assetPath>`
// using Go 1.25+ os.Root confinement, blocking any `../` or symlink escapes,
// enforcing the <= 5 MiB size limit, and honoring manifest_hash ETag negotiation.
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

	data, err := io.ReadAll(io.LimitReader(f, MaxPluginAssetBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read plugin asset %q: %w", relPath, err)
	}
	if len(data) > MaxPluginAssetBytes {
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

func sanitizeAssetRelPath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "/" {
		return "index.html", nil
	}
	if strings.ContainsRune(trimmed, '\x00') || strings.Contains(trimmed, "\\") {
		return "", errors.New("invalid characters in plugin asset path")
	}
	// Strip query or fragment if caller passed a URL-ish path.
	if idx := strings.IndexAny(trimmed, "?#"); idx >= 0 {
		trimmed = trimmed[:idx]
	}
	// Reject raw traversal tokens before cleaning.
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
