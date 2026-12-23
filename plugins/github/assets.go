package github

import (
	"embed"
	"io/fs"
)

// ==============================
// 嵌入式只读资产与清单导出
// ==============================

//go:embed manifest.json README.md locales/*.json
var embeddedFS embed.FS

//go:embed manifest.json
var embeddedManifestRaw []byte

// ManifestRaw 返回内嵌 `manifest.json` 原始字节切片的副本。
func ManifestRaw() []byte {
	return append([]byte(nil), embeddedManifestRaw...)
}

// AssetsFS 返回内嵌只读资产文件系统（包含 README.md 等说明文档）。
func AssetsFS() fs.FS {
	return embeddedFS
}
