package pet

import (
	"embed"
	"io/fs"
)

// ==============================
// 导出嵌入式清单与只读资产文件系统
// ==============================

//go:embed manifest.json README.md locales/*.json ui/*
var embeddedFS embed.FS

//go:embed manifest.json
var embeddedManifestRaw []byte

// ManifestRaw 返回内嵌 `manifest.json` 原始字节切片的副本。
func ManifestRaw() []byte {
	return append([]byte(nil), embeddedManifestRaw...)
}

// AssetsFS 返回内嵌只读资产文件系统（含 README.md、locales/*.json 与 ui/* 静态资源）。
func AssetsFS() fs.FS {
	return embeddedFS
}
