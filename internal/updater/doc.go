// Package updater 提供 VerdorDaemon 的纯标准库安全自更新检查、多源下载回退、
// SHA-256 与 Ed25519 离线签名验证，以及跨平台原子二进制替换能力。
//
// 本包严格遵循 VerdorDaemon 零新增依赖与纯 Go（CGO_ENABLED=0）基线，仅依赖 Go 标准库。
package updater
