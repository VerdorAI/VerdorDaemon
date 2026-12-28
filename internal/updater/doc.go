// Package updater 提供 VerdorDaemon 的安全自更新检查、多源下载回退、
// SHA-256 与 Ed25519 离线签名验证，以及跨平台原子二进制替换能力。
//
// 本包依据 design/0034、design/0036、design/0089（§4.1）、spec/0010 与 spec/0017 实现自更新流水线，
// 仅依赖 Go 标准库与内部全链路网络代理包 `internal/netproxy`（保持零外部第三方依赖与纯 Go `CGO_ENABLED=0` 基线）。
//
// # 核心类型与入口
//
//   - 常量与默认验签公钥：[DefaultUpdateOrigin]（`https://verdor.dev`）、[DefaultCheckTimeout]（`5s`）、
//     [DefaultDownloadHeaderTimeout]（`8s`）及支持构建期 `-ldflags -X` 注入的 [DefaultEd25519PublicKeyBase64]；
//   - 元数据与结果结构：[SourceEntry]、[AssetInfo]、[CheckResponse]、[Options]、[SelfUpdateOutcome] 与 [ProgressFunc]；
//   - 代理集成入口：[SetNetworkProxy]、[Options.WithNetworkProxy] 与 [DownloadHTTPClient]（统一绑定 `netproxy.ProfileApp` 动态热切换传输层）；
//   - 核心流程函数：[CheckUpdate]、[ValidateRawBinaryAsset]、[DownloadWithFallback]、[DownloadWithFallbackForOrigin]、
//     [DownloadWithFallbackProgress]、[DownloadWithFallbackProgressForOrigin]、[VerifyFileIntegrity]、
//     [AtomicReplaceBinary]、[SelfUpdate] 与 [ResolvePublicKey]。
//
// # 典型用法
//
// 检查更新并在存在新版时执行带多源回退、Ed25519 验签与原子替换的自更新：
//
//	outcome, err := updater.SelfUpdate(ctx, updater.Options{
//		Channel:        "stable",
//		CurrentVersion: daemonVersion,
//		CoreProtocol:   contracts.ProtocolVersion,
//	})
//	if err != nil {
//		return err
//	}
//	_ = outcome.ReplacedBinary
//
// # 安全与跨平台边界
//
//   - 裸二进制强校验：[ValidateRawBinaryAsset] 与下载链路仅接受匹配目标平台（OS/Arch）的 `verdor-daemon-<version>-<os>-<arch>[.exe]`
//     原生裸二进制，坚决拒绝 `.tar.gz`、`.zip`、`.tgz`、`.dmg`、`.msi` 等压缩包、签名或安装器后缀；
//   - 源站与重定向防篡改：严格校验来源 URL（公网强制 HTTPS 443 端口且拒绝内嵌 userinfo 与路径穿越，
//     下载主机白名单限定 `github.com/VerdorAI/VerdorDaemon/releases/download/...`、`objects.githubusercontent.com`、
//     `release-assets.githubusercontent.com` 与 `*.verdor.dev`；回环仅当更新基地址本身为回环时放行，且每跳重定向上限 5 跳防 SSRF 降级）；
//     流式下载施加 `256 MiB` 硬上限与单源 `5m` 总超时；
//   - 双重完整性校验：[VerifyFileIntegrity] 同时执行常数时间比对（`subtle.ConstantTimeCompare`）的 SHA-256 摘要校验与 Ed25519 离线签名验证；
//     公钥解析顺序为显式参数 → 环境变量 `VERDOR_UPDATE_PUBKEY` → [DefaultEd25519PublicKeyBase64]；
//   - 跨平台原子替换：[AtomicReplaceBinary] 在同目录写入 `0755` 临时文件并原子重命名；Windows 下先将运行中的旧 `.exe` 移至 `.exe.old`，失败时自动回滚恢复。
//
// # 并发模型
//
// 默认网络代理管理器引用通过读写锁保护，[SetNetworkProxy] 与各下载/检查函数可并发安全调用；
// 多端并发触发自更新的排他互斥锁由调用方（如 `internal/daemon.NodeServer`）负责串行化。
package updater
