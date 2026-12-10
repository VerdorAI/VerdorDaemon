// Package updater 提供 VerdorDaemon 的纯标准库安全自更新检查、多源下载回退、
// SHA-256 与 Ed25519 离线签名验证，以及跨平台原子二进制替换能力。
//
// 本包依据 design/0034、design/0036、spec/0010 与 spec/0017 实现自更新流水线，
// 严格遵循 VerdorDaemon 零新增依赖与纯 Go（CGO_ENABLED=0）基线，仅依赖 Go 标准库。
//
// # 核心类型与入口
//
//   - 常量与默认验签公钥：[DefaultUpdateOrigin]（`https://verdor.dev`）、[DefaultCheckTimeout]（`5s`）、
//     [DefaultDownloadHeaderTimeout]（`8s`）及支持构建期注入的 [DefaultEd25519PublicKeyBase64]；
//   - 元数据与结果结构：[SourceEntry]、[AssetInfo]、[CheckResponse]、[Options]、[SelfUpdateOutcome] 与 [ProgressFunc]；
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
//   - 裸二进制强校验：[ValidateRawBinaryAsset] 与下载链路仅接受匹配目标平台（OS/Arch）的原生裸二进制，
//     坚决拒绝 `.tar.gz`、`.zip`、`.tgz`、`.dmg`、`.msi` 等压缩包或安装器后缀；
//   - 源站与重定向防篡改：严格校验证书与来源 URL（公网强制 HTTPS、回环仅在测试/本地源放行），
//     并对 `maxBinaryBytes`（`256 MiB`）设置流式下载硬上限；
//   - 双重完整性校验：[VerifyFileIntegrity] 同时执行常数时间比对（`subtle.ConstantTimeCompare`）的 SHA-256 摘要校验与 Ed25519 离线签名验证；
//   - 跨平台原子替换：[AtomicReplaceBinary] 在同目录写入 `0755` 临时文件并原子重命名；Windows 下将运行中的旧文件重命名为 `.exe.old` 后再完成替换。
//
// # 并发模型
//
// 本包导出函数均为无全局共享可变状态的独立 I/O 过程；多端并发触发自更新的排他互斥锁由调用方（如 `internal/daemon.NodeServer`）负责串行化。
package updater
