// Package utility 提供 VerdorDaemon 各业务包共用的字符串、路径、哈希、有限 I/O、Windows 扩展路径/重解析点编码与无窗口子进程原语。
//
// 本包依据 spec/0009、spec/0010 并结合 incidents/0003 与 incidents/0013 的跨平台安全与防弹窗约定，
// 优先复用 Go 标准库（Windows 平台额外使用已锁定的 `golang.org/x/sys/windows`）；
// 不依赖业务包、协议或配置，也不持有全局状态或后台协程。输入集合由调用方持有，调用期间不得并发修改。
//
// # 字符串、集合与摘要工具
//
//   - [FirstNonBlank]：返回逐项去除首尾空白后的首个有效值（需保留原文时使用 `cmp.Or`）；
//   - [ContainsTrimmedFold]、[TrimNonBlank] 与 [UniqueTrimmed]：提供大小写无关匹配、去空过滤与保序去重；
//   - [RunePrefix] 与 [CompleteUTF8Prefix]：按 Unicode 码点或完整 UTF-8 尾部边界安全截断文本/字节切片；
//   - [MergeStringMaps]：合并字符串映射并返回独立副本；
//   - [SHA256Hex]：计算原始字节的完整小写十六进制 SHA-256 摘要；
//   - [TempHexSuffix] 与 [TempHexSuffixOrTime]：生成用于临时文件命名的随机十六进制后缀（严禁用于认证令牌）。
//
// # 文件系统、有限 I/O 与路径边界
//
//   - [ReadLimited]：至多读取 `limit` 字节并多读 1 字节探测是否超限，不关闭数据源；调用方须根据超限标记决定拒绝或截断；
//   - [ReplaceWithPrivateTemp] 与 [CopyAndClose]：以 `0600` 临时文件替换目标文件（不执行 `fsync`，不适用于受管配置文件）及安全复制并关闭流；
//   - [IsPathWithinBase]、[IsRegularFileNoSymlink]、[HasParentSegment] 与 [SameWorkspacePath]：
//     提供词法路径边界、末项常规文件判定与工作区标识比较；均不能替代 [os.Root] 对实际访问边界的强制约束。
//
// # Windows 路径、重解析点与无窗口子进程
//
//   - [StripWindowsExtendedPrefix]、[EnsureWindowsLongPath]、[IsWindowsDrivePath] 与 [IsWindowsUNCPath]：
//     跨平台处理 Win32/NT 扩展长路径（`\\?\`、`\??\`）与盘符/UNC 归一化；
//   - [BuildMountPointReparseBuffer]（全平台可测）及 Windows 专属 [SetReparsePointOnPath]、[CreateWindowsSymlink]、[IsWindowsNotExist]：
//     按 MS-FSCC 2.1.2.1 构造并写入 NTFS Directory Junction 重解析点缓冲区（供 `internal/project` 零拷贝挂载复用）；
//   - [HideWindow]、[NewHiddenCommand] 与 [NewHiddenCommandContext]：
//     在 Windows 上合并 `HideWindow` 与 `CREATE_NO_WINDOW`，防止无控制台父进程派生非交互子程序时弹出可见终端窗口（incidents/0013）。
package utility
