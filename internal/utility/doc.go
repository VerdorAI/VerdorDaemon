// Package utility 提供 Daemon 各业务包共用的字符串、路径和有限 I/O 操作。
//
// 按 spec/0009、spec/0010 优先使用标准库；本包不依赖业务包、协议或配置，
// 不管理进程状态。无需初始化，输入集合由调用方持有，调用期间不得并发修改。
//
// # 选择入口
//
// [FirstNonBlank] 返回去空白后的首个有效值；需保留原文时请使用 [cmp.Or]。
// [TrimNonBlank] 保留重复项，[UniqueTrimmed] 则保留各值首次出现的顺序。
// [ReadLimited] 不关闭数据源。调用方先处理读取错误，再根据超限标记决定拒绝、
// 跳过或使用前缀，不能将被截断的内容当作完整文件。
//
// # 文件系统边界与子进程
//
// [HasParentSegment] 仅做词法检查，[SameWorkspacePath] 用于工作区标识比较。
// 两者都不是访问授权检查；受限文件访问仍须通过 [os.Root]，权限、链接替换
// 与错误映射策略由调用方负责。
//
// [HideWindow]、[NewHiddenCommand] 与 [NewHiddenCommandContext] 用于避免 Windows
// 无控制台父进程派生非交互子程序时弹出可见终端窗口（BUG 0161）。
package utility
