// Package computer 实现幽篁本机单窗口 Computer Use 仲裁中枢、确定性摘要与虚拟时钟。
//
// 本包严格遵循 design/0062 与 C1/C2/C3/C5 安全不变量：仅通过 UDS 本地可信桌面端接入，
// 强制单窗口单占用与不可延期租约，并为顶层每轮次颁发独立受限的执行凭据。
package computer
