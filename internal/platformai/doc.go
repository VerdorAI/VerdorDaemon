// Package platformai 实现 VerdorDaemon 内部使用的平台高阶 AI 能力底座（基于 bamboo-messages）。
//
// 本包与面向用户的直接对话引擎（internal/harness/bamboo）共享同一套 models.json / auth.json 凭据池，
// 但严格隔离运行边界：
//   - 默认走无会话污染的短时非流式结构化调用，绝不写入用户对话历史；
//   - 零破坏性写工具，受默认超时（15 秒）与最大输出 Token 上限约束；
//   - 当总开关关闭、目标子能力关闭或尚无可用凭据时，返回 [contracts.ErrCapabilityDisabled] 供上层静默降级。
package platformai
