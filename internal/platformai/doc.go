// Package platformai 实现 VerdorDaemon 内部使用的平台高阶 AI 能力底座（基于 bamboo-messages）。
//
// 本包依据 spec/0010 与 design/0030 与面向用户的直接对话引擎（`internal/harness/bamboo`）共享同一套
// `~/.verdor/daemon/{models,auth,settings}.json` 凭据解析链，但严格隔离运行边界，
// 默认走无会话污染、零破坏性写工具的短时非流式结构化调用。
//
// # 核心类型与入口
//
//   - [FeatureKey] 枚举常量：[FeatureAutoTitle]（`auto_title`）、[FeatureAutoTag]（`auto_tag`）、
//     [FeatureContextSummary]（`context_summary`）、[FeatureCommitAssist]（`commit_assist`）与 [FeatureDiagnosticAssist]（`diagnostic_assist`）；
//   - [Service] 接口与默认实现 [Runner]（由 [NewRunner] 构造，支持 [Runner.WithClientBuilder] 替换离线测试工厂）：
//     提供 [Runner.IsFeatureEnabled]、[Runner.Invoke] 与 [Runner.SuggestSessionTitle]；
//   - 模型目标与工厂：[ResolvedModelTarget]、[ResolveModelTarget]、[ClientBuilder] 与 [BuildBambooClient]，供本包与 `internal/harness/bamboo` 共同复用；
//   - 请求与响应：[InvokeRequest] 与 [InvokeResult]。
//
// # 典型用法
//
// 在配置与凭据就绪时执行一次自动会话标题建议（不可用时安全静默降级）：
//
//	runner := platformai.NewRunner(cfgMgr)
//	title, err := runner.SuggestSessionTitle(ctx, firstUserPrompt)
//	if errors.Is(err, contracts.ErrCapabilityDisabled) {
//		return ""
//	}
//
// # 运行边界与错误语义
//
//   - 零污染与工具禁用：所有 [Runner.Invoke] 调用强制设置 `ToolChoice: "none"` 且绝不写入用户对话历史；
//   - 有界预算：单次推理默认超时 `15s`、默认输出上限 `1024` Token、硬编码输出封顶 `4096` Token；
//   - 静默降级契约：当 `cfgMgr` 为 nil、`bamboo_capabilities` 总开关关闭、对应子能力关闭或尚无可用模型凭据时，
//     统一返回包裹 [contracts.ErrCapabilityDisabled] 的错误供上层调用方无感降级。
//
// # 并发模型
//
// [Runner] 本身无可变共享内存状态，每次调用按传入 `ctx` 实时读取配置摘要与解析凭据，支持多 goroutine 并发安全调用。
package platformai
