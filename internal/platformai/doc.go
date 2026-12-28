// Package platformai 实现 VerdorDaemon 内部使用的平台内置高阶 AI 能力底座（基于 bamboo-messages）。
//
// 本包依据 spec/0010、design/0030、design/0050、design/0053、design/0067、design/0069、
// design/0080 与 design/0089，与面向用户的内生 Bamboo 直接对话引擎（`internal/harness/bamboo`）
// 共享同一套 `~/.verdor/daemon/{models,auth,settings}.json` 凭据与复合模型解析链，
// 通过全链路网络代理（`ProfileHarness`，design/0089）走流式底层请求（内部收敛为单次完整结果），
// 并严格隔离运行边界：无会话历史污染、零破坏性写工具、输出受双语长度上限与有界 Token 预算保护。
//
// # 核心类型与能力目录
//
//   - [FeatureKey] 枚举常量与 [SupportedFeatures]：涵盖 [FeatureAutoTitle]（`auto_title`）、
//     [FeatureAutoTag]（`auto_tag`）、[FeatureNextActionSuggestions]（`next_action_suggestions`）、
//     [FeaturePostTurnBundle]（`post_turn_bundle`，单次合并回合后回顾/推荐/打标整理，design/0067）、
//     [FeatureContextSummary]（`context_summary`，含跨渠道对话接续摘要，design/0050）、
//     [FeatureCommitAssist]（`commit_assist`）、[FeatureDiagnosticAssist]（`diagnostic_assist`）、
//     [FeatureProjectRename]（`project_rename`）、[FeatureProjectDescription]（`project_description`）
//     与 [FeatureSessionRecap]（`session_recap`，design/0053）；
//   - [Service] 接口与默认实现 [Runner]（由 [NewRunner] 构造，支持 [Runner.WithClientBuilder]
//     替换离线测试工厂及 [Runner.SetNetworkProxy] / [Runner.WithNetworkProxy] 注入动态网络代理）：
//     提供 [Runner.IsFeatureEnabled]、[Runner.Invoke]、[Runner.SuggestSessionTitle]、
//     [Runner.ResolveOutputLocale] 及各专项业务生成入口与 [ActivityRecord] 内存诊断日志；
//   - 异步授权句柄：[Assistance] 与 [PostTurnGrant] 在任务入队前预检并固化目标语言、配置修订号
//     与目标模型指纹，绝不在等待队列中持有明文凭据；
//   - 国际化与长度守卫（design/0080）：[ResolveOutputLocale] 依据请求语境与设置解析 `"zh-CN"` / `"en-US"`
//     目标输出语种，并由 [SessionTitleRuneLimit]、[ProjectNameRuneLimit]、[ProjectDescriptionRuneLimit]、
//     [RecapItemRuneLimit]、[NextActionRuneLimit]、[TagNameRuneLimit]、[TagReasonRuneLimit]、
//     [CommitSubjectRuneLimit] 与 [CommitBodyRuneLimit] 按语种施加精确 Rune 截断；
//   - 模型目标与工厂：[ResolvedModelTarget]、[ResolveModelTarget]、[ClientBuilder]、
//     [BuildBambooClient] 与 [BuildBambooClientWithHTTPClient]，供本包与 `internal/harness/bamboo` 共同复用；
//   - 领域载荷：[InvokeRequest]、[InvokeResult]、[VisibleTurn]、[Recap]、[ExistingTagHint]、
//     [TagSuggestion]、[CommitDraft]、[ContextSummaryRecipient]、[PostTurnMask]、
//     [PostTurnBundleInput] 与 [PostTurnBundleResult]。
//
// # 典型用法
//
// 在配置与凭据就绪时执行一次自动会话标题建议（不可用时安全静默降级）：
//
//	runner := platformai.NewRunner(cfgMgr).WithNetworkProxy(proxyMgr)
//	title, err := runner.SuggestSessionTitle(ctx, firstUserPrompt)
//	if errors.Is(err, contracts.ErrCapabilityDisabled) {
//		return ""
//	}
//
// # 运行边界与错误语义
//
//   - 零污染与工具禁用：所有 [Runner.Invoke] 调用强制设置 `ToolChoice: "none"` 且绝不写入用户对话历史；
//   - 有界预算：单次推理默认超时 `15s`、默认输出上限 `1024` Token、硬编码输出封顶 `4096` Token；
//   - 标签边界约束：AI 自动打标仅允许在既有全局标签候选（[ExistingTagHint]）中挑选添加或移除，绝不凭空创建新全局标签；
//   - 静默降级契约：当 `cfgMgr` 为 nil、总开关关闭、对应子能力关闭或尚无可用模型凭据时，
//     统一返回包裹 [contracts.ErrCapabilityDisabled] 的错误供上层调用方无感降级。
//
// # 并发模型
//
// [Runner] 使用独立读写锁保护热更新的代理客户端，活动诊断记录表并发安全；
// 每次调用按传入 `ctx` 实时读取配置摘要与解析凭据，支持多 goroutine 安全并发调用。
package platformai
