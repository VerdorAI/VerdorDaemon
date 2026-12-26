<!-- init-deep:synced@34d452a -->

# platformai · 知识索引

## 概述

`VerdorDaemon` 内部的平台高阶 AI 能力底座（基于 `bamboo-messages`），与内生 `internal/harness/bamboo` 共享 `~/.verdor/daemon/{models,auth,settings}.json` 凭据解析链，但严格隔离于用户对话历史之外；统一承载 7 项无会话污染、零写工具（`ToolChoice="none"`）的流式轻调用能力（自动标题、自动标签、下一步推荐直发按钮、回合后合并整理、长对话摘要/接续总结、Git 提交建议、项目命名/简介与故障归因）及脱敏活动诊断日志。

## 目录结构

```text
internal/platformai/
├── doc.go                  # 包级契约：零污染隔离、ToolChoice="none"、有界预算与静默降级
├── service.go              # FeatureKey 枚举、Service 接口、Runner 与有界授权校验 Invoke
├── client_factory.go       # ResolvedModelTarget、ResolveModelTarget、ClientBuilder 与 BuildBambooClient
├── assistance.go           # Assistance 显式授权令牌（PrepareProjectRename / PrepareProjectDescription / PrepareSessionRecap）
├── capabilities_ext.go     # 扩展子能力封装（auto_tag / next_action_suggestions / commit_assist / diagnostic_assist 等）
├── post_turn_bundle.go     # PostTurnGrant 与回合后单次合并整理调用（减少多路重复推理）
├── continuation_summary.go # 跨渠道接续流式上下文摘要与接收方脱敏披露（InspectContextSummary）
├── prompts_i18n.go         # 中英双语提示词、输出语种解析（ResolveOutputLocale）与分语种 Rune 上限
├── json_extract.go         # 结构化模型输出 JSON 容错提取与标签清洗
├── activity_log.go         # 近期调用诊断记录（RecordActivity / CapabilityStatus，脱敏计数与延迟统计）
└── *_test.go               # 授权门禁、合并整理、接续摘要、双语提示词与离线 Mock 测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 增改子能力枚举或通用轻调用超时/预算 | `service.go` | `FeatureKey`（7 项子能力），默认超时 15s、默认 1024 / 硬封顶 4096 Token |
| 修改模型目标解析或 `bamboo-messages` 客户端构造 | `client_factory.go` | `ResolveModelTarget`、`BuildBambooClient`（与 `internal/harness/bamboo` 共用） |
| 调整显式授权单次能力（项目重命名/简介/Recap） | `assistance.go` | 须先经 `Prepare*` 获授 `Assistance` 并在推理前后校验配置未变更 |
| 修改回合后合并整理或下一步推荐提示词 | `post_turn_bundle.go` / `prompts_i18n.go` | 合并多子能力单次请求并按输出语种固化模板与长度上限 |
| 调整跨渠道对话接续摘要生成 | `continuation_summary.go` | 供 `internal/daemon/pool_continuation.go` 调用并披露接收方指纹 |
| 查看或调整平台 AI 活动诊断台账 | `activity_log.go` | `CapabilityStatus` 返回 `GetPlatformAICapabilityStatusResponse` |

## 约定

- **零污染与工具禁用**：所有 `Runner.Invoke` 强制 `ToolChoice: "none"`，绝不写入用户对话消息历史、绝不触发文件/命令副作用；
- **显式授权防配置漂移**：需要受控授权的子能力必须先获取 `*Assistance` 或 `*PostTurnGrant`，执行前核验底层模型目标、思考预算与输出语种仍与授权一致，否则返回 `contracts.ErrCapabilityDisabled`；
- **流式传输与有界输出**：全量走流式接口收集增量并受 `15s` 默认超时、`4096` Token 硬上限保护；
- **诚实静默降级**：当 `cfgMgr == nil`、`bamboo_capabilities` 总开关或子开关关闭、或缺少有效凭据时统一返回 `contracts.ErrCapabilityDisabled`，供上层无感降级。

## 反模式

- 直接在业务包里绕过 `platformai.Runner` 手动拼装 `bamboo-messages` 客户端发起辅助推理（会丢失总开关守卫、活动诊断日志与语种固化）；
- 在平台轻调用请求中开启工具声明或放宽 `hardMaxInvokeTokens`；
- 在未校验 `Assistance.Valid(ctx)` 的情况下将异步推理结果回写会话或项目元数据。

## 调试路径

1. **自动标题/标签/摘要未触发** → 检查 `CapabilityStatus` 输出中总开关、目标子能力开关及所绑定的模型凭据是否就绪；
2. **输出语言不符合预期** → 检查 `ResolveOutputLocale` 对请求上下文 locale 与节点持久化设置的解析优先级；
3. **测试验证** → 运行 `go test ./internal/platformai/...`。
