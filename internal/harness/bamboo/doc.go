// Package bamboo 实现 VerdorDaemon 内生 BambooHarness 执行引擎驱动（HARNESS_KIND_BAMBOO）。
//
// 本包基于 `github.com/bamboo-services/bamboo-agent` 与 `github.com/bamboo-services/bamboo-messages`
// 在守护进程内直接运行多轮流式对话与工具调用循环，具备以下特征：
//   - 消费 `~/.verdor/daemon/{models,auth,settings}.json` 唯一配置真源，无需拉起外部子进程；
//   - 建会前 Warmup 毫秒级返回全量已就绪服务商模型、思考深度与执行权限配置项；
//   - 原生对接 `SessionActor` 的流式事件、人工审批仲裁（ApprovalBroker）、动态热切模型与工作区安全边界。
package bamboo
