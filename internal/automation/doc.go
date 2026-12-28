// Package automation 实现 VerdorDaemon 的纯 Go 持久化自动化规则引擎、
// 事件触发器、公平认领源、回合执行器与会话级只读任务投影器。
//
// 本包依据 design/0065、design/0079、design/0080 与 design/0081 构建，
// 完全基于 Go 标准库、`bamboo-base-go` 调度原语与 [contracts] 领域契约（零新增第三方依赖），
// 服务于常驻守护进程的单一周期核对调度器、gRPC 管理接口与 `verdor-mcp-bridge` 自动化工具。
//
// # 核心类型与模块分工
//
//   - [Service] 与 [NewService]：自动化子系统权威门面，完整实现 [contracts.AutomationService]
//     与 [contracts.AutomationSessionTurnObserver]，串联计划 CRUD、立即触发、Webhook 密钥轮换、
//     结构化错误（design/0079）与多语种提示（design/0080），并通过 [Service.SessionProjector]
//     对外暴露会话关联只读投影；
//   - [ValidateTimeRule]、[NextAfter] 与 [PreviewSchedule]：实现 at（一次性）、every（固定锚点周期）
//     与严格五段式 cron（分时日月周 + 独立 IANA 时区）的纯 Go 校验、游标推进与未来触发预览，
//     在夏令时春跳场景跳过不存在的当地时间、秋回拨场景按两个不同 UTC 瞬间分别呈现并附带偏移标签；
//   - [Wakeup]：非阻塞、自动合并的异步唤醒通道，供手动触发、Git 分支推进与通用 Webhook
//     入箱后即时唤醒调度 Worker，避免等待下一个 5 秒周期；
//   - [DurableSource] 与 bamboo_adapter：封装 [contracts.AutomationRepository]、[Wakeup]、
//     节点级动态运行配置与启动对账钩子，对接 `bamboo-base-go` 周期核对驱动的 ClaimDue、
//     RecordComponentResult 与唯一受控业务组件（`scheduled_turn`）；
//   - [Executor]：承载自动化触发项的幂等执行、会话存活性探测、并发锁防重入与状态回写；
//   - [ResolveGitBranchOID] 与 [GitTriggerWatcher]：纯 Go 只读监听已登记仓库分支推进
//     （兼容普通仓库与 Git Worktree，绝不写 `.git/hooks` 或启动外部 Git 子进程）；
//   - [WebhookHandler] 与 [SecretStore]：独立 `0600` 密钥存储与受限流保护的通用 HMAC-SHA256
//     Webhook 接收器（默认 Fail-Closed，严防重放与暴力爆破）；
//   - [SessionProjector]：依据 design/0081 将绑定至指定会话的持久化自动化计划与近期运行记录
//     投影为强只读 [corev1.BackgroundTaskSummary] 与结构化时间线，供「终端 / 实况看板」统一观测。
//
// # 安全与并发边界
//
//   - 密钥与路径安全：[SecretStore] 强制私有目录 `0700`、密钥文件 `0600` 并拒绝符号链接；
//     [ResolveGitBranchOID] 拒绝 `..` 路径穿越与符号链接并限制符号引用递归深度不超过 5 层；
//   - 并发契约：[Service]、[Wakeup]、[DurableSource]、[Executor]、[GitTriggerWatcher]、
//     [WebhookHandler] 与 [SessionProjector] 的导出方法均支持多 goroutine 并发安全调用。
package automation
