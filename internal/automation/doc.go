// Package automation 实现 VerdorDaemon 的纯 Go 持久化自动化规则引擎、事件唤醒信号与公平认领源。
//
// 本包依据 design/0065 与 plan/0068 构建，完全基于 Go 标准库与 [contracts] 领域契约，
// 零新增第三方依赖，服务于常驻守护进程的单一周期核对调度器：
//
//   - [Wakeup]：提供非阻塞、自动合并的异步唤醒通道，供手动触发、Git 分支推进与通用 Webhook
//     入箱后即时唤醒调度 Worker，避免等待下一个 5 秒周期；
//   - [ValidateTimeRule]、[NextAfter] 与 [PreviewSchedule]：实现 at（一次性）、every（固定锚点周期）
//     与严格五段式 cron（分时日月周 + 独立 IANA 时区）的纯 Go 校验、游标推进与未来触发预览，
//     在夏令时春跳场景跳过不存在的当地时间、秋回拨场景按两个不同 UTC 瞬间分别呈现并附带偏移标签；
//   - [DurableSource]：封装 [contracts.AutomationRepository]、[Wakeup]、节点级动态运行配置与启动对账钩子，
//     提供面向 bamboo-base-go 周期核对驱动的 ClaimDue 与 RecordComponentResult 适配边界。
package automation
