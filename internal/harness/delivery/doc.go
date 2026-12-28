// Package delivery 定义运行中消息投递（插队发送与排队发送）的纯领域决策、驱动能力分级与队首出队规则。
//
// 本包承接 design/0054 与 research/0035，沿用 design/0039 的极薄核心包范式，
// 为上层 SessionActor 与各执行引擎驱动提供无状态、零 I/O 的运行中消息投递契约。
// 本包不依赖协议驱动、持久化存储或 Actor 循环，且明确不定义“取消当前任务后再重发”作为插队实现。
//
// # 四级插队能力分级与接口分层
//
// [ClassifySteerCapability] 按驱动实际实现的接口与能力声明，将运行中投递能力严格划分为四档
// （返回值对应 [corev1.SteerCapability]）：
//
//   - [corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER]：实现 [TurnSteerer] 且
//     `Capabilities().GetSupportsSteer()` 为 true 的原生同轮注入驱动（如 Codex、Pi 与
//     Antigravity ACP）；[SupportsNativeInPlaceSteer] 仅对此档返回 true；
//   - [corev1.SteerCapability_STEER_CAPABILITY_COOPERATIVE_BOUNDARY]：实现 [BoundaryGate]
//     并在下一小轮前主动让出执行权的协作式边界驱动；
//   - [corev1.SteerCapability_STEER_CAPABILITY_SEGMENT_RESUME]：实现 [BoundaryStopper]
//     并在工具批次收尾后请求停止当前执行段再续跑的驱动；
//   - [corev1.SteerCapability_STEER_CAPABILITY_FOLLOW_UP_ONLY]：仅支持整轮正常结束后由宿主排队续发。
//
// [SupportsNonInterruptingSteer] 对原生同轮注入（NATIVE_STEER）与协作式边界让出
// （COOPERATIVE_BOUNDARY）返回 true，明确排除强停续跑（SEGMENT_RESUME）；
// [CanYield] 判断驱动是否实现了 [BoundaryGate] 或 [BoundaryStopper]。
//
// 针对不同原生引擎的协议细节，本包定义四类可选扩展接口：
//
//   - [TurnSteererWithID]：透传投递标识以精确关联同轮小轮边界消费证据；
//   - [SteerConsumptionReporter]：宣告驱动会在引擎真正将消息纳入下一小轮上下文时发射
//     [contracts.CanonicalEventSteerConsumed]，避免将 RPC ACK 误判为模型已读；
//   - [SteerAfterApprovalResolver]：宣告驱动在未决权限或提问卡解除前拒绝并发同轮插入，
//     要求宿主先完成 ResolveApproval 再刷出暂存插入；
//   - [SteerHandoffAwaiter]：宣告驱动在 SteerTurnWithID 内等待当前执行步自然交接，
//     宿主不得以短超时截断并误标为未知状态；
//   - [MergeSetter]：供引擎侧管理内部小轮消费批次合并开关。
//
// # 投递准入与队首批次提取
//
// [Intent] 表示用户选择的消费时机：[Steer]（当前 Loop 下一小轮前）与 [FollowUp]（整轮正常结束后）。
// [Decide] 根据当前连接能力 [Profile]（InPlace 与 HostQueue）、意图与活跃回合校验准入：
// 能力不足返回 [contracts.ErrUnsupported]，意图非法返回 [contracts.ErrInvalidArgument]，
// 当前无活跃轮或预期回合失配返回 [contracts.ErrPreconditionFailed]；校验失败时严禁静默改投另一种意图。
//
// [Next] 在整轮正常结束并完成安全校验后，从持久化待发切片中提取可同批消费的队首 [contracts.DeliveryRecord] 切片。
// 启用合并（merge=true）时，仅合并同源（相同 ClientID、ClientKind、Intent 与 TargetTurnID）的连续非决策项；
// 问答决策回复（IsDecisionReply=true）始终独立成批，绝不与普通排队消息拼接。
//
// # 错误与并发边界
//
// [ErrBoundaryPassed] 表示调用 [BoundaryStopper.StopAtBoundary] 时原执行段响应已返回，
// 调用方必须等待该段真实终态后再决定是否续发。
//
// 本包全部函数均为纯计算且无共享可变状态，可被任意 goroutine 并发安全调用；
// 仅依赖 Go 标准库、`gen/verdor/core/v1` 与 `internal/contracts`，不持有连接、定时器或后台任务。
package delivery
