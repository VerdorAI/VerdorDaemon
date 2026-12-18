// Package delivery 定义运行中消息的纯投递决策（design/0054）。
// 不依赖协议驱动、存储或 Actor；尤其不存在“取消后重发”这个动作。
package delivery

import (
	"context"
	"errors"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// TurnSteerer 由能在同一轮内注入的驱动实现。驱动必须在发包前复核目标轮。
type TurnSteerer interface {
	SteerTurn(ctx context.Context, turnID, text string) error
}

// TurnSteererWithID 由支持透传投递标识以精确关联同轮小轮边界消费证据的原生驱动实现（BUG 0147）。
type TurnSteererWithID interface {
	TurnSteerer
	SteerTurnWithID(ctx context.Context, turnID, deliveryID, text string) error
}

// SteerConsumptionReporter 由能在引擎实际把插入消息纳入下一小轮上下文时发射
// [contracts.CanonicalEventSteerConsumed] 的原生驱动实现（BUG 0147）。
// 返回 true 时，宿主不得把 RPC ACK 误判为模型已读，而必须等消费事件才落盘 steer_committed。
type SteerConsumptionReporter interface {
	ReportsSteerConsumption() bool
}

// SteerAfterApprovalResolver 由在底层权限或提问卡未应答前拒绝并发同轮插入的原生驱动实现
// （如 Antigravity ACP，design/0054 §2.3）。返回 true 时，宿主须先通过 ResolveApproval
// 将审批裁决写回底层驱动，待权限阻塞解除后再刷出审批期暂存的同轮插入。
type SteerAfterApprovalResolver interface {
	DefersSteerUntilApprovalResolved() bool
}

// SteerHandoffAwaiter 由在 SteerTurnWithID 内等待当前执行步自然交接才返回回执的原生驱动实现
// （如 Antigravity ACP，design/0054 §2.3）。此类驱动在长工具或长推理期间交接耗时可能超过普通
// RPC 预算，宿主不得用 15 秒短超时截断并误标为 unknown，而应绑定回合中断、结算与停机生命周期。
type SteerHandoffAwaiter interface {
	AwaitsTurnStepForSteerAck() bool
}

// ErrBoundaryPassed 表示原请求已经返回，驱动未发停止指令。
// 宿主只能等待该段的真实终态，不能据此假定执行成功或允许续发。
var ErrBoundaryPassed = errors.New("delivery: segment response already received")

// BoundaryStopper 在宿主观察到当前工具批次完成时请求停止底层执行段。
// 返回 nil 只表示已发起；必须等该段的真实终态才允许原会话续发。
type BoundaryStopper interface {
	StopAtBoundary(ctx context.Context, turnID string) error
}

// BoundaryGate 由能在下一小轮前自行停下的驱动实现，不在工具处理过程中取消。
type BoundaryGate interface {
	SetBoundarySteer(turnID string, pending bool)
}

// CanYield 表示该驱动能将执行权交回宿主，不代表引擎原生支持 Steer。
func CanYield(h contracts.HarnessSession) bool {
	_, gate := h.(BoundaryGate)
	_, stop := h.(BoundaryStopper)
	return gate || stop
}

// ClassifySteerCapability 显式区分 4 级插队能力，避免将原生同轮插入、协作式边界让出、
// 分段停止续跑与仅支持整轮后排队混为单一布尔值（BUG 0096 / BUG 0138）。
func ClassifySteerCapability(h contracts.HarnessSession) corev1.SteerCapability {
	if h == nil {
		return corev1.SteerCapability_STEER_CAPABILITY_FOLLOW_UP_ONLY
	}
	if _, native := h.(TurnSteerer); native && h.Capabilities().GetSupportsSteer() {
		return corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER
	}
	if _, gate := h.(BoundaryGate); gate {
		return corev1.SteerCapability_STEER_CAPABILITY_COOPERATIVE_BOUNDARY
	}
	if _, stop := h.(BoundaryStopper); stop {
		return corev1.SteerCapability_STEER_CAPABILITY_SEGMENT_RESUME
	}
	return corev1.SteerCapability_STEER_CAPABILITY_FOLLOW_UP_ONLY
}

// SupportsNativeInPlaceSteer 返回该驱动是否支持原生同轮直接注入通道（Codex / Pi / Antigravity ACP）。
func SupportsNativeInPlaceSteer(h contracts.HarnessSession) bool {
	return ClassifySteerCapability(h) == corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER
}

// SupportsNonInterruptingSteer 返回该驱动是否真正支持运行中同轮无中断插入。
// 原生 TurnSteerer（NATIVE_STEER）与协作式小轮自然让出（COOPERATIVE_BOUNDARY，如 Bamboo）均不触发
// Interrupt/Cancel；严禁把强停续跑（SEGMENT_RESUME / BoundaryStopper）冒充为无中断同轮插入。
func SupportsNonInterruptingSteer(h contracts.HarnessSession) bool {
	tier := ClassifySteerCapability(h)
	return tier == corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER ||
		tier == corev1.SteerCapability_STEER_CAPABILITY_COOPERATIVE_BOUNDARY
}

// MergeSetter 由在引擎内部管理小轮消费批次的适配器实现。
type MergeSetter interface{ SetSteerMerge(merge bool) }

// Intent 是用户选择的消费时机，持久化值不随具体传输变化。
type Intent string

const (
	Steer    Intent = "steer"     // 当前 Loop 下一次模型调用前。
	FollowUp Intent = "follow_up" // 整轮正常结束并释放后。
)

// Profile 描述当前连接实际可以保证的能力。
type Profile struct{ InPlace, HostQueue bool }

// Decide 校验发送能力与目标。失败时不得改投另一种意图。
func Decide(profile Profile, intent Intent, active, expected string) error {
	switch intent {
	case Steer:
		if !profile.InPlace {
			return contracts.ErrUnsupported
		}
	case FollowUp:
		if !profile.HostQueue {
			return contracts.ErrUnsupported
		}
	default:
		return contracts.ErrInvalidArgument
	}
	if active == "" || (expected != "" && expected != active) {
		return contracts.ErrPreconditionFailed
	}
	return nil
}

// Next 返回一个可在同一权限范围消费的队首批次，不跨越其他客户端或目标轮。
// 调用者仅可在整轮正常结束并完成安全校验后取出该批次。
func Next(items []contracts.DeliveryRecord, merge bool) []contracts.DeliveryRecord {
	if len(items) == 0 {
		return nil
	}
	first := items[0]
	n := 1
	// 决策回复（AskQuestion）独立成批，严禁与普通排队消息合并拼接；
	// 当 ClientID 为空时仍按同源 (ClientID, ClientKind, Intent, TargetTurnID) 正常合并，修复 BUG 0096 静默失效。
	if merge && !first.IsDecisionReply {
		for _, item := range items[1:] {
			if item.IsDecisionReply || item.ClientID != first.ClientID || item.ClientKind != first.ClientKind || item.Intent != first.Intent || item.TargetTurnID != first.TargetTurnID {
				break
			}
			n++
		}
	}
	return items[:n]
}
