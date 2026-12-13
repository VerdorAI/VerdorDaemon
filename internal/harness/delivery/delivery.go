// Package delivery 定义运行中消息的纯投递决策（design/0050）。
// 不依赖协议驱动、存储或 Actor；尤其不存在“取消后重发”这个动作。
package delivery

import (
	"context"
	"errors"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// TurnSteerer 由能在同一轮内注入的驱动实现。驱动必须在发包前复核目标轮。
type TurnSteerer interface {
	SteerTurn(ctx context.Context, turnID, text string) error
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
	if merge && first.ClientID != "" {
		for _, item := range items[1:] {
			if item.ClientID != first.ClientID || item.ClientKind != first.ClientKind || item.Intent != first.Intent || item.TargetTurnID != first.TargetTurnID {
				break
			}
			n++
		}
	}
	return items[:n]
}
