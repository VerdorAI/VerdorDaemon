package external

import (
	"context"
	"fmt"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
)

// 边界停止不使用 Interrupt 的软取消宽限。超过此期限只能判定失败，不能续发。
const acpBoundaryTimeout = 15 * time.Second

type acpBoundaryStop struct {
	written chan struct{} // 原 Prompt 可能先于 Cancel 写完返回，不能提前复用 sessionId。
	err     error         // written 关闭后可读
	timer   *time.Timer
}

// StopAtBoundary 由宿主确认工具结果落盘后调用。返回 nil 仅表示已发通知，
// 只有原 Prompt 的真实回包才能触发可续发的 ABORTED。不裁决审批，不取消 Prompt context。
func (s *acpSession) StopAtBoundary(ctx context.Context, turnID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.caps != nil && s.caps.SupportsSteer {
		s.mu.Unlock()
		return contracts.ErrUnsupported
	}
	turn := s.activeTurn
	// 工具完成帧仍在 Actor 队列中时，原 Prompt 可能已经返回甚至释放槽位。
	// 此时绝不补发会话级 Cancel，也不把尚未消费的正常终态误判为停止失败。
	if turnID != "" && s.boundaryPassedID == turnID && s.boundary == nil && (turn == nil || turn.id == turnID) {
		s.mu.Unlock()
		return delivery.ErrBoundaryPassed
	}
	if turn == nil || turnID == "" || turn.id != turnID || turn.isInterrupted() || s.promptReturned || s.boundary != nil ||
		s.closing || s.closed || s.exited || s.conn == nil || s.externalSessionID == "" || len(s.pendingApprovals) != 0 || len(s.toolCalls) != 0 {
		s.mu.Unlock()
		return fmt.Errorf("%w: ACP target turn is not at an available tool boundary", contracts.ErrPreconditionFailed)
	}
	id := acp.SessionId(s.externalSessionID)
	stop := &acpBoundaryStop{written: make(chan struct{})}
	s.boundary = stop
	stop.timer = time.AfterFunc(acpBoundaryTimeout, func() {
		s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, "ACP boundary stop timed out; session cannot be reused", nil, nil)
	})
	s.mu.Unlock()

	stop.err = s.conn.Cancel(ctx, acp.CancelNotification{SessionId: id})
	close(stop.written)
	if stop.err != nil {
		s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, stop.err.Error(), nil, nil)
	}
	return stop.err
}
