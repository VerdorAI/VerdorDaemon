package external

import (
	"context"
	"fmt"
	"strings"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// supportsACPSteering 仅按实测过的协议与版本准入；同品牌的 stream-json 或其他 ACP 实现不继承此能力。
func supportsACPSteering(kind corev1.HarnessKind, resp acp.InitializeResponse) bool {
	h := inspectACPSteering("stdio", resp)
	if kind != corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY {
		return verifiedACPReentrantPrompts[h]
	}
	var meta struct {
		TurnUsage bool `json:"turnUsage"`
	}
	return h.protocol == 1 && h.name == "Antigravity ACP Server" && h.version == "1.5.32" &&
		resp.AgentCapabilities.Meta.Get("antigravity", &meta) == nil && meta.TurnUsage
}

// agyPromptChain 由 acpSession.mu 保护。agy 收到后续 Prompt 时，旧请求先返回无 usage 的 end_turn，
// 流式输出和最终 usage 转交给新请求。整个请求链仍然只对应一个宿主轮次。
type agyPromptChain struct {
	ctx   context.Context
	ready chan struct{}
	next  *agyHandoff
}

type agyHandoff struct {
	id     string
	ack    chan error
	result chan agyPromptResult
}

type agyPromptResult struct {
	resp acp.PromptResponse
	err  error
}

// ReportsSteerConsumption 表示只有经准入的 agy 会话才区分交接回执和消费确认。
func (s *acpSession) ReportsSteerConsumption() bool {
	return s.kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY && s.caps.GetSupportsSteer()
}

// SteerTurnWithID 在已确认主请求开始后向同一会话追加一次 Prompt。调用方超时不能触发 SDK 的 session/cancel。
func (s *acpSession) SteerTurnWithID(ctx context.Context, turnID, deliveryID, text string) error {
	if !s.ReportsSteerConsumption() {
		return s.steerReentrantPrompt(ctx, turnID, text)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	turn, group := s.activeTurn, s.promptGroup
	if turn == nil || turn.id != turnID || group == nil || group.agy == nil || strings.TrimSpace(text) == "" {
		s.mu.Unlock()
		return contracts.ErrPreconditionFailed
	}
	chain := group.agy
	s.mu.Unlock()
	select {
	case <-chain.ready:
	case <-chain.ctx.Done():
		return contracts.ErrPreconditionFailed
	case <-ctx.Done():
		return ctx.Err()
	}

	s.mu.Lock()
	if s.activeTurn != turn || group.sealed || turn.interrupted || s.closing || s.closed || s.exited || chain.next != nil || ctx.Err() != nil {
		s.mu.Unlock()
		return contracts.ErrPreconditionFailed
	}
	next := &agyHandoff{id: deliveryID, ack: make(chan error, 1), result: make(chan agyPromptResult, 1)}
	chain.next = next
	sid := acp.SessionId(s.externalSessionID)
	s.mu.Unlock()

	go func() {
		resp, err := s.conn.Prompt(chain.ctx, acp.PromptRequest{
			SessionId: sid, Prompt: buildACPPromptBlocks(contracts.TurnInput{Prompt: text}),
		})
		// 新请求在交接前被拒绝：原请求仍在运行，不得终止它或把本次提交报成成功。
		if err != nil {
			s.mu.Lock()
			if chain.next == next {
				chain.next = nil
				next.ack <- err
			}
			s.mu.Unlock()
		}
		next.result <- agyPromptResult{resp: resp, err: err}
	}()
	select {
	case err := <-next.ack:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// followAgyPromptsLocked 在持锁状态进出，等待协议回包时释放锁。交接只代表已接收，不提前提交用户消息。
// 1.5.32 未提供逐条消费事件，保守等最后一条 Prompt 正常返回整轮 usage 再确认，取消或断线交由 Actor 核对。
func (s *acpSession) followAgyPromptsLocked(turn *activeTurnState, group *acpPromptGroup, resp acp.PromptResponse, err error) (acp.PromptResponse, error) {
	var ids []string
	for group.agy.next != nil {
		next := group.agy.next
		group.agy.next = nil
		if err != nil || resp.StopReason != acp.StopReasonEndTurn || resp.Usage != nil || turn.interrupted {
			group.sealed = true
			next.ack <- fmt.Errorf("antigravity: prompt handoff not confirmed")
		} else {
			ids = append(ids, next.id)
			next.ack <- nil
		}
		s.mu.Unlock()
		result := <-next.result
		s.mu.Lock()
		if s.activeTurn != turn || group.sealed {
			return resp, err
		}
		resp, err = result.resp, result.err
	}
	group.sealed = true
	if err == nil && resp.StopReason == acp.StopReasonEndTurn && resp.Usage != nil && !turn.interrupted && !s.closed && !s.exited {
		for _, id := range ids {
			if id != "" {
				s.mu.Unlock()
				s.emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventSteerConsumed, TurnID: turn.id, ItemID: id})
				s.mu.Lock()
			}
		}
	}
	return resp, err
}
