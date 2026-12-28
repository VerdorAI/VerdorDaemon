package external

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	acp "github.com/coder/acp-go-sdk"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// acpSteerHandshake 只保留准入需要的握手字段。两个提示相互独立，都不是同轮消费证明。
type acpSteerHandshake struct {
	transport, name, version string
	protocol                 acp.ProtocolVersion
	steering, promptQueueing bool
}

func inspectACPSteering(transport string, resp acp.InitializeResponse) acpSteerHandshake {
	h := acpSteerHandshake{transport: transport, protocol: resp.ProtocolVersion}
	if info := resp.AgentInfo; info != nil {
		h.name, h.version = info.Name, info.Version
	}
	var steering, claudeCode map[string]json.RawMessage
	if resp.Meta.Get("steering", &steering) == nil {
		h.steering = string(steering["supported"]) == "true"
	}
	if resp.AgentCapabilities.Meta.Get("claudeCode", &claudeCode) == nil {
		h.promptQueueing = string(claudeCode["promptQueueing"]) == "true"
	}
	return h
}

// 仅收录实测过的精确握手：同会话重入必须在小轮边界消费，错过边界须拒绝而非另起一轮，
// 主响应负责整轮用量，附属响应只确认投递。design/0054 §2.3：目前没有通过实机验收的实现。
var verifiedACPReentrantPrompts = map[acpSteerHandshake]bool{}

// acpPromptGroup 由单个逻辑会话的当前轮独占。准入与封口均由 acpSession.mu 保护。
type acpPromptGroup struct {
	ready, sealed bool
	pending       sync.WaitGroup
	agy           *agyPromptChain
}

// Steer 实现 [contracts.HarnessSession]，读取当前活跃回合标识并委托 [acpSession.SteerTurn] 投递同轮插队消息。
func (s *acpSession) Steer(ctx context.Context, text string) error {
	s.mu.Lock()
	var id string
	if s.activeTurn != nil {
		id = s.activeTurn.id
	}
	s.mu.Unlock()
	return s.SteerTurn(ctx, id, text)
}

// SteerTurn 仅向目标轮投递附属 Prompt。返回前等待代理回执，不持有会话锁。
func (s *acpSession) SteerTurn(ctx context.Context, turnID, text string) error {
	if s.ReportsSteerConsumption() {
		return s.SteerTurnWithID(ctx, turnID, "", text)
	}
	return s.steerReentrantPrompt(ctx, turnID, text)
}

func (s *acpSession) steerReentrantPrompt(ctx context.Context, turnID, text string) error {
	s.mu.Lock()
	if s.caps == nil || !s.caps.SupportsSteer {
		s.mu.Unlock()
		return fmt.Errorf("%w: ACP peer has no verified in-place steering adapter", contracts.ErrUnsupported)
	}
	turn, group := s.activeTurn, s.promptGroup
	if turn == nil || turn.id != turnID || turn.isInterrupted() || group == nil || !group.ready || group.sealed || s.closing || s.closed || s.exited || strings.TrimSpace(text) == "" {
		s.mu.Unlock()
		return fmt.Errorf("%w: ACP target turn is not accepting steering", contracts.ErrPreconditionFailed)
	}
	if ctx != nil && ctx.Err() != nil {
		s.mu.Unlock()
		return ctx.Err()
	}
	group.pending.Add(1)
	id := s.externalSessionID
	s.mu.Unlock()
	defer group.pending.Done()
	blocks, blockErr := buildACPPromptBlocksWithCapabilities(contracts.TurnInput{Prompt: text}, s.allowsPromptImage())
	if blockErr != nil {
		return blockErr
	}
	// SDK 在 Prompt 的 context 取消时会补发 session/cancel。由连接收敛请求，不绑定调用方超时。
	resp, err := s.conn.Prompt(context.Background(), acp.PromptRequest{SessionId: acp.SessionId(id), Prompt: blocks})
	if err != nil {
		return err
	}
	if resp.StopReason != acp.StopReasonEndTurn {
		return fmt.Errorf("ACP steering not confirmed: %s", resp.StopReason)
	}
	return nil
}
