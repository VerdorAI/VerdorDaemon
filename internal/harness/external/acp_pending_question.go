package external

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 提问等待态（ask_question）携带媒体附件的两段解封与预检辅助（BUG 0159）
// ==============================

const (
	// acpDecisionReplyPreflightTimeout 控制在提问等待态携带附件时等待上游明确预检拒单或首帧接纳的上限。
	// JSON-RPC -32602 参数校验拒单通常在数毫秒内返回；超过该上限视为上游已受理且正在静默推理。
	acpDecisionReplyPreflightTimeout = 5 * time.Second

	// defaultACPMediaOnlyFallbackText 与 acp_client.go buildACPPromptBlocks 保持一致，
	// 拆解纯文本解封阶段时将其视作“用户未输入额外正文”而非真实回答文本。
	defaultACPMediaOnlyFallbackText = "请结合附带的图片或文件协助处理。"
)

// hasNonTextACPBlocks 判断待发送的 ACP Prompt 块中是否包含图片、音频、文件链接或内联资源等非文本块。
func hasNonTextACPBlocks(blocks []acp.ContentBlock) bool {
	for _, blk := range blocks {
		if blk.Text == nil {
			return true
		}
	}
	return false
}

// isACPPendingQuestionMediaError 识别上游 ACP 代理在 ask_question 等待态拒收媒体附件的特征错误。
//
// 实机 agy 1.6.0 报文：
// JSON-RPC -32602 "Media attachments can't answer the agent's pending question; reply in text"
func isACPPendingQuestionMediaError(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "media attachments can't answer") {
		return true
	}
	if strings.Contains(lower, "pending question") &&
		(strings.Contains(lower, "reply in text") ||
			strings.Contains(lower, "media") ||
			strings.Contains(lower, "attachment") ||
			strings.Contains(lower, "image")) {
		return true
	}
	return false
}

// isACPPendingQuestionRejection 识别因上游仍处于未决提问/审批等待态而拒收 Prompt 的明确错误。
func isACPPendingQuestionRejection(err error) bool {
	if err == nil {
		return false
	}
	if isACPPendingQuestionMediaError(err) || isAgyWaitingForAnswerError(err) {
		return true
	}
	lower := strings.ToLower(err.Error())
	var rpcErr *acp.RequestError
	if errors.As(err, &rpcErr) && strings.Contains(lower, "pending question") {
		return true
	}
	return false
}

// wrapACPPreflightError 将零输出前置拒收错误包装为带中文业务语义的 ErrPreconditionFailed，
// 供上层保留用户草稿、维持 waitingForDecision 并在客户端呈现清晰中文提示（spec/0007）。
func wrapACPPreflightError(err error) error {
	if err == nil {
		return nil
	}
	if isACPPendingQuestionMediaError(err) {
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonSessionPendingQuestionTextOnly,
			err,
			"当前提问仅支持纯文本回复，请先回答提问后再发送图片或附件",
			nil,
		)
	}
	if isACPPendingQuestionRejection(err) {
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonSessionPendingQuestionTextOnly,
			err,
			"当前仍有待确认的提问，请先完成回答后再继续",
			nil,
		)
	}
	if errors.Is(err, contracts.ErrPreconditionFailed) {
		return err
	}
	return fmt.Errorf("%w: %v", contracts.ErrPreconditionFailed, err)
}

func extractUserPromptTextFromACPBlocks(blocks []acp.ContentBlock) string {
	var parts []string
	for _, blk := range blocks {
		if blk.Text == nil {
			continue
		}
		trimmed := strings.TrimSpace(blk.Text.Text)
		if trimmed == "" || trimmed == defaultACPMediaOnlyFallbackText {
			continue
		}
		parts = append(parts, trimmed)
	}
	return strings.TrimSpace(strings.Join(parts, "\n\n"))
}

// buildPendingQuestionMediaUnblockBlocks 构造阶段一纯文本解封 Prompt：
// 完整保留用户原意，并明确告知模型随后将立即送达所附图片/媒体文件，避免在未见图像前盲目执行。
func buildPendingQuestionMediaUnblockBlocks(blocks []acp.ContentBlock) []acp.ContentBlock {
	userText := extractUserPromptTextFromACPBlocks(blocks)
	var unblockText string
	if userText != "" {
		unblockText = userText + "\n\n[补充说明：我同时附带了图片或媒体附件。由于当前提问仅支持纯文本应答，附件将在下一条消息紧随送达；请先简要确认收到文本，待下一条附带附件的消息到达后再结合图片做完整分析与后续操作。]"
	} else {
		unblockText = "我通过附带的图片或媒体附件回答当前问题。由于当前提问仅支持纯文本应答，附件将在下一条消息紧随送达；请先简要确认收到，待下一条附带附件的消息到达后再结合图片做完整分析与后续操作。"
	}
	return []acp.ContentBlock{acp.TextBlock(unblockText)}
}

// buildPendingQuestionMediaFollowUpBlocks 构造阶段二媒体送达 Prompt：
// 保留原始全部图片/音频/文件块，并附简洁上下文指令引导模型结合前文与附件继续回应。
func buildPendingQuestionMediaFollowUpBlocks(blocks []acp.ContentBlock) []acp.ContentBlock {
	userText := extractUserPromptTextFromACPBlocks(blocks)
	var lead string
	if userText != "" {
		lead = "以下是随刚才提问回复附带的图片或媒体附件，请结合前面的说明与这些附件继续完成分析与处理：\n\n" + userText
	} else {
		lead = "以下是随刚才提问回复附带的图片或媒体附件，请结合这些附件继续完成分析与处理。"
	}
	out := make([]acp.ContentBlock, 0, len(blocks)+1)
	out = append(out, acp.TextBlock(lead))
	for _, blk := range blocks {
		if blk.Text == nil {
			out = append(out, blk)
		}
	}
	return out
}

// deliverPendingQuestionWithMedia 在上游因 ask_question 等待态拒收含媒体块的 Prompt 时，
// 顺序执行「阶段一：纯文本解封提问 -> 阶段二：送达原始图片/媒体块」，在单回合内无感接续对话。
func (s *acpSession) deliverPendingQuestionWithMedia(
	turnCtx context.Context,
	turn *activeTurnState,
	sessionID acp.SessionId,
	originalBlocks []acp.ContentBlock,
) (acp.PromptResponse, error, *acp.Usage, int) {
	// 若启用了 Antigravity PromptChain，在阶段一解封期间短暂持有串行令牌，
	// 防止并发同轮插入抢在阶段二媒体送达之前插队。
	var heldChain *agyPromptChain
	s.mu.Lock()
	if s.activeTurn == turn && s.promptGroup != nil && s.promptGroup.agy != nil {
		heldChain = s.promptGroup.agy
	}
	s.mu.Unlock()
	gateHeld := false
	if heldChain != nil {
		select {
		case <-heldChain.gate:
			gateHeld = true
		default:
		}
	}
	releaseHeldGate := func() {
		if gateHeld && heldChain != nil {
			gateHeld = false
			heldChain.releaseGate()
		}
	}
	defer releaseHeldGate()

	stage1Resp, stage1Err := s.conn.Prompt(turnCtx, acp.PromptRequest{
		SessionId: sessionID,
		Prompt:    buildPendingQuestionMediaUnblockBlocks(originalBlocks),
	})

	s.mu.Lock()
	aborted := s.activeTurn != turn || turn.isInterrupted() || s.closing || s.closed || s.exited
	s.mu.Unlock()
	if aborted || stage1Err != nil || stage1Resp.StopReason != acp.StopReasonEndTurn {
		return stage1Resp, stage1Err, nil, 0
	}

	// 阶段一已成功解封上游 ask_question：立即放行预检并进入阶段二送达真实图片/媒体附件。
	turn.markPreflightAccepted()
	releaseHeldGate()

	stage2Resp, stage2Err := s.conn.Prompt(turnCtx, acp.PromptRequest{
		SessionId: sessionID,
		Prompt:    buildPendingQuestionMediaFollowUpBlocks(originalBlocks),
	})
	return stage2Resp, stage2Err, stage1Resp.Usage, 1
}
