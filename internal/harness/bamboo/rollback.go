package bamboo

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

// ==============================
// 导出 BambooSession 回退策略透传与无损重建（design/0040）
// ==============================

var _ contracts.RollbackCapableSession = (*BambooSession)(nil)

// RollbackStrategy 返回绑定到当前进程内 [BambooSession] 的原生无损回退策略实现。
func (s *BambooSession) RollbackStrategy() contracts.RollbackStrategy {
	return &bambooRollbackStrategy{sess: s}
}

// ReplaceHistoryMessages 以全量结构化 [contracts.StoredMessage] 切片无损重建进程内 MemoryStore，
// 完整保留 Text、Thinking（含签名）、ToolUse 原始 JSON 与 ToolResult 全文，零截断。
func (s *BambooSession) ReplaceHistoryMessages(ctx context.Context, kept []*contracts.StoredMessage) error {
	if s == nil || s.sessionStore == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	converted := storedMessagesToBamboo(kept)
	if len(converted) == 0 {
		return s.sessionStore.Delete(ctx, s.storeKey)
	}
	return s.sessionStore.Save(ctx, s.storeKey, converted)
}

// ==============================
// 私有 Bamboo 回退策略实现
// ==============================

type bambooRollbackStrategy struct {
	sess *BambooSession
}

var _ contracts.RollbackStrategy = (*bambooRollbackStrategy)(nil)

// Capabilities 实现 [contracts.RollbackStrategy]，声明 Bamboo 原生支持无损对话回退且无需回合前外部捕获。
func (b *bambooRollbackStrategy) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{
		SupportsConversation:   true,
		RequiresPreTurnCapture: false,
	}
}

// BeforeTurn 实现 [contracts.RollbackStrategy]，Bamboo 无需回合前额外备份，直接返回 nil。
func (b *bambooRollbackStrategy) BeforeTurn(_ context.Context, _ int, _ string) (*contracts.TurnRollbackAnchor, error) {
	// Bamboo 对话历史由 SQLite 与进程内 MemoryStore 100% 掌控，无需额外回合前外部备份。
	return nil, nil
}

// Rollback 实现 [contracts.RollbackStrategy]，使用保留消息切片无损重建进程内 MemoryStore。
func (b *bambooRollbackStrategy) Rollback(
	ctx context.Context,
	isFirstTurn bool,
	_ contracts.TurnRollbackAnchor,
	keptMessages []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if isFirstTurn {
		keptMessages = nil
	}
	if err := b.sess.ReplaceHistoryMessages(ctx, keptMessages); err != nil {
		return nil, err
	}
	return &contracts.RollbackApplyResult{}, nil
}

// Redo 实现 [contracts.RollbackStrategy]，使用恢复消息切片重建进程内 MemoryStore。
func (b *bambooRollbackStrategy) Redo(
	ctx context.Context,
	_ contracts.RollbackRedoToken,
	restoredMessages []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if err := b.sess.ReplaceHistoryMessages(ctx, restoredMessages); err != nil {
		return nil, err
	}
	return &contracts.RollbackApplyResult{}, nil
}

// BuildPurgeTargets 实现 [contracts.RollbackStrategy]，Bamboo 无外部磁盘快照，固定返回 nil。
func (b *bambooRollbackStrategy) BuildPurgeTargets(_ []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	return nil
}

// storedMessagesToBamboo 将 SQLite 持久化的结构化消息无损映射为 Bamboo 原生消息数组。
// 遵循 Anthropic/OpenAI 消息交替语义：将助手消息中的 ToolResult 拆分为独立 user 工具结果消息，
// 确保下一次 LLM 推理严格符合 ToolUse -> ToolResult 协议契约。
func storedMessagesToBamboo(messages []*contracts.StoredMessage) []bamboo.BambooMessage {
	if len(messages) == 0 {
		return nil
	}
	out := make([]bamboo.BambooMessage, 0, len(messages))
	for _, msg := range messages {
		if msg == nil || len(msg.Blocks) == 0 {
			continue
		}
		switch msg.Role {
		case corev1.MessageRole_MESSAGE_ROLE_USER:
			blocks := make([]bamboo.ContentBlock, 0, len(msg.Blocks))
			for _, pb := range msg.Blocks {
				if pb == nil {
					continue
				}
				if tb := pb.GetText(); tb != nil && tb.GetText() != "" {
					blocks = append(blocks, bamboo.NewTextBlock(tb.GetText()))
				} else if tr := pb.GetToolResult(); tr != nil {
					blocks = append(blocks, bamboo.NewToolResultBlock(tr.GetToolCallId(), tr.GetOutput(), tr.GetIsError()))
				}
			}
			if len(blocks) > 0 {
				out = append(out, bamboo.NewUserMessageBlocks(blocks...))
			}

		case corev1.MessageRole_MESSAGE_ROLE_ASSISTANT:
			// 助手持久化消息可能交错包含 Thinking、ToolUse、ToolResult 与最终 Text；
			// 按顺序分段拆出 assistant(thinking/tool_use/text) 与 user(tool_result) 保持原生完整序列。
			var (
				asstBlocks []bamboo.ContentBlock
				toolBlocks []bamboo.ContentBlock
			)
			flushAsst := func() {
				if len(asstBlocks) > 0 {
					out = append(out, bamboo.NewAssistantMessageBlocks(asstBlocks...))
					asstBlocks = nil
				}
			}
			flushTool := func() {
				if len(toolBlocks) > 0 {
					out = append(out, bamboo.NewUserMessageBlocks(toolBlocks...))
					toolBlocks = nil
				}
			}

			for _, pb := range msg.Blocks {
				if pb == nil {
					continue
				}
				switch b := pb.Block.(type) {
				case *corev1.ContentBlock_Thinking:
					flushTool()
					if b.Thinking != nil && (b.Thinking.GetThinking() != "" || b.Thinking.GetSignature() != "") {
						asstBlocks = append(asstBlocks, bamboo.NewThinkingBlock(b.Thinking.GetThinking(), b.Thinking.GetSignature()))
					}
				case *corev1.ContentBlock_Text:
					flushTool()
					if b.Text != nil && b.Text.GetText() != "" {
						asstBlocks = append(asstBlocks, bamboo.NewTextBlock(b.Text.GetText()))
					}
				case *corev1.ContentBlock_ToolUse:
					flushTool()
					if b.ToolUse != nil {
						rawInput := strings.TrimSpace(b.ToolUse.GetInputJson())
						if rawInput == "" {
							rawInput = "{}"
						}
						asstBlocks = append(asstBlocks, bamboo.NewToolUseBlockWithRawInput(b.ToolUse.GetToolCallId(), b.ToolUse.GetToolName(), rawInput))
					}
				case *corev1.ContentBlock_ToolResult:
					flushAsst()
					if b.ToolResult != nil {
						toolBlocks = append(toolBlocks, bamboo.NewToolResultBlock(b.ToolResult.GetToolCallId(), b.ToolResult.GetOutput(), b.ToolResult.GetIsError()))
					}
				}
			}
			flushAsst()
			flushTool()

		case corev1.MessageRole_MESSAGE_ROLE_TOOL:
			blocks := make([]bamboo.ContentBlock, 0, len(msg.Blocks))
			for _, pb := range msg.Blocks {
				if pb == nil {
					continue
				}
				if tr := pb.GetToolResult(); tr != nil {
					blocks = append(blocks, bamboo.NewToolResultBlock(tr.GetToolCallId(), tr.GetOutput(), tr.GetIsError()))
				}
			}
			if len(blocks) > 0 {
				out = append(out, bamboo.NewUserMessageBlocks(blocks...))
			}
		}
	}
	return out
}
