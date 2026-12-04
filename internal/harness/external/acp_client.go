package external

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有 ACP 客户端事件回调与内容转换
// ==============================

var _ acp.Client = (*acpClientHandler)(nil)

// acpClientHandler 为 acpSession 实现 acp.Client 回调接口，
// 将代理推送的流式消息、工具更新、权限请求与文件操作映射为规范化事件并强制执行工作区隔离。
type acpClientHandler struct {
	sess *acpSession // 关联的父 ACP 会话实例
}

func (h *acpClientHandler) SessionUpdate(_ context.Context, params acp.SessionNotification) error {
	u := params.Update
	nowMs := time.Now().UnixMilli()

	switch {
	case u.AgentMessageChunk != nil:
		if text := extractACPContentText(u.AgentMessageChunk.Content); text != "" {
			var itemID string
			if u.AgentMessageChunk.MessageId != nil {
				itemID = string(*u.AgentMessageChunk.MessageId)
			}
			h.sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventTextDelta,
				ItemID:          itemID,
				TextDelta:       text,
				TimestampUnixMs: nowMs,
			})
		}

	case u.AgentThoughtChunk != nil:
		if text := extractACPContentText(u.AgentThoughtChunk.Content); text != "" {
			var itemID string
			if u.AgentThoughtChunk.MessageId != nil {
				itemID = string(*u.AgentThoughtChunk.MessageId)
			}
			h.sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventThinkingDelta,
				ItemID:          itemID,
				ThinkingDelta:   text,
				TimestampUnixMs: nowMs,
			})
		}

	case u.ToolCall != nil:
		tc := u.ToolCall
		tcID := string(tc.ToolCallId)
		toolName := tc.Title
		if tc.Name != nil && strings.TrimSpace(*tc.Name) != "" {
			toolName = strings.TrimSpace(*tc.Name)
		}
		if toolName == "" {
			toolName = string(tc.Kind)
		}
		h.sess.mu.Lock()
		h.sess.toolCalls[tcID] = &trackedToolCall{
			Name:      toolName,
			StartedAt: time.Now(),
		}
		h.sess.mu.Unlock()

		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallStarted,
			ToolCallID:      tcID,
			ToolName:        toolName,
			InputJSON:       rawJSONToString(tc.RawInput),
			TimestampUnixMs: nowMs,
		})

		if tc.Status == acp.ToolCallStatusCompleted || tc.Status == acp.ToolCallStatusFailed {
			h.sess.mu.Lock()
			delete(h.sess.toolCalls, tcID)
			h.sess.mu.Unlock()
			out := extractToolCallOutput(tc.Content, tc.RawOutput)
			h.sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallCompleted,
				ToolCallID:      tcID,
				ToolName:        toolName,
				Output:          out,
				IsError:         tc.Status == acp.ToolCallStatusFailed,
				TimestampUnixMs: nowMs,
			})
		}

	case u.ToolCallUpdate != nil:
		upd := u.ToolCallUpdate
		tcID := string(upd.ToolCallId)

		h.sess.mu.Lock()
		tracked := h.sess.toolCalls[tcID]
		toolName := ""
		var startedAt time.Time
		if tracked != nil {
			toolName = tracked.Name
			startedAt = tracked.StartedAt
		}
		if n, ok := upd.Name.Value(); ok && strings.TrimSpace(n) != "" {
			toolName = strings.TrimSpace(n)
		} else if t, ok := upd.Title.Value(); ok && toolName == "" && strings.TrimSpace(t) != "" {
			toolName = strings.TrimSpace(t)
		}
		if tracked == nil {
			tracked = &trackedToolCall{Name: toolName, StartedAt: time.Now()}
			h.sess.toolCalls[tcID] = tracked
			startedAt = tracked.StartedAt
		} else if toolName != "" {
			tracked.Name = toolName
		}
		h.sess.mu.Unlock()

		content, _ := upd.Content.Value()
		rawOut, _ := upd.RawOutput.Value()
		outText := extractToolCallOutput(content, rawOut)
		status, hasStatus := upd.Status.Value()

		if hasStatus && (status == acp.ToolCallStatusCompleted || status == acp.ToolCallStatusFailed) {
			var durMs int64
			if !startedAt.IsZero() {
				durMs = time.Since(startedAt).Milliseconds()
			}
			h.sess.mu.Lock()
			delete(h.sess.toolCalls, tcID)
			h.sess.mu.Unlock()

			h.sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallCompleted,
				ToolCallID:      tcID,
				ToolName:        toolName,
				Output:          outText,
				IsError:         status == acp.ToolCallStatusFailed,
				DurationMs:      durMs,
				TimestampUnixMs: nowMs,
			})
		} else if outText != "" {
			h.sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallDelta,
				ToolCallID:      tcID,
				ToolName:        toolName,
				OutputDelta:     outText,
				TimestampUnixMs: nowMs,
			})
		}

	case u.Plan != nil:
		var lines []string
		for _, entry := range u.Plan.Entries {
			lines = append(lines, fmt.Sprintf("[%s] %s", entry.Status, entry.Content))
		}
		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventSystemNotice,
			NoticeLevel:     "info",
			NoticeCode:      "plan_update",
			NoticeMessage:   strings.Join(lines, "\n"),
			TimestampUnixMs: nowMs,
		})

	case u.CurrentModeUpdate != nil:
		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventSystemNotice,
			NoticeLevel:     "info",
			NoticeCode:      "mode_changed",
			NoticeMessage:   fmt.Sprintf("mode switched to %s", u.CurrentModeUpdate.CurrentModeId),
			TimestampUnixMs: nowMs,
		})

	case u.ConfigOptionUpdate != nil:
		opts := h.sess.setConfigOptions(u.ConfigOptionUpdate.ConfigOptions)
		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventConfigOptionsUpdated,
			ConfigOptions:   opts,
			TimestampUnixMs: nowMs,
		})

	case u.UsageUpdate != nil:
		totals := &contracts.UsageTotals{}
		if u.UsageUpdate.Used > 0 {
			totals.InputTokens = uint64(u.UsageUpdate.Used)
		}
		if u.UsageUpdate.Cost != nil {
			totals.CostUSD = u.UsageUpdate.Cost.Amount
		}
		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventUsageUpdated,
			Usage:           totals,
			TimestampUnixMs: nowMs,
		})

	case u.Notice != nil:
		msg := u.Notice.Title
		if u.Notice.Description != nil && strings.TrimSpace(*u.Notice.Description) != "" {
			msg = msg + ": " + strings.TrimSpace(*u.Notice.Description)
		}
		h.sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventSystemNotice,
			NoticeLevel:     string(u.Notice.Severity),
			NoticeCode:      "agent_notice",
			NoticeMessage:   msg,
			TimestampUnixMs: nowMs,
		})
	}

	return nil
}

func buildACPPromptBlocks(input contracts.TurnInput) []acp.ContentBlock {
	blocks := make([]acp.ContentBlock, 0, 1+len(input.Mentions))
	blocks = append(blocks, acp.TextBlock(input.Prompt))
	for _, m := range input.Mentions {
		trimmed := strings.TrimSpace(m)
		if trimmed == "" {
			continue
		}
		uri := trimmed
		if !strings.Contains(uri, "://") {
			uri = "file://" + trimmed
		}
		blocks = append(blocks, acp.ResourceLinkBlock(filepath.Base(trimmed), uri))
	}
	return blocks
}

func extractACPContentText(block acp.ContentBlock) string {
	switch {
	case block.Text != nil:
		return block.Text.Text
	case block.Resource != nil && block.Resource.Resource.TextResourceContents != nil:
		return block.Resource.Resource.TextResourceContents.Text
	case block.ResourceLink != nil:
		return block.ResourceLink.Uri
	default:
		return ""
	}
}

func extractToolCallOutput(content []acp.ToolCallContent, rawOutput json.RawMessage) string {
	var parts []string
	for _, item := range content {
		switch {
		case item.Content != nil:
			if t := extractACPContentText(item.Content.Content); t != "" {
				parts = append(parts, t)
			}
		case item.Diff != nil:
			parts = append(parts, fmt.Sprintf("diff %s\n%s", item.Diff.Path, item.Diff.NewText))
		case item.Terminal != nil:
			parts = append(parts, fmt.Sprintf("[terminal:%s]", item.Terminal.TerminalId))
		}
	}
	if len(parts) > 0 {
		return strings.Join(parts, "\n")
	}
	return rawJSONToString(rawOutput)
}

func acpUsageToTotals(u *acp.Usage) *contracts.UsageTotals {
	if u == nil {
		return nil
	}
	totals := &contracts.UsageTotals{}
	if u.InputTokens > 0 {
		totals.InputTokens = uint64(u.InputTokens)
	}
	if u.OutputTokens > 0 {
		totals.OutputTokens = uint64(u.OutputTokens)
	}
	if u.CachedReadTokens != nil && *u.CachedReadTokens > 0 {
		totals.CacheReadTokens = uint64(*u.CachedReadTokens)
	}
	if u.CachedWriteTokens != nil && *u.CachedWriteTokens > 0 {
		totals.CacheWriteTokens = uint64(*u.CachedWriteTokens)
	}
	if u.ThoughtTokens != nil && *u.ThoughtTokens > 0 {
		totals.ThoughtTokens = uint64(*u.ThoughtTokens)
	}
	return totals
}
