package external

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有 ACP 客户端事件回调与内容转换
// ==============================

var _ acp.Client = (*acpClientHandler)(nil)

// acpClientHandler 为 1:1 独占 acpSession 实现 acp.Client 回调接口，
// 将代理推送的流式消息、工具更新、权限请求与文件操作委派至共享会话处理函数并强制执行工作区隔离。
type acpClientHandler struct {
	sess *acpSession // 关联的父 ACP 会话实例
}

func (h *acpClientHandler) SessionUpdate(_ context.Context, params acp.SessionNotification) error {
	return handleACPSessionUpdate(h.sess, params)
}

func handleACPSessionUpdate(sess *acpSession, params acp.SessionNotification) error {
	if sess == nil {
		return nil
	}
	u := params.Update
	nowMs := time.Now().UnixMilli()

	switch {
	case u.AgentMessageChunk != nil:
		if text := extractACPContentText(u.AgentMessageChunk.Content); text != "" {
			var itemID string
			if u.AgentMessageChunk.MessageId != nil {
				itemID = string(*u.AgentMessageChunk.MessageId)
			}
			sess.emit(contracts.CanonicalEvent{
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
			sess.emit(contracts.CanonicalEvent{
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
		inputJSON := buildACPToolInputJSON(tc.RawInput, tc.Locations)
		sess.mu.Lock()
		sess.toolCalls[tcID] = &trackedToolCall{
			Name:      toolName,
			InputJSON: inputJSON,
			StartedAt: time.Now(),
		}
		if sess.activeTurn != nil {
			sess.activeTurn.toolCallCount++
		}
		sess.mu.Unlock()

		sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallStarted,
			ToolCallID:      tcID,
			ToolName:        toolName,
			InputJSON:       inputJSON,
			TimestampUnixMs: nowMs,
		})

		if tc.Status == acp.ToolCallStatusCompleted || tc.Status == acp.ToolCallStatusFailed {
			sess.mu.Lock()
			delete(sess.toolCalls, tcID)
			sess.mu.Unlock()
			out := extractToolCallOutput(tc.Content, tc.RawOutput)
			sess.emit(contracts.CanonicalEvent{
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
		rawIn, hasRawIn := upd.RawInput.Value()
		locs, hasLocs := upd.Locations.Value()

		sess.mu.Lock()
		tracked := sess.toolCalls[tcID]
		toolName := ""
		prevInput := ""
		var startedAt time.Time
		if tracked != nil {
			toolName = tracked.Name
			prevInput = tracked.InputJSON
			startedAt = tracked.StartedAt
		}
		if n, ok := upd.Name.Value(); ok && strings.TrimSpace(n) != "" {
			toolName = strings.TrimSpace(n)
		} else if t, ok := upd.Title.Value(); ok && toolName == "" && strings.TrimSpace(t) != "" {
			toolName = strings.TrimSpace(t)
		}
		enrichedInput := ""
		if hasRawIn || hasLocs {
			baseRaw := rawIn
			if !hasRawIn || !hasMeaningfulJSONPayload(baseRaw) {
				if prevInput != "" {
					baseRaw = json.RawMessage(prevInput)
				}
			}
			candidate := buildACPToolInputJSON(baseRaw, locs)
			if candidate != "" && candidate != "{}" && candidate != prevInput {
				enrichedInput = candidate
			}
		}
		if tracked == nil {
			tracked = &trackedToolCall{
				Name:      toolName,
				InputJSON: firstNonEmpty(enrichedInput, prevInput),
				StartedAt: time.Now(),
			}
			sess.toolCalls[tcID] = tracked
			startedAt = tracked.StartedAt
		} else {
			if toolName != "" {
				tracked.Name = toolName
			}
			if enrichedInput != "" {
				tracked.InputJSON = enrichedInput
			}
		}
		sess.mu.Unlock()

		if enrichedInput != "" {
			sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallStarted,
				ToolCallID:      tcID,
				ToolName:        toolName,
				InputJSON:       enrichedInput,
				TimestampUnixMs: nowMs,
			})
		}

		content, _ := upd.Content.Value()
		rawOut, _ := upd.RawOutput.Value()
		outText := extractToolCallOutput(content, rawOut)
		status, hasStatus := upd.Status.Value()

		if hasStatus && (status == acp.ToolCallStatusCompleted || status == acp.ToolCallStatusFailed) {
			var durMs int64
			if !startedAt.IsZero() {
				durMs = time.Since(startedAt).Milliseconds()
			}
			sess.mu.Lock()
			delete(sess.toolCalls, tcID)
			sess.mu.Unlock()

			sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallCompleted,
				ToolCallID:      tcID,
				ToolName:        toolName,
				Output:          outText,
				IsError:         status == acp.ToolCallStatusFailed,
				DurationMs:      durMs,
				TimestampUnixMs: nowMs,
			})
		} else if outText != "" {
			sess.emit(contracts.CanonicalEvent{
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
		sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventSystemNotice,
			NoticeLevel:     "info",
			NoticeCode:      "plan_update",
			NoticeMessage:   strings.Join(lines, "\n"),
			TimestampUnixMs: nowMs,
		})

	case u.CurrentModeUpdate != nil:
		if opts, changed := sess.applyCurrentModeUpdate(string(u.CurrentModeUpdate.CurrentModeId)); changed {
			sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventConfigOptionsUpdated,
				ConfigOptions:   opts,
				TimestampUnixMs: nowMs,
			})
		}

	case u.ConfigOptionUpdate != nil:
		opts := sess.setConfigOptions(u.ConfigOptionUpdate.ConfigOptions)
		sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventConfigOptionsUpdated,
			ConfigOptions:   opts,
			TimestampUnixMs: nowMs,
		})

	case u.UsageUpdate != nil:
		// ACP UsageUpdate 上报的是当前实时上下文窗口占用（Used / Size），严格与会话累计计费解耦，
		// 绝不映射到 InputTokens 参与累加，避免污染全会话统计并能在 Compact 后立刻回落水位。
		cw := &contracts.ContextWindowSnapshot{}
		if u.UsageUpdate.Used > 0 {
			cw.UsedTokens = uint64(u.UsageUpdate.Used)
		}
		if u.UsageUpdate.Size > 0 {
			cw.MaxTokens = uint64(u.UsageUpdate.Size)
		}
		sess.mu.Lock()
		prevCW := sess.lastContextWindow
		if prevCW != nil && prevCW.UsedTokens > 0 && cw.UsedTokens < prevCW.UsedTokens {
			cw.Compacted = true
		}
		if cw.MaxTokens == 0 && prevCW != nil {
			cw.MaxTokens = prevCW.MaxTokens
		}
		sess.lastContextWindow = cw.Clone()
		if sess.activeTurn != nil {
			sess.activeTurn.sawContextWindowUpdate = true
		}
		sess.mu.Unlock()

		sess.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventUsageUpdated,
			ContextWindow:   cw,
			TimestampUnixMs: nowMs,
		})

	case u.Notice != nil:
		msg := u.Notice.Title
		if u.Notice.Description != nil && strings.TrimSpace(*u.Notice.Description) != "" {
			msg = msg + ": " + strings.TrimSpace(*u.Notice.Description)
		}
		lowerMsg := strings.ToLower(msg)
		if strings.Contains(lowerMsg, "compact") &&
			!strings.Contains(lowerMsg, "fail") &&
			!strings.Contains(lowerMsg, "error") &&
			(strings.Contains(lowerMsg, "complet") ||
				strings.Contains(lowerMsg, "done") ||
				strings.Contains(lowerMsg, "finish") ||
				strings.Contains(lowerMsg, "compacted") ||
				strings.Contains(msg, "已压缩") ||
				strings.Contains(msg, "压缩完成")) {
			sess.mu.Lock()
			var maxTokens uint64
			if sess.lastContextWindow != nil {
				maxTokens = sess.lastContextWindow.MaxTokens
			}
			cw := &contracts.ContextWindowSnapshot{
				UsedTokens: 0,
				MaxTokens:  maxTokens,
				Compacted:  true,
			}
			sess.lastContextWindow = cw.Clone()
			if sess.activeTurn != nil {
				sess.activeTurn.sawContextWindowUpdate = true
			}
			sess.mu.Unlock()
			sess.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventUsageUpdated,
				ContextWindow:   cw,
				TimestampUnixMs: nowMs,
			})
		}
		sess.emit(contracts.CanonicalEvent{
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
	blocks := make([]acp.ContentBlock, 0, 1+len(input.Mentions)+len(input.Attachments))
	promptText := input.Prompt
	if strings.TrimSpace(promptText) == "" && len(input.Attachments) > 0 {
		promptText = "请结合附带的图片或文件协助处理。"
	}
	if promptText != "" || (len(input.Mentions) == 0 && len(input.Attachments) == 0) {
		blocks = append(blocks, acp.TextBlock(promptText))
	}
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
	for _, att := range input.Attachments {
		switch att.Kind {
		case corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE:
			if len(att.Data) > 0 {
				mime := strings.TrimSpace(att.MimeType)
				if mime == "" {
					mime = "image/png"
				}
				blocks = append(blocks, acp.ImageBlock(base64.StdEncoding.EncodeToString(att.Data), mime))
			} else if trimmed := strings.TrimSpace(att.LocalPath); trimmed != "" {
				uri := trimmed
				if !strings.Contains(uri, "://") {
					uri = "file://" + trimmed
				}
				name := strings.TrimSpace(att.Name)
				if name == "" {
					name = filepath.Base(trimmed)
				}
				blocks = append(blocks, acp.ResourceLinkBlock(name, uri))
			}
		default:
			if trimmed := strings.TrimSpace(att.LocalPath); trimmed != "" {
				uri := trimmed
				if !strings.Contains(uri, "://") {
					uri = "file://" + trimmed
				}
				name := strings.TrimSpace(att.Name)
				if name == "" {
					name = filepath.Base(trimmed)
				}
				blocks = append(blocks, acp.ResourceLinkBlock(name, uri))
			}
		}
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

func hasMeaningfulJSONPayload(raw json.RawMessage) bool {
	trimmed := strings.TrimSpace(string(raw))
	return trimmed != "" && trimmed != "null" && trimmed != "{}"
}

func firstNonEmptyACPLocation(locs []acp.ToolCallLocation) (string, *int64) {
	for _, loc := range locs {
		if p := strings.TrimSpace(loc.Path); p != "" {
			return p, loc.Line
		}
	}
	return "", nil
}

func hasPathFieldInJSONMap(m map[string]any) bool {
	for k, v := range m {
		s, ok := v.(string)
		if !ok || strings.TrimSpace(s) == "" {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "path", "file_path", "filepath", "target_file", "targetfile",
			"absolute_path", "absolutepath", "target_path", "targetpath",
			"file", "filename", "uri":
			return true
		}
	}
	return false
}

// buildACPToolInputJSON 将 ACP 工具调用的 RawInput 与 Locations 合并为规范化输入 JSON，
// 确保仅通过 Locations 上报文件路径的 ACP 代理在时间线中同样能可靠展示文件路径。
func buildACPToolInputJSON(raw json.RawMessage, locs []acp.ToolCallLocation) string {
	rawStr := rawJSONToString(raw)
	locPath, locLine := firstNonEmptyACPLocation(locs)
	if locPath == "" {
		return rawStr
	}
	if rawStr == "" || strings.TrimSpace(rawStr) == "{}" {
		payload := map[string]any{"path": locPath}
		if locLine != nil && *locLine > 0 {
			payload["line"] = *locLine
		}
		if encoded, err := json.Marshal(payload); err == nil {
			return string(encoded)
		}
		return rawStr
	}

	var obj map[string]any
	if err := json.Unmarshal([]byte(rawStr), &obj); err != nil || obj == nil {
		return rawStr
	}
	if hasPathFieldInJSONMap(obj) {
		return rawStr
	}
	obj["path"] = locPath
	if locLine != nil && *locLine > 0 {
		if _, exists := obj["line"]; !exists {
			obj["line"] = *locLine
		}
	}
	if encoded, err := json.Marshal(obj); err == nil {
		return string(encoded)
	}
	return rawStr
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
