package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有 Pi Slash Commands、队列控制与会话分叉实现
// ==============================

var (
	_ contracts.SlashCommandsSession = (*piSession)(nil)
	_ contracts.QueueControlSession  = (*piSession)(nil)
	_ contracts.ForkableSession      = (*piSession)(nil)
)

// ListSlashCommands 查询 Pi 当前已加载的 Skill（/skill:*）、Prompt 模板与扩展命令（自动过滤内部指令 verdor-set-mode）。
func (s *piSession) ListSlashCommands(ctx context.Context) ([]*corev1.SlashCommandInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isDone() {
		return nil, errors.New("pi session is closed")
	}

	resp, err := s.sendCommand(ctx, piRPCRequest{Type: "get_commands"})
	if err != nil {
		s.stateMu.Lock()
		cached := cloneSlashCommands(s.cachedCommands)
		s.stateMu.Unlock()
		if len(cached) > 0 {
			return cached, nil
		}
		return nil, fmt.Errorf("pi get_commands: %w", err)
	}
	if !resp.Success {
		return nil, fmt.Errorf("pi get_commands rejected: %s", resp.Error)
	}
	cmds := parsePiSlashCommands(resp.Data)
	s.stateMu.Lock()
	s.cachedCommands = cloneSlashCommands(cmds)
	s.stateMu.Unlock()
	return cmds, nil
}

// ExecuteSlashCommand 将非 Verdor 内置斜杠命令（如 /skill:*、Prompt 模板或扩展命令）透传至 Pi 执行。
// 若底层返回 `disposition == "handled"` 则返回 handled=true；若启动了新回合（`started`），
// 在空闲态会自动绑定并返回关联 turnID，供 SessionActor 同步落盘用户消息与活跃轮次状态。
func (s *piSession) ExecuteSlashCommand(ctx context.Context, rawInput string) (bool, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isDone() {
		return false, "", errors.New("pi session is closed")
	}
	trimmed := strings.TrimSpace(rawInput)
	if trimmed == "" {
		return false, "", fmt.Errorf("%w: slash command input is required", contracts.ErrInvalidArgument)
	}
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}

	var allocatedTurnID string
	s.stateMu.Lock()
	wasIdle := s.activeTurnID == "" || s.turnSettled
	if wasIdle {
		allocatedTurnID = "turn_" + uuid.NewString()
		if s.agentEndTimer != nil {
			s.agentEndTimer.Stop()
			s.agentEndTimer = nil
		}
		s.activeTurnID = allocatedTurnID
		s.turnSettled = false
		s.abortRequested = false
		s.sawAborted = false
		s.lastError = ""
		s.pendingMsgUsage = nil
		s.turnUsage = contracts.UsageTotals{}
		s.hasTurnUsage = false
		s.resetTurnStreamStateLocked()
	}
	s.stateMu.Unlock()

	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:    "prompt",
		Message: trimmed,
	})
	if err != nil || !resp.Success {
		if allocatedTurnID != "" {
			s.stateMu.Lock()
			if s.activeTurnID == allocatedTurnID {
				s.activeTurnID = ""
				s.turnSettled = true
			}
			s.stateMu.Unlock()
		}
		if err != nil {
			return false, "", fmt.Errorf("pi slash command: %w", err)
		}
		errMsg := resp.Error
		if errMsg == "" {
			errMsg = "slash command rejected by pi"
		}
		return false, "", errors.New(errMsg)
	}

	var promptData struct {
		Disposition string `json:"disposition"`
	}
	if len(resp.Data) > 0 {
		_ = json.Unmarshal(resp.Data, &promptData)
	}
	disp := strings.ToLower(strings.TrimSpace(promptData.Disposition))
	if disp == "handled" {
		if allocatedTurnID != "" {
			s.stateMu.Lock()
			if s.activeTurnID == allocatedTurnID {
				s.activeTurnID = ""
				s.turnSettled = true
			}
			s.stateMu.Unlock()
		}
		fields := strings.Fields(trimmed)
		cmdName := trimmed
		if len(fields) > 0 {
			cmdName = fields[0]
		}
		return true, fmt.Sprintf("已执行命令 %s", cmdName), nil
	}

	// disposition 为 started / queued：进入正常回合事件流；若由空闲启动，返回新 turnID 供 Actor 同步。
	return false, allocatedTurnID, nil
}

// ClearQueue 清空 Pi 当前等待中的 steering 与 follow-up 队列并返回被清除的原始文本列表。
func (s *piSession) ClearQueue(ctx context.Context) ([]string, []string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isDone() {
		return nil, nil, errors.New("pi session is closed")
	}

	resp, err := s.sendCommand(ctx, piRPCRequest{Type: "clear_queue"})
	if err != nil {
		return nil, nil, fmt.Errorf("pi clear_queue: %w", err)
	}
	if !resp.Success {
		return nil, nil, fmt.Errorf("pi clear_queue rejected: %s", resp.Error)
	}

	var data struct {
		Steering []string `json:"steering"`
		FollowUp []string `json:"followUp"`
	}
	if len(resp.Data) > 0 {
		_ = json.Unmarshal(resp.Data, &data)
	}
	s.stateMu.Lock()
	s.queuedSteering = nil
	s.queuedFollowUp = nil
	s.stateMu.Unlock()
	return data.Steering, data.FollowUp, nil
}

// ListForkPoints 调用 Pi `get_fork_messages` 与 `get_tree`，返回当前分支可分叉的用户消息锚点列表。
func (s *piSession) ListForkPoints(ctx context.Context) ([]*corev1.SessionForkPoint, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isDone() {
		return nil, errors.New("pi session is closed")
	}

	msgResp, err := s.sendCommand(ctx, piRPCRequest{Type: "get_fork_messages"})
	if err != nil {
		return nil, fmt.Errorf("pi get_fork_messages: %w", err)
	}
	if !msgResp.Success {
		return nil, fmt.Errorf("pi get_fork_messages rejected: %s", msgResp.Error)
	}

	var forkData struct {
		Messages []piForkMessageEntry `json:"messages"`
	}
	if len(msgResp.Data) > 0 {
		if uerr := json.Unmarshal(msgResp.Data, &forkData); uerr != nil {
			return nil, fmt.Errorf("decode pi get_fork_messages: %w", uerr)
		}
	}

	entryMeta := make(map[string]piTreeEntry)
	var leafID string
	treeResp, treeErr := s.sendCommand(ctx, piRPCRequest{Type: "get_tree"})
	if treeErr == nil && treeResp.Success && len(treeResp.Data) > 0 {
		var treeData struct {
			Tree   []piTreeNode `json:"tree"`
			LeafID string       `json:"leafId"`
		}
		if json.Unmarshal(treeResp.Data, &treeData) == nil {
			leafID = strings.TrimSpace(treeData.LeafID)
			collectPiTreeMeta(treeData.Tree, entryMeta)
		}
	}

	out := make([]*corev1.SessionForkPoint, 0, len(forkData.Messages))
	for _, m := range forkData.Messages {
		entryID := strings.TrimSpace(m.EntryID)
		if entryID == "" {
			continue
		}
		meta := entryMeta[entryID]
		var tsUnixMs int64
		if meta.Timestamp != "" {
			if parsed, perr := time.Parse(time.RFC3339Nano, meta.Timestamp); perr == nil {
				tsUnixMs = parsed.UnixMilli()
			}
		}
		out = append(out, &corev1.SessionForkPoint{
			EntryId:         entryID,
			ParentId:        strings.TrimSpace(meta.ParentID),
			Text:            m.Text,
			TimestampUnixMs: tsUnixMs,
			IsActiveLeaf:    leafID != "" && entryID == leafID,
		})
	}
	return out, nil
}

// ForkSession 在指定 entryID（为空时克隆当前分支末梢）创建新会话分支，提取分支历史并立即将活进程切回原会话。
func (s *piSession) ForkSession(ctx context.Context, entryID string) (*contracts.ForkSessionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isDone() {
		return nil, errors.New("pi session is closed")
	}

	s.stateMu.Lock()
	if s.activeTurnID != "" && !s.turnSettled {
		s.stateMu.Unlock()
		return nil, fmt.Errorf("%w: cannot fork while pi session is running a turn", contracts.ErrPreconditionFailed)
	}
	origMode := normalizePiPermissionMode(s.permissionMode)
	origBridgeReady := s.bridgeReady
	s.forkInspecting = true
	s.stateMu.Unlock()
	defer func() {
		s.stateMu.Lock()
		s.forkInspecting = false
		s.stateMu.Unlock()
	}()

	// 1. 记录源会话当前文件与外部会话 ID，以便分叉后将活进程切回源会话，避免劫持原会话上下文。
	var origState piStateResponseData
	if stResp, err := s.sendCommand(ctx, piRPCRequest{Type: "get_state"}); err == nil && stResp.Success && len(stResp.Data) > 0 {
		_ = json.Unmarshal(stResp.Data, &origState)
	}
	origSessionFile := strings.TrimSpace(origState.SessionFile)

	// 2. 触发 Pi fork 或 clone。
	trimmedEntry := strings.TrimSpace(entryID)
	var forkedPrompt string
	if trimmedEntry != "" {
		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type:    "fork",
			EntryID: trimmedEntry,
		})
		if err != nil {
			return nil, fmt.Errorf("pi fork: %w", err)
		}
		if !resp.Success {
			return nil, fmt.Errorf("pi fork rejected: %s", resp.Error)
		}
		var fData struct {
			Text      string `json:"text"`
			Cancelled bool   `json:"cancelled"`
		}
		if len(resp.Data) > 0 {
			_ = json.Unmarshal(resp.Data, &fData)
		}
		if fData.Cancelled {
			return nil, fmt.Errorf("%w: pi fork was cancelled", contracts.ErrPreconditionFailed)
		}
		forkedPrompt = fData.Text
	} else {
		resp, err := s.sendCommand(ctx, piRPCRequest{Type: "clone"})
		if err != nil {
			return nil, fmt.Errorf("pi clone: %w", err)
		}
		if !resp.Success {
			return nil, fmt.Errorf("pi clone rejected: %s", resp.Error)
		}
		var cData struct {
			Cancelled bool `json:"cancelled"`
		}
		if len(resp.Data) > 0 {
			_ = json.Unmarshal(resp.Data, &cData)
		}
		if cData.Cancelled {
			return nil, fmt.Errorf("%w: pi clone was cancelled", contracts.ErrPreconditionFailed)
		}
	}

	// 3. 读取新分叉会话的文件路径、外部 ID 与保留的消息历史。
	var newState piStateResponseData
	if stResp, err := s.sendCommand(ctx, piRPCRequest{Type: "get_state"}); err == nil && stResp.Success && len(stResp.Data) > 0 {
		_ = json.Unmarshal(stResp.Data, &newState)
	}
	newExternalID := strings.TrimSpace(newState.SessionFile)
	if newExternalID == "" {
		newExternalID = strings.TrimSpace(newState.SessionID)
	}

	var copiedMessages []*contracts.StoredMessage
	if msgResp, err := s.sendCommand(ctx, piRPCRequest{Type: "get_messages"}); err == nil && msgResp.Success && len(msgResp.Data) > 0 {
		copiedMessages = parsePiMessagesToStored(msgResp.Data)
	}

	// 4. 切回源会话文件并恢复桥接扩展权限模式，确保当前会话不受影响。
	if origSessionFile != "" && origSessionFile != strings.TrimSpace(newState.SessionFile) {
		swCtx, swCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = s.sendCommand(swCtx, piRPCRequest{
			Type:        "switch_session",
			SessionPath: origSessionFile,
		})
		if origBridgeReady && origMode != "" {
			_, _ = s.sendCommand(swCtx, piRPCRequest{
				Type:    "prompt",
				Message: "/verdor-set-mode " + origMode,
			})
		}
		s.stateMu.Lock()
		s.forkInspecting = false
		s.stateMu.Unlock()
		_, _ = s.sendCommand(swCtx, piRPCRequest{Type: "get_state"})
		swCancel()
	}

	return &contracts.ForkSessionResult{
		NewExternalSessionID: newExternalID,
		ForkedPrompt:         forkedPrompt,
		CopiedMessages:       copiedMessages,
	}, nil
}

func collectPiTreeMeta(nodes []piTreeNode, out map[string]piTreeEntry) {
	for _, n := range nodes {
		if id := strings.TrimSpace(n.Entry.ID); id != "" {
			out[id] = n.Entry
		}
		if len(n.Children) > 0 {
			collectPiTreeMeta(n.Children, out)
		}
	}
}

func parsePiSlashCommands(raw json.RawMessage) []*corev1.SlashCommandInfo {
	var wrapper struct {
		Commands []piCommandEntry `json:"commands"`
	}
	if err := json.Unmarshal(raw, &wrapper); err != nil {
		return nil
	}
	out := make([]*corev1.SlashCommandInfo, 0, len(wrapper.Commands))
	for _, c := range wrapper.Commands {
		name := strings.TrimSpace(c.Name)
		if name == "" {
			continue
		}
		cleanNoSlash := strings.TrimPrefix(name, "/")
		if strings.EqualFold(cleanNoSlash, "verdor-set-mode") || strings.EqualFold(cleanNoSlash, "verdor-rewind") {
			continue
		}
		slashName := "/" + cleanNoSlash
		src := strings.ToLower(strings.TrimSpace(c.Source))
		switch src {
		case "skill", "prompt", "extension":
		default:
			if strings.HasPrefix(cleanNoSlash, "skill:") {
				src = "skill"
			} else {
				src = "extension"
			}
		}
		desc := strings.TrimSpace(c.Description)
		if desc == "" {
			desc = slashName
		}
		out = append(out, &corev1.SlashCommandInfo{
			Name:        slashName,
			Description: desc,
			Usage:       slashName,
			Available:   true,
			Source:      src,
		})
	}
	return out
}

func cloneSlashCommands(cmds []*corev1.SlashCommandInfo) []*corev1.SlashCommandInfo {
	if len(cmds) == 0 {
		return nil
	}
	out := make([]*corev1.SlashCommandInfo, 0, len(cmds))
	for _, c := range cmds {
		if c == nil {
			continue
		}
		out = append(out, &corev1.SlashCommandInfo{
			Name:              c.GetName(),
			Description:       c.GetDescription(),
			Usage:             c.GetUsage(),
			Available:         c.GetAvailable(),
			UnavailableReason: c.GetUnavailableReason(),
			Source:            c.GetSource(),
		})
	}
	return out
}

func parsePiMessagesToStored(raw json.RawMessage) []*contracts.StoredMessage {
	var wrapper struct {
		Messages []json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(raw, &wrapper); err != nil || len(wrapper.Messages) == 0 {
		return nil
	}

	type piMessageRaw struct {
		Role       string          `json:"role"`
		Content    json.RawMessage `json:"content"`
		ToolCallID string          `json:"toolCallId"`
		ToolName   string          `json:"toolName"`
		IsError    bool            `json:"isError"`
		Timestamp  int64           `json:"timestamp"`
		Summary    string          `json:"summary"`
	}
	type piBlockRaw struct {
		Type      string          `json:"type"`
		Text      string          `json:"text"`
		Thinking  string          `json:"thinking"`
		ID        string          `json:"id"`
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}

	var out []*contracts.StoredMessage
	currentTurnID := "fork_turn_" + uuid.NewString()

	for _, itemRaw := range wrapper.Messages {
		var m piMessageRaw
		if json.Unmarshal(itemRaw, &m) != nil {
			continue
		}
		ts := m.Timestamp
		if ts <= 0 {
			ts = time.Now().UnixMilli()
		}

		switch strings.TrimSpace(m.Role) {
		case "user":
			currentTurnID = "fork_turn_" + uuid.NewString()
			var textParts []string
			trimmed := strings.TrimSpace(string(m.Content))
			if strings.HasPrefix(trimmed, "\"") {
				var s string
				if json.Unmarshal(m.Content, &s) == nil && s != "" {
					textParts = append(textParts, s)
				}
			} else if strings.HasPrefix(trimmed, "[") {
				var blocks []piBlockRaw
				if json.Unmarshal(m.Content, &blocks) == nil {
					for _, b := range blocks {
						if b.Type == "text" && b.Text != "" {
							textParts = append(textParts, b.Text)
						}
					}
				}
			}
			if len(textParts) == 0 {
				continue
			}
			out = append(out, &contracts.StoredMessage{
				MessageID:     "msg_" + uuid.NewString(),
				TurnID:        currentTurnID,
				Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
				CreatedUnixMs: ts,
				Blocks: []*corev1.ContentBlock{{
					Block: &corev1.ContentBlock_Text{
						Text: &corev1.TextContentBlock{Text: strings.Join(textParts, "\n")},
					},
				}},
			})

		case "assistant":
			var blocks []piBlockRaw
			if json.Unmarshal(m.Content, &blocks) != nil {
				continue
			}
			var cb []*corev1.ContentBlock
			for _, b := range blocks {
				switch b.Type {
				case "thinking":
					if b.Thinking != "" {
						cb = append(cb, &corev1.ContentBlock{
							Block: &corev1.ContentBlock_Thinking{
								Thinking: &corev1.ThinkingContentBlock{Thinking: b.Thinking},
							},
						})
					}
				case "text":
					if b.Text != "" {
						cb = append(cb, &corev1.ContentBlock{
							Block: &corev1.ContentBlock_Text{
								Text: &corev1.TextContentBlock{Text: b.Text},
							},
						})
					}
				case "toolCall":
					inputJSON := strings.TrimSpace(string(b.Arguments))
					if inputJSON == "" || inputJSON == "null" {
						inputJSON = "{}"
					}
					cb = append(cb, &corev1.ContentBlock{
						Block: &corev1.ContentBlock_ToolUse{
							ToolUse: &corev1.ToolUseContentBlock{
								ToolCallId: b.ID,
								ToolName:   b.Name,
								InputJson:  inputJSON,
							},
						},
					})
				}
			}
			if len(cb) > 0 {
				out = append(out, &contracts.StoredMessage{
					MessageID:     "msg_" + uuid.NewString(),
					TurnID:        currentTurnID,
					Role:          corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
					CreatedUnixMs: ts,
					Blocks:        cb,
				})
			}

		case "toolResult":
			output := extractPiToolText(m.Content)
			out = append(out, &contracts.StoredMessage{
				MessageID:     "msg_" + uuid.NewString(),
				TurnID:        currentTurnID,
				Role:          corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
				CreatedUnixMs: ts,
				Blocks: []*corev1.ContentBlock{{
					Block: &corev1.ContentBlock_ToolResult{
						ToolResult: &corev1.ToolResultContentBlock{
							ToolCallId: m.ToolCallID,
							ToolName:   m.ToolName,
							Output:     output,
							IsError:    m.IsError,
						},
					},
				}},
			})

		case "compactionSummary", "branchSummary":
			if strings.TrimSpace(m.Summary) != "" {
				out = append(out, &contracts.StoredMessage{
					MessageID:     "msg_" + uuid.NewString(),
					TurnID:        currentTurnID,
					Role:          corev1.MessageRole_MESSAGE_ROLE_SYSTEM,
					CreatedUnixMs: ts,
					Blocks: []*corev1.ContentBlock{{
						Block: &corev1.ContentBlock_Text{
							Text: &corev1.TextContentBlock{Text: m.Summary},
						},
					}},
				})
			}
		}
	}

	return out
}
