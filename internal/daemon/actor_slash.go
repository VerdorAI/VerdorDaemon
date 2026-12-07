package daemon

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ListSlashCommandsForCapabilities 根据会话声明的 [corev1.HarnessCapabilities] 返回内置斜杠命令清单。
//
// /help、/status、/cost 与 /clear 始终可用；/undo 与 /redo
// 仅在 caps 非 nil 且 SupportsCheckpointUndo 为 true 时标记为可用，否则如实附带不可用原因。
func ListSlashCommandsForCapabilities(caps *corev1.HarnessCapabilities) []*corev1.SlashCommandInfo {
	supportsUndo := caps != nil && caps.GetSupportsCheckpointUndo()
	undoReason := ""
	if !supportsUndo {
		undoReason = "not supported by active harness"
	}
	return []*corev1.SlashCommandInfo{
		{Name: "/help", Description: "Show available commands", Usage: "/help", Available: true, Source: "verdor"},
		{Name: "/status", Description: "Show session status", Usage: "/status", Available: true, Source: "verdor"},
		{Name: "/cost", Description: "Show cumulative token usage and cost", Usage: "/cost", Available: true, Source: "verdor"},
		{Name: "/clear", Description: "Clear active view", Usage: "/clear", Available: true, Source: "verdor"},
		{Name: "/undo", Description: "Revert last checkpoint", Usage: "/undo", Available: supportsUndo, UnavailableReason: undoReason, Source: "verdor"},
		{Name: "/redo", Description: "Reapply reverted checkpoint", Usage: "/redo", Available: supportsUndo, UnavailableReason: undoReason, Source: "verdor"},
	}
}

// ==============================
// 私有斜杠命令调度与执行器
// ==============================

func (a *SessionActor) handleSlashCommand(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.SlashCommand) (*corev1.SendSessionCommandResponse, error) {
	if cmd == nil {
		return nil, status.Error(codes.InvalidArgument, "slash_command is required")
	}
	name := strings.ToLower(strings.TrimSpace(cmd.GetName()))
	if name == "" && cmd.GetRawInput() != "" {
		fields := strings.Fields(cmd.GetRawInput())
		if len(fields) > 0 {
			name = strings.ToLower(fields[0])
		}
	}
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}

	caps := a.capabilities()
	var output string
	isErr := false

	switch name {
	case "/undo", "/redo":
		if !caps.GetSupportsCheckpointUndo() {
			return nil, status.Errorf(codes.Unimplemented, "harness %s does not support %s", a.session.HarnessKind.String(), name)
		}
		output = fmt.Sprintf("command %s acknowledged (undo_count=%d)", name, a.session.UndoCount)
	case "/help":
		var cmds []string
		for _, info := range ListSlashCommandsForCapabilities(caps) {
			if info.Available {
				cmds = append(cmds, fmt.Sprintf("%s - %s", info.Name, info.Description))
			}
		}
		output = "Available commands:\n" + strings.Join(cmds, "\n")
	case "/status":
		output = fmt.Sprintf(
			"session=%s harness=%s status=%s latest_seq=%d model=%s/%s cwd=%s",
			a.sessionID,
			a.session.HarnessKind.String(),
			a.session.TurnStatus.String(),
			a.session.LatestSeq,
			a.session.ModelProvider,
			a.session.ModelID,
			a.session.EffectiveCWD,
		)
	case "/cost":
		u := a.session.Usage
		output = fmt.Sprintf(
			"tokens: input=%d output=%d cache_read=%d cache_write=%d cost=$%.6f",
			u.InputTokens, u.OutputTokens, u.CacheReadTokens, u.CacheWriteTokens, u.CostUSD,
		)
	case "/clear":
		output = "conversation view cleared"
	case "/compact":
		instructions := strings.TrimSpace(strings.Join(cmd.GetArgs(), " "))
		if instructions == "" {
			raw := strings.TrimSpace(cmd.GetRawInput())
			if strings.HasPrefix(strings.ToLower(raw), "/compact") {
				instructions = strings.TrimSpace(raw[len("/compact"):])
			}
		}
		if compactable, ok := a.harness.(contracts.CompactableSession); ok {
			cw, err := compactable.Compact(ctx, instructions)
			if err != nil {
				isErr = true
				output = fmt.Sprintf("上下文压缩失败：%v", err)
			} else {
				if cw == nil {
					cw = &contracts.ContextWindowSnapshot{Compacted: true}
				} else {
					cw = cw.Clone()
					cw.Compacted = true
				}
				if cw.MaxTokens == 0 && a.lastContextWindow != nil {
					cw.MaxTokens = a.lastContextWindow.MaxTokens
				}
				a.lastContextWindow = cw
				nowMs := time.Now().UnixMilli()
				usageFrame := &corev1.SessionServerFrame{
					SessionId:       a.sessionID,
					TimestampUnixMs: nowMs,
					TurnId:          a.session.ActiveTurnID,
					Event: &corev1.SessionServerFrame_UsageUpdated{
						UsageUpdated: &corev1.UsageUpdatedEvent{
							SessionTotal:  a.session.Usage.ToProto(),
							ContextWindow: cw.ToProto(),
						},
					},
				}
				_, _ = a.persistAndFanout(ctx, "usage_updated", usageFrame, nil, nil)
				output = "已完成上下文压缩并校准当前上下文窗口占用。"
			}
		} else if a.harness != nil && a.session.ActiveTurnID == "" {
			prompt := "/compact"
			if instructions != "" {
				prompt = "/compact " + instructions
			}
			// 对于不提供独立 compact RPC 的外部代理（如 ACP / Antigravity），将 /compact 转为标准回合交由引擎执行。
			return a.handleSubmitTurn(ctx, cmdID, ClientIdentity{}, &corev1.SubmitTurnCommand{
				Prompt: prompt,
			})
		} else if a.session.ActiveTurnID != "" {
			isErr = true
			output = "当前轮次正在运行，请等待结束后再执行 /compact。"
		} else if a.harness == nil && a.onEnsureHarness != nil {
			return nil, errHarnessDormant
		} else {
			isErr = true
			output = fmt.Sprintf("harness %s does not support /compact", a.session.HarnessKind.String())
		}
	default:
		if a.harness == nil && a.onEnsureHarness != nil {
			return nil, errHarnessDormant
		}
		if slashSess, ok := a.harness.(contracts.SlashCommandsSession); ok && slashSess != nil {
			rawInput := strings.TrimSpace(cmd.GetRawInput())
			if rawInput == "" {
				rawInput = name
				if len(cmd.GetArgs()) > 0 {
					rawInput = name + " " + strings.Join(cmd.GetArgs(), " ")
				}
			}
			handled, resOut, sErr := slashSess.ExecuteSlashCommand(ctx, rawInput)
			if sErr != nil {
				isErr = true
				output = sErr.Error()
			} else if handled {
				output = strings.TrimSpace(resOut)
				if output == "" {
					output = fmt.Sprintf("已执行命令 %s", name)
				}
			} else if resOut != "" && a.session.ActiveTurnID == "" {
				// 底层引擎以空闲态启动了新回合（如 /skill:* 或 Prompt 模板），立即提交 UserTurnCommitted 保持流状态严格一致。
				return a.commitStartedSlashTurn(ctx, cmdID, client, rawInput, resOut)
			} else {
				output = "已将命令加入队列"
			}
		} else {
			isErr = true
			output = fmt.Sprintf("unknown slash command: %s", name)
		}
	}

	nowMs := time.Now().UnixMilli()
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_SlashCommandOutput{
			SlashCommandOutput: &corev1.SlashCommandOutputEvent{
				Command:   name,
				Output:    output,
				IsError:   isErr,
				UndoCount: a.session.UndoCount,
			},
		},
	}

	seq, err := a.persistAndFanout(ctx, "slash_command_output", frame, nil, nil)
	if err != nil {
		return nil, mapDomainError(err)
	}

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  a.session.ActiveTurnID,
		message: output,
	})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  a.session.ActiveTurnID,
		Message: output,
	}, nil
}

func (a *SessionActor) commitStartedSlashTurn(
	ctx context.Context,
	cmdID string,
	client ClientIdentity,
	rawInput string,
	turnID string,
) (*corev1.SendSessionCommandResponse, error) {
	nowMs := time.Now().UnixMilli()
	msgID := "msg_" + uuid.NewString()
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_UserTurnCommitted{
			UserTurnCommitted: &corev1.UserTurnCommittedEvent{
				MessageId:   msgID,
				ClientCmdId: cmdID,
				ClientId:    client.ID,
				Prompt:      rawInput,
			},
		},
	}
	userMsg := &contracts.StoredMessage{
		MessageID:     msgID,
		SessionID:     a.sessionID,
		TurnID:        turnID,
		Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
		CreatedUnixMs: nowMs,
		Blocks: []*corev1.ContentBlock{{
			Block: &corev1.ContentBlock_Text{
				Text: &corev1.TextContentBlock{Text: rawInput},
			},
		}},
	}

	var seq uint64
	if a.store != nil {
		payloadBytes, _ := proto.Marshal(frame)
		var err error
		seq, err = a.store.CommitTurnTx(ctx, contracts.CommitTurnParams{
			SessionID:   a.sessionID,
			TurnID:      turnID,
			ClientCmdID: cmdID,
			ClientID:    client.ID,
			Message:     userMsg,
			Event: &contracts.StoredEvent{
				SessionID:       a.sessionID,
				TurnID:          turnID,
				EventType:       "user_turn_committed",
				TimestampUnixMs: nowMs,
				Frame:           frame,
				PayloadBytes:    payloadBytes,
			},
			TimestampUnixMs: nowMs,
		})
		if err != nil {
			return nil, mapDomainError(err)
		}
	} else {
		seq = a.session.LatestSeq + 1
	}

	frame.Seq = seq
	a.session.LatestSeq = seq
	a.session.ActiveTurnID = turnID
	a.setActiveTurnID(turnID)
	a.session.TurnStatus = corev1.TurnStatus_TURN_STATUS_RUNNING
	a.session.UpdatedUnixMs = nowMs
	a.acc.reset(turnID)
	a.turnUsageEmitted = false
	a.activeToolCalls = make(map[string]struct{})
	a.harnessApprovalIDs = make(map[string]struct{})

	a.recordAndFanout(frame)
	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  turnID,
		message: "slash command turn started",
	})

	if a.noticeBus != nil {
		a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:  a.sessionID,
			Action:     "turn_started",
			Title:      a.session.Title,
			TurnStatus: a.session.TurnStatus,
			LatestSeq:  seq,
		})
	}
	if a.parentSessionID != "" && a.SubSessionState() != contracts.SubSessionStateRunning {
		a.session.SubSessionState = contracts.SubSessionStateRunning
		a.SetSubSessionState(contracts.SubSessionStateRunning)
		if a.onSubSessionStateChanged != nil {
			a.onSubSessionStateChanged(a.sessionID, a.parentSessionID, contracts.SubSessionStateRunning, a.session.Title, "")
		}
	}

	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  turnID,
		Message: "slash command turn started",
	}, nil
}
