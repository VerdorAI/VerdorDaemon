package daemon

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
		{Name: "/help", Description: "Show available commands", Usage: "/help", Available: true},
		{Name: "/status", Description: "Show session status", Usage: "/status", Available: true},
		{Name: "/cost", Description: "Show cumulative token usage and cost", Usage: "/cost", Available: true},
		{Name: "/clear", Description: "Clear active view", Usage: "/clear", Available: true},
		{Name: "/undo", Description: "Revert last checkpoint", Usage: "/undo", Available: supportsUndo, UnavailableReason: undoReason},
		{Name: "/redo", Description: "Reapply reverted checkpoint", Usage: "/redo", Available: supportsUndo, UnavailableReason: undoReason},
	}
}

// ==============================
// 私有斜杠命令调度与执行器
// ==============================

func (a *SessionActor) handleSlashCommand(ctx context.Context, cmdID string, _ ClientIdentity, cmd *corev1.SlashCommand) (*corev1.SendSessionCommandResponse, error) {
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
	default:
		isErr = true
		output = fmt.Sprintf("unknown slash command: %s", name)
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
