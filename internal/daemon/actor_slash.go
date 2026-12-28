package daemon

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ListSlashCommandsForCapabilities 根据会话声明的 [corev1.HarnessCapabilities] 返回内置斜杠命令清单。
//
// /help、/status、/cost 与 /clear 始终可用；/undo 与 /redo
// 在 caps 声明支持零损对话回退（SupportsConversationRollback）或检查点回退（SupportsCheckpointUndo）时可用。
func ListSlashCommandsForCapabilities(caps *corev1.HarnessCapabilities) []*corev1.SlashCommandInfo {
	return ListSlashCommandsForCapabilitiesLocalized(caps, i18n.LocaleEnUS)
}

// ListSlashCommandsForCapabilitiesLocalized 按目标 locale 返回内置斜杠命令清单（中英完全对应）。
func ListSlashCommandsForCapabilitiesLocalized(caps *corev1.HarnessCapabilities, locale string) []*corev1.SlashCommandInfo {
	supportsUndo := caps != nil && (caps.GetSupportsConversationRollback() || caps.GetSupportsCheckpointUndo())
	undoReason := ""
	if !supportsUndo {
		undoReason = i18n.T(locale, "slash.undo_unsupported_reason", nil)
	}
	return []*corev1.SlashCommandInfo{
		{Name: "/help", Description: i18n.T(locale, "slash.help_desc", nil), Usage: "/help", Available: true, Source: "verdor"},
		{Name: "/status", Description: i18n.T(locale, "slash.status_desc", nil), Usage: "/status", Available: true, Source: "verdor"},
		{Name: "/cost", Description: i18n.T(locale, "slash.cost_desc", nil), Usage: "/cost", Available: true, Source: "verdor"},
		{Name: "/clear", Description: i18n.T(locale, "slash.clear_desc", nil), Usage: "/clear", Available: true, Source: "verdor"},
		{Name: "/undo", Description: i18n.T(locale, "slash.undo_desc", nil), Usage: "/undo [steps] [--chat|--files|--all] [--force]", Available: supportsUndo, UnavailableReason: undoReason, Source: "verdor"},
		{Name: "/redo", Description: i18n.T(locale, "slash.redo_desc", nil), Usage: "/redo [steps]", Available: supportsUndo, UnavailableReason: undoReason, Source: "verdor"},
	}
}

func slashLocaleOrLegacyZh(ctx context.Context) string {
	if loc, ok := i18n.CachedLocaleFromContext(ctx); ok {
		return loc
	}
	if loc, ok := i18n.HeaderLocaleFromContext(ctx); ok {
		return loc
	}
	return i18n.LocaleZhCN
}

// ==============================
// 私有斜杠命令调度与执行器
// ==============================

func (a *SessionActor) handleSlashCommand(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.SlashCommand) (*corev1.SendSessionCommandResponse, error) {
	if cmd == nil {
		return nil, status.Error(codes.InvalidArgument, "slash_command is required")
	}
	// 仅在命令匹配时忽略大小写，回显与错误文案严格保留用户原始大小写并确保单前导 `/`（BUG 0182）。
	displayName := strings.TrimSpace(cmd.GetName())
	if displayName == "" && cmd.GetRawInput() != "" {
		fields := strings.Fields(cmd.GetRawInput())
		if len(fields) > 0 {
			displayName = fields[0]
		}
	}
	displayName = "/" + strings.TrimLeft(displayName, "/")
	name := strings.ToLower(displayName)

	caps := a.capabilities()
	loc := slashLocaleOrLegacyZh(ctx)
	var output string
	isErr := false

	switch name {
	case "/undo":
		if !caps.GetSupportsConversationRollback() && !caps.GetSupportsCheckpointUndo() {
			return nil, status.Errorf(codes.Unimplemented, "harness %s does not support %s", a.session.HarnessKind.String(), displayName)
		}
		steps, mode, force, parseErr := parseSlashUndoInvocation(loc, cmd, caps)
		if parseErr != nil {
			return nil, status.Error(codes.InvalidArgument, parseErr.Error())
		}
		rbResp, err := a.handleRollbackSession(ctx, &corev1.RollbackSessionRequest{
			SessionId: a.sessionID,
			Steps:     steps,
			Mode:      mode,
			Force:     force,
		})
		if err != nil {
			if strings.Contains(err.Error(), contracts.ErrWorkspaceExternalDrift.Error()) {
				isErr = true
				output = i18n.T(loc, "slash.external_drift_warning", nil)
				break
			}
			return nil, err
		}
		output = formatSlashUndoOutput(loc, mode, rbResp)
	case "/redo":
		if !caps.GetSupportsConversationRollback() && !caps.GetSupportsCheckpointUndo() {
			return nil, status.Errorf(codes.Unimplemented, "harness %s does not support %s", a.session.HarnessKind.String(), displayName)
		}
		steps := parseSlashRollbackSteps(cmd)
		redoResp, err := a.handleRedoSession(ctx, &corev1.RedoSessionRequest{
			SessionId: a.sessionID,
			Steps:     steps,
		})
		if err != nil {
			return nil, err
		}
		output = formatSlashRedoOutput(loc, redoResp)
	case "/help":
		var cmds []string
		for _, info := range ListSlashCommandsForCapabilitiesLocalized(caps, loc) {
			if info.Available {
				cmds = append(cmds, fmt.Sprintf("%s - %s", info.Name, info.Description))
			}
		}
		output = i18n.T(loc, "slash.help_header", map[string]string{"commands": strings.Join(cmds, "\n")})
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
		if a.promptSuggestion != "" || a.promptSuggestionTurnID != "" || a.lastSettledTurnID != "" {
			a.promptSuggestion = ""
			a.promptSuggestionTurnID = ""
			a.lastSettledTurnID = ""
			a.publishRuntimeStateChanged()
		}
		output = i18n.T(loc, "slash.clear_output", nil)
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
				output = i18n.T(loc, "slash.compact_failed", map[string]string{"error": formatCompactErrorForUser(err)})
			} else {
				// 将 Bamboo 生成的精炼压缩摘要与当前最新事件序号水位落盘，供休眠/重启冷恢复续聊继承（design/0067 §3.5）。
				if provider, ok := a.harness.(interface{ LastCompactionSummary() string }); ok {
					if summary := strings.TrimSpace(provider.LastCompactionSummary()); summary != "" {
						compactedSeq := a.session.LatestSeq
						a.session.CompactedThroughSeq = compactedSeq
						a.session.CompactionSummary = summary
						if enhStore, ok := a.store.(contracts.SessionPlatformEnhancementStore); ok && enhStore != nil {
							_ = enhStore.UpdateSessionCompaction(ctx, a.sessionID, compactedSeq, summary)
						}
					}
				}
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
				output = i18n.T(loc, "slash.compact_done", nil)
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
			output = i18n.T(loc, "slash.compact_busy", nil)
		} else if a.harness == nil && a.onEnsureHarness != nil {
			return nil, errHarnessDormant
		} else {
			isErr = true
			output = i18n.T(loc, "slash.compact_unsupported", map[string]string{"harness": a.session.HarnessKind.String()})
		}
	default:
		if a.harness == nil && a.onEnsureHarness != nil {
			return nil, errHarnessDormant
		}
		if slashSess, ok := a.harness.(contracts.SlashCommandsSession); ok && slashSess != nil {
			rawInput := strings.TrimSpace(cmd.GetRawInput())
			if rawInput == "" {
				rawInput = displayName
				if len(cmd.GetArgs()) > 0 {
					rawInput = displayName + " " + strings.Join(cmd.GetArgs(), " ")
				}
			}
			handled, resOut, sErr := slashSess.ExecuteSlashCommand(ctx, rawInput)
			if sErr != nil {
				isErr = true
				output = sErr.Error()
			} else if handled {
				output = strings.TrimSpace(resOut)
				if output == "" {
					output = i18n.T(loc, "slash.command_executed", map[string]string{"command": displayName})
				}
			} else if resOut != "" && a.session.ActiveTurnID == "" {
				// 底层引擎以空闲态启动了新回合（如 /skill:* 或 Prompt 模板），立即提交 UserTurnCommitted 保持流状态严格一致。
				return a.commitStartedSlashTurn(ctx, cmdID, client, rawInput, resOut)
			} else {
				output = i18n.T(loc, "slash.command_queued", nil)
			}
		} else {
			isErr = true
			output = i18n.T(loc, "slash.unknown_command", map[string]string{"command": displayName})
		}
	}

	nowMs := time.Now().UnixMilli()
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_SlashCommandOutput{
			SlashCommandOutput: &corev1.SlashCommandOutputEvent{
				Command:   displayName,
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

	// 若存在未消费的挂起回退分支，在 CommitTurnTx 原子清零 SQLite redo_stack_json 前先暂存快照供后续异步销毁（BUG 0134）。
	a.stagePendingRedoStackBeforeCommit(ctx)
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
	// 新斜杠命令回合覆盖旧回退分支：强制清零内存态 RedoCount/RedoStackJSON，并触发检查点预打点与暂存旧栈回收（BUG 0134）。
	a.prepareRollbackBeforeTurn(ctx, turnID, seq)
	a.session.ActiveTurnID = turnID
	a.setActiveTurnID(turnID)
	a.session.TurnStatus = corev1.TurnStatus_TURN_STATUS_RUNNING
	a.session.UpdatedUnixMs = nowMs
	a.acc.reset(turnID)
	a.turnUsageEmitted = false
	a.activeToolCalls = make(map[string]struct{})
	a.harnessApprovalIDs = make(map[string]struct{})
	a.pendingExternalApprovalIDs = make(map[string]struct{})
	a.resetTurnForegroundTracking(nowMs, true)
	if a.promptSuggestion != "" || a.promptSuggestionTurnID != "" {
		a.promptSuggestion = ""
		a.promptSuggestionTurnID = ""
	}
	a.publishRuntimeStateChanged()

	a.recordAndFanout(frame)
	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  turnID,
		message: "slash command turn started",
	})

	if a.noticeBus != nil {
		a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:       a.sessionID,
			Action:          "turn_started",
			Title:           a.session.Title,
			TurnStatus:      a.session.TurnStatus,
			LatestSeq:       seq,
			ForegroundPhase: a.foregroundPhase,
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

func extractSlashTokens(cmd *corev1.SlashCommand) []string {
	if cmd == nil {
		return nil
	}
	if len(cmd.GetArgs()) > 0 {
		out := make([]string, 0, len(cmd.GetArgs()))
		for _, a := range cmd.GetArgs() {
			if t := strings.TrimSpace(a); t != "" {
				out = append(out, t)
			}
		}
		return out
	}
	fields := strings.Fields(cmd.GetRawInput())
	if len(fields) <= 1 {
		return nil
	}
	return fields[1:]
}

func parseSlashRollbackSteps(cmd *corev1.SlashCommand) uint32 {
	for _, tok := range extractSlashTokens(cmd) {
		if strings.HasPrefix(tok, "-") {
			continue
		}
		n, err := strconv.Atoi(tok)
		if err != nil || n <= 0 {
			continue
		}
		if n > contracts.MaxRollbackCheckpointsLimit {
			return contracts.MaxRollbackCheckpointsLimit
		}
		return uint32(n)
	}
	return 1
}

func parseSlashUndoInvocation(
	locale string,
	cmd *corev1.SlashCommand,
	caps *corev1.HarnessCapabilities,
) (steps uint32, mode corev1.RollbackMode, force bool, err error) {
	steps = 1
	tokens := extractSlashTokens(cmd)
	var explicitMode corev1.RollbackMode

	applyModeName := func(raw string) error {
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "chat", "conversation", "conv":
			explicitMode = corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY
		case "files", "file", "code":
			explicitMode = corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY
		case "both", "all":
			explicitMode = corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES
		default:
			return errors.New(i18n.T(locale, "slash.undo_unknown_mode", map[string]string{"mode": strconv.Quote(raw)}))
		}
		return nil
	}

	for i := 0; i < len(tokens); i++ {
		tok := strings.TrimSpace(tokens[i])
		low := strings.ToLower(tok)
		switch {
		case low == "--force" || low == "-f":
			force = true
		case low == "--chat" || low == "--conversation":
			explicitMode = corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY
		case low == "--files" || low == "--file":
			explicitMode = corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY
		case low == "--all" || low == "--both":
			explicitMode = corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES
		case strings.HasPrefix(low, "--mode="):
			if mErr := applyModeName(tok[len("--mode="):]); mErr != nil {
				return 0, 0, false, mErr
			}
		case low == "--mode" || low == "-m":
			if i+1 >= len(tokens) {
				return 0, 0, false, errors.New(i18n.T(locale, "slash.undo_mode_missing_arg", nil))
			}
			i++
			if mErr := applyModeName(tokens[i]); mErr != nil {
				return 0, 0, false, mErr
			}
		default:
			if n, convErr := strconv.Atoi(tok); convErr == nil && n > 0 {
				if n > contracts.MaxRollbackCheckpointsLimit {
					n = contracts.MaxRollbackCheckpointsLimit
				}
				steps = uint32(n)
			}
		}
	}

	canConv := caps.GetSupportsConversationRollback()
	canFiles := caps.GetSupportsCheckpointUndo()
	if explicitMode != corev1.RollbackMode_ROLLBACK_MODE_UNSPECIFIED {
		return steps, explicitMode, force, nil
	}
	switch {
	case canConv && canFiles:
		mode = corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES
	case canConv:
		mode = corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY
	default:
		mode = corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY
	}
	return steps, mode, force, nil
}

func formatSlashUndoOutput(locale string, mode corev1.RollbackMode, resp *corev1.RollbackSessionResponse) string {
	redoCnt := uint32(0)
	if resp.GetSession() != nil {
		redoCnt = resp.GetSession().GetRedoCount()
	}
	params := map[string]string{
		"turns": strconv.FormatUint(uint64(resp.GetRolledBackTurns()), 10),
		"files": strconv.FormatUint(uint64(resp.GetRestoredFilesCount()), 10),
		"redo":  strconv.FormatUint(uint64(redoCnt), 10),
	}
	switch mode {
	case corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY:
		return i18n.T(locale, "slash.undo_files_only", params)
	case corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES:
		return i18n.T(locale, "slash.undo_both", params)
	default:
		return i18n.T(locale, "slash.undo_conv_only", params)
	}
}

func formatSlashRedoOutput(locale string, resp *corev1.RedoSessionResponse) string {
	redoCnt := uint32(0)
	if resp.GetSession() != nil {
		redoCnt = resp.GetSession().GetRedoCount()
	}
	params := map[string]string{
		"turns": strconv.FormatUint(uint64(resp.GetRedoneTurns()), 10),
		"files": strconv.FormatUint(uint64(resp.GetRestoredFilesCount()), 10),
		"redo":  strconv.FormatUint(uint64(redoCnt), 10),
	}
	switch resp.GetRedoneMode() {
	case corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY:
		return i18n.T(locale, "slash.redo_files_only", params)
	case corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES:
		return i18n.T(locale, "slash.redo_both", params)
	default:
		return i18n.T(locale, "slash.redo_conv_only", params)
	}
}

func formatCompactErrorForUser(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.TrimSpace(err.Error())
	for _, sentinel := range []error{contracts.ErrCapabilityDisabled, contracts.ErrPreconditionFailed, contracts.ErrInvalidArgument} {
		if errors.Is(err, sentinel) {
			prefix := sentinel.Error() + ":"
			if strings.HasPrefix(msg, prefix) {
				if trimmed := strings.TrimSpace(strings.TrimPrefix(msg, prefix)); trimmed != "" {
					return trimmed
				}
			}
		}
	}
	return msg
}
