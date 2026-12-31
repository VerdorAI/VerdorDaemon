package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// 编译期契约断言：确保 DaemonCorePool 完整实现 contracts.QuickShellScopeResolver。
var _ contracts.QuickShellScopeResolver = (*DaemonCorePool)(nil)

// ==============================
// 导出快捷终端作用域解析、Prompt 构造与重启收敛（design/0104）
// ==============================

// FormatQuickShellPromptForHarness 将单命令 PTY 执行结果与有界摘录格式化为仅供底层 Harness 使用的内部提示词。
// 该文本仅注入 [contracts.TurnInput.Prompt]，严禁写入持久化的用户 TextContentBlock 气泡（P0-04）。
func FormatQuickShellPromptForHarness(
	summary *corev1.BackgroundTaskSummary,
	excerpt *contracts.QuickShellExcerpt,
	userNote string,
	detached bool,
) string {
	var b strings.Builder
	b.WriteString("[Quick Shell Execution Result]\n")
	if summary != nil {
		if tid := strings.TrimSpace(summary.GetTaskId()); tid != "" {
			fmt.Fprintf(&b, "Task ID: %s\n", tid)
		}
		if cmd := strings.TrimSpace(summary.GetCommand()); cmd != "" {
			fmt.Fprintf(&b, "Command: %s\n", cmd)
		}
		if wd := strings.TrimSpace(summary.GetWorkingDir()); wd != "" {
			fmt.Fprintf(&b, "Working Directory: %s\n", wd)
		}
		switch {
		case detached:
			b.WriteString("Status: RUNNING (detached to background; snapshot captured below)\n")
		case summary.GetHasExitCode():
			fmt.Fprintf(&b, "Exit Code: %d\n", summary.GetExitCode())
		default:
			fmt.Fprintf(&b, "Status: %s\n", summary.GetStatus().String())
		}
		if url := strings.TrimSpace(summary.GetDetectedLocalUrl()); url != "" {
			fmt.Fprintf(&b, "Detected Local URL: %s\n", url)
		}
	}

	b.WriteString("\nOutput:\n")
	switch {
	case excerpt != nil && excerpt.BinaryOmitted:
		b.WriteString("(binary output omitted)\n")
	case excerpt != nil && excerpt.Content != "":
		b.WriteString("```text\n")
		b.WriteString(excerpt.Content)
		if !strings.HasSuffix(excerpt.Content, "\n") {
			b.WriteByte('\n')
		}
		b.WriteString("```\n")
	default:
		b.WriteString("(no output)\n")
	}

	if excerpt != nil && excerpt.Truncated && excerpt.TranscriptAvailable && strings.TrimSpace(excerpt.TaskID) != "" {
		fmt.Fprintf(
			&b,
			"\nNote: Output was truncated (%d total lines, %d bytes). Call verdor_read_shell_output(task_id=%q) with start_line/line_count or grep to inspect omitted sections.\n",
			excerpt.TotalLines,
			excerpt.TotalBytes,
			excerpt.TaskID,
		)
	}
	if note := strings.TrimSpace(userNote); note != "" {
		b.WriteString("\nUser Note:\n")
		b.WriteString(note)
		b.WriteByte('\n')
	}
	return strings.TrimSpace(b.String())
}

// ResolveQuickShellScope 实现 [contracts.QuickShellScopeResolver]，
// 统一执行归档只读、AI_MANAGED、换段锁与物理目录禁软链四重门禁校验（design/0104）。
func (p *DaemonCorePool) ResolveQuickShellScope(
	ctx context.Context,
	sessionID string,
	workspaceRoot string,
	requestedWorkingDir string,
) (*contracts.QuickShellScope, error) {
	sid := strings.TrimSpace(sessionID)
	reqWS := strings.TrimSpace(workspaceRoot)
	reqDir := strings.TrimSpace(requestedWorkingDir)

	if sid != "" {
		if p.store == nil {
			return nil, fmt.Errorf("%w: session store unavailable", contracts.ErrPreconditionFailed)
		}
		rec, err := p.store.GetSession(ctx, sid)
		if err != nil {
			return nil, err
		}
		if rec.ArchivedUnixMs != 0 {
			return nil, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonSessionArchivedReadOnly,
				"archived session is read-only",
				nil,
			)
		}
		controlMode := p.liveActorControlMode(ctx, sid, rec)
		if controlMode == corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
			return nil, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonPermissionDenied,
				"session is AI-managed; take over control before running quick shell commands",
				nil,
			)
		}
		if actor := p.liveActor(sid); actor != nil {
			if actor.IsContinuationReadOnly() {
				return nil, contracts.NewCodedError(
					contracts.ErrPreconditionFailed,
					contracts.ReasonPreconditionFailed,
					"session continuation state requires read-only reconciliation",
					nil,
				)
			}
		}

		wsRoot := strings.TrimSpace(rec.WorkspaceRoot)
		if wsRoot == "" {
			wsRoot = reqWS
		}
		workDir := reqDir
		if workDir == "" {
			workDir = strings.TrimSpace(rec.EffectiveCWD)
		}
		if workDir == "" {
			workDir = wsRoot
		}
		if workDir == "" {
			workDir = p.resolveDefaultHostWorkingDir()
		}
		absDir, err := validateRealQuickShellDir(workDir)
		if err != nil {
			return nil, err
		}
		if wsRoot == "" {
			wsRoot = absDir
		} else if absWS, aErr := filepath.Abs(wsRoot); aErr == nil {
			wsRoot = absWS
		}
		return &contracts.QuickShellScope{
			SessionID:     sid,
			WorkspaceRoot: wsRoot,
			WorkingDir:    absDir,
			Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
			AllowWrite:    true,
		}, nil
	}

	workDir := reqDir
	if workDir == "" {
		workDir = reqWS
	}
	if workDir == "" {
		workDir = p.resolveDefaultHostWorkingDir()
	}
	absDir, err := validateRealQuickShellDir(workDir)
	if err != nil {
		return nil, err
	}
	wsRoot := reqWS
	if wsRoot == "" {
		wsRoot = absDir
	} else if absWS, aErr := filepath.Abs(wsRoot); aErr == nil {
		wsRoot = absWS
	}
	return &contracts.QuickShellScope{
		SessionID:     "",
		WorkspaceRoot: wsRoot,
		WorkingDir:    absDir,
		Scope:         corev1.TaskScope_TASK_SCOPE_WORKSPACE,
		AllowWrite:    true,
	}, nil
}

// VerifyTaskSessionAccess 实现 [contracts.QuickShellScopeResolver]，强校验目标任务归属 sessionID。
func (p *DaemonCorePool) VerifyTaskSessionAccess(ctx context.Context, sessionID, taskID string) error {
	sid := strings.TrimSpace(sessionID)
	tid := strings.TrimSpace(taskID)
	if sid == "" || tid == "" {
		return contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPermissionDenied,
			"session_id and task_id are required",
			nil,
		)
	}
	runner := p.quickShellRunnerOrDefault()
	if runner == nil {
		return fmt.Errorf("%w: quick shell runner unavailable", contracts.ErrPreconditionFailed)
	}
	summary, err := runner.GetQuickShellSummary(ctx, tid)
	if err != nil {
		return err
	}
	if strings.TrimSpace(summary.GetSessionId()) != sid {
		return contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPermissionDenied,
			"quick shell task does not belong to current session",
			nil,
		)
	}
	return nil
}

// EnqueueQuickShellExit 以严格非阻塞方式将快捷终端退出事件投递至活跃 [SessionActor] 主循环。
func (a *SessionActor) EnqueueQuickShellExit(ev contracts.QuickShellExitEvent) bool {
	if a == nil || a.quickShellExitCh == nil {
		return false
	}
	select {
	case <-a.doneCh:
		return false
	default:
	}
	select {
	case a.quickShellExitCh <- ev:
		return true
	case <-a.doneCh:
		return false
	default:
		return false
	}
}

// ==============================
// 私有池级退出路由、冷直写与启动收敛
// ==============================

type quickShellDeliveryUpdater interface {
	UpdateMessageAndStartDeliveriesTx(
		ctx context.Context,
		sessionID, messageID string,
		updatedBlocks []*corev1.ContentBlock,
		turnID string,
		deliveryIDs []string,
		event *contracts.StoredEvent,
		statusUpdate *contracts.SessionStatusUpdate,
	) (uint64, error)
}

type quickShellTrackedEntry struct {
	messageID      string
	clientID       string
	clientKind     string
	autoContinueAI bool
	modelProvider  string
	modelID        string
	block          *corev1.QuickShellContentBlock
}

var reQuickShellRef = regexp.MustCompile(`\{\{ref:shell:([A-Za-z0-9_-]+)(?:\|[^}]*)?\}\}`)

func (p *DaemonCorePool) resolveDefaultHostWorkingDir() string {
	if home := utility.ResolveCanonicalHomeDir(""); home != "" {
		return home
	}
	wd, _ := os.Getwd()
	return wd
}

func validateRealQuickShellDir(dir string) (string, error) {
	cleaned := strings.TrimSpace(dir)
	if cleaned == "" {
		return "", contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonQuickShellInvalidCWD, "working directory is required", nil)
	}
	info, err := os.Lstat(cleaned)
	if err != nil {
		return "", contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonQuickShellInvalidCWD, fmt.Sprintf("working directory unavailable: %v", err), nil)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonQuickShellInvalidCWD, "working directory must not be a symlink", nil)
	}
	if !info.IsDir() {
		return "", contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonQuickShellInvalidCWD, "working directory is not a directory", nil)
	}
	absDir, err := filepath.Abs(cleaned)
	if err != nil {
		return "", contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonQuickShellInvalidCWD, "invalid working directory", nil)
	}
	return absDir, nil
}

// onQuickShellExit 接收 BackgroundManager 在 task.closeDone() 后异步派发的快捷终端退出事件：
//   - 若目标 SessionActor 活跃驻留，直接非阻塞投递至其 quickShellExitCh；
//   - 若目标会话已冷卸载且无需触发 AI 自动续答，直接原地写库终态而不唤醒 Actor（design/0104 §异常与兼容.1）；
//   - 若需触发 AI 自动续答，则按休眠态恢复 Actor 后再由 Actor 串行接续。
func (p *DaemonCorePool) onQuickShellExit(ctx context.Context, ev contracts.QuickShellExitEvent) {
	if p == nil || strings.TrimSpace(ev.SessionID) == "" || strings.TrimSpace(ev.TaskID) == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// QuickShell 命令（如 git worktree add）结束后触发零 fork 目录快照对账（design/0105 §3.2）。
	if projID := p.resolveProjectIDForSessionFast(ctx, ev.SessionID); projID != "" {
		go p.ReconcileProjectWorktreesAfterTurn(context.Background(), projID)
	}
	exitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if actor := p.liveActor(ev.SessionID); actor != nil {
		if actor.EnqueueQuickShellExit(ev) {
			return
		}
	}

	if p.store == nil {
		return
	}
	// 归档/删除生命周期独占或已归档只读会话严禁冷唤醒 Actor 或改写消息（防与 ArchiveSession 竞态）。
	leave, gateErr := p.beginSessionWrite(exitCtx, ev.SessionID)
	if gateErr != nil {
		return
	}
	defer leave()

	msg, blkIdx, block := findQuickShellMessageInStore(exitCtx, p.store, ev.SessionID, ev.TaskID)
	if msg == nil || block == nil {
		return
	}

	needsAutoContinue := !ev.StoppedByUser &&
		block.GetContinuationState() == corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_PENDING_EXIT
	if needsAutoContinue {
		actor, err := p.getOrRestoreActorWithMode(exitCtx, ev.SessionID, restoreDormant)
		if err == nil && actor != nil && actor.EnqueueQuickShellExit(ev) {
			return
		}
	}

	updatedBlock := applyExitEventToQuickShellBlock(block, ev)
	if ev.StoppedByUser && updatedBlock.ContinuationState == corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_PENDING_EXIT {
		updatedBlock.ContinuationState = corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_CANCELLED
	}
	updatedBlocks := replaceQuickShellBlockCopy(msg.Blocks, blkIdx, updatedBlock)
	nowMs := time.Now().UnixMilli()
	frame := &corev1.SessionServerFrame{
		SessionId:       ev.SessionID,
		TimestampUnixMs: nowMs,
		TurnId:          msg.TurnID,
		Event: &corev1.SessionServerFrame_QuickShellUpdated{
			QuickShellUpdated: &corev1.QuickShellUpdatedEvent{
				MessageId: msg.MessageID,
				Block:     updatedBlock,
			},
		},
	}
	payloadBytes, _ := proto.Marshal(frame)
	_, err := p.store.UpdateMessageAndAppendEventTx(exitCtx, ev.SessionID, msg.MessageID, updatedBlocks, nil, &contracts.StoredEvent{
		SessionID:       ev.SessionID,
		TurnID:          msg.TurnID,
		EventType:       "quick_shell_updated",
		TimestampUnixMs: nowMs,
		Frame:           frame,
		PayloadBytes:    payloadBytes,
	}, &contracts.SessionStatusUpdate{UpdatedUnixMs: nowMs})
	if err != nil {
		slog.Warn("cold quick shell exit persistence failed",
			"session_id", ev.SessionID,
			"task_id", ev.TaskID,
			"error", err,
		)
	}
}

// reconcileStaleQuickShellBlocksOnStartup 在守护进程重启时扫描未归档会话近期消息，
// 将残留的 RUNNING / PENDING_EXIT 快捷终端块原子收敛为 UNKNOWN + CANCELLED，杜绝幽灵续答（design/0104）。
func (p *DaemonCorePool) reconcileStaleQuickShellBlocksOnStartup(ctx context.Context) {
	if p == nil || p.store == nil {
		return
	}
	recCtx, cancel := context.WithTimeout(ctx, defaultContinuationStartupTimeout)
	defer cancel()

	sessions, _, err := p.store.ListSessionsFiltered(recCtx, contracts.ListSessionsFilter{
		IncludeSubsessions: true,
		ArchiveFilter:      corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_EXCLUDE,
		Limit:              200,
	})
	if err != nil || len(sessions) == 0 {
		return
	}

	reconciled := 0
	nowMs := time.Now().UnixMilli()
	for _, sess := range sessions {
		if sess == nil || sess.ArchivedUnixMs != 0 {
			continue
		}
		page, err := p.store.ListSessionMessages(recCtx, sess.SessionID, 0, 50)
		if err != nil || page == nil {
			continue
		}
		for _, msg := range page.Messages {
			if msg == nil {
				continue
			}
			for idx, blk := range msg.Blocks {
				qs := blk.GetQuickShell()
				if qs == nil {
					continue
				}
				needsFix := background.IsTaskStatusActive(qs.GetStatus()) ||
					qs.GetContinuationState() == corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_PENDING_EXIT
				if !needsFix {
					continue
				}
				next := proto.Clone(qs).(*corev1.QuickShellContentBlock)
				if background.IsTaskStatusActive(next.Status) {
					next.Status = corev1.TaskStatus_TASK_STATUS_UNKNOWN
				}
				if next.ContinuationState == corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_PENDING_EXIT {
					next.ContinuationState = corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_CANCELLED
				}
				updatedBlocks := replaceQuickShellBlockCopy(msg.Blocks, idx, next)
				frame := &corev1.SessionServerFrame{
					SessionId:       sess.SessionID,
					TimestampUnixMs: nowMs,
					TurnId:          msg.TurnID,
					Event: &corev1.SessionServerFrame_QuickShellUpdated{
						QuickShellUpdated: &corev1.QuickShellUpdatedEvent{
							MessageId: msg.MessageID,
							Block:     next,
						},
					},
				}
				payloadBytes, _ := proto.Marshal(frame)
				if _, uErr := p.store.UpdateMessageAndAppendEventTx(recCtx, sess.SessionID, msg.MessageID, updatedBlocks, nil, &contracts.StoredEvent{
					SessionID:       sess.SessionID,
					TurnID:          msg.TurnID,
					EventType:       "quick_shell_updated",
					TimestampUnixMs: nowMs,
					Frame:           frame,
					PayloadBytes:    payloadBytes,
				}, &contracts.SessionStatusUpdate{UpdatedUnixMs: nowMs}); uErr == nil {
					reconciled++
				}
				break
			}
		}
	}
	if reconciled > 0 {
		slog.Info("reconciled dangling quick shell blocks on startup", "count", reconciled)
	}
}

// ==============================
// 私有 SessionActor 快捷终端编排与引用展开
// ==============================

func (a *SessionActor) handleRunQuickShell(
	ctx context.Context,
	cmdID string,
	client ClientIdentity,
	cmd *corev1.RunQuickShellCommand,
) (*corev1.SendSessionCommandResponse, error) {
	if a.session.ArchivedUnixMs != 0 {
		return nil, archivedSessionReadOnlyError(ctx, "archived session is read-only")
	}
	if cmd == nil || strings.TrimSpace(cmd.GetCommand()) == "" {
		return nil, mapDomainError(contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonQuickShellEmptyCommand,
			"quick shell command must not be empty",
			nil,
		))
	}
	if len(cmd.GetCommand()) > contracts.QuickShellMaxCommandBytes {
		return nil, mapDomainError(contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonQuickShellCommandTooLarge,
			fmt.Sprintf("quick shell command exceeds %d bytes limit", contracts.QuickShellMaxCommandBytes),
			nil,
		))
	}
	if a.quickShellRunner == nil {
		return nil, status.Error(codes.Unimplemented, "quick shell runner is unavailable")
	}
	a.recordClientLocale(ctx)

	wsRoot := strings.TrimSpace(cmd.GetWorkspaceRoot())
	if wsRoot == "" {
		wsRoot = strings.TrimSpace(a.session.WorkspaceRoot)
	}
	workDir := strings.TrimSpace(cmd.GetWorkingDir())
	if workDir == "" {
		workDir = strings.TrimSpace(a.session.EffectiveCWD)
	}
	if workDir == "" {
		workDir = wsRoot
	}

	summary, err := a.quickShellRunner.RunQuickShell(ctx, contracts.QuickShellSpec{
		SessionID:     a.sessionID,
		WorkspaceRoot: wsRoot,
		WorkingDir:    workDir,
		Command:       cmd.GetCommand(),
		ShellHint:     strings.TrimSpace(cmd.GetShellHint()),
		Source:        cmd.GetSource(),
		Cols:          cmd.GetCols(),
		Rows:          cmd.GetRows(),
		ClientID:      client.ID,
	})
	if err != nil {
		return nil, mapDomainError(err)
	}

	contState := corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_NONE
	if cmd.GetAutoContinueAi() {
		contState = corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_PENDING_EXIT
	}

	nowMs := time.Now().UnixMilli()
	msgID := "msg_" + uuid.NewString()
	block := &corev1.QuickShellContentBlock{
		TaskId:              summary.GetTaskId(),
		Command:             summary.GetCommand(),
		WorkingDir:          summary.GetWorkingDir(),
		ShellHint:           strings.TrimSpace(cmd.GetShellHint()),
		Source:              cmd.GetSource(),
		Status:              corev1.TaskStatus_TASK_STATUS_RUNNING,
		TranscriptAvailable: true,
		ContinuationState:   contState,
	}

	// P0-04: 仅运行/待退出态严格保持 TurnID == ""，绝不污染 UndoCount 或 activeTurnID。
	qsMsg := &contracts.StoredMessage{
		MessageID:     msgID,
		SessionID:     a.sessionID,
		TurnID:        "",
		Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks:        []*corev1.ContentBlock{{Block: &corev1.ContentBlock_QuickShell{QuickShell: block}}},
		CreatedUnixMs: nowMs,
	}
	if a.activeSegmentID > 0 {
		qsMsg.SegmentID = a.activeSegmentID
		qsMsg.SegmentProviderID = contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
		qsMsg.SegmentHarnessKind = a.session.HarnessKind
	}

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          "",
		Event: &corev1.SessionServerFrame_QuickShellUpdated{
			QuickShellUpdated: &corev1.QuickShellUpdatedEvent{
				MessageId: msgID,
				Block:     proto.Clone(block).(*corev1.QuickShellContentBlock),
			},
		},
	}

	seq, err := a.persistAndFanout(ctx, "quick_shell_updated", frame, qsMsg, &contracts.SessionStatusUpdate{
		UpdatedUnixMs: nowMs,
	})
	if err != nil {
		return nil, mapDomainError(err)
	}

	if a.quickShellMeta == nil {
		a.quickShellMeta = make(map[string]*quickShellTrackedEntry)
	}
	a.quickShellMeta[summary.GetTaskId()] = &quickShellTrackedEntry{
		messageID:      msgID,
		clientID:       client.ID,
		clientKind:     client.Kind,
		autoContinueAI: cmd.GetAutoContinueAi(),
		modelProvider:  strings.TrimSpace(cmd.GetModelProvider()),
		modelID:        strings.TrimSpace(cmd.GetModelId()),
		block:          block,
	}
	a.trackObservedTaskLiveness(summary)

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:            seq,
		message:        summary.GetTaskId(),
		operationID:    summary.GetTaskId(),
		operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
		stateRevision:  a.delivery.queueRevision,
	})

	return &corev1.SendSessionCommandResponse{
		Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:            seq,
		Message:        summary.GetTaskId(),
		OperationId:    summary.GetTaskId(),
		OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
		StateRevision:  a.delivery.queueRevision,
		ClientCmdId:    cmdID,
	}, nil
}

func (a *SessionActor) handleContinueQuickShell(
	ctx context.Context,
	cmdID string,
	client ClientIdentity,
	cmd *corev1.ContinueQuickShellCommand,
) (*corev1.SendSessionCommandResponse, error) {
	if a.session.ArchivedUnixMs != 0 {
		return nil, archivedSessionReadOnlyError(ctx, "archived session is read-only")
	}
	if cmd == nil || strings.TrimSpace(cmd.GetTaskId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "task_id is required")
	}
	if a.quickShellRunner == nil {
		return nil, status.Error(codes.Unimplemented, "quick shell runner is unavailable")
	}
	a.recordClientLocale(ctx)

	taskID := strings.TrimSpace(cmd.GetTaskId())
	summary, err := a.quickShellRunner.GetQuickShellSummary(ctx, taskID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if taskSID := strings.TrimSpace(summary.GetSessionId()); taskSID != "" && taskSID != a.sessionID {
		return nil, mapDomainError(contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPermissionDenied,
			"quick shell task does not belong to current session",
			nil,
		))
	}

	entry, existingMsg, blkIdx := a.findQuickShellEntry(ctx, taskID)
	if entry != nil && entry.block != nil {
		switch entry.block.GetContinuationState() {
		case corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_CONTINUED,
			corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_QUEUED:
			return nil, mapDomainError(contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonQuickShellAlreadyContinued,
				"quick shell task has already been continued",
				nil,
			))
		}
	}

	detached := false
	if background.IsTaskStatusActive(summary.GetStatus()) {
		if !cmd.GetDetachIfRunning() {
			return nil, mapDomainError(contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonQuickShellTaskStillRunning,
				"quick shell task is still running; stop it or pass detach_if_running=true",
				nil,
			))
		}
		detached = true
	}

	return a.continueQuickShellBlock(ctx, quickShellContinueParams{
		cmdID:         cmdID,
		client:        client,
		summary:       summary,
		entry:         entry,
		existingMsg:   existingMsg,
		existingIdx:   blkIdx,
		userNote:      strings.TrimSpace(cmd.GetUserNote()),
		detached:      detached,
		modelProvider: strings.TrimSpace(cmd.GetModelProvider()),
		modelID:       strings.TrimSpace(cmd.GetModelId()),
	})
}

func (a *SessionActor) handleQuickShellExitInLoop(ev contracts.QuickShellExitEvent) {
	if strings.TrimSpace(ev.TaskID) == "" {
		return
	}
	if ev.Summary != nil {
		a.trackObservedTaskLiveness(ev.Summary)
	}

	ctx, cancel := a.contextWithStop(defaultControlRPCTimeout)
	defer cancel()

	entry, existingMsg, blkIdx := a.findQuickShellEntry(ctx, ev.TaskID)
	if entry == nil || entry.block == nil {
		return
	}

	updatedBlock := applyExitEventToQuickShellBlock(entry.block, ev)
	alreadyHandled := updatedBlock.ContinuationState == corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_CONTINUED ||
		updatedBlock.ContinuationState == corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_QUEUED

	if alreadyHandled {
		entry.block = updatedBlock
		_, _ = a.persistQuickShellBlockInPlace(ctx, entry.messageID, existingMsg, blkIdx, updatedBlock, nil, nil, nil)
		return
	}

	if ev.StoppedByUser {
		// 用户主动强停绝不盲目触发 AI 自动续答，收敛为 CANCELLED（保留事后手动接续能力）。
		updatedBlock.ContinuationState = corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_CANCELLED
		entry.autoContinueAI = false
		entry.block = updatedBlock
		_, _ = a.persistQuickShellBlockInPlace(ctx, entry.messageID, existingMsg, blkIdx, updatedBlock, nil, nil, nil)
		return
	}

	shouldAutoContinue := updatedBlock.ContinuationState == corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_PENDING_EXIT || entry.autoContinueAI
	if !shouldAutoContinue {
		entry.block = updatedBlock
		_, _ = a.persistQuickShellBlockInPlace(ctx, entry.messageID, existingMsg, blkIdx, updatedBlock, nil, nil, nil)
		return
	}

	entry.block = updatedBlock
	autoCmdID := "qs_auto_" + ev.TaskID
	client := ClientIdentity{ID: entry.clientID, Kind: entry.clientKind}
	_, err := a.continueQuickShellBlock(ctx, quickShellContinueParams{
		cmdID:         autoCmdID,
		client:        client,
		summary:       ev.Summary,
		entry:         entry,
		existingMsg:   existingMsg,
		existingIdx:   blkIdx,
		userNote:      strings.TrimSpace(updatedBlock.GetUserNote()),
		detached:      false,
		modelProvider: entry.modelProvider,
		modelID:       entry.modelID,
	})
	if err != nil {
		// 续答启动失败时仍落盘终态统计并将状态收敛为 NONE，避免卡片永久卡在 RUNNING。
		slog.Warn("quick shell auto continuation failed; persisting terminal card state",
			"session_id", a.sessionID,
			"task_id", ev.TaskID,
			"error", err,
		)
		updatedBlock.ContinuationState = corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_NONE
		entry.block = updatedBlock
		_, _ = a.persistQuickShellBlockInPlace(ctx, entry.messageID, existingMsg, blkIdx, updatedBlock, nil, nil, nil)
	}
}

type quickShellContinueParams struct {
	cmdID         string
	client        ClientIdentity
	summary       *corev1.BackgroundTaskSummary
	entry         *quickShellTrackedEntry
	existingMsg   *contracts.StoredMessage
	existingIdx   int
	userNote      string
	detached      bool
	modelProvider string
	modelID       string
	deliveryIDs   []string
}

func (a *SessionActor) continueQuickShellBlock(
	ctx context.Context,
	p quickShellContinueParams,
) (*corev1.SendSessionCommandResponse, error) {
	taskID := p.summary.GetTaskId()

	// 1. 拉取完整 25%/75% 回喂摘录与紧凑卡片预览摘录。
	fullExcerpt, err := a.quickShellRunner.GetQuickShellExcerpt(
		ctx, a.sessionID, taskID,
		contracts.QuickShellDefaultExcerptMaxBytes,
		contracts.QuickShellDefaultExcerptMaxLines,
	)
	if err != nil {
		var ce *contracts.CodedError
		if errors.As(err, &ce) && ce.Reason == contracts.ReasonQuickShellTranscriptEvicted && p.entry != nil && p.entry.block != nil && p.entry.block.GetOutputPreview() != "" {
			fullExcerpt = &contracts.QuickShellExcerpt{
				TaskID:              taskID,
				Content:             p.entry.block.GetOutputPreview(),
				Truncated:           p.entry.block.GetOutputTruncated(),
				TotalLines:          p.entry.block.GetTotalLines(),
				TotalBytes:          p.entry.block.GetTotalBytes(),
				RawLogRolled:        p.entry.block.GetRawLogRolled(),
				BinaryOmitted:       p.entry.block.GetBinaryOmitted(),
				TranscriptAvailable: false,
			}
		} else {
			return nil, mapDomainError(err)
		}
	}
	previewExcerpt, pErr := a.quickShellRunner.GetQuickShellExcerpt(
		ctx, a.sessionID, taskID,
		contracts.QuickShellPreviewMaxBytes,
		contracts.QuickShellPreviewMaxLines,
	)
	if pErr != nil || previewExcerpt == nil {
		previewExcerpt = fullExcerpt
	}

	block := buildQuickShellBlockFromSummary(p.summary, previewExcerpt, p.entry)
	block.UserNote = p.userNote
	block.DetachedToBackground = p.detached

	// 2. 若当前已有 AI 回合在运行（且非本次排队出队调用），走 design/0054 持久队列顺延且队显仅存人类短摘要（P0-04）。
	isRunning := a.session.ActiveTurnID != "" || a.pendingWakeTurn != nil || a.delivery.hasActiveSteer()
	if isRunning && len(p.deliveryIDs) == 0 {
		block.ContinuationState = corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_QUEUED
		msgID, seq, updErr := a.upsertQuickShellCardWithoutTurn(ctx, p.entry, p.existingMsg, p.existingIdx, block, p.client, p.modelProvider, p.modelID)
		if updErr != nil {
			return nil, mapDomainError(updErr)
		}
		_ = msgID

		shortSummary := buildQuickShellQueueSummary(p.summary.GetCommand(), p.userNote)
		if a.delivery.store != nil {
			qCmdID := p.cmdID
			if strings.TrimSpace(qCmdID) == "" {
				qCmdID = "qs_q_" + uuid.NewString()
			}
			enqResp, enqErr := a.acceptDeliveryWithParams(ctx, qCmdID, p.client, deliveryAcceptParams{
				intent:             delivery.FollowUp,
				text:               shortSummary,
				targetTurnID:       a.session.ActiveTurnID,
				modelProvider:      p.modelProvider,
				modelID:            p.modelID,
				quickShellTaskID:   taskID,
				quickShellUserNote: p.userNote,
			})
			if enqErr != nil {
				return nil, enqErr
			}
			if p.cmdID != "" {
				a.idemp.Put(p.cmdID, cmdAckRecord{
					seq:            enqResp.GetSeq(),
					message:        taskID,
					deliveryID:     enqResp.GetDeliveryId(),
					disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_QUEUED,
					operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_PENDING,
					stateRevision:  a.delivery.queueRevision,
				})
			}
			return enqResp, nil
		}

		// 无持久化投递表时回退内存宿主队列（同样仅存人类短摘要）。
		memResp, memErr := a.enqueueTurn(ctx, queuedTurn{
			commandID:          p.cmdID,
			client:             p.client,
			text:               shortSummary,
			quickShellTaskID:   taskID,
			quickShellUserNote: p.userNote,
			modelProvider:      p.modelProvider,
			modelID:            p.modelID,
		})
		if memErr != nil {
			return nil, memErr
		}
		if memResp.Seq == 0 {
			memResp.Seq = seq
		}
		memResp.Disposition = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_QUEUED
		return memResp, nil
	}

	// 3. 会话空闲：原地绑定真实 turn_id（零重复用户气泡！）并向底层 Harness 提交单轮推理。
	deferWakeAfterCommit := false
	if a.harness == nil {
		if a.onEnsureHarness == nil {
			return nil, status.Error(codes.FailedPrecondition, "harness session is not initialized")
		}
		deferWakeAfterCommit = true
	}
	if a.harness != nil && isHarnessUnusable(a.harness) && a.onReopenHarness != nil {
		a.pauseDeliveries()
		if _, reopenErr := a.reopenHarnessInPlace(ctx, ""); reopenErr != nil {
			return nil, mapDomainError(reopenErr)
		}
	}

	modelProvider, modelID := normalizeSessionModelPair(a.session.HarnessKind, p.modelProvider, p.modelID)
	var startTurn func(context.Context, contracts.TurnInput) (contracts.TurnHandle, error)
	var requested *corev1.RequestedModel
	if a.harness != nil {
		startTurn = a.harness.StartTurn
		if preparer, ok := a.harness.(contracts.TurnPreparer); ok {
			if modelProvider == "" && modelID == "" {
				modelProvider, modelID = a.session.ModelProvider, a.session.ModelID
			}
			prepared, prepErr := preparer.PrepareTurn(ctx, modelProvider, modelID)
			if prepErr != nil {
				return nil, mapDomainError(prepErr)
			}
			modelProvider, modelID, startTurn = prepared.ModelProvider, prepared.ModelID, prepared.Start
			requested = &corev1.RequestedModel{ModelProvider: modelProvider, ModelId: modelID}
		} else {
			if modelProvider == "" {
				modelProvider = a.session.ModelProvider
			}
			if modelID == "" {
				modelID = a.session.ModelID
			}
			modelProvider, modelID = normalizeSessionModelPair(a.session.HarnessKind, modelProvider, modelID)
		}
	} else {
		if modelProvider == "" {
			modelProvider = a.session.ModelProvider
		}
		if modelID == "" {
			modelID = a.session.ModelID
		}
		modelProvider, modelID = normalizeSessionModelPair(a.session.HarnessKind, modelProvider, modelID)
		if a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO && (modelProvider != "" || modelID != "") {
			requested = &corev1.RequestedModel{ModelProvider: modelProvider, ModelId: modelID}
		}
	}

	nowMs := time.Now().UnixMilli()
	turnID := "turn_" + uuid.NewString()
	block.ContinuationState = corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_CONTINUED
	block.ContinuationTurnId = turnID

	var (
		hasPendingContextDeltas bool
		contextDeltaPrefix      string
	)
	if a.store != nil {
		if deltas, derr := a.store.ListPendingContextDeltas(ctx, a.sessionID); derr == nil && len(deltas) > 0 {
			if prefix := FormatContextDeltaPrefix(deltas); prefix != "" {
				hasPendingContextDeltas = true
				contextDeltaPrefix = prefix
			}
		}
	}

	topoUpdates := a.peekTopologyUpdates()
	isInitialTurnBeforeCommit := a.session.UndoCount == 0 && a.lastCommittedMsgSeq == 0 && strings.TrimSpace(a.session.ExternalSessionID) == ""
	var (
		skillNotice  string
		commitSkills func()
	)
	if !(deferWakeAfterCommit && isInitialTurnBeforeCommit) {
		skillNotice, commitSkills = a.prepareTurnSkillPreamble(ctx)
	}

	harnessPrompt := FormatQuickShellPromptForHarness(p.summary, fullExcerpt, p.userNote, p.detached)
	var (
		preambles    []string
		envPreambles []string
	)
	if len(topoUpdates) > 0 {
		var tb strings.Builder
		tb.WriteString("[Project Topology Update]\n")
		for _, upd := range topoUpdates {
			tb.WriteString("- ")
			tb.WriteString(upd)
			tb.WriteByte('\n')
		}
		topoStr := strings.TrimSpace(tb.String())
		preambles = append(preambles, topoStr)
		envPreambles = append(envPreambles, topoStr)
	}
	if contextDeltaPrefix != "" {
		preambles = append(preambles, contextDeltaPrefix)
		envPreambles = append(envPreambles, contextDeltaPrefix)
	}
	if skillNotice != "" {
		preambles = append(preambles, skillNotice)
	}
	a.resetComputerTurnState()
	envPreambleStr := strings.Join(envPreambles, "\n\n")
	if len(preambles) > 0 {
		harnessPrompt = strings.Join(preambles, "\n\n") + "\n\n" + harnessPrompt
	}

	var computerCred *contracts.ComputerTurnCredential
	if a.parentSessionID == "" && a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO && a.onIssueAutonomousComputerTurn != nil {
		if cred, ok := a.onIssueAutonomousComputerTurn(ctx, a.sessionID, turnID); ok && cred != nil {
			computerCred = cred
		}
	}

	prevWaitingForDecision := a.waitingForDecision
	prevWaitingDecisionTurnID := a.waitingDecisionTurnID

	turnInput := contracts.TurnInput{
		TurnID:             turnID,
		Prompt:             harnessPrompt,
		ModelProvider:      modelProvider,
		ModelID:            modelID,
		WaitingForDecision: prevWaitingForDecision,
		ComputerTurnAuth:   computerCred,
	}

	if len(p.deliveryIDs) > 0 && !a.deliveryScopeCurrent() {
		return nil, status.Error(codes.FailedPrecondition, "queued delivery context changed")
	}

	a.stagePendingRedoStackBeforeCommit(ctx)
	running := corev1.TurnStatus_TURN_STATUS_RUNNING
	zeroRedo := uint32(0)
	emptyRedoStack := "[]"
	statusUpdate := &contracts.SessionStatusUpdate{
		ActiveTurnID:  &turnID,
		TurnStatus:    &running,
		RedoCount:     &zeroRedo,
		RedoStackJSON: &emptyRedoStack,
		UpdatedUnixMs: nowMs,
	}

	var (
		seq       uint64
		msgID     string
		storedMsg *contracts.StoredMessage
	)
	if p.entry != nil && p.entry.messageID != "" {
		msgID = p.entry.messageID
		var existingBlocks []*corev1.ContentBlock
		if p.existingMsg != nil {
			existingBlocks = p.existingMsg.Blocks
		}
		updatedBlocks := replaceQuickShellBlockCopy(existingBlocks, p.existingIdx, block)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_QuickShellUpdated{
				QuickShellUpdated: &corev1.QuickShellUpdatedEvent{
					MessageId: msgID,
					Block:     proto.Clone(block).(*corev1.QuickShellContentBlock),
				},
			},
		}
		payloadBytes, _ := proto.Marshal(frame)
		storedEv := &contracts.StoredEvent{
			SessionID:       a.sessionID,
			TurnID:          turnID,
			EventType:       "quick_shell_updated",
			TimestampUnixMs: nowMs,
			Frame:           frame,
			PayloadBytes:    payloadBytes,
		}
		if a.store != nil {
			var commitErr error
			if len(p.deliveryIDs) > 0 {
				if updater, ok := a.store.(quickShellDeliveryUpdater); ok {
					seq, commitErr = updater.UpdateMessageAndStartDeliveriesTx(ctx, a.sessionID, msgID, updatedBlocks, turnID, p.deliveryIDs, storedEv, statusUpdate)
				} else {
					seq, commitErr = a.store.UpdateMessageAndAppendEventTx(ctx, a.sessionID, msgID, updatedBlocks, &turnID, storedEv, statusUpdate)
				}
			} else {
				seq, commitErr = a.store.UpdateMessageAndAppendEventTx(ctx, a.sessionID, msgID, updatedBlocks, &turnID, storedEv, statusUpdate)
			}
			if commitErr != nil {
				return nil, mapDomainError(commitErr)
			}
		} else {
			seq = a.session.LatestSeq + 1
		}
		frame.Seq = seq
		a.session.LatestSeq = seq
		a.recordAndFanout(frame)
		p.entry.block = block
		storedMsg = &contracts.StoredMessage{
			MessageID:      msgID,
			SessionID:      a.sessionID,
			TurnID:         turnID,
			Role:           corev1.MessageRole_MESSAGE_ROLE_USER,
			RequestedModel: requested,
			Blocks:         updatedBlocks,
			Seq:            seq,
			CreatedUnixMs:  nowMs,
		}
	} else {
		// 来自代码块一键运行且此前尚未创建会话消息：落盘仅含 QuickShellContentBlock 的单条用户消息（零重复 Text 气泡）。
		msgID = "msg_" + uuid.NewString()
		blocks := []*corev1.ContentBlock{{Block: &corev1.ContentBlock_QuickShell{QuickShell: block}}}
		storedMsg = &contracts.StoredMessage{
			MessageID:      msgID,
			SessionID:      a.sessionID,
			TurnID:         turnID,
			Role:           corev1.MessageRole_MESSAGE_ROLE_USER,
			RequestedModel: requested,
			Blocks:         blocks,
			CreatedUnixMs:  nowMs,
		}
		if a.activeSegmentID > 0 {
			storedMsg.SegmentID = a.activeSegmentID
			storedMsg.SegmentProviderID = contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
			storedMsg.SegmentHarnessKind = a.session.HarnessKind
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_QuickShellUpdated{
				QuickShellUpdated: &corev1.QuickShellUpdatedEvent{
					MessageId: msgID,
					Block:     proto.Clone(block).(*corev1.QuickShellContentBlock),
				},
			},
		}
		if a.store != nil && len(p.deliveryIDs) > 0 {
			payloadBytes, _ := proto.Marshal(frame)
			var commitErr error
			seq, commitErr = a.store.CommitTurnTx(ctx, contracts.CommitTurnParams{
				DeliveryIDs: p.deliveryIDs,
				SessionID:   a.sessionID,
				TurnID:      turnID,
				ClientCmdID: p.cmdID,
				ClientID:    p.client.ID,
				Message:     storedMsg,
				Event: &contracts.StoredEvent{
					SessionID:       a.sessionID,
					TurnID:          turnID,
					EventType:       "quick_shell_updated",
					TimestampUnixMs: nowMs,
					Frame:           frame,
					PayloadBytes:    payloadBytes,
				},
				TimestampUnixMs: nowMs,
			})
			if commitErr != nil {
				return nil, mapDomainError(commitErr)
			}
			frame.Seq = seq
			a.session.LatestSeq = seq
			a.recordAndFanout(frame)
		} else {
			var persistErr error
			seq, persistErr = a.persistAndFanout(ctx, "quick_shell_updated", frame, storedMsg, statusUpdate)
			if persistErr != nil {
				return nil, mapDomainError(persistErr)
			}
		}
		storedMsg.Seq = seq
		if a.quickShellMeta == nil {
			a.quickShellMeta = make(map[string]*quickShellTrackedEntry)
		}
		a.quickShellMeta[taskID] = &quickShellTrackedEntry{
			messageID:     msgID,
			clientID:      p.client.ID,
			clientKind:    p.client.Kind,
			modelProvider: modelProvider,
			modelID:       modelID,
			block:         block,
		}
	}

	if a.store != nil && a.activeSegmentID > 0 {
		if cs, ok := a.store.(contracts.ContinuationStore); ok && cs != nil {
			if segErr := cs.RecordTurnSegment(ctx, contracts.TurnSegmentRecord{
				SessionID:     a.sessionID,
				TurnID:        turnID,
				SegmentID:     a.activeSegmentID,
				ProviderID:    contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind),
				AccountID:     contracts.NormalizeAccountID(a.session.AccountID),
				HarnessKind:   a.session.HarnessKind,
				ModelProvider: modelProvider,
				ModelID:       modelID,
				CreatedUnixMs: nowMs,
			}); segErr != nil {
				return nil, mapDomainError(segErr)
			}
		}
	}

	if len(p.deliveryIDs) > 0 && len(a.delivery.pending) >= len(p.deliveryIDs) {
		a.delivery.pending = a.delivery.pending[len(p.deliveryIDs):]
	}

	currentTitle := a.Title()
	isInitialTurn := a.session.TurnStatus == corev1.TurnStatus_TURN_STATUS_UNSPECIFIED && a.session.UndoCount == 0
	titleIsPreview := !a.IsUserRenamed() && (a.session.TitleIsPreview || isDefaultPlaceholderTitle(currentTitle))

	a.prepareRollbackBeforeTurn(ctx, turnID, seq)
	a.session.ActiveTurnID = turnID
	a.setActiveTurnID(turnID)
	a.session.TurnStatus = corev1.TurnStatus_TURN_STATUS_RUNNING
	a.session.UpdatedUnixMs = nowMs
	a.acc.reset(turnID)
	a.turnUsageEmitted = false
	a.activeToolCalls = make(map[string]struct{})
	a.beginEditDiffTurnTracking(ctx, nowMs)
	a.toolStartSeq = 0
	a.mainToolStartOrder = nil
	a.waitingDecisionToolStartSeq = 0
	a.boundApprovalToolCallIDs = make(map[string]string)
	a.harnessApprovalIDs = make(map[string]struct{})
	a.resetTurnForegroundTracking(nowMs, true)
	a.activeTurnAskQuestionToolIDs = make(map[string]struct{})
	a.activeTurnPrevWaitingForDecision = prevWaitingForDecision
	a.activeTurnPrevWaitingDecisionTurnID = prevWaitingDecisionTurnID
	a.waitingForDecision = false
	a.waitingDecisionTurnID = ""
	a.promptSuggestion = ""
	a.promptSuggestionTurnID = ""
	a.consumeTopologyUpdates(len(topoUpdates))
	a.recordUserTurnInContextTracker(storedMsg, envPreambleStr, skillNotice)
	a.buildRuntimeStateLocked()

	if p.cmdID != "" {
		a.idemp.Put(p.cmdID, cmdAckRecord{
			seq:            seq,
			turnID:         turnID,
			message:        "quick shell continuation accepted",
			disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
			operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING,
			stateRevision:  a.delivery.queueRevision,
		})
	}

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
	if !a.firstUserPromptFired && a.parentSessionID == "" {
		firstPrompt := strings.TrimSpace(contracts.RecapText(storedMsg))
		if firstPrompt != "" {
			a.firstUserPromptFired = true
			if a.onFirstUserPrompt != nil {
				reqLocale, _ := cachedOrHeaderLocale(ctx)
				if reqLocale == "" {
					reqLocale = a.lastRecordedClientLocale()
				}
				a.onFirstUserPrompt(a.sessionID, currentTitle, firstPrompt, titleIsPreview || isInitialTurn, reqLocale)
			}
		}
	}

	a.delivery.boundary.segment = ""
	a.delivery.boundary.stopping = ""
	a.delivery.boundary.provider, a.delivery.boundary.model = modelProvider, modelID

	if deferWakeAfterCommit {
		pending := &pendingWakeTurn{
			turnID:                  turnID,
			cmdID:                   p.cmdID,
			seq:                     seq,
			turnInput:               turnInput,
			modelProvider:           modelProvider,
			modelID:                 modelID,
			hasPendingContextDeltas: hasPendingContextDeltas,
			commitSkills:            commitSkills,
			prevWaitingForDecision:  prevWaitingForDecision,
			deliveryIDs:             append([]string(nil), p.deliveryIDs...),
		}
		a.pendingWakeTurn = pending
		a.publishRuntimeStateChanged()
		a.startAsyncWakeForPendingTurn(pending)
		return &corev1.SendSessionCommandResponse{
			Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:            seq,
			TurnId:         turnID,
			Message:        "quick shell continuation accepted",
			Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
			OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING,
			StateRevision:  a.delivery.queueRevision,
			ClientCmdId:    p.cmdID,
		}, nil
	}

	startCtx, startCancel := withBoundedTimeout(ctx, defaultControlRPCTimeout)
	handle, startErr := startTurn(startCtx, turnInput)
	startCancel()
	if startErr != nil {
		if p.cmdID != "" {
			a.idemp.Put(p.cmdID, cmdAckRecord{
				seq:            seq,
				turnID:         turnID,
				message:        startErr.Error(),
				disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
				operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_FAILED,
				stateRevision:  a.delivery.queueRevision,
			})
		}
		a.handleHarnessEvent(contracts.CanonicalEvent{
			Kind:                       contracts.CanonicalEventTurnSettled,
			TurnID:                     turnID,
			TurnStatus:                 corev1.TurnStatus_TURN_STATUS_FAILED,
			ErrorMessage:               startErr.Error(),
			PreserveWaitingForDecision: prevWaitingForDecision,
			TimestampUnixMs:            time.Now().UnixMilli(),
		})
		return nil, mapDomainError(startErr)
	}
	if hasPendingContextDeltas && a.store != nil {
		_ = a.store.ConsumeContextDeltas(ctx, a.sessionID, turnID)
	}
	if commitSkills != nil {
		commitSkills()
	}
	if handle.ExternalSessionID != "" {
		a.session.ExternalSessionID = handle.ExternalSessionID
	}

	return &corev1.SendSessionCommandResponse{
		Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:            seq,
		TurnId:         turnID,
		Message:        "quick shell continuation accepted",
		Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
		OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING,
		StateRevision:  a.delivery.queueRevision,
		ClientCmdId:    p.cmdID,
	}, nil
}

func (a *SessionActor) dispatchQueuedQuickShellContinuation(ctx context.Context, item contracts.DeliveryRecord) (*corev1.SendSessionCommandResponse, error) {
	if a.quickShellRunner == nil {
		return nil, status.Error(codes.Unimplemented, "quick shell runner is unavailable")
	}
	taskID := strings.TrimSpace(item.QuickShellTaskID)
	summary, err := a.quickShellRunner.GetQuickShellSummary(ctx, taskID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	entry, existingMsg, blkIdx := a.findQuickShellEntry(ctx, taskID)
	detached := background.IsTaskStatusActive(summary.GetStatus())
	if entry != nil && entry.block != nil && entry.block.GetDetachedToBackground() {
		detached = true
	}
	return a.continueQuickShellBlock(ctx, quickShellContinueParams{
		cmdID:         "queued_" + uuid.NewString(),
		client:        ClientIdentity{ID: item.ClientID, Kind: item.ClientKind},
		summary:       summary,
		entry:         entry,
		existingMsg:   existingMsg,
		existingIdx:   blkIdx,
		userNote:      strings.TrimSpace(item.QuickShellUserNote),
		detached:      detached,
		modelProvider: strings.TrimSpace(item.ModelProvider),
		modelID:       strings.TrimSpace(item.ModelID),
		deliveryIDs:   []string{item.ClientCmdID},
	})
}

// expandQuickShellReferencesForHarness 仅在发送给底层 Harness 的 Prompt 侧展开 {{ref:shell:<task_id>|<label>}} 引用芯片：
// 严格去重、最多展开 4 项、合计上限 32 KiB、强校验同会话归属（越权或不存在则静默保留字面不报错），
// 绝不修改持久化 StoredMessage 或 UserTurnCommittedEvent（design/0104 §4.2）。
func (a *SessionActor) expandQuickShellReferencesForHarness(ctx context.Context, prompt string) string {
	if a == nil || a.quickShellRunner == nil || !strings.Contains(prompt, "{{ref:shell:") {
		return ""
	}
	matches := reQuickShellRef.FindAllStringSubmatch(prompt, -1)
	if len(matches) == 0 {
		return ""
	}

	seen := make(map[string]struct{}, contracts.QuickShellMaxReferencesPerTurn)
	var (
		sections  []string
		usedBytes int
	)
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		taskID := strings.TrimSpace(m[1])
		if taskID == "" {
			continue
		}
		if _, dup := seen[taskID]; dup {
			continue
		}
		if len(seen) >= contracts.QuickShellMaxReferencesPerTurn {
			break
		}
		remaining := contracts.QuickShellMaxReferenceExpandTotalLen - usedBytes
		if remaining < 256 {
			break
		}

		summary, err := a.quickShellRunner.GetQuickShellSummary(ctx, taskID)
		if err != nil || summary == nil || strings.TrimSpace(summary.GetSessionId()) != a.sessionID {
			continue
		}
		seen[taskID] = struct{}{}

		budget := min(remaining-128, contracts.QuickShellDefaultExcerptMaxBytes)
		if budget < 256 {
			budget = min(remaining, 256)
		}
		excerpt, exErr := a.quickShellRunner.GetQuickShellExcerpt(ctx, a.sessionID, taskID, budget, contracts.QuickShellDefaultExcerptMaxLines)
		if exErr != nil || excerpt == nil {
			continue
		}
		sec := FormatQuickShellPromptForHarness(summary, excerpt, "", background.IsTaskStatusActive(summary.GetStatus()))
		if usedBytes+len(sec) > contracts.QuickShellMaxReferenceExpandTotalLen {
			avail := contracts.QuickShellMaxReferenceExpandTotalLen - usedBytes
			if avail < 64 {
				break
			}
			sec = truncateUTF8String(sec, avail)
		}
		sections = append(sections, sec)
		usedBytes += len(sec)
	}
	if len(sections) == 0 {
		return ""
	}
	return "[Referenced Quick Shell Outputs]\n\n" + strings.Join(sections, "\n\n")
}

func (a *SessionActor) findQuickShellEntry(ctx context.Context, taskID string) (*quickShellTrackedEntry, *contracts.StoredMessage, int) {
	var entry *quickShellTrackedEntry
	if a.quickShellMeta != nil {
		entry = a.quickShellMeta[taskID]
	}
	if a.store != nil {
		if msg, idx, blk := findQuickShellMessageInStore(ctx, a.store, a.sessionID, taskID); msg != nil && blk != nil {
			if entry == nil {
				entry = &quickShellTrackedEntry{
					messageID: msg.MessageID,
					block:     blk,
				}
				if a.quickShellMeta == nil {
					a.quickShellMeta = make(map[string]*quickShellTrackedEntry)
				}
				a.quickShellMeta[taskID] = entry
			} else {
				entry.messageID = msg.MessageID
				if entry.block == nil {
					entry.block = blk
				}
			}
			return entry, msg, idx
		}
	}
	if entry != nil {
		return entry, nil, 0
	}
	return nil, nil, 0
}

func (a *SessionActor) persistQuickShellBlockInPlace(
	ctx context.Context,
	messageID string,
	existingMsg *contracts.StoredMessage,
	blkIdx int,
	updatedBlock *corev1.QuickShellContentBlock,
	bindTurnID *string,
	statusUpdate *contracts.SessionStatusUpdate,
	extraDeliveryIDs []string,
) (uint64, error) {
	nowMs := time.Now().UnixMilli()
	var existingBlocks []*corev1.ContentBlock
	turnID := ""
	if existingMsg != nil {
		existingBlocks = existingMsg.Blocks
		turnID = existingMsg.TurnID
	}
	if bindTurnID != nil {
		turnID = *bindTurnID
	}
	updatedBlocks := replaceQuickShellBlockCopy(existingBlocks, blkIdx, updatedBlock)
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_QuickShellUpdated{
			QuickShellUpdated: &corev1.QuickShellUpdatedEvent{
				MessageId: messageID,
				Block:     proto.Clone(updatedBlock).(*corev1.QuickShellContentBlock),
			},
		},
	}
	if statusUpdate == nil {
		statusUpdate = &contracts.SessionStatusUpdate{UpdatedUnixMs: nowMs}
	}
	var seq uint64
	if a.store != nil {
		payloadBytes, _ := proto.Marshal(frame)
		storedEv := &contracts.StoredEvent{
			SessionID:       a.sessionID,
			TurnID:          turnID,
			EventType:       "quick_shell_updated",
			TimestampUnixMs: nowMs,
			Frame:           frame,
			PayloadBytes:    payloadBytes,
		}
		var err error
		if len(extraDeliveryIDs) > 0 && bindTurnID != nil {
			if updater, ok := a.store.(quickShellDeliveryUpdater); ok {
				seq, err = updater.UpdateMessageAndStartDeliveriesTx(ctx, a.sessionID, messageID, updatedBlocks, *bindTurnID, extraDeliveryIDs, storedEv, statusUpdate)
			} else {
				seq, err = a.store.UpdateMessageAndAppendEventTx(ctx, a.sessionID, messageID, updatedBlocks, bindTurnID, storedEv, statusUpdate)
			}
		} else {
			seq, err = a.store.UpdateMessageAndAppendEventTx(ctx, a.sessionID, messageID, updatedBlocks, bindTurnID, storedEv, statusUpdate)
		}
		if err != nil {
			return 0, err
		}
	} else {
		seq = a.session.LatestSeq + 1
	}
	frame.Seq = seq
	a.session.LatestSeq = seq
	a.session.UpdatedUnixMs = nowMs
	a.recordAndFanout(frame)
	return seq, nil
}

func (a *SessionActor) upsertQuickShellCardWithoutTurn(
	ctx context.Context,
	entry *quickShellTrackedEntry,
	existingMsg *contracts.StoredMessage,
	blkIdx int,
	block *corev1.QuickShellContentBlock,
	client ClientIdentity,
	modelProvider, modelID string,
) (string, uint64, error) {
	if entry != nil && entry.messageID != "" {
		entry.block = block
		seq, err := a.persistQuickShellBlockInPlace(ctx, entry.messageID, existingMsg, blkIdx, block, nil, nil, nil)
		return entry.messageID, seq, err
	}
	nowMs := time.Now().UnixMilli()
	msgID := "msg_" + uuid.NewString()
	qsMsg := &contracts.StoredMessage{
		MessageID:     msgID,
		SessionID:     a.sessionID,
		TurnID:        "",
		Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks:        []*corev1.ContentBlock{{Block: &corev1.ContentBlock_QuickShell{QuickShell: block}}},
		CreatedUnixMs: nowMs,
	}
	if a.activeSegmentID > 0 {
		qsMsg.SegmentID = a.activeSegmentID
		qsMsg.SegmentProviderID = contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
		qsMsg.SegmentHarnessKind = a.session.HarnessKind
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          "",
		Event: &corev1.SessionServerFrame_QuickShellUpdated{
			QuickShellUpdated: &corev1.QuickShellUpdatedEvent{
				MessageId: msgID,
				Block:     proto.Clone(block).(*corev1.QuickShellContentBlock),
			},
		},
	}
	seq, err := a.persistAndFanout(ctx, "quick_shell_updated", frame, qsMsg, &contracts.SessionStatusUpdate{UpdatedUnixMs: nowMs})
	if err != nil {
		return "", 0, err
	}
	if a.quickShellMeta == nil {
		a.quickShellMeta = make(map[string]*quickShellTrackedEntry)
	}
	a.quickShellMeta[block.GetTaskId()] = &quickShellTrackedEntry{
		messageID:     msgID,
		clientID:      client.ID,
		clientKind:    client.Kind,
		modelProvider: modelProvider,
		modelID:       modelID,
		block:         block,
	}
	return msgID, seq, nil
}

func findQuickShellMessageInStore(ctx context.Context, store contracts.Store, sessionID, taskID string) (*contracts.StoredMessage, int, *corev1.QuickShellContentBlock) {
	if store == nil || strings.TrimSpace(sessionID) == "" || strings.TrimSpace(taskID) == "" {
		return nil, -1, nil
	}
	page, err := store.ListSessionMessages(ctx, sessionID, 0, 100)
	if err != nil || page == nil {
		return nil, -1, nil
	}
	for i := len(page.Messages) - 1; i >= 0; i-- {
		msg := page.Messages[i]
		if msg == nil {
			continue
		}
		for idx, blk := range msg.Blocks {
			if qs := blk.GetQuickShell(); qs != nil && strings.TrimSpace(qs.GetTaskId()) == taskID {
				return msg, idx, proto.Clone(qs).(*corev1.QuickShellContentBlock)
			}
		}
	}
	return nil, -1, nil
}

func applyExitEventToQuickShellBlock(base *corev1.QuickShellContentBlock, ev contracts.QuickShellExitEvent) *corev1.QuickShellContentBlock {
	next := proto.Clone(base).(*corev1.QuickShellContentBlock)
	if ev.Summary != nil {
		next.Status = ev.Summary.GetStatus()
		next.ExitCode = ev.Summary.GetExitCode()
		next.HasExitCode = ev.Summary.GetHasExitCode()
		if url := strings.TrimSpace(ev.Summary.GetDetectedLocalUrl()); url != "" {
			next.DetectedLocalUrl = url
		}
		if wd := strings.TrimSpace(ev.Summary.GetWorkingDir()); wd != "" && next.WorkingDir == "" {
			next.WorkingDir = wd
		}
	}
	next.DurationMs = int64(ev.DurationMs)
	next.OutputPreview = ev.Excerpt.Content
	next.OutputTruncated = ev.Excerpt.Truncated
	next.TotalLines = ev.Excerpt.TotalLines
	next.TotalBytes = ev.Excerpt.TotalBytes
	next.RawLogRolled = ev.Excerpt.RawLogRolled
	next.BinaryOmitted = ev.Excerpt.BinaryOmitted
	next.TranscriptAvailable = ev.Excerpt.TranscriptAvailable
	return next
}

func buildQuickShellBlockFromSummary(
	summary *corev1.BackgroundTaskSummary,
	preview *contracts.QuickShellExcerpt,
	entry *quickShellTrackedEntry,
) *corev1.QuickShellContentBlock {
	var blk *corev1.QuickShellContentBlock
	if entry != nil && entry.block != nil {
		blk = proto.Clone(entry.block).(*corev1.QuickShellContentBlock)
	} else {
		blk = &corev1.QuickShellContentBlock{}
	}
	if summary != nil {
		blk.TaskId = summary.GetTaskId()
		if blk.Command == "" {
			blk.Command = summary.GetCommand()
		}
		if blk.WorkingDir == "" {
			blk.WorkingDir = summary.GetWorkingDir()
		}
		if blk.Source == corev1.QuickShellSource_QUICK_SHELL_SOURCE_UNSPECIFIED {
			blk.Source = summary.GetQuickShellSource()
		}
		blk.Status = summary.GetStatus()
		blk.ExitCode = summary.GetExitCode()
		blk.HasExitCode = summary.GetHasExitCode()
		if summary.GetFinishedUnixMs() > summary.GetCreatedUnixMs() {
			blk.DurationMs = summary.GetFinishedUnixMs() - summary.GetCreatedUnixMs()
		}
		if url := strings.TrimSpace(summary.GetDetectedLocalUrl()); url != "" {
			blk.DetectedLocalUrl = url
		}
	}
	if preview != nil {
		blk.OutputPreview = preview.Content
		blk.OutputTruncated = preview.Truncated
		blk.TotalLines = preview.TotalLines
		blk.TotalBytes = preview.TotalBytes
		blk.RawLogRolled = preview.RawLogRolled
		blk.BinaryOmitted = preview.BinaryOmitted
		blk.TranscriptAvailable = preview.TranscriptAvailable
	}
	return blk
}

func replaceQuickShellBlockCopy(existing []*corev1.ContentBlock, idx int, next *corev1.QuickShellContentBlock) []*corev1.ContentBlock {
	clonedBlock := &corev1.ContentBlock{
		Block: &corev1.ContentBlock_QuickShell{
			QuickShell: proto.Clone(next).(*corev1.QuickShellContentBlock),
		},
	}
	if len(existing) == 0 || idx < 0 || idx >= len(existing) {
		return []*corev1.ContentBlock{clonedBlock}
	}
	out := make([]*corev1.ContentBlock, len(existing))
	for i, b := range existing {
		if i == idx {
			out[i] = clonedBlock
		} else if b != nil {
			out[i] = proto.Clone(b).(*corev1.ContentBlock)
		}
	}
	return out
}

func buildQuickShellQueueSummary(command, userNote string) string {
	if note := strings.TrimSpace(userNote); note != "" {
		rs := []rune(note)
		if len(rs) > 120 {
			return string(rs[:117]) + "..."
		}
		return note
	}
	cmd := strings.TrimSpace(command)
	if idx := strings.IndexAny(cmd, "\r\n"); idx >= 0 {
		cmd = strings.TrimSpace(cmd[:idx])
	}
	rs := []rune(cmd)
	if len(rs) > 116 {
		cmd = string(rs[:113]) + "..."
	}
	return "$ " + cmd
}

func truncateUTF8String(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && (s[cut]&0xC0) == 0x80 {
		cut--
	}
	return s[:cut]
}
