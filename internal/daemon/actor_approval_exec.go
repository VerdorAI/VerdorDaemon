package daemon

import (
	"context"
	"log/slog"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有审批副作用异步执行器与双权威状态收敛（BUG 0107）
// ==============================

const (
	approvalExecTimeout       = 60 * time.Second // 单次审批副作用（插件/子会话/挂载/Harness 回调）硬超时预算
	approvalExecMaxTracked    = 256              // 单会话内存保留的最近审批执行记录上限
	approvalExecQueueCapacity = 64               // 单会话审批副作用任务队列容量
)

type approvalExecTask struct {
	approvalID                    string
	operationID                   string
	cmdID                         string
	turnID                        string
	toolCallID                    string
	toolName                      string
	targetSessionID               string
	clientID                      string
	decision                      contracts.ApprovalDecision
	resolvedRec                   *contracts.ApprovalRecord
	harness                       contracts.HarnessSession
	waitBeforeHarnessResolve      <-chan struct{} // 若存在审批期暂存的同轮插入，先等 SteerTurn 入队再放行审批（BUG 0147）
	onResolveChildApproval        func(ctx context.Context, targetSessionID string, rec *contracts.ApprovalRecord, approvalID string, decision contracts.ApprovalDecision, clientID string)
	onResolveMountApproval        func(ctx context.Context, approvalID string, decision contracts.ApprovalDecision) (bool, error)
	onResolveChildHarnessApproval func(ctx context.Context, targetSessionID, approvalID string, decision contracts.ApprovalDecision) error
}

type approvalExecUpdate struct {
	approvalID       string
	operationID      string
	cmdID            string
	turnID           string
	targetSessionID  string
	state            corev1.ApprovalExecutionState
	failureReason    string
	handledByBuiltin bool
}

func cloneApprovalExecution(src *corev1.ApprovalExecution) *corev1.ApprovalExecution {
	if src == nil {
		return nil
	}
	cloned, _ := proto.Clone(src).(*corev1.ApprovalExecution)
	return cloned
}

// SnapshotApprovalExecutions 返回当前会话内存维护的审批副作用执行状态快照（线程安全，免阻塞 Actor 循环）。
func (a *SessionActor) SnapshotApprovalExecutions() []*corev1.ApprovalExecution {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	if len(a.approvalExecsMirror) == 0 {
		return nil
	}
	out := make([]*corev1.ApprovalExecution, 0, len(a.approvalExecsMirror))
	for _, item := range a.approvalExecsMirror {
		if item != nil {
			out = append(out, cloneApprovalExecution(item))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].GetUpdatedUnixMs() != out[j].GetUpdatedUnixMs() {
			return out[i].GetUpdatedUnixMs() < out[j].GetUpdatedUnixMs()
		}
		return out[i].GetApprovalId() < out[j].GetApprovalId()
	})
	return out
}

func (a *SessionActor) syncApprovalExecutionsMirrorLocked() {
	cp := make([]*corev1.ApprovalExecution, 0, len(a.approvalExecutions))
	for _, item := range a.approvalExecutions {
		if item != nil {
			cp = append(cp, cloneApprovalExecution(item))
		}
	}
	a.metaMu.Lock()
	a.approvalExecsMirror = cp
	a.metaMu.Unlock()
}

func (a *SessionActor) recordApprovalExecution(exec *corev1.ApprovalExecution) {
	if exec == nil || exec.GetApprovalId() == "" {
		return
	}
	if a.approvalExecutions == nil {
		a.approvalExecutions = make(map[string]*corev1.ApprovalExecution)
	}
	if len(a.approvalExecutions) >= approvalExecMaxTracked {
		// 淘汰最旧的一条已终态记录，避免长寿会话无限增长。
		var oldestKey string
		var oldestTs int64
		for k, v := range a.approvalExecutions {
			st := v.GetState()
			if st == corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_PENDING ||
				st == corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_RUNNING {
				continue
			}
			if oldestKey == "" || v.GetUpdatedUnixMs() < oldestTs {
				oldestKey = k
				oldestTs = v.GetUpdatedUnixMs()
			}
		}
		if oldestKey != "" {
			delete(a.approvalExecutions, oldestKey)
		}
	}
	a.approvalExecutions[exec.GetApprovalId()] = cloneApprovalExecution(exec)
	a.syncApprovalExecutionsMirrorLocked()
}

func (a *SessionActor) startApprovalExecWorker() {
	a.approvalExecWorkerOnce.Do(func() {
		go a.runApprovalExecWorker()
	})
}

func (a *SessionActor) runApprovalExecWorker() {
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	go func() {
		<-a.stopCh
		workerCancel()
	}()

	for {
		select {
		case <-a.stopCh:
			return
		case task := <-a.approvalExecTaskCh:
			a.executeApprovalSideEffect(workerCtx, task)
		}
	}
}

func (a *SessionActor) postApprovalExecUpdate(upd approvalExecUpdate) {
	select {
	case a.approvalExecUpdateCh <- upd:
	case <-a.stopCh:
	}
}

func (a *SessionActor) executeApprovalSideEffect(workerCtx context.Context, task approvalExecTask) {
	a.postApprovalExecUpdate(approvalExecUpdate{
		approvalID:      task.approvalID,
		operationID:     task.operationID,
		cmdID:           task.cmdID,
		turnID:          task.turnID,
		targetSessionID: task.targetSessionID,
		state:           corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_RUNNING,
	})

	execCtx, cancel := context.WithTimeout(workerCtx, approvalExecTimeout)
	defer cancel()

	var (
		handledByBuiltin bool
		execErr          error
	)

	func() {
		defer func() {
			if r := recover(); r != nil {
				slog.Error("panic recovered in approval execution worker",
					"session_id", a.sessionID,
					"approval_id", task.approvalID,
					"operation_id", task.operationID,
					"panic", r,
					"stack", string(debug.Stack()),
				)
				execErr = context.Canceled
			}
		}()

		if task.targetSessionID != a.sessionID && task.onResolveChildApproval != nil {
			task.onResolveChildApproval(execCtx, task.targetSessionID, task.resolvedRec, task.approvalID, task.decision, task.clientID)
		}

		if task.onResolveMountApproval != nil {
			var builtinErr error
			handledByBuiltin, builtinErr = task.onResolveMountApproval(execCtx, task.approvalID, task.decision)
			if builtinErr != nil {
				execErr = builtinErr
				return
			}
		}

		if !handledByBuiltin {
			if task.targetSessionID != a.sessionID {
				if task.onResolveChildHarnessApproval != nil {
					if err := task.onResolveChildHarnessApproval(execCtx, task.targetSessionID, task.approvalID, task.decision); err != nil {
						execErr = err
						return
					}
				}
			} else if task.harness != nil {
				// BUG 0147: 若用户在审批未决期间提交了同轮插入，先等 SteerTurn 完成驱动入队再回写审批结果，
				// 确保工具放行或拒绝后不会与下一小轮模型请求竞争漏过边界，同时审批期间从未提前触发引擎。
				if task.waitBeforeHarnessResolve != nil {
					select {
					case <-task.waitBeforeHarnessResolve:
					case <-execCtx.Done():
					}
				}
				if err := task.harness.ResolveApproval(execCtx, task.approvalID, task.decision); err != nil {
					execErr = err
					return
				}
			}
		}
	}()

	if execErr != nil {
		a.postApprovalExecUpdate(approvalExecUpdate{
			approvalID:       task.approvalID,
			operationID:      task.operationID,
			cmdID:            task.cmdID,
			turnID:           task.turnID,
			targetSessionID:  task.targetSessionID,
			state:            corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_FAILED,
			failureReason:    strings.TrimSpace(execErr.Error()),
			handledByBuiltin: handledByBuiltin,
		})
		return
	}

	a.postApprovalExecUpdate(approvalExecUpdate{
		approvalID:       task.approvalID,
		operationID:      task.operationID,
		cmdID:            task.cmdID,
		turnID:           task.turnID,
		targetSessionID:  task.targetSessionID,
		state:            corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_SUCCEEDED,
		handledByBuiltin: handledByBuiltin,
	})
}

func (a *SessionActor) handleApprovalExecUpdate(upd approvalExecUpdate) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	nowMs := time.Now().UnixMilli()
	cur := a.approvalExecutions[upd.approvalID]
	if cur == nil {
		cur = &corev1.ApprovalExecution{
			ApprovalId:  upd.approvalID,
			OperationId: upd.operationID,
		}
	} else {
		cur = cloneApprovalExecution(cur)
	}
	cur.State = upd.state
	cur.FailureReason = upd.failureReason
	cur.Revision++
	cur.UpdatedUnixMs = nowMs
	a.recordApprovalExecution(cur)

	// 同步更新幂等表中的执行态，使 GetSessionCommandResult 随时可查询最新权威执行状态。
	if upd.cmdID != "" {
		if rec, ok := a.idemp.Get(upd.cmdID); ok {
			switch upd.state {
			case corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_RUNNING:
				rec.operationState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING
			case corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_SUCCEEDED:
				rec.operationState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED
			case corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_FAILED:
				rec.operationState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_FAILED
				rec.message = upd.failureReason
			}
			rec.stateRevision = cur.GetRevision()
			rec.approvalExecution = cloneApprovalExecution(cur)
			a.idemp.Put(upd.cmdID, rec)
		}
	}

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          upd.turnID,
		Event: &corev1.SessionServerFrame_ApprovalExecutionChanged{
			ApprovalExecutionChanged: &corev1.ApprovalExecutionChangedEvent{
				Execution: cloneApprovalExecution(cur),
			},
		},
	}
	_, _ = a.persistAndFanout(ctx, "approval_execution_changed", frame, nil, nil)

	isTerminal := upd.state == corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_SUCCEEDED ||
		upd.state == corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_FAILED
	if isTerminal {
		if !upd.handledByBuiltin {
			delete(a.harnessApprovalIDs, upd.approvalID)
			if upd.targetSessionID == a.sessionID {
				a.reboundWaitingApprovalToRunningIfClear(ctx)
			}
		}
		// BUG 0097 / BUG 0107: 审批副作用终态结算后唤醒被 gate 暂挂的边界插队或待发队列。
		a.resumeDeliveriesAfterGateClear(ctx)
	}
}
