package background

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/charmbracelet/x/xpty"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 流式订阅、强只读控制门禁与历史日志 RPC 方法
// ==============================

// WatchBackground 重放任务自 after_offset 之后缓存在环形缓冲区中的输出，
// 并以当前 RPC 处理协程作为唯一写者持续推送实时输出、时间线事件、视口变更、终态通知和保活心跳。
//
// 历史终态兜底（design/0081 §4）：当内存中不存在该任务但 SQLite 存在历史记录时，
// 从滚存日志库分片回放尾部或 after_offset 之后的字节，补发真实 TaskStateChangedEvent 后优雅关流，
// 避免客户端因 NOT_FOUND 误判为 FAILED (-1) 或进入无限重连。
func (m *BackgroundManager) WatchBackground(req *corev1.WatchBackgroundRequest, stream corev1.BackgroundService_WatchBackgroundServer) error {
	if req == nil || strings.TrimSpace(req.GetTaskId()) == "" {
		return status.Error(codes.InvalidArgument, "task_id is required")
	}
	taskID := strings.TrimSpace(req.GetTaskId())
	task := m.getTask(taskID)
	if task == nil || !task.isPromoted() {
		return m.watchHistoricalFallback(req, stream)
	}

	sub := &backgroundSubscriber{
		id:       m.nextSubID.Add(1),
		clientID: extractClientID(stream.Context()),
		ch:       make(chan *corev1.BackgroundServerFrame, subscriberQueueSize),
	}

	// 先注册订阅者再读取环形缓冲快照，避免在重放与实时流切换期间遗漏并发写入的字节。
	task.mu.Lock()
	task.subs[sub.id] = sub
	summary := task.summaryLocked()
	task.mu.Unlock()

	defer func() {
		sub.closed.Store(true)
		task.mu.Lock()
		delete(task.subs, sub.id)
		task.mu.Unlock()
	}()

	ctx := stream.Context()

	// 按 32 KiB 分片重放 after_offset 之后的历史字节。
	var replayEndOffset uint64
	if task.ring != nil {
		replayData, endOff, truncated := task.ring.ReadSince(req.GetAfterOffset())
		// BUG 0202: 已终态任务在内存中缩容为 64 KiB 尾部缓冲；若客户端请求的 afterOffset 已被截断且存在磁盘滚存，
		// 实时重判当前终态（避免沿用 ReadSince 之前拍下的陈旧 RUNNING 摘要）并先排空写盘器再取最新摘要，
		// 转交磁盘历史回放确保 >64 KiB 已落盘日志完整重放零丢失。
		if truncated && !IsTaskStatusActive(task.currentStatus()) {
			task.ioMu.Lock()
			logRelPath := task.logRelPath
			task.ioMu.Unlock()
			if m.getLogStore() != nil && logRelPath != "" {
				m.flushTaskLogWriter(ctx, task)
				latestSummary := task.summary()
				return m.watchHistoricalFallbackWithRecord(req, stream, latestSummary, logRelPath)
			}
		}
		replayEndOffset = endOff
		if len(replayData) > 0 {
			cursor := replayEndOffset - uint64(len(replayData))
			if err := sendPtyOutputChunks(ctx, stream, task.id, cursor, replayData); err != nil {
				return err
			}
		}
	}

	// 若任务已有视口所有者，附着后立即同步给当前观察者。
	if summary.ViewportOwnerClientId != "" {
		if err := stream.Send(&corev1.BackgroundServerFrame{
			TaskId:          task.id,
			Offset:          replayEndOffset,
			TimestampUnixMs: time.Now().UnixMilli(),
			Event: &corev1.BackgroundServerFrame_ViewportOwnerChanged{
				ViewportOwnerChanged: &corev1.ViewportOwnerChangedEvent{
					OwnerClientId: summary.ViewportOwnerClientId,
					Cols:          summary.Cols,
					Rows:          summary.Rows,
				},
			},
		}); err != nil {
			return normalizeBackgroundStreamError(ctx, err)
		}
	}

	// 若附着前任务已进入终态，直接下发真实终态事件并干净关闭流。
	if !IsTaskStatusActive(summary.Status) {
		msg := strings.TrimSpace(summary.GetStatusReason())
		if msg == "" {
			msg = "task completed"
		}
		return normalizeBackgroundStreamError(ctx, stream.Send(&corev1.BackgroundServerFrame{
			TaskId:          task.id,
			Offset:          replayEndOffset,
			TimestampUnixMs: time.Now().UnixMilli(),
			Event: &corev1.BackgroundServerFrame_TaskStateChanged{
				TaskStateChanged: &corev1.TaskStateChangedEvent{
					Status:   summary.Status,
					ExitCode: summary.ExitCode,
					Message:  msg,
				},
			},
		}))
	}

	ticker := time.NewTicker(m.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case frame := <-sub.ch:
			// 对重放结束偏移量之前已发送过的实时输出帧去重。
			if frame.GetPtyOutput() != nil && frame.GetOffset() <= replayEndOffset {
				continue
			}
			if err := stream.Send(frame); err != nil {
				return normalizeBackgroundStreamError(ctx, err)
			}
			if frame.GetTaskStateChanged() != nil {
				st := frame.GetTaskStateChanged().GetStatus()
				if !IsTaskStatusActive(st) {
					return nil
				}
			}
		case <-ticker.C:
			latestOff := uint64(0)
			if task.ring != nil {
				latestOff = task.ring.LatestOffset()
			}
			if err := stream.Send(&corev1.BackgroundServerFrame{
				TaskId:          task.id,
				Offset:          latestOff,
				TimestampUnixMs: time.Now().UnixMilli(),
				Event: &corev1.BackgroundServerFrame_Heartbeat{
					Heartbeat: &corev1.BackgroundHeartbeatEvent{
						DaemonEpoch:  m.getDaemonEpoch(),
						LatestOffset: latestOff,
					},
				},
			}); err != nil {
				return normalizeBackgroundStreamError(ctx, err)
			}
		case <-task.done:
			// 任务已结束后排空通道内残留帧（含最终状态变更帧）再退出。
			for {
				select {
				case frame := <-sub.ch:
					if frame.GetPtyOutput() != nil && frame.GetOffset() <= replayEndOffset {
						continue
					}
					if err := stream.Send(frame); err != nil {
						return normalizeBackgroundStreamError(ctx, err)
					}
				default:
					return nil
				}
			}
		}
	}
}

func (m *BackgroundManager) watchHistoricalFallback(req *corev1.WatchBackgroundRequest, stream corev1.BackgroundService_WatchBackgroundServer) error {
	ctx := stream.Context()
	taskID := strings.TrimSpace(req.GetTaskId())
	repo := m.getRepo()
	if repo == nil {
		return status.Errorf(codes.NotFound, "background task %q not found", taskID)
	}
	rec, logRelPath, err := repo.GetBackgroundTask(ctx, taskID)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			return status.Errorf(codes.NotFound, "background task %q not found", taskID)
		}
		return status.Errorf(codes.Internal, "load historical background task %q: %v", taskID, err)
	}
	return m.watchHistoricalFallbackWithRecord(req, stream, rec, logRelPath)
}

func (m *BackgroundManager) watchHistoricalFallbackWithRecord(
	req *corev1.WatchBackgroundRequest,
	stream corev1.BackgroundService_WatchBackgroundServer,
	rec *corev1.BackgroundTaskSummary,
	logRelPath string,
) error {
	ctx := stream.Context()
	taskID := strings.TrimSpace(req.GetTaskId())
	endOffset := rec.GetLogSizeBytes()
	logStore := m.getLogStore()
	if logStore != nil && logRelPath != "" && rec.GetLogFormat() != corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE {
		if req.GetAfterOffset() > 0 {
			cursor := req.GetAfterOffset()
			for {
				chunk, startOff, nextEnd, _, _, rErr := logStore.ReadRange(
					logRelPath, rec.GetLogSizeBytes(), 0, MaxHistoryReadBytes, 0, cursor,
				)
				if rErr != nil {
					if errors.Is(rErr, os.ErrNotExist) {
						break
					}
					return status.Errorf(codes.Internal, "read historical log %q: %v", taskID, rErr)
				}
				if nextEnd > endOffset {
					endOffset = nextEnd
				}
				if len(chunk) == 0 {
					break
				}
				if err := sendPtyOutputChunks(ctx, stream, taskID, startOff, chunk); err != nil {
					return err
				}
				if nextEnd <= cursor {
					break
				}
				cursor = nextEnd
			}
		} else {
			chunk, startOff, tailEnd, _, _, rErr := logStore.ReadRange(
				logRelPath, rec.GetLogSizeBytes(), 0, DefaultHistoryTailBytes, 0, 0,
			)
			if rErr == nil {
				endOffset = tailEnd
				if len(chunk) > 0 {
					if err := sendPtyOutputChunks(ctx, stream, taskID, startOff, chunk); err != nil {
						return err
					}
				}
			} else if !errors.Is(rErr, os.ErrNotExist) {
				return status.Errorf(codes.Internal, "read historical tail log %q: %v", taskID, rErr)
			}
		}
	}

	msg := strings.TrimSpace(rec.GetStatusReason())
	if msg == "" {
		msg = "task completed"
	}
	return normalizeBackgroundStreamError(ctx, stream.Send(&corev1.BackgroundServerFrame{
		TaskId:          rec.GetTaskId(),
		Offset:          endOffset,
		TimestampUnixMs: time.Now().UnixMilli(),
		Event: &corev1.BackgroundServerFrame_TaskStateChanged{
			TaskStateChanged: &corev1.TaskStateChangedEvent{
				Status:   rec.GetStatus(),
				ExitCode: rec.GetExitCode(),
				Message:  msg,
			},
		},
	}))
}

func sendPtyOutputChunks(ctx context.Context, stream corev1.BackgroundService_WatchBackgroundServer, taskID string, startOffset uint64, data []byte) error {
	cursor := startOffset
	for len(data) > 0 {
		n := min(len(data), replayChunkBytes)
		part := data[:n]
		data = data[n:]
		cursor += uint64(n)
		if err := stream.Send(&corev1.BackgroundServerFrame{
			TaskId:          taskID,
			Offset:          cursor,
			TimestampUnixMs: time.Now().UnixMilli(),
			Event: &corev1.BackgroundServerFrame_PtyOutput{
				PtyOutput: &corev1.PtyOutputEvent{Data: part},
			},
		}); err != nil {
			return normalizeBackgroundStreamError(ctx, err)
		}
	}
	return nil
}

// ControlBackground 对指定后台任务执行写入标准输入、认领视口、调整尺寸或直接终止控制动作。
//
// 强只读硬门禁（design/0081 §2）：执行前一律校验服务端权威 TaskCapabilities（含历史终态 DB 记录与自动化投影），
// 任何越权写入、视口抢占/调尺或不可直停请求一律以结构化 CodedError（FAILED_PRECONDITION）硬拒绝。
func (m *BackgroundManager) ControlBackground(ctx context.Context, req *corev1.ControlBackgroundRequest) (*corev1.ControlBackgroundResponse, error) {
	if req == nil || strings.TrimSpace(req.GetTaskId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "task_id is required")
	}
	taskID := strings.TrimSpace(req.GetTaskId())
	task := m.getTask(taskID)

	var caps *corev1.TaskCapabilities
	if task != nil {
		caps = task.summary().GetCapabilities()
	} else {
		// 内存未命中时检查 SQLite 历史任务或自动化投影：若存在则按只读全零能力位返回对应强拒 CodedError，
		// 避免向客户端返回裸 NOT_FOUND 造成误导。
		foundHistorical := false
		if strings.HasPrefix(taskID, "auto_") {
			if proj := m.getAutoProjector(); proj != nil {
				if rec, _, err := proj.GetAutomationTaskHistory(ctx, strings.TrimPrefix(taskID, "auto_"), 0); err == nil && rec != nil {
					foundHistorical = true
				}
			}
		} else if repo := m.getRepo(); repo != nil {
			if rec, _, err := repo.GetBackgroundTask(ctx, taskID); err == nil && rec != nil {
				foundHistorical = true
			}
		}
		if !foundHistorical {
			return nil, status.Errorf(codes.NotFound, "background task %q not found", taskID)
		}
		caps = &corev1.TaskCapabilities{}
	}

	clientID := extractClientID(ctx)

	switch act := req.Action.(type) {
	case *corev1.ControlBackgroundRequest_WritePtyInput:
		if !caps.GetCanWriteInput() || task == nil || task.pty == nil {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonTaskReadOnlyNotInteractive,
				"background task is read-only and does not accept input",
				nil,
			))
		}
		data := act.WritePtyInput.GetData()
		if len(data) == 0 {
			return &corev1.ControlBackgroundResponse{Ok: true, Task: task.summary()}, nil
		}
		task.mu.RLock()
		running := task.status == corev1.TaskStatus_TASK_STATUS_RUNNING
		task.mu.RUnlock()
		if !running {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonTaskReadOnlyNotInteractive,
				"background task is not running",
				nil,
			))
		}
		if _, err := task.pty.Write(data); err != nil {
			if errors.Is(err, io.ErrClosedPipe) || errors.Is(err, os.ErrClosed) {
				return nil, status.Error(codes.FailedPrecondition, "pty is closed")
			}
			return nil, status.Errorf(codes.Internal, "write pty input: %v", err)
		}
		return &corev1.ControlBackgroundResponse{Ok: true, Task: task.summary()}, nil

	case *corev1.ControlBackgroundRequest_ClaimViewport:
		if !caps.GetCanResizeViewport() || task == nil || task.pty == nil {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonTaskViewportNotResizable,
				"background task viewport cannot be claimed or resized",
				nil,
			))
		}
		if clientID == "" {
			return nil, status.Error(codes.InvalidArgument, "x-verdor-client-id metadata is required to claim viewport")
		}
		cols := act.ClaimViewport.GetCols()
		rows := act.ClaimViewport.GetRows()

		task.mu.Lock()
		task.viewportOwnerClientID = clientID
		resized := false
		if cols > 0 && rows > 0 && task.status == corev1.TaskStatus_TASK_STATUS_RUNNING {
			if err := task.pty.Resize(int(cols), int(rows)); err != nil {
				task.mu.Unlock()
				return nil, status.Errorf(codes.Internal, "resize pty on claim: %v", err)
			}
			task.cols = cols
			task.rows = rows
			resized = true
		}
		task.updatedUnixMs = time.Now().UnixMilli()
		summary := task.summaryLocked()
		task.mu.Unlock()

		nowMs := time.Now().UnixMilli()
		offset := task.ring.LatestOffset()
		task.broadcast(&corev1.BackgroundServerFrame{
			TaskId:          task.id,
			Offset:          offset,
			TimestampUnixMs: nowMs,
			Event: &corev1.BackgroundServerFrame_ViewportOwnerChanged{
				ViewportOwnerChanged: &corev1.ViewportOwnerChangedEvent{
					OwnerClientId: clientID,
					Cols:          summary.Cols,
					Rows:          summary.Rows,
				},
			},
		})
		if resized {
			task.broadcast(&corev1.BackgroundServerFrame{
				TaskId:          task.id,
				Offset:          offset,
				TimestampUnixMs: nowMs,
				Event: &corev1.BackgroundServerFrame_PtyResized{
					PtyResized: &corev1.PtyResizedEvent{
						Cols:          summary.Cols,
						Rows:          summary.Rows,
						OwnerClientId: clientID,
					},
				},
			})
		}
		return &corev1.ControlBackgroundResponse{
			Ok:      true,
			Message: "viewport claimed",
			Task:    summary,
		}, nil

	case *corev1.ControlBackgroundRequest_ResizePty:
		if !caps.GetCanResizeViewport() || task == nil || task.pty == nil {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonTaskViewportNotResizable,
				"background task viewport cannot be resized",
				nil,
			))
		}
		cols := act.ResizePty.GetCols()
		rows := act.ResizePty.GetRows()
		if cols == 0 || rows == 0 {
			return nil, status.Error(codes.InvalidArgument, "cols and rows must be > 0")
		}

		task.mu.Lock()
		if task.status != corev1.TaskStatus_TASK_STATUS_RUNNING {
			task.mu.Unlock()
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonTaskViewportNotResizable,
				"background task is not running",
				nil,
			))
		}

		ownerChanged := false
		if task.viewportOwnerClientID == "" && clientID != "" {
			// 尚未存在视口所有者时，首个主动调整尺寸的客户端自动成为所有者。
			task.viewportOwnerClientID = clientID
			ownerChanged = true
		} else if task.viewportOwnerClientID != "" && task.viewportOwnerClientID != clientID {
			// 拒绝非视口所有者的调整请求，防止多客户端并发 resize 造成抖动。
			summary := task.summaryLocked()
			task.mu.Unlock()
			return &corev1.ControlBackgroundResponse{
				Ok:      false,
				Message: fmt.Sprintf("viewport owned by %s", summary.ViewportOwnerClientId),
				Task:    summary,
			}, nil
		}

		if err := task.pty.Resize(int(cols), int(rows)); err != nil {
			task.mu.Unlock()
			return nil, status.Errorf(codes.Internal, "resize pty: %v", err)
		}
		task.cols = cols
		task.rows = rows
		task.updatedUnixMs = time.Now().UnixMilli()
		summary := task.summaryLocked()
		task.mu.Unlock()

		nowMs := time.Now().UnixMilli()
		offset := task.ring.LatestOffset()
		if ownerChanged {
			task.broadcast(&corev1.BackgroundServerFrame{
				TaskId:          task.id,
				Offset:          offset,
				TimestampUnixMs: nowMs,
				Event: &corev1.BackgroundServerFrame_ViewportOwnerChanged{
					ViewportOwnerChanged: &corev1.ViewportOwnerChangedEvent{
						OwnerClientId: summary.ViewportOwnerClientId,
						Cols:          cols,
						Rows:          rows,
					},
				},
			})
		}
		task.broadcast(&corev1.BackgroundServerFrame{
			TaskId:          task.id,
			Offset:          offset,
			TimestampUnixMs: nowMs,
			Event: &corev1.BackgroundServerFrame_PtyResized{
				PtyResized: &corev1.PtyResizedEvent{
					Cols:          cols,
					Rows:          rows,
					OwnerClientId: summary.ViewportOwnerClientId,
				},
			},
		})
		return &corev1.ControlBackgroundResponse{
			Ok:      true,
			Message: "resized",
			Task:    summary,
		}, nil

	case *corev1.ControlBackgroundRequest_KillTask:
		if !caps.GetCanStopDirectly() || task == nil {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonTaskNotDirectlyStoppable,
				"background task cannot be stopped directly",
				nil,
			))
		}
		var (
			summary *corev1.BackgroundTaskSummary
			err     error
		)
		if task.isObserved {
			summary, err = m.stopObservedExternalTask(ctx, task)
			if err != nil {
				return nil, rpcerr.ToStatus(ctx, err)
			}
		} else {
			if err := m.killTaskWithReason(task, "stopped_by_user"); err != nil {
				return nil, status.Errorf(codes.Internal, "kill task: %v", err)
			}
			summary = task.summary()
		}
		if onStopped := m.getOnUserStopped(); onStopped != nil && summary != nil && strings.TrimSpace(summary.GetSessionId()) != "" {
			onStopped(ctx, contracts.TaskUserStoppedEvent{
				SessionID: summary.GetSessionId(),
				Summary:   summary,
			})
		}
		return &corev1.ControlBackgroundResponse{
			Ok:      true,
			Message: "task stopped",
			Task:    summary,
		}, nil

	default:
		return nil, status.Error(codes.InvalidArgument, "unsupported or missing control action")
	}
}

// GetBackgroundTaskHistory 分段只读查询后台任务摘要、按偏移切分的 UTF-8 安全日志分片与结构化时间线事件。
//
// 对 auto_<schedule_id> 自动化投影直接委派给注入的 [contracts.SessionAutomationProjector]；
// 对其余任务优先从内存补刷待落盘字节后由 [TaskLogStore] 分段读取，未配置磁盘日志库时自动回退内存环形缓冲。
func (m *BackgroundManager) GetBackgroundTaskHistory(ctx context.Context, req *corev1.GetBackgroundTaskHistoryRequest) (*corev1.GetBackgroundTaskHistoryResponse, error) {
	if req == nil || strings.TrimSpace(req.GetTaskId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "task_id is required")
	}
	taskID := strings.TrimSpace(req.GetTaskId())
	eventLimit := int(req.GetEventLimit())
	if eventLimit <= 0 {
		eventLimit = 200
	} else if eventLimit > maxInMemoryTimelineEvents {
		eventLimit = maxInMemoryTimelineEvents
	}

	if strings.HasPrefix(taskID, "auto_") {
		proj := m.getAutoProjector()
		if proj == nil {
			return nil, status.Errorf(codes.NotFound, "automation task %q not found", taskID)
		}
		summary, events, err := proj.GetAutomationTaskHistory(ctx, strings.TrimPrefix(taskID, "auto_"), eventLimit)
		if err != nil {
			if errors.Is(err, contracts.ErrNotFound) {
				return nil, status.Errorf(codes.NotFound, "automation task %q not found", taskID)
			}
			return nil, rpcerr.ToStatus(ctx, err)
		}
		if summary != nil {
			summary.Capabilities = ComputeTaskCapabilitiesForTask(
				summary.GetCategory(),
				summary.GetStatus(),
				summary.GetScheduleMeta(),
				summary.GetSourceEngine(),
				summary.GetExternalTaskId(),
			)
		}
		return &corev1.GetBackgroundTaskHistoryResponse{
			Task:   summary,
			Events: events,
		}, nil
	}

	task := m.getTask(taskID)
	if task != nil && (task.kind == authPtyTaskKind || !task.isPromoted()) {
		task = nil
	}

	repo := m.getRepo()
	var (
		dbRec      *corev1.BackgroundTaskSummary
		dbRelPath  string
		dbErr      error
	)
	if repo != nil {
		dbRec, dbRelPath, dbErr = repo.GetBackgroundTask(ctx, taskID)
		if dbErr != nil && !errors.Is(dbErr, contracts.ErrNotFound) {
			return nil, status.Errorf(codes.Internal, "query background task %q: %v", taskID, dbErr)
		}
	}

	if task == nil && dbRec == nil {
		return nil, status.Errorf(codes.NotFound, "background task %q not found", taskID)
	}

	var (
		summary      *corev1.BackgroundTaskSummary
		logRelPath   string
		earliestHint uint64
	)
	if task != nil {
		m.flushTaskLogWriter(ctx, task)
		summary = task.summary()
		task.ioMu.Lock()
		logRelPath = task.logRelPath
		task.ioMu.Unlock()
		if logRelPath == "" {
			logRelPath = dbRelPath
		}
		earliestHint = task.getLogEarliestOffset()
	} else {
		summary = dbRec
		summary.Capabilities = ComputeTaskCapabilitiesForTask(
			summary.GetCategory(),
			summary.GetStatus(),
			summary.GetScheduleMeta(),
			summary.GetSourceEngine(),
			summary.GetExternalTaskId(),
		)
		logRelPath = dbRelPath
	}

	resp := &corev1.GetBackgroundTaskHistoryResponse{
		Task: summary,
	}

	if summary.GetLogFormat() != corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE {
		logStore := m.getLogStore()
		readFromDisk := false
		if logStore != nil && logRelPath != "" {
			chunk, startOff, endOff, earliestAvail, hasMore, rErr := logStore.ReadRange(
				logRelPath,
				summary.GetLogSizeBytes(),
				earliestHint,
				req.GetTailBytes(),
				req.GetBeforeOffset(),
				req.GetAfterOffset(),
			)
			if rErr == nil {
				resp.LogChunk = chunk
				resp.StartOffset = startOff
				resp.EndOffset = endOff
				resp.EarliestAvailableOffset = earliestAvail
				resp.HasMoreBefore = hasMore
				readFromDisk = true
			} else if !errors.Is(rErr, os.ErrNotExist) {
				return nil, status.Errorf(codes.Internal, "read background task log %q: %v", taskID, rErr)
			}
		}
		if !readFromDisk && task != nil && task.ring != nil {
			chunk, startOff, endOff, earliestAvail, hasMore := readRingRange(
				task.ring,
				req.GetTailBytes(),
				req.GetBeforeOffset(),
				req.GetAfterOffset(),
			)
			resp.LogChunk = chunk
			resp.StartOffset = startOff
			resp.EndOffset = endOff
			resp.EarliestAvailableOffset = earliestAvail
			resp.HasMoreBefore = hasMore
		} else if !readFromDisk {
			resp.StartOffset = summary.GetLogSizeBytes()
			resp.EndOffset = summary.GetLogSizeBytes()
			resp.EarliestAvailableOffset = summary.GetLogSizeBytes()
		}
	}

	if repo != nil {
		events, err := repo.ListBackgroundTaskEvents(ctx, taskID, eventLimit)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "list background task events %q: %v", taskID, err)
		}
		resp.Events = events
	} else if task != nil {
		resp.Events = task.listInMemoryEvents(eventLimit)
	}

	return resp, nil
}

// DeleteBackgroundTaskHistory 清理单条终态历史任务的展示记录与滚存日志文件。
//
// 严禁删除自动化投影（auto_*）或仍处活跃态（RUNNING / SCHEDULED）的任务，
// 活跃任务返回携带 TASK_STILL_ACTIVE_CANNOT_DELETE 的结构化 CodedError。
func (m *BackgroundManager) DeleteBackgroundTaskHistory(ctx context.Context, req *corev1.DeleteBackgroundTaskHistoryRequest) (*corev1.DeleteBackgroundTaskHistoryResponse, error) {
	if req == nil || strings.TrimSpace(req.GetTaskId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "task_id is required")
	}
	taskID := strings.TrimSpace(req.GetTaskId())

	if strings.HasPrefix(taskID, "auto_") {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonTaskStillActiveCannotDelete,
			"automation projection cannot be deleted via task history",
			nil,
		))
	}

	task := m.getTask(taskID)
	if task != nil && task.kind == authPtyTaskKind {
		task = nil
	}
	if task != nil && IsTaskStatusActive(task.currentStatus()) {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonTaskStillActiveCannotDelete,
			"active background task cannot be deleted",
			nil,
		))
	}

	repo := m.getRepo()
	var dbRec *corev1.BackgroundTaskSummary
	if repo != nil {
		rec, _, err := repo.GetBackgroundTask(ctx, taskID)
		if err == nil && rec != nil {
			if IsTaskStatusActive(rec.GetStatus()) {
				return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
					contracts.ErrPreconditionFailed,
					contracts.ReasonTaskStillActiveCannotDelete,
					"active background task cannot be deleted",
					nil,
				))
			}
			dbRec = rec
		} else if err != nil && !errors.Is(err, contracts.ErrNotFound) {
			return nil, status.Errorf(codes.Internal, "inspect background task %q: %v", taskID, err)
		}
	}

	if task == nil && dbRec == nil {
		return nil, status.Errorf(codes.NotFound, "background task %q not found", taskID)
	}

	var (
		noticeSummary *corev1.BackgroundTaskSummary
		logRelPath    string
	)
	if task != nil {
		noticeSummary = task.summary()
		task.stopPromoteTimer()
		m.flushAndCloseTaskOutput(task)
		task.ioMu.Lock()
		logRelPath = task.logRelPath
		task.ioMu.Unlock()

		m.mu.Lock()
		delete(m.tasks, taskID)
		delete(m.acpHandles, taskID)
		m.mu.Unlock()
	} else {
		noticeSummary = dbRec
	}

	if repo != nil {
		dbPath, err := repo.DeleteBackgroundTask(ctx, taskID)
		if err != nil && !errors.Is(err, contracts.ErrNotFound) {
			return nil, status.Errorf(codes.Internal, "delete background task %q: %v", taskID, err)
		}
		if dbPath != "" {
			logRelPath = dbPath
		}
	}

	if logStore := m.getLogStore(); logStore != nil && logRelPath != "" {
		_ = logStore.DeleteLog(logRelPath)
	}

	m.publishNotice(noticeSummary)
	return &corev1.DeleteBackgroundTaskHistoryResponse{
		Deleted: true,
		TaskId:  taskID,
	}, nil
}

// ==============================
// 平台、内存环形缓冲分段与流错误辅助函数
// ==============================

func readRingRange(ring *ByteRingBuffer, tailBytes, beforeOffset, afterOffset uint64) (chunk []byte, startOffset, endOffset, earliestAvail uint64, hasMoreBefore bool) {
	all, totalOffset, _ := ring.ReadSince(0)
	earliestAvail = totalOffset - uint64(len(all))
	if len(all) == 0 {
		return nil, totalOffset, totalOffset, earliestAvail, false
	}

	window := normalizeHistoryWindow(tailBytes)
	var reqStart, reqEnd uint64
	switch {
	case beforeOffset > 0:
		reqEnd = min(beforeOffset, totalOffset)
		if reqEnd <= earliestAvail {
			return nil, earliestAvail, earliestAvail, earliestAvail, false
		}
		if reqEnd-earliestAvail > window {
			reqStart = reqEnd - window
		} else {
			reqStart = earliestAvail
		}
	case afterOffset > 0:
		reqStart = max(afterOffset, earliestAvail)
		if reqStart >= totalOffset {
			return nil, totalOffset, totalOffset, earliestAvail, reqStart > earliestAvail
		}
		reqEnd = min(reqStart+window, totalOffset)
	default:
		reqEnd = totalOffset
		if totalOffset-earliestAvail > window {
			reqStart = totalOffset - window
		} else {
			reqStart = earliestAvail
		}
	}

	raw := all[reqStart-earliestAvail : reqEnd-earliestAvail]
	leadSkip := 0
	if reqStart > earliestAvail && len(raw) > 0 {
		leadSkip = advanceUTF8BoundaryStart(raw)
		if leadSkip >= len(raw) {
			leadSkip = 0
		}
	}
	trimmed := raw[leadSkip:]

	trailTrim := 0
	if reqEnd < totalOffset && len(trimmed) > 0 {
		t := trailingIncompleteUTF8Len(trimmed)
		if t > 0 && t < len(trimmed) {
			trailTrim = t
		}
	}
	trimmed = trimmed[:len(trimmed)-trailTrim]

	out := make([]byte, len(trimmed))
	copy(out, trimmed)
	startOffset = reqStart + uint64(leadSkip)
	endOffset = reqEnd - uint64(trailTrim)
	hasMoreBefore = startOffset > earliestAvail
	return out, startOffset, endOffset, earliestAvail, hasMoreBefore
}

// normalizeBackgroundStreamError 将后台任务流式推送中因上下文取消/超时产生的裸错误转为标准 gRPC 状态错误。
func normalizeBackgroundStreamError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	if ctx != nil && ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return err
}

func defaultShell() string {
	if runtime.GOOS == "windows" {
		if comspec := os.Getenv("COMSPEC"); comspec != "" {
			return comspec
		}
		return "cmd.exe"
	}
	if sh := os.Getenv("SHELL"); sh != "" {
		return sh
	}
	return "/bin/sh"
}

func waitPtyCommand(cmd *exec.Cmd) error {
	if runtime.GOOS == "windows" {
		return xpty.WaitProcess(context.Background(), cmd)
	}
	return cmd.Wait()
}
