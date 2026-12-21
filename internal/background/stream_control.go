package background

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/charmbracelet/x/xpty"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 流式订阅与视口控制 RPC 方法
// ==============================

// WatchBackground 重放任务自 after_offset 之后缓存在环形缓冲区中的 PTY 输出，
// 并以当前 RPC 处理协程作为唯一写者持续推送实时输出、视口与尺寸变更、终态通知和保活心跳。
//
// 若任务已结束，重放历史数据并补发当前视口所有者与终态帧后即正常返回；
// 若流上下文取消或发送失败，则返回对应错误并注销订阅者。
func (m *BackgroundManager) WatchBackground(req *corev1.WatchBackgroundRequest, stream corev1.BackgroundService_WatchBackgroundServer) error {
	if req == nil || req.GetTaskId() == "" {
		return status.Error(codes.InvalidArgument, "task_id is required")
	}
	task := m.getTask(req.GetTaskId())
	if task == nil {
		return status.Errorf(codes.NotFound, "background task %q not found", req.GetTaskId())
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
	replayData, replayEndOffset, _ := task.ring.ReadSince(req.GetAfterOffset())
	if len(replayData) > 0 {
		cursor := replayEndOffset - uint64(len(replayData))
		for len(replayData) > 0 {
			n := min(len(replayData), replayChunkBytes)
			chunk := replayData[:n]
			replayData = replayData[n:]
			cursor += uint64(n)
			if err := stream.Send(&corev1.BackgroundServerFrame{
				TaskId:          task.id,
				Offset:          cursor,
				TimestampUnixMs: time.Now().UnixMilli(),
				Event: &corev1.BackgroundServerFrame_PtyOutput{
					PtyOutput: &corev1.PtyOutputEvent{Data: chunk},
				},
			}); err != nil {
				return normalizeBackgroundStreamError(ctx, err)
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

	// 若附着前任务已退出，直接下发终态事件并干净关闭流。
	if summary.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		return normalizeBackgroundStreamError(ctx, stream.Send(&corev1.BackgroundServerFrame{
			TaskId:          task.id,
			Offset:          replayEndOffset,
			TimestampUnixMs: time.Now().UnixMilli(),
			Event: &corev1.BackgroundServerFrame_TaskStateChanged{
				TaskStateChanged: &corev1.TaskStateChangedEvent{
					Status:   summary.Status,
					ExitCode: summary.ExitCode,
					Message:  "task completed",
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
			// 对重放结束偏移量之前已发送过的实时帧去重。
			if frame.GetPtyOutput() != nil && frame.GetOffset() <= replayEndOffset {
				continue
			}
			if err := stream.Send(frame); err != nil {
				return normalizeBackgroundStreamError(ctx, err)
			}
			if frame.GetTaskStateChanged() != nil {
				st := frame.GetTaskStateChanged().GetStatus()
				if st != corev1.TaskStatus_TASK_STATUS_RUNNING {
					return nil
				}
			}
		case <-ticker.C:
			if err := stream.Send(&corev1.BackgroundServerFrame{
				TaskId:          task.id,
				Offset:          task.ring.LatestOffset(),
				TimestampUnixMs: time.Now().UnixMilli(),
				Event: &corev1.BackgroundServerFrame_Heartbeat{
					Heartbeat: &corev1.BackgroundHeartbeatEvent{
						DaemonEpoch:  m.daemonEpoch,
						LatestOffset: task.ring.LatestOffset(),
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

// ControlBackground 对指定后台任务执行写入标准输入、认领视口、调整尺寸或强制终止控制动作。
//
// 视口尺寸仲裁遵循以下规则：
//
//   - ClaimViewport：要求请求上下文包含非空 x-verdor-client-id，将其设为新视口所有者，
//     若同时提供正值行列数且任务处于运行态则同步调整 PTY 尺寸。
//   - ResizePty：仅允许当前视口所有者（或在尚未存在所有者时自动认领的客户端）调整尺寸；
//     非所有者调用时返回 Ok=false 且不修改终端尺寸。
func (m *BackgroundManager) ControlBackground(ctx context.Context, req *corev1.ControlBackgroundRequest) (*corev1.ControlBackgroundResponse, error) {
	if req == nil || req.GetTaskId() == "" {
		return nil, status.Error(codes.InvalidArgument, "task_id is required")
	}
	task := m.getTask(req.GetTaskId())
	if task == nil {
		return nil, status.Errorf(codes.NotFound, "background task %q not found", req.GetTaskId())
	}

	clientID := extractClientID(ctx)

	switch act := req.Action.(type) {
	case *corev1.ControlBackgroundRequest_WritePtyInput:
		data := act.WritePtyInput.GetData()
		if len(data) == 0 {
			return &corev1.ControlBackgroundResponse{Ok: true, Task: task.summary()}, nil
		}
		task.mu.RLock()
		running := task.status == corev1.TaskStatus_TASK_STATUS_RUNNING
		task.mu.RUnlock()
		if !running {
			return nil, status.Error(codes.FailedPrecondition, "background task is not running")
		}
		if _, err := task.pty.Write(data); err != nil {
			if errors.Is(err, io.ErrClosedPipe) || errors.Is(err, os.ErrClosed) {
				return nil, status.Error(codes.FailedPrecondition, "pty is closed")
			}
			return nil, status.Errorf(codes.Internal, "write pty input: %v", err)
		}
		return &corev1.ControlBackgroundResponse{Ok: true, Task: task.summary()}, nil

	case *corev1.ControlBackgroundRequest_ClaimViewport:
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
		cols := act.ResizePty.GetCols()
		rows := act.ResizePty.GetRows()
		if cols == 0 || rows == 0 {
			return nil, status.Error(codes.InvalidArgument, "cols and rows must be > 0")
		}

		task.mu.Lock()
		if task.status != corev1.TaskStatus_TASK_STATUS_RUNNING {
			summary := task.summaryLocked()
			task.mu.Unlock()
			return &corev1.ControlBackgroundResponse{
				Ok:      false,
				Message: "task is not running",
				Task:    summary,
			}, nil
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
		if err := m.killTask(task); err != nil {
			return nil, status.Errorf(codes.Internal, "kill task: %v", err)
		}
		return &corev1.ControlBackgroundResponse{
			Ok:      true,
			Message: "task killed",
			Task:    task.summary(),
		}, nil

	default:
		return nil, status.Error(codes.InvalidArgument, "unsupported or missing control action")
	}
}

// ==============================
// 平台与进程等待辅助函数
// ==============================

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
