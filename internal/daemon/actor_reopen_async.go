package daemon

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
)

// ==============================
// 私有控制面硬超时常量与循环外异步重建状态机（BUG 0108）
// ==============================

const (
	defaultInterruptRPCTimeout  = 2 * time.Second  // 紧急停止 Interrupt 调用外部驱动的硬超时预算
	defaultControlRPCTimeout    = 15 * time.Second // StartTurn / SetConfigOption / CancelSubagent 等控制面 RPC 硬超时
	defaultNativeSteerTimeout   = 15 * time.Second // 原生 SteerTurn 驱动回执硬超时预算
	defaultReopenHarnessTimeout = 30 * time.Second // 后台异步重建 HarnessSession 的硬超时预算
)

type reopenHarnessKind string

const (
	reopenKindModeIdle         reopenHarnessKind = "mode_idle"
	reopenKindModeCutover      reopenHarnessKind = "mode_cutover"
	reopenKindWorkspaceSync    reopenHarnessKind = "workspace_sync"
	reopenKindWorkspaceCutover reopenHarnessKind = "workspace_cutover"
)

type reopenHarnessSpec struct {
	kind              reopenHarnessKind
	targetMode        string
	isYOLO            bool
	oldTurnID         string
	interruptReason   string
	needsContinueTurn bool
	resumePrompt      string
	resumeClientID    string
	resumeCmdPrefix   string
}

type reopenHarnessResult struct {
	spec        reopenHarnessSpec
	gen         uint64
	harness     contracts.HarnessSession
	mcpToken    string
	recSnapshot contracts.SessionRecord
	dirty       bool
	savedMode   string
	err         error
}

// withBoundedTimeout 返回不超过 timeout 且与 parent 绑定的可取消 Context；若 parent 已有更短截止期则保留更短者。
func withBoundedTimeout(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, timeout)
}

// closeHarnessAsync 将旧 HarnessSession.Close(5s) 与 MCP Token 清理移出 Actor 主循环，杜绝 5 秒同步卡死。
func (a *SessionActor) closeHarnessAsync(old contracts.HarnessSession, oldToken string) {
	if old == nil && oldToken == "" {
		return
	}
	go func() {
		if old != nil {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = old.Close(closeCtx)
			cancel()
		}
		if a.onHibernateCleanup != nil && oldToken != "" {
			a.onHibernateCleanup(a.sessionID, oldToken)
		} else if oldToken != "" {
			unregisterSinkSessionSecret(a.bgSink, a.sessionID, oldToken)
		}
	}()
}

// beginReopenWaiter 确保存在未关闭的异步重建完成通道，供循环外 EnsureHarness 等待收敛而非重复拉起子进程。
func (a *SessionActor) beginReopenWaiter() {
	a.metaMu.Lock()
	if a.reopenDone == nil {
		a.reopenDone = make(chan struct{})
	}
	a.metaMu.Unlock()
}

// finishReopenWaiter 关闭并清空当前异步重建完成通道，唤醒所有等待 EnsureHarness 的调用方。
func (a *SessionActor) finishReopenWaiter() {
	a.metaMu.Lock()
	ch := a.reopenDone
	a.reopenDone = nil
	a.metaMu.Unlock()
	if ch != nil {
		close(ch)
	}
}

// currentReopenDone 返回当前在途异步重建的完成通道；无在途异步重建时返回 nil。
func (a *SessionActor) currentReopenDone() <-chan struct{} {
	a.metaMu.RLock()
	ch := a.reopenDone
	a.metaMu.RUnlock()
	return ch
}

// startAsyncReopen 在 Actor 主循环内完成代次推进与旧句柄解绑，随后在循环外单飞 goroutine 中执行
// 中断（如需要）、关闭旧句柄与 onReopenHarness，并将结果回投至 a.reopenResultCh（零主循环阻塞）。
func (a *SessionActor) startAsyncReopen(spec reopenHarnessSpec) {
	if a.onReopenHarness == nil {
		return
	}
	a.pendingWorkspaceSync = nil
	a.stopWorkspaceSyncTimer()
	a.reopeningHarness = true
	a.beginReopenWaiter()
	a.harnessGen++
	gen := a.harnessGen

	oldHarness := a.harness
	oldToken := a.activeMCPToken
	a.setHarness(nil)
	a.activeMCPToken = ""
	if oldHarness != nil {
		a.scheduleReconcileHarnessClosed("harness_closed", true)
	}
	a.publishRuntimeStateChanged()

	recSnapshot := a.session
	_, dirty := a.overlayAuthoritativeProjectState(&recSnapshot)
	savedMode := strings.TrimSpace(spec.targetMode)
	if savedMode != "" {
		recSnapshot.ConfigOptions = contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, savedMode)
	} else {
		savedMode = contracts.ExtractPermissionModeFromConfigOptions(recSnapshot.ConfigOptions)
	}
	var reopenOpts map[string]string
	if savedMode != "" {
		reopenOpts = contracts.HarnessOptionsForPermissionMode(savedMode)
	}
	reopenFn := a.onReopenHarness

	go func() {
		// 先在后台优雅中断并关闭旧句柄（有界超时，不阻塞 Actor 主循环）。
		if oldHarness != nil {
			if spec.oldTurnID != "" && spec.interruptReason != "" {
				intCtx, intCancel := context.WithTimeout(context.Background(), defaultInterruptRPCTimeout)
				_ = oldHarness.Interrupt(intCtx, spec.oldTurnID, spec.interruptReason)
				intCancel()
			}
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = oldHarness.Close(closeCtx)
			closeCancel()
		}
		if a.onHibernateCleanup != nil && oldToken != "" {
			a.onHibernateCleanup(a.sessionID, oldToken)
		} else if oldToken != "" {
			unregisterSinkSessionSecret(a.bgSink, a.sessionID, oldToken)
		}

		reopenCtx, reopenCancel := a.contextWithStop(defaultReopenHarnessTimeout)
		newHarness, newToken, err := reopenFn(reopenCtx, recSnapshot, reopenOpts)
		reopenCancel()

		res := reopenHarnessResult{
			spec:        spec,
			gen:         gen,
			harness:     newHarness,
			mcpToken:    newToken,
			recSnapshot: recSnapshot,
			dirty:       dirty,
			savedMode:   savedMode,
			err:         err,
		}
		select {
		case a.reopenResultCh <- res:
		case <-a.stopCh:
			if newHarness != nil || newToken != "" {
				a.closeHarnessAsync(newHarness, newToken)
			}
		}
	}()
}

// handleReopenHarnessResult 在 SessionActor.loop() 内原子收敛异步重建结果：
// 校验代次未过期、挂入新句柄、落盘配置项、启动事件泵并按需自动续跑。
func (a *SessionActor) handleReopenHarnessResult(res reopenHarnessResult) {
	if a.evicting {
		a.reopeningHarness = false
		a.finishReopenWaiter()
		if res.harness != nil || res.mcpToken != "" {
			a.closeHarnessAsync(res.harness, res.mcpToken)
		}
		return
	}
	if res.gen != a.harnessGen {
		if res.harness != nil || res.mcpToken != "" {
			a.closeHarnessAsync(res.harness, res.mcpToken)
		}
		return
	}

	ctx, cancel := a.contextWithStop(defaultControlRPCTimeout)
	defer cancel()

	if res.err != nil {
		a.setHarness(nil)
		a.reopeningHarness = false
		a.finishReopenWaiter()
		a.publishRuntimeStateChanged()
		slog.Warn("async harness reopen failed",
			"session_id", a.sessionID,
			"gen", res.gen,
			"kind", string(res.spec.kind),
			"target_mode", res.spec.targetMode,
			"err", res.err,
		)
		if res.spec.kind == reopenKindModeCutover || res.spec.kind == reopenKindModeIdle {
			a.emitModeSwitchNotice(ctx, "error", "permission_mode_switch_failed", fmt.Sprintf("切换权限模式重启会话失败：%v", res.err))
		}
		return
	}

	a.setHarness(res.harness)
	a.activeMCPToken = res.mcpToken
	if res.mcpToken != "" {
		registerSinkSessionSecret(a.bgSink, a.sessionID, res.mcpToken)
	}
	a.drainingTurnID = ""
	a.reopeningHarness = false
	a.finishReopenWaiter()
	a.touchActivity()
	a.publishRuntimeStateChanged()

	capsChanged := a.syncAuthoritativeCapabilities(res.harness)
	if extID := strings.TrimSpace(res.harness.ExternalSessionID()); extID != "" {
		a.session.ExternalSessionID = extID
	}
	if res.dirty {
		a.session.ProjectID = res.recSnapshot.ProjectID
		a.session.WorkspaceRoot = res.recSnapshot.WorkspaceRoot
		a.session.EffectiveCWD = res.recSnapshot.EffectiveCWD
	}

	if cfgSess, ok := res.harness.(contracts.ConfigOptionsSession); ok {
		if liveOpts := cfgSess.ConfigOptions(); len(liveOpts) > 0 {
			mergedOpts := liveOpts
			if res.savedMode != "" {
				mergedOpts = contracts.EnsureYOLOPermissionModeOption(liveOpts, res.savedMode)
			}
			_, _, _ = a.persistConfigOptionsIfChanged(ctx, a.session.ActiveTurnID, mergedOpts, a.session.ExternalSessionID)
		} else if res.spec.targetMode != "" {
			mergedOpts := contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, res.spec.targetMode)
			_, _, _ = a.persistConfigOptionsIfChanged(ctx, a.session.ActiveTurnID, mergedOpts, a.session.ExternalSessionID)
		}
	} else if res.spec.targetMode != "" {
		mergedOpts := contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, res.spec.targetMode)
		_, _, _ = a.persistConfigOptionsIfChanged(ctx, a.session.ActiveTurnID, mergedOpts, a.session.ExternalSessionID)
	}

	a.startHarnessEventPump(res.harness.Events())
	if capsChanged {
		a.notifyCapabilitiesUpdated()
	}

	if res.spec.kind == reopenKindModeCutover {
		a.emitModeSwitchNotice(ctx, "info", "permission_mode_resuming", modeResumingNoticeText(res.spec.isYOLO))
	}

	if res.spec.needsContinueTurn && strings.TrimSpace(res.spec.resumePrompt) != "" && a.session.ActiveTurnID == "" {
		prefix := res.spec.resumeCmdPrefix
		if prefix == "" {
			prefix = "reopen_resume_"
		}
		clientID := res.spec.resumeClientID
		if clientID == "" {
			clientID = "daemon-reopen"
		}
		_, err := a.handleSubmitTurn(
			ctx,
			prefix+uuid.NewString(),
			ClientIdentity{ID: clientID, Kind: "daemon"},
			&corev1.SubmitTurnCommand{Prompt: res.spec.resumePrompt},
		)
		if err != nil && res.spec.kind == reopenKindModeCutover {
			a.emitModeSwitchNotice(ctx, "error", "permission_mode_resume_failed", fmt.Sprintf("自动继续未完成流程失败：%v", err))
		}
	}
}
