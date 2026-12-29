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
	defaultInterruptRPCTimeout           = 2 * time.Second  // 紧急停止 Interrupt 调用外部驱动的硬超时预算
	defaultControlRPCTimeout             = 15 * time.Second // StartTurn / SetConfigOption / CancelSubagent 等控制面 RPC 硬超时
	defaultMidTurnEffortHotSwitchTimeout = 3 * time.Second  // 回合进行中热切模型/思考深度的快速超时预算（超时自动降级至安全边界切换）
	defaultNativeSteerTimeout            = 15 * time.Second // 原生 SteerTurn 驱动回执硬超时预算
	defaultReopenHarnessTimeout          = 30 * time.Second // 后台异步重建 HarnessSession 的硬超时预算
)

type reopenHarnessKind string

const (
	reopenKindModeIdle         reopenHarnessKind = "mode_idle"
	reopenKindModeCutover      reopenHarnessKind = "mode_cutover"
	reopenKindModelIdle        reopenHarnessKind = "model_idle"
	reopenKindModelCutover     reopenHarnessKind = "model_cutover"
	reopenKindEffortIdle       reopenHarnessKind = "effort_idle"
	reopenKindEffortCutover    reopenHarnessKind = "effort_cutover"
	reopenKindWorkspaceSync    reopenHarnessKind = "workspace_sync"
	reopenKindWorkspaceCutover reopenHarnessKind = "workspace_cutover"
)

type reopenHarnessSpec struct {
	kind              reopenHarnessKind
	targetMode        string
	isYOLO            bool
	modelOptionID     string
	targetModel       string
	effortOptionID    string
	targetEffort      string
	prevConfigOptions []*corev1.SessionConfigOption
	prevModelProvider string
	prevModelID       string
	oldTurnID         string
	interruptReason   string
	needsContinueTurn bool
	resumePrompt      string
	resumeClientID    string
	resumeCmdPrefix   string
}

type reopenHarnessResult struct {
	spec            reopenHarnessSpec
	gen             uint64
	proxyRefreshSeq uint64
	harness         contracts.HarnessSession
	mcpToken        string
	recSnapshot     contracts.SessionRecord
	dirty           bool
	savedMode       string
	savedModel      string
	savedEffort     string
	staticBaseline  *ContextStaticBaseline
	skillsInjected  bool
	err             error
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
	a.reopeningFlag.Store(true)
	specCopy := spec
	a.activeReopenSpec = &specCopy
	a.beginReopenWaiter()
	a.harnessGen++
	gen := a.harnessGen

	oldHarness := a.harness
	oldToken := a.activeMCPToken
	a.setHarness(nil)
	a.activeMCPToken = ""
	if oldHarness != nil {
		a.scheduleReconcileHarnessClosed("harness_closed", true)
		a.convergeExternalSubagentsOnHarnessClosed(context.Background(), "harness_closed")
	}
	a.evaluateForegroundPhaseLocked(time.Now().UnixMilli(), false)
	a.publishRuntimeStateChanged()

	recSnapshot := a.session
	_, dirty := a.overlayAuthoritativeProjectState(&recSnapshot)
	savedMode := strings.TrimSpace(spec.targetMode)
	if savedMode != "" {
		recSnapshot.ConfigOptions = contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, savedMode)
	} else {
		savedMode = contracts.ExtractPermissionModeFromConfigOptions(recSnapshot.ConfigOptions)
	}
	savedEffort := strings.TrimSpace(spec.targetEffort)
	if savedEffort != "" {
		recSnapshot.ConfigOptions = contracts.EnsureEffortOption(recSnapshot.ConfigOptions, spec.effortOptionID, savedEffort)
	} else {
		savedEffort = contracts.ExtractEffortFromConfigOptions(recSnapshot.ConfigOptions)
	}
	savedModel := strings.TrimSpace(spec.targetModel)
	if savedModel != "" {
		recSnapshot.ConfigOptions = contracts.EnsureModelOption(recSnapshot.ConfigOptions, spec.modelOptionID, savedModel)
		if p, m, ok := strings.Cut(savedModel, "::"); ok && strings.TrimSpace(p) != "" && strings.TrimSpace(m) != "" {
			recSnapshot.ModelProvider, recSnapshot.ModelID = normalizeSessionModelPair(recSnapshot.HarnessKind, p, m)
		} else if p, m, ok := strings.Cut(savedModel, "/"); recSnapshot.HarnessKind == corev1.HarnessKind_HARNESS_KIND_PI && ok && strings.TrimSpace(p) != "" && strings.TrimSpace(m) != "" {
			recSnapshot.ModelProvider, recSnapshot.ModelID = normalizeSessionModelPair(recSnapshot.HarnessKind, p, m)
		} else {
			if recSnapshot.HarnessKind == corev1.HarnessKind_HARNESS_KIND_CODEX && !strings.EqualFold(strings.TrimSpace(recSnapshot.ModelID), savedModel) {
				// Codex 切到无 provider:: 前缀的新模型时清空陈旧 ModelProvider，由驱动按 nativeConfig 重新解析目标提供商。
				recSnapshot.ModelProvider = ""
			}
			recSnapshot.ModelID = savedModel
		}
	} else {
		savedModel = contracts.ExtractModelFromConfigOptions(recSnapshot.ConfigOptions)
	}
	var reopenOpts map[string]string
	if savedMode != "" {
		reopenOpts = contracts.HarnessOptionsForPermissionMode(savedMode)
	}
	if effortOpts := contracts.HarnessOptionsForEffort(savedEffort); len(effortOpts) > 0 {
		if reopenOpts == nil {
			reopenOpts = make(map[string]string, len(effortOpts))
		}
		for k, v := range effortOpts {
			reopenOpts[k] = v
		}
	}
	if savedModel != "" && recSnapshot.HarnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		if reopenOpts == nil {
			reopenOpts = make(map[string]string, 1)
		}
		reopenOpts["model"] = savedModel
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

		reopenProxySeq := a.proxyRefreshSeq.Load()
		reopenCtx, reopenCancel := a.contextWithStop(defaultReopenHarnessTimeout)
		newHarness, newToken, err := reopenFn(reopenCtx, recSnapshot, reopenOpts)
		var (
			staticBaseline *ContextStaticBaseline
			skillsInjected bool
		)
		if err == nil && newHarness != nil && a.onBuildStaticBaseline != nil {
			b, inj := a.onBuildStaticBaseline(reopenCtx, recSnapshot, newHarness)
			staticBaseline = &b
			skillsInjected = inj
		}
		reopenCancel()

		res := reopenHarnessResult{
			spec:            spec,
			gen:             gen,
			proxyRefreshSeq: reopenProxySeq,
			harness:         newHarness,
			mcpToken:        newToken,
			recSnapshot:     recSnapshot,
			dirty:           dirty,
			savedMode:       savedMode,
			savedModel:      savedModel,
			savedEffort:     savedEffort,
			staticBaseline:  staticBaseline,
			skillsInjected:  skillsInjected,
			err:             err,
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
		a.reopeningFlag.Store(false)
		a.activeReopenSpec = nil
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
		a.reopeningFlag.Store(false)
		a.activeReopenSpec = nil
		a.finishReopenWaiter()
		// 异步重建失败时回滚乐观落盘的脏目标配置（含 ModelProvider/ModelID），彻底消除重启失败死锁，
		// 并在 RuntimeStateChanged(DORMANT) 之前广播回滚后的配置快照以便客户端准确翻为失败态。
		if (res.spec.targetMode != "" || res.spec.targetModel != "" || res.spec.targetEffort != "") && len(res.spec.prevConfigOptions) > 0 {
			a.rollbackConfigOptionsAfterFailedReopen(ctx, res.spec)
		}
		a.publishRuntimeStateChanged()
		slog.Warn("async harness reopen failed",
			"session_id", a.sessionID,
			"gen", res.gen,
			"kind", string(res.spec.kind),
			"target_mode", res.spec.targetMode,
			"target_model", res.spec.targetModel,
			"target_effort", res.spec.targetEffort,
			"err", res.err,
		)
		switch res.spec.kind {
		case reopenKindModeCutover, reopenKindModeIdle:
			a.emitModeSwitchNotice(ctx, "error", "permission_mode_switch_failed", fmt.Sprintf("切换权限模式重启会话失败：%v", res.err))
		case reopenKindModelCutover, reopenKindModelIdle:
			a.emitModeSwitchNotice(ctx, "error", "model_switch_failed", fmt.Sprintf("切换模型重启会话失败：%v", res.err))
		case reopenKindEffortCutover, reopenKindEffortIdle:
			a.emitModeSwitchNotice(ctx, "error", "effort_switch_failed", fmt.Sprintf("切换思考深度重启会话失败：%v", res.err))
		}
		return
	}

	a.setHarness(res.harness)
	a.activeMCPToken = res.mcpToken
	a.applyStaticBaselineLocked(res.staticBaseline, res.skillsInjected)
	// 若本次异步重建是在最新代理变更之后拉起的新进程，则清零陈旧的 hibernateAfterTurn 避免无谓二次休眠；
	// 若重建期间又发生了新的代理变更，则保留 hibernateAfterTurn=true。
	if a.proxyRefreshSeq.Load() == res.proxyRefreshSeq {
		a.hibernateAfterTurn.Store(false)
	} else if res.harness != nil && res.harness.Kind() != corev1.HarnessKind_HARNESS_KIND_BAMBOO && isAutoHibernatableHarness(res.harness) {
		a.hibernateAfterTurn.Store(true)
	}
	if res.mcpToken != "" {
		registerSinkSessionSecret(a.bgSink, a.sessionID, res.mcpToken)
	}
	a.drainingTurnID = ""
	a.reopeningHarness = false
	a.reopeningFlag.Store(false)
	a.activeReopenSpec = nil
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

	var mergedOpts []*corev1.SessionConfigOption
	if cfgSess, ok := res.harness.(contracts.ConfigOptionsSession); ok {
		if liveOpts := cfgSess.ConfigOptions(); len(liveOpts) > 0 {
			mergedOpts = liveOpts
			if res.savedMode != "" {
				mergedOpts = contracts.EnsureYOLOPermissionModeOption(mergedOpts, res.savedMode)
			}
			if res.savedModel != "" {
				mergedOpts = contracts.ApplySavedModelToLiveConfigOptions(
					mergedOpts,
					res.spec.modelOptionID,
					res.savedModel,
					true,
				)
			}
			if res.savedEffort != "" {
				// 仅在显式切思考深度或非换模型重建（权限/工作区）时兜底保留合成思考深度选项；
				// 换模型场景若新模型明确不支持思考深度（引擎未返回该选项），尊重引擎权威裁剪。
				preserveEffortWhenAbsent := res.spec.targetEffort != "" || res.spec.targetModel == ""
				mergedOpts = contracts.ApplySavedEffortToLiveConfigOptions(
					mergedOpts,
					res.spec.effortOptionID,
					res.savedEffort,
					preserveEffortWhenAbsent,
				)
			}
		}
	}
	if len(mergedOpts) == 0 && (res.spec.targetMode != "" || res.spec.targetModel != "" || res.spec.targetEffort != "") {
		mergedOpts = a.session.ConfigOptions
		if res.spec.targetMode != "" {
			mergedOpts = contracts.EnsureYOLOPermissionModeOption(mergedOpts, res.spec.targetMode)
		}
		if res.spec.targetModel != "" {
			mergedOpts = contracts.EnsureModelOption(mergedOpts, res.spec.modelOptionID, res.spec.targetModel)
		}
		if res.spec.targetEffort != "" {
			mergedOpts = contracts.EnsureEffortOption(mergedOpts, res.spec.effortOptionID, res.spec.targetEffort)
		}
	}
	if len(mergedOpts) > 0 {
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

// captureRollbackConfigSnapshot 捕获即将变更前的已知有效配置与模型对，用于异步重建失败时原子回滚。
func (a *SessionActor) captureRollbackConfigSnapshot() ([]*corev1.SessionConfigOption, string, string) {
	return contracts.CloneSessionConfigOptions(a.session.ConfigOptions), a.session.ModelProvider, a.session.ModelID
}

// rollbackConfigOptionsAfterFailedReopen 在异步重建失败后恢复切换前的有效 ConfigOptions 及模型元数据，
// 防止无效模型/配置被持久化导致后续唤醒反复失败。
func (a *SessionActor) rollbackConfigOptionsAfterFailedReopen(ctx context.Context, spec reopenHarnessSpec) {
	prevOpts := contracts.CloneSessionConfigOptions(spec.prevConfigOptions)
	prevProv := spec.prevModelProvider
	prevModel := spec.prevModelID
	if configOptionsEqual(a.session.ConfigOptions, prevOpts) &&
		a.session.ModelProvider == prevProv &&
		a.session.ModelID == prevModel {
		return
	}
	nowMs := time.Now().UnixMilli()
	a.session.ConfigOptions = prevOpts
	a.setPermissionModeMirror(prevOpts)
	a.session.ModelProvider = prevProv
	a.session.ModelID = prevModel
	a.setModelIDMirror(prevModel)
	statusUpd := &contracts.SessionStatusUpdate{
		ConfigOptions: &prevOpts,
		ModelProvider: &prevProv,
		ModelID:       &prevModel,
		UpdatedUnixMs: nowMs,
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_ConfigOptionsUpdated{
			ConfigOptionsUpdated: &corev1.ConfigOptionsUpdatedEvent{
				ConfigOptions: contracts.CloneSessionConfigOptions(prevOpts),
			},
		},
	}
	_, _ = a.persistAndFanout(ctx, "config_options_updated", frame, nil, statusUpd)
}
