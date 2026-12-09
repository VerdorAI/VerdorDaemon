package daemon

import (
	"context"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有闲置巡检、外部进程软上限 LRU 与冷 Actor 回收
// ==============================

const defaultIdleReapInterval = 30 * time.Second

// resolvedHarnessPoolConfig 从全局配置加载并归一化当前生效的调度阈值；配置缺失或读取失败时返回开箱即用安全默认值。
func (p *DaemonCorePool) resolvedHarnessPoolConfig(ctx context.Context) contracts.ResolvedHarnessPoolConfig {
	if p == nil || p.config == nil {
		return contracts.ResolveHarnessPoolConfig(nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	settings, err := p.config.Settings(ctx)
	if err != nil || settings == nil {
		return contracts.ResolveHarnessPoolConfig(nil)
	}
	return contracts.ResolveHarnessPoolConfig(settings.HarnessPool)
}

func (p *DaemonCorePool) reapIdleLoop() {
	defer close(p.reapDoneCh)

	interval := p.reapInterval
	if interval <= 0 {
		interval = defaultIdleReapInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-p.reapStopCh:
			return
		case <-ticker.C:
			p.reapIdleOnce(p.reapCtx)
		}
	}
}

// reapIdleOnce 执行一轮完整的三层闲置治理：
//  1. 对空闲超 idle_harness_ttl 且支持恢复的外部引擎活跃句柄执行安全休眠（保留 WatchSession 流）；
//  2. 回收空置超 idle_bucket_ttl 的共享 ACP 桶进程；
//  3. 若存活外部 OS 进程数触及软上限，按 LRU 安全降载可恢复的空闲句柄与空桶；
//  4. 卸载已休眠、无订阅者且空闲超 idle_actor_ttl 的冷 SessionActor 释放堆内存。
func (p *DaemonCorePool) reapIdleOnce(ctx context.Context) {
	if p == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return
	}
	cfg := p.resolvedHarnessPoolConfig(ctx)

	actors := p.snapshotActors()

	// 1. 热体休眠：仅卸载外部引擎且支持会话恢复的活跃句柄，避免把不支持 load/resume 的会话静默重置丢失上下文。
	if cfg.IdleHarnessTTL > 0 {
		for _, a := range actors {
			if ctx.Err() != nil {
				return
			}
			if a == nil {
				continue
			}
			h := a.currentHarness()
			if h == nil || !isAutoHibernatableHarness(h) {
				continue
			}
			_ = a.HibernateIfIdle(ctx, cfg.IdleHarnessTTL, false)
		}
	}

	// 2. 共享 ACP 空桶进程回收。
	if ctrl, ok := p.harnesses.(contracts.HarnessPoolController); ok && cfg.IdleBucketTTL > 0 {
		if ctx.Err() != nil {
			return
		}
		_ = ctrl.EvictIdlePooledProcesses(ctx, cfg.IdleBucketTTL, 0)
	}

	// 3. 外部 OS 进程软上限安全 LRU 降载。
	if cfg.MaxLiveHarnessProcesses > 0 && ctx.Err() == nil {
		p.enforceMaxLiveProcesses(ctx, cfg.MaxLiveHarnessProcesses, 0, "")
	}

	// 4. 冷 Actor 卸载：先在 Actor 主循环内原子置位 evicting，再从池中移除、通知淘汰完成信号并关闭。
	if cfg.IdleActorTTL > 0 {
		for _, a := range actors {
			if ctx.Err() != nil {
				return
			}
			if a == nil || a.HasLiveHarness() || a.SubscriberCount() > 0 {
				continue
			}
			if !a.tryMarkEvicting(ctx, cfg.IdleActorTTL) {
				continue
			}
			removed := false
			p.mu.Lock()
			if !p.closed && p.actors[a.sessionID] == a {
				delete(p.actors, a.sessionID)
				removed = true
			}
			p.mu.Unlock()
			a.markEvictRemoved()
			if removed {
				closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_ = a.Close(closeCtx)
				cancel()
			}
		}
	}
}

// enforceMaxLiveProcessesForNewOpen 在准备拉起或唤醒一个新的外部引擎会话前，检查是否触及进程软上限；
// 若已触及，则按最久未活跃（LRU）顺序安全休眠处于空闲态的外部句柄并回收腾空的共享桶进程，绝不强杀在途会话。
func (p *DaemonCorePool) enforceMaxLiveProcessesForNewOpen(ctx context.Context, targetKind corev1.HarnessKind, excludeSessionID string) {
	if p == nil || targetKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		return
	}
	cfg := p.resolvedHarnessPoolConfig(ctx)
	if cfg.MaxLiveHarnessProcesses <= 0 {
		return
	}
	p.enforceMaxLiveProcesses(ctx, cfg.MaxLiveHarnessProcesses, 1, excludeSessionID)
}

func (p *DaemonCorePool) enforceMaxLiveProcesses(ctx context.Context, limit int, reserveSlots int, excludeSessionID string) {
	if limit <= 0 {
		return
	}
	targetMax := limit - reserveSlots
	if targetMax < 0 {
		targetMax = 0
	}

	actors := p.snapshotActors()
	pooledCtrl, hasPoolCtrl := p.harnesses.(contracts.HarnessPoolController)

	totalProcs, dedicatedCandidates, pooledCandidates := p.collectExternalProcessCandidates(actors, pooledCtrl, excludeSessionID)
	if totalProcs <= targetMax {
		return
	}

	need := totalProcs - targetMax

	// 阶段 A：优先回收已经没有任何逻辑会话挂载的空置共享 ACP 桶进程（零用户感知）。
	if hasPoolCtrl && need > 0 {
		evicted := pooledCtrl.EvictIdlePooledProcesses(ctx, 0, need)
		need -= evicted
	}
	if need <= 0 {
		return
	}

	// 阶段 B：按最久未活跃顺序对独占外部进程 Actor 执行安全 LRU 休眠（每成功 1 个直接减少 1 个 OS 进程）。
	sort.Slice(dedicatedCandidates, func(i, j int) bool {
		return dedicatedCandidates[i].LastActivityUnixMs() < dedicatedCandidates[j].LastActivityUnixMs()
	})
	for _, a := range dedicatedCandidates {
		if need <= 0 {
			break
		}
		if a.HibernateIfIdle(ctx, 0, true) {
			need--
		}
	}
	if need <= 0 || !hasPoolCtrl {
		return
	}

	// 阶段 C：若仍超软上限，按 LRU 休眠共享池内空闲逻辑会话，并随即回收因此腾空的共享桶进程。
	sort.Slice(pooledCandidates, func(i, j int) bool {
		return pooledCandidates[i].LastActivityUnixMs() < pooledCandidates[j].LastActivityUnixMs()
	})
	for _, a := range pooledCandidates {
		if need <= 0 {
			break
		}
		if a.HibernateIfIdle(ctx, 0, true) {
			// 等待极短窗口让异步 session/close 把共享连接引用计数归零，随后尝试回收腾空的空桶。
			if done := a.currentHibernateDone(); done != nil {
				select {
				case <-done:
				case <-time.After(600 * time.Millisecond):
				case <-ctx.Done():
					return
				}
			}
			evicted := pooledCtrl.EvictIdlePooledProcesses(ctx, 0, need)
			need -= evicted
		}
	}
}

func (p *DaemonCorePool) collectExternalProcessCandidates(
	actors []*SessionActor,
	pooledCtrl contracts.HarnessPoolController,
	excludeSessionID string,
) (totalProcs int, dedicated []*SessionActor, pooled []*SessionActor) {
	if pooledCtrl != nil {
		totalProcs += pooledCtrl.LivePooledProcessCount()
	}

	seenDedicatedProcs := make(map[string]struct{})
	seenPooledBuckets := make(map[string]struct{})
	for _, a := range actors {
		if a == nil {
			continue
		}
		h := a.currentHarness()
		if h == nil || !isExternalProcessHarness(h) {
			continue
		}
		meta, hasMeta := harnessPoolMeta(h)
		if hasMeta && meta.Pooled {
			// 若未挂接 HarnessPoolController（例如纯单测 mock），按唯一 ProcessKey/BucketKey 保底计数。
			if pooledCtrl == nil {
				key := strings.TrimSpace(meta.ProcessKey)
				if key == "" {
					key = "bucket:" + meta.BucketKey
				}
				if _, dup := seenPooledBuckets[key]; !dup {
					seenPooledBuckets[key] = struct{}{}
					totalProcs++
				}
			}
			if a.sessionID != excludeSessionID && isAutoHibernatableHarness(h) {
				pooled = append(pooled, a)
			}
			continue
		}

		procKey := ""
		if hasMeta {
			procKey = strings.TrimSpace(meta.ProcessKey)
		}
		if procKey == "" {
			procKey = "sess:" + a.sessionID
		}
		if _, dup := seenDedicatedProcs[procKey]; !dup {
			seenDedicatedProcs[procKey] = struct{}{}
			totalProcs++
		}
		if a.sessionID != excludeSessionID && isAutoHibernatableHarness(h) {
			dedicated = append(dedicated, a)
		}
	}
	return totalProcs, dedicated, pooled
}

func (p *DaemonCorePool) snapshotActors() []*SessionActor {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil
	}
	out := make([]*SessionActor, 0, len(p.actors))
	for _, a := range p.actors {
		if a != nil {
			out = append(out, a)
		}
	}
	p.mu.RUnlock()
	return out
}

func harnessPoolMeta(h contracts.HarnessSession) (contracts.HarnessPoolMetadata, bool) {
	if h == nil {
		return contracts.HarnessPoolMetadata{}, false
	}
	if pm, ok := h.(contracts.PoolMetadataSession); ok && pm != nil {
		return pm.PoolMetadata(), true
	}
	return contracts.HarnessPoolMetadata{}, false
}

// isExternalProcessHarness 判定给定 HarnessSession 是否占用独立外部 OS 子进程。
// 若会话实现了 [contracts.PoolMetadataSession] 以其声明为准；否则除内生 Bamboo 引擎外均按外部进程统计。
func isExternalProcessHarness(h contracts.HarnessSession) bool {
	if h == nil {
		return false
	}
	if meta, ok := harnessPoolMeta(h); ok {
		return meta.ExternalProc
	}
	return h.Kind() != corev1.HarnessKind_HARNESS_KIND_BAMBOO
}

// isAutoHibernatableHarness 判定给定外部引擎句柄是否允许进入自动 TTL / LRU 休眠候选。
// 若底层引擎明确声明不支持会话恢复（SupportsSessionResume == false），则严禁自动休眠，避免唤醒时静默开启无历史新会话丢失上下文。
func isAutoHibernatableHarness(h contracts.HarnessSession) bool {
	if !isExternalProcessHarness(h) {
		return false
	}
	if caps := h.Capabilities(); caps != nil && !caps.GetSupportsSessionResume() {
		return false
	}
	return true
}

// commandRequiresHarnessWakeup 判定一条控制指令在投递至 SessionActor 之前是否必须先唤醒底层执行引擎。
//
// 仅真正依赖底层执行引擎推理或远端会话操作的命令触发唤醒：
//   - SubmitTurn、SetConfigOption、Steer、FollowUp、ClearQueue；
//   - 非 Verdor 内置斜杠命令及 /compact（其余 /help、/status、/cost、/clear、/undo、/redo 免唤醒）；
//   - Interrupt 与 ResolveApproval 绝不反向拉起已休眠的外部进程。
func commandRequiresHarnessWakeup(req *corev1.SendSessionCommandRequest) bool {
	if req == nil {
		return false
	}
	switch cmd := req.Command.(type) {
	case *corev1.SendSessionCommandRequest_SubmitTurn,
		*corev1.SendSessionCommandRequest_SetConfigOption,
		*corev1.SendSessionCommandRequest_Steer,
		*corev1.SendSessionCommandRequest_FollowUp,
		*corev1.SendSessionCommandRequest_ClearQueue:
		return true
	case *corev1.SendSessionCommandRequest_Interrupt,
		*corev1.SendSessionCommandRequest_ResolveApproval,
		*corev1.SendSessionCommandRequest_CancelSubagent:
		return false
	case *corev1.SendSessionCommandRequest_SlashCommand:
		if cmd.SlashCommand == nil {
			return false
		}
		name := strings.ToLower(strings.TrimSpace(cmd.SlashCommand.GetName()))
		if name == "" && cmd.SlashCommand.GetRawInput() != "" {
			fields := strings.Fields(cmd.SlashCommand.GetRawInput())
			if len(fields) > 0 {
				name = strings.ToLower(fields[0])
			}
		}
		if name == "" {
			return false
		}
		if !strings.HasPrefix(name, "/") {
			name = "/" + name
		}
		switch name {
		case "/help", "/status", "/cost", "/clear", "/undo", "/redo":
			return false
		default:
			// /compact 与任意引擎自有斜杠命令（如 /skill:*、Prompt 模板）需要唤醒底层执行引擎。
			return true
		}
	default:
		return false
	}
}
