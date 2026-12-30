package monitor

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 导出常量、配置与运行时采样器
// ==============================

const (
	// DefaultSampleIntervalMs 是订阅方未指定采样间隔（<= 0）时的默认采样周期（2 秒）。
	DefaultSampleIntervalMs uint32 = 2000
	// MinSampleIntervalMs 是服务端强制钳位的最小采样周期（1 秒），防止高频打压内核。
	MinSampleIntervalMs uint32 = 1000
	// MaxSampleIntervalMs 是服务端强制钳位的最大采样周期（10 秒）。
	MaxSampleIntervalMs uint32 = 10000
	// MaxManagedProcesses 是单帧快照中受管进程列表的硬上限（256），超限裁剪并置 truncated = true。
	MaxManagedProcesses = 256
	// MaxHarnessInstances 是单帧快照中智能体实例列表的硬上限（128），超限裁剪并置 truncated = true。
	MaxHarnessInstances = 128

	subscriberChannelCapacity = 2  // 每订阅者 drop-oldest 有界缓冲容量
	maxEphemeralTaskBindings  = 16 // 单个平台临时专桶最多展开的占位绑定条目上限
)

// SamplerConfig 定义构造 [Sampler] 所需的只读探针、子系统协程计数器与运行元信息。
// 所有注入项均为可选，未注入的子系统将优雅返回零值而不影响其余维度采样。
type SamplerConfig struct {
	DaemonVersion        string                                      // 守护进程版本号（为空时回退 "0.1.0-dev"）
	DaemonEpoch          string                                      // 当前守护进程启动代际标识
	StartedAt            time.Time                                   // 守护进程启动时刻（零值时默认构造时刻）
	Supervisor           *supervisor.ProcessSupervisor               // 受管子进程监管器（提供 Snapshot 与 Windows GroupProcessIDs）
	Harnesses            contracts.HarnessRuntimeSnapshotProvider    // 池化智能体连接快照源（通常为 *harness.Registry）
	SessionPool          contracts.SessionPoolRuntimeInspector       // 活跃 SessionActor 与休眠顶层会话统计源（*daemon.DaemonCorePool）
	Background           contracts.SubsystemGoroutineCounter         // 后台终端与日志协程估算器（*background.BackgroundManager）
	RunningTaskCounter   func() uint32                               // 可选运行中后台 PTY 任务数统计回调
	ExternalProcesses    []contracts.ExternalProcessSnapshotProvider // 非 ProcessSupervisor 子进程源（如 PluginBroker 与 ExternalMCPPool）
	PluginAndMCPCounters []contracts.SubsystemGoroutineCounter       // 插件与 MCP 网关协程估算器集合
	WatcherCounters      []contracts.SubsystemGoroutineCounter       // 自动化、Git 监听与工作区监听协程估算器集合
	DaemonWatcherBase    uint32                                      // DaemonCorePool 后台巡检常驻协程基数（0 时默认 2: reapIdleLoop + archiveMaintenanceLoop）
	NowFunc              func() time.Time                            // 可选时钟函数（便于单测确定性推进时间）

	daemonPID int                // 仅包内测试覆盖当前 Daemon PID
	inspector osProcessInspector // 仅包内测试覆盖 OS 进程采样实现
}

// Sampler 实现 [contracts.RuntimeMonitor]，为 Verdor 内部原生任务管理器提供
// 物理只读、按需启停、纯 Go 零 CGO 的运行时采样与多订阅者扇出服务（design/0101）。
type Sampler struct {
	daemonVersion      string
	daemonEpoch        string
	startedAt          time.Time
	daemonPID          int
	supervisor         *supervisor.ProcessSupervisor
	harnesses          contracts.HarnessRuntimeSnapshotProvider
	sessionPool        contracts.SessionPoolRuntimeInspector
	background         contracts.SubsystemGoroutineCounter
	runningTaskCounter func() uint32
	externalProcs      []contracts.ExternalProcessSnapshotProvider
	pluginMCPCounters  []contracts.SubsystemGoroutineCounter
	watcherCounters    []contracts.SubsystemGoroutineCounter
	daemonWatcherBase  uint32
	nowFn              func() time.Time
	inspector          osProcessInspector

	sampleMu   sync.Mutex                            // 串行化单帧采样与 CPU 差值基线更新
	cpuHistory map[cpuBaselineKey]cpuBaselineSample  // 按 (pid, startTimeMarker) 维护的上一帧累计 CPU 秒数

	subMu       sync.Mutex
	nextSubID   uint64
	subs        map[uint64]*monitorSubscriber
	loopRunning bool
	loopStop    chan struct{}
	loopDone    chan struct{}
	loopWake    chan struct{}
}

var _ contracts.RuntimeMonitor = (*Sampler)(nil)

// NewSampler 根据 cfg 构造 [Sampler]。构造阶段绝不启动后台定时器或采样协程（零空闲能耗）。
func NewSampler(cfg SamplerConfig) *Sampler {
	ver := strings.TrimSpace(cfg.DaemonVersion)
	if ver == "" {
		ver = "0.1.0-dev"
	}
	nowFn := cfg.NowFunc
	if nowFn == nil {
		nowFn = time.Now
	}
	startedAt := cfg.StartedAt
	if startedAt.IsZero() {
		startedAt = nowFn()
	}
	daemonPID := cfg.daemonPID
	if daemonPID <= 0 {
		daemonPID = os.Getpid()
	}
	inspector := cfg.inspector
	if inspector == nil {
		inspector = newOSProcessInspector()
	}
	watcherBase := cfg.DaemonWatcherBase
	if watcherBase == 0 && cfg.SessionPool != nil {
		watcherBase = 2
	}

	return &Sampler{
		daemonVersion:      ver,
		daemonEpoch:        strings.TrimSpace(cfg.DaemonEpoch),
		startedAt:          startedAt,
		daemonPID:          daemonPID,
		supervisor:         cfg.Supervisor,
		harnesses:          cfg.Harnesses,
		sessionPool:        cfg.SessionPool,
		background:         cfg.Background,
		runningTaskCounter: cfg.RunningTaskCounter,
		externalProcs:      append([]contracts.ExternalProcessSnapshotProvider(nil), cfg.ExternalProcesses...),
		pluginMCPCounters:  append([]contracts.SubsystemGoroutineCounter(nil), cfg.PluginAndMCPCounters...),
		watcherCounters:    append([]contracts.SubsystemGoroutineCounter(nil), cfg.WatcherCounters...),
		daemonWatcherBase:  watcherBase,
		nowFn:              nowFn,
		inspector:          inspector,
		cpuHistory:         make(map[cpuBaselineKey]cpuBaselineSample),
		subs:               make(map[uint64]*monitorSubscriber),
	}
}

// GetSnapshot 实现 [contracts.RuntimeMonitor]，同步执行一帧只读运行时采集并返回快照。
func (s *Sampler) GetSnapshot(ctx context.Context, includeChildProcesses bool) (*corev1.RuntimeMonitorSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snap := s.sampleOnce(ctx, DefaultSampleIntervalMs, includeChildProcesses)
	if !includeChildProcesses {
		return prepareSubscriberSnapshot(snap, DefaultSampleIntervalMs, false), nil
	}
	return snap, nil
}

// Subscribe 实现 [contracts.RuntimeMonitor]，接入按需共享采样循环并返回容量为 2 的 drop-oldest
// 只读快照通道与幂等取消函数。当最后一个订阅者取消或 ctx 结束时，底层采样循环立即收敛退出。
func (s *Sampler) Subscribe(
	ctx context.Context,
	intervalMs uint32,
	includeChildProcesses bool,
) (<-chan *corev1.RuntimeMonitorSnapshot, func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	clamped := clampIntervalMs(intervalMs)
	sub := &monitorSubscriber{
		intervalMs:            clamped,
		includeChildProcesses: includeChildProcesses,
		ch:                    make(chan *corev1.RuntimeMonitorSnapshot, subscriberChannelCapacity),
	}

	s.subMu.Lock()
	s.nextSubID++
	sub.id = s.nextSubID
	s.subs[sub.id] = sub
	if !s.loopRunning {
		stopCh := make(chan struct{})
		doneCh := make(chan struct{})
		wakeCh := make(chan struct{}, 1)
		s.loopStop = stopCh
		s.loopDone = doneCh
		s.loopWake = wakeCh
		s.loopRunning = true
		go s.runSharedLoop(stopCh, doneCh, wakeCh)
	} else if s.loopWake != nil {
		select {
		case s.loopWake <- struct{}{}:
		default:
		}
	}
	s.subMu.Unlock()

	var (
		cancelOnce sync.Once
		stopAfter  func() bool
	)
	cancel := func() {
		cancelOnce.Do(func() {
			if stopAfter != nil {
				stopAfter()
			}
			s.removeSubscriber(sub)
		})
	}
	stopAfter = context.AfterFunc(ctx, cancel)

	return sub.ch, cancel, nil
}

// ActiveSubscriberCount 返回当前活跃监控订阅者数量（供测试与内部自检验证零泄漏）。
func (s *Sampler) ActiveSubscriberCount() int {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	return len(s.subs)
}

// ==============================
// 私有按需共享循环与单帧采样实现
// ==============================

const (
	// minCPUSampleDeltaSeconds 约束两次 OS CPU 累计时间差分所需的最小时间窗口，
	// 防止并发/高频 GetSnapshot 或新订阅首帧在 < 200ms 内覆写基线或触发 jiffy 抖动毛刺。
	minCPUSampleDeltaSeconds = 0.2
	minSharedLoopWait        = 50 * time.Millisecond
)

type cpuBaselineKey struct {
	pid             int
	startTimeMarker string
}

type cpuBaselineSample struct {
	cpuSeconds     float64
	sampledAt      time.Time
	lastCPUPercent float64
	hasReady       bool
}

type monitorSubscriber struct {
	id                    uint64
	intervalMs            uint32
	includeChildProcesses bool

	mu       sync.Mutex
	closed   bool
	lastSent time.Time
	ch       chan *corev1.RuntimeMonitorSnapshot
}

func (sub *monitorSubscriber) deliver(snap *corev1.RuntimeMonitorSnapshot, now time.Time) {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if sub.closed {
		return
	}
	sub.lastSent = now
	select {
	case sub.ch <- snap:
		return
	default:
	}
	// 慢消费者保护：丢弃最旧一帧并写入最新快照，绝不阻塞共享采样循环。
	select {
	case <-sub.ch:
	default:
	}
	select {
	case sub.ch <- snap:
	default:
	}
}

func (sub *monitorSubscriber) closeChannel() {
	sub.mu.Lock()
	if !sub.closed {
		sub.closed = true
		close(sub.ch)
	}
	sub.mu.Unlock()
}

func clampIntervalMs(ms uint32) uint32 {
	if ms == 0 {
		return DefaultSampleIntervalMs
	}
	if ms < MinSampleIntervalMs {
		return MinSampleIntervalMs
	}
	if ms > MaxSampleIntervalMs {
		return MaxSampleIntervalMs
	}
	return ms
}

func (s *Sampler) removeSubscriber(sub *monitorSubscriber) {
	var waitDone chan struct{}
	s.subMu.Lock()
	delete(s.subs, sub.id)
	if len(s.subs) == 0 && s.loopRunning {
		close(s.loopStop)
		s.loopRunning = false
		waitDone = s.loopDone
	} else if s.loopWake != nil {
		select {
		case s.loopWake <- struct{}{}:
		default:
		}
	}
	s.subMu.Unlock()

	sub.closeChannel()
	if waitDone != nil {
		<-waitDone
	}
}

func (s *Sampler) runSharedLoop(stopCh <-chan struct{}, doneCh chan struct{}, wakeCh <-chan struct{}) {
	defer close(doneCh)

	// 启动即刻发射首帧，让新打开的任务管理器窗口零等待显示指标。
	s.tickSubscribers()

	for {
		waitDur := s.nextLoopWait()
		if waitDur <= 0 {
			return
		}
		timer := time.NewTimer(waitDur)
		select {
		case <-stopCh:
			timer.Stop()
			return
		case <-wakeCh:
			timer.Stop()
			// 新订阅者加入时立即为其推送首帧；后续循环依据最早到期时间重新调度，避免饥饿。
			s.tickNewSubscribersOnly()
		case <-timer.C:
			s.tickSubscribers()
		}
	}
}

func (s *Sampler) nextLoopWait() time.Duration {
	now := s.nowFn()
	s.subMu.Lock()
	defer s.subMu.Unlock()
	if len(s.subs) == 0 {
		return 0
	}
	maxWait := time.Duration(MaxSampleIntervalMs) * time.Millisecond
	minWait := maxWait
	hasActive := false
	for _, sub := range s.subs {
		sub.mu.Lock()
		closed := sub.closed
		lastSent := sub.lastSent
		interval := time.Duration(sub.intervalMs) * time.Millisecond
		sub.mu.Unlock()
		if closed {
			continue
		}
		hasActive = true
		var rem time.Duration
		if lastSent.IsZero() {
			rem = minSharedLoopWait
		} else {
			rem = lastSent.Add(interval).Sub(now)
			if rem < minSharedLoopWait {
				rem = minSharedLoopWait
			}
		}
		if rem < minWait {
			minWait = rem
		}
	}
	if !hasActive {
		return 0
	}
	if minWait > maxWait {
		return maxWait
	}
	return minWait
}

func (s *Sampler) tickNewSubscribersOnly() {
	s.subMu.Lock()
	var targets []*monitorSubscriber
	anyChildren := false
	minMs := MaxSampleIntervalMs
	for _, sub := range s.subs {
		sub.mu.Lock()
		isNew := !sub.closed && sub.lastSent.IsZero()
		sub.mu.Unlock()
		if isNew {
			targets = append(targets, sub)
			if sub.includeChildProcesses {
				anyChildren = true
			}
			if sub.intervalMs < minMs {
				minMs = sub.intervalMs
			}
		}
	}
	s.subMu.Unlock()

	if len(targets) == 0 {
		return
	}
	now := s.nowFn()
	snap := s.sampleOnce(context.Background(), minMs, anyChildren)
	for _, sub := range targets {
		sub.deliver(prepareSubscriberSnapshot(snap, sub.intervalMs, sub.includeChildProcesses), now)
	}
}

func (s *Sampler) tickSubscribers() {
	now := s.nowFn()
	s.subMu.Lock()
	var due []*monitorSubscriber
	anyChildren := false
	minMs := MaxSampleIntervalMs
	for _, sub := range s.subs {
		sub.mu.Lock()
		ready := !sub.closed && (sub.lastSent.IsZero() || now.Sub(sub.lastSent) >= time.Duration(sub.intervalMs)*time.Millisecond-50*time.Millisecond)
		sub.mu.Unlock()
		if ready {
			due = append(due, sub)
			if sub.includeChildProcesses {
				anyChildren = true
			}
			if sub.intervalMs < minMs {
				minMs = sub.intervalMs
			}
		}
	}
	s.subMu.Unlock()

	if len(due) == 0 {
		return
	}
	snap := s.sampleOnce(context.Background(), minMs, anyChildren)
	for _, sub := range due {
		sub.deliver(prepareSubscriberSnapshot(snap, sub.intervalMs, sub.includeChildProcesses), now)
	}
}

func prepareSubscriberSnapshot(base *corev1.RuntimeMonitorSnapshot, intervalMs uint32, includeChildProcesses bool) *corev1.RuntimeMonitorSnapshot {
	if base == nil {
		return nil
	}
	cloned := &corev1.RuntimeMonitorSnapshot{
		SampledUnixMs:           base.SampledUnixMs,
		IntervalMs:              intervalMs,
		PooledSavedProcessCount: base.PooledSavedProcessCount,
		Truncated:               base.Truncated,
	}
	if h := base.Host; h != nil {
		cloned.Host = &corev1.HostResourceSummary{
			Os:                    h.Os,
			Arch:                  h.Arch,
			LogicalCpuCores:       h.LogicalCpuCores,
			TotalMemoryBytes:      h.TotalMemoryBytes,
			VerdorTotalCpuPercent: h.VerdorTotalCpuPercent,
			VerdorTotalRssBytes:   h.VerdorTotalRssBytes,
			CpuSampleReady:        h.CpuSampleReady,
		}
	}
	if d := base.Daemon; d != nil {
		dc := &corev1.DaemonRuntimeMetrics{
			Pid:                    d.Pid,
			DaemonVersion:          d.DaemonVersion,
			DaemonEpoch:            d.DaemonEpoch,
			StartedUnixMs:          d.StartedUnixMs,
			UptimeSec:              d.UptimeSec,
			GoroutinesTotal:        d.GoroutinesTotal,
			GoMaxProcs:             d.GoMaxProcs,
			HeapAllocBytes:         d.HeapAllocBytes,
			HeapInuseBytes:         d.HeapInuseBytes,
			HeapSysBytes:           d.HeapSysBytes,
			StackInuseBytes:        d.StackInuseBytes,
			NumGc:                  d.NumGc,
			LastGcPauseNs:          d.LastGcPauseNs,
			RssBytes:               d.RssBytes,
			CpuPercent:             d.CpuPercent,
			OpenFds:                d.OpenFds,
			ActiveSessionActors:    d.ActiveSessionActors,
			DormantSessionCount:    d.DormantSessionCount,
			ActiveTurnCount:        d.ActiveTurnCount,
			RunningBackgroundTasks: d.RunningBackgroundTasks,
			WatchStreamCount:       d.WatchStreamCount,
		}
		if len(d.GoroutineBreakdown) > 0 {
			dc.GoroutineBreakdown = make([]*corev1.GoroutineCategoryCount, 0, len(d.GoroutineBreakdown))
			for _, item := range d.GoroutineBreakdown {
				if item != nil {
					dc.GoroutineBreakdown = append(dc.GoroutineBreakdown, &corev1.GoroutineCategoryCount{
						Category: item.Category,
						Count:    item.Count,
					})
				}
			}
		}
		cloned.Daemon = dc
	}
	if len(base.Harnesses) > 0 {
		cloned.Harnesses = make([]*corev1.HarnessRuntimeInstance, 0, len(base.Harnesses))
		for _, inst := range base.Harnesses {
			if inst == nil {
				continue
			}
			ic := &corev1.HarnessRuntimeInstance{
				InstanceId:              inst.InstanceId,
				HarnessKind:             inst.HarnessKind,
				ProviderId:              inst.ProviderId,
				DisplayName:             inst.DisplayName,
				AccountLabel:            inst.AccountLabel,
				Topology:                inst.Topology,
				Lifecycle:               inst.Lifecycle,
				Pid:                     inst.Pid,
				Pgid:                    inst.Pgid,
				DescendantProcessCount:  inst.DescendantProcessCount,
				CpuPercent:              inst.CpuPercent,
				RssBytes:                inst.RssBytes,
				OpenFds:                 inst.OpenFds,
				SoftMaxFds:              inst.SoftMaxFds,
				BucketScopeLabel:        inst.BucketScopeLabel,
				StartedUnixMs:           inst.StartedUnixMs,
				IdleSinceUnixMs:         inst.IdleSinceUnixMs,
				CumulativeSessions:      inst.CumulativeSessions,
				IsEphemeralPlatformPool: inst.IsEphemeralPlatformPool,
			}
			if len(inst.Sessions) > 0 {
				ic.Sessions = make([]*corev1.HarnessSessionBinding, 0, len(inst.Sessions))
				for _, sb := range inst.Sessions {
					if sb != nil {
						ic.Sessions = append(ic.Sessions, &corev1.HarnessSessionBinding{
							SessionId:               sb.SessionId,
							Title:                   sb.Title,
							ProjectLabel:            sb.ProjectLabel,
							ModelId:                 sb.ModelId,
							TurnState:               sb.TurnState,
							IsSubSession:            sb.IsSubSession,
							ParentSessionId:         sb.ParentSessionId,
							LastActiveUnixMs:        sb.LastActiveUnixMs,
							IsEphemeralPlatformTask: sb.IsEphemeralPlatformTask,
						})
					}
				}
			}
			cloned.Harnesses = append(cloned.Harnesses, ic)
		}
	}
	if len(base.Processes) > 0 {
		cloned.Processes = make([]*corev1.ManagedProcessMetrics, 0, len(base.Processes))
		for _, p := range base.Processes {
			if p == nil {
				continue
			}
			if !includeChildProcesses && p.Category != corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_DAEMON {
				continue
			}
			pc := &corev1.ManagedProcessMetrics{
				Pid:                    p.Pid,
				Pgid:                   p.Pgid,
				Ppid:                   p.Ppid,
				Category:               p.Category,
				Label:                  p.Label,
				ProviderId:             p.ProviderId,
				RelatedInstanceId:      p.RelatedInstanceId,
				CpuPercent:             p.CpuPercent,
				RssBytes:               p.RssBytes,
				OpenFds:                p.OpenFds,
				ThreadCount:            p.ThreadCount,
				DescendantProcessCount: p.DescendantProcessCount,
				StartedUnixMs:          p.StartedUnixMs,
				StateLabel:             p.StateLabel,
			}
			if len(p.SessionIds) > 0 {
				pc.SessionIds = append([]string(nil), p.SessionIds...)
			}
			cloned.Processes = append(cloned.Processes, pc)
		}
	}
	return cloned
}

type sampledPIDMetrics struct {
	sample     osProcSample
	cpuPercent float64
	cpuReady   bool
}

func (s *Sampler) sampleOnce(ctx context.Context, intervalMs uint32, includeChildProcesses bool) *corev1.RuntimeMonitorSnapshot {
	s.sampleMu.Lock()
	defer s.sampleMu.Unlock()

	now := s.nowFn()
	hostInfo := s.inspector.HostInfo()
	goMetrics := sampleGoRuntimeMetrics(s.daemonPID)
	if hostInfo.LogicalCPUCores == 0 {
		hostInfo.LogicalCPUCores = goMetrics.LogicalCPUCores
	}

	// 1. 锁外采集全部子系统只读快照（绝不在持有任何子系统锁期间做 OS 系统调用）。
	var pooledSnaps []contracts.PooledHarnessSnapshot
	if s.harnesses != nil {
		pooledSnaps = s.harnesses.SnapshotLiveHarnessPools()
	}
	var poolStats contracts.SessionPoolRuntimeStats
	if s.sessionPool != nil {
		poolStats = s.sessionPool.SnapshotRuntimePoolStats(ctx)
	}
	var supervisorRecs []supervisor.ProcessRecord
	if s.supervisor != nil {
		supervisorRecs = s.supervisor.Snapshot()
	}
	var extProcInfos []contracts.ExternalManagedProcessInfo
	for _, provider := range s.externalProcs {
		if provider != nil {
			extProcInfos = append(extProcInfos, provider.SnapshotExternalProcesses()...)
		}
	}

	// 2. 单帧共享 OS 采样缓存 + 防双计全局 seenPID 集合。
	frame := newOSFrameCache()
	daemonPID := s.daemonPID
	daemonPGID := s.inspector.DaemonPGID()
	sampledCache := make(map[int]sampledPIDMetrics)
	seenPID := make(map[int]struct{})
	var (
		totalCPU       float64
		totalRSS       uint64
		anyCPUReady    bool
		logicalCores   = hostInfo.LogicalCPUCores
	)

	getSampled := func(pid int) (sampledPIDMetrics, bool) {
		if pid <= 0 {
			return sampledPIDMetrics{}, false
		}
		if cached, ok := sampledCache[pid]; ok {
			return cached, true
		}
		raw, ok := s.inspector.SamplePID(pid, frame)
		if !ok {
			return sampledPIDMetrics{}, false
		}
		cpuPct, ready := s.computeAndRecordCPU(raw, now, logicalCores)
		if ready {
			anyCPUReady = true
		}
		m := sampledPIDMetrics{
			sample:     raw,
			cpuPercent: cpuPct,
			cpuReady:   ready,
		}
		sampledCache[pid] = m
		return m, true
	}

	// 聚合单个受管根进程及其子孙树资源；遵守 pgid != daemonPID && pgid != daemonPGID 护栏，
	// 并通过全局 seenPID 确保 Verdor 合计 CPU/RSS 物理零双计。
	aggregateProcessTree := func(rootPID, hintPGID int) (root sampledPIDMetrics, treeCPU float64, treeRSS uint64, descCount uint32, alive bool) {
		root, alive = getSampled(rootPID)
		if !alive {
			return sampledPIDMetrics{}, 0, 0, 0, false
		}
		effectivePGID := root.sample.PGID
		if effectivePGID <= 0 {
			effectivePGID = hintPGID
		}

		treePIDs := []int{rootPID}
		if includeChildProcesses {
			treePIDs = s.collectSafeTreePIDs(rootPID, effectivePGID, daemonPID, daemonPGID, frame)
		}

		localSeen := make(map[int]struct{}, len(treePIDs))
		for _, pid := range treePIDs {
			if pid <= 0 || pid == daemonPID {
				continue
			}
			if _, dup := localSeen[pid]; dup {
				continue
			}
			localSeen[pid] = struct{}{}

			m, ok := getSampled(pid)
			if !ok {
				continue
			}
			treeCPU += m.cpuPercent
			treeRSS += m.sample.RSSBytes
			if pid != rootPID {
				descCount++
			}
			if _, globalDup := seenPID[pid]; !globalDup {
				seenPID[pid] = struct{}{}
				totalCPU += m.cpuPercent
				totalRSS += m.sample.RSSBytes
			}
		}
		return root, treeCPU, treeRSS, descCount, true
	}

	// 3. 采样 Daemon 自身（仅统计 Daemon 单进程，不把子进程归入 Daemon 行避免与受管进程重复）。
	daemonSample, daemonAlive := getSampled(daemonPID)
	if daemonAlive {
		seenPID[daemonPID] = struct{}{}
		totalCPU += daemonSample.cpuPercent
		totalRSS += daemonSample.sample.RSSBytes
	}

	// 4. 两源正交汇合：池化连接 × 活跃 Actor × 独占外部会话 × 内生 Bamboo。
	actorBySessionID := make(map[string]contracts.ActiveSessionRuntimeInfo, len(poolStats.ActiveActors))
	for _, act := range poolStats.ActiveActors {
		if sid := strings.TrimSpace(act.SessionID); sid != "" {
			actorBySessionID[sid] = act
		}
	}
	matchedSessions := make(map[string]struct{}, len(poolStats.ActiveActors))
	harnessByPID := make(map[int]*corev1.HarnessRuntimeInstance)
	procByPID := make(map[int]*corev1.ManagedProcessMetrics)

	// 注册 Daemon 进程行。
	daemonStartedMs := s.startedAt.UnixMilli()
	var uptimeSec uint64
	if elapsed := now.Sub(s.startedAt); elapsed > 0 {
		uptimeSec = uint64(elapsed.Seconds())
	}
	daemonOpenFDs := goMetrics.OpenFDs
	if daemonAlive && daemonSample.sample.OpenFDs >= 0 {
		daemonOpenFDs = daemonSample.sample.OpenFDs
	}
	procByPID[daemonPID] = &corev1.ManagedProcessMetrics{
		Pid:           int32(daemonPID),
		Pgid:          int32(daemonPGID),
		Ppid:          int32(daemonSample.sample.PPID),
		Category:      corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_DAEMON,
		Label:         "VerdorDaemon",
		ProviderId:    "verdor-daemon",
		CpuPercent:    daemonSample.cpuPercent,
		RssBytes:      daemonSample.sample.RSSBytes,
		OpenFds:       daemonOpenFDs,
		ThreadCount:   daemonSample.sample.ThreadCount,
		StartedUnixMs: daemonStartedMs,
		StateLabel:    "running",
	}

	harnesses := make([]*corev1.HarnessRuntimeInstance, 0, len(pooledSnaps)+len(poolStats.ActiveActors)+1)
	var (
		pooledSavedCount    uint32
		harnessIOGoroutines uint32
	)

	// 4.1 池化智能体实例（POOLED，保留 0 会话 IDLE / DRAINING 连接与 design/0092 平台临时专桶）。
	for _, p := range pooledSnaps {
		if p.PID <= 0 {
			continue
		}
		root, treeCPU, treeRSS, descCount, alive := aggregateProcessTree(p.PID, p.PGID)
		if !alive {
			continue
		}

		accountLabel := strings.TrimSpace(p.AccountLabel)
		bindings := make([]*corev1.HarnessSessionBinding, 0, len(p.BoundSessionIDs)+int(p.EphemeralActiveCount))
		sessionIDs := make([]string, 0, len(p.BoundSessionIDs))
		for _, sid := range p.BoundSessionIDs {
			trimmed := strings.TrimSpace(sid)
			if trimmed == "" {
				continue
			}
			matchedSessions[trimmed] = struct{}{}
			sessionIDs = append(sessionIDs, trimmed)
			if act, ok := actorBySessionID[trimmed]; ok {
				bindings = append(bindings, buildSessionBinding(act))
				if (accountLabel == "" || accountLabel == contracts.DefaultHarnessAccountID) && strings.TrimSpace(act.AccountLabel) != "" {
					accountLabel = strings.TrimSpace(act.AccountLabel)
				}
			} else {
				bindings = append(bindings, &corev1.HarnessSessionBinding{
					SessionId: trimmed,
					TurnState: "idle",
				})
			}
		}

		if p.IsEphemeralPlatform && p.EphemeralActiveCount > 0 {
			ephemCount := int(p.EphemeralActiveCount)
			if ephemCount > maxEphemeralTaskBindings {
				ephemCount = maxEphemeralTaskBindings
			}
			for i := 0; i < ephemCount; i++ {
				bindings = append(bindings, &corev1.HarnessSessionBinding{
					SessionId:               "",
					Title:                   "",
					TurnState:               "running",
					IsEphemeralPlatformTask: true,
				})
			}
		}

		if len(bindings) > 1 {
			pooledSavedCount += uint32(len(bindings) - 1)
		}

		estG := p.EstimatedGoroutines
		if estG == 0 {
			estG = 3
		}
		harnessIOGoroutines += estG

		pgid := root.sample.PGID
		if pgid <= 0 {
			pgid = p.PGID
		}
		startedMs := p.StartedUnixMs
		if startedMs == 0 {
			startedMs = root.sample.StartedUnixMs
		}
		displayName := sanitizeMonitorText(p.DisplayName)
		if displayName == "" {
			displayName = sanitizeMonitorText(p.ProviderID)
		}
		inst := &corev1.HarnessRuntimeInstance{
			InstanceId:             p.InstanceID,
			HarnessKind:            p.HarnessKind,
			ProviderId:             p.ProviderID,
			DisplayName:            displayName,
			AccountLabel:           sanitizeMonitorText(accountLabel),
			Topology:               corev1.HarnessTopologyKind_HARNESS_TOPOLOGY_KIND_POOLED,
			Lifecycle:              p.Lifecycle,
			Pid:                    int32(p.PID),
			Pgid:                   int32(pgid),
			DescendantProcessCount: descCount,
			CpuPercent:             treeCPU,
			RssBytes:               treeRSS,
			OpenFds:                root.sample.OpenFDs,
			SoftMaxFds:             p.SoftMaxFDs,
			BucketScopeLabel:       sanitizeMonitorPathText(p.BucketScopeLabel),
			StartedUnixMs:          startedMs,
			IdleSinceUnixMs:        p.IdleSinceUnixMs,
			CumulativeSessions:     p.CumulativeSessions,
			Sessions:               bindings,
			IsEphemeralPlatformPool: p.IsEphemeralPlatform,
		}
		harnesses = append(harnesses, inst)
		harnessByPID[p.PID] = inst

		procByPID[p.PID] = &corev1.ManagedProcessMetrics{
			Pid:                    int32(p.PID),
			Pgid:                   int32(pgid),
			Ppid:                   int32(root.sample.PPID),
			Category:               corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_HARNESS,
			Label:                  displayName,
			ProviderId:             p.ProviderID,
			RelatedInstanceId:      inst.InstanceId,
			SessionIds:             sessionIDs,
			CpuPercent:             treeCPU,
			RssBytes:               treeRSS,
			OpenFds:                root.sample.OpenFDs,
			ThreadCount:            root.sample.ThreadCount,
			DescendantProcessCount: descCount,
			StartedUnixMs:          startedMs,
			StateLabel:             lifecycleStateLabel(p.Lifecycle),
		}
	}

	// 4.2 独占外部引擎进程（DEDICATED）与内核内置引擎（Bamboo IN_PROCESS）。
	var (
		bambooActors       []contracts.ActiveSessionRuntimeInfo
		bambooRunningTurns uint32
	)
	for _, act := range poolStats.ActiveActors {
		sid := strings.TrimSpace(act.SessionID)
		if _, already := matchedSessions[sid]; already {
			continue
		}
		if isInProcessBamboo(act) {
			bambooActors = append(bambooActors, act)
			if act.HasActiveTurn {
				bambooRunningTurns++
			}
			continue
		}
		if act.ExclusivePID <= 0 {
			continue
		}

		// 防御性归并：若某 Actor 报告的独占 PID 实际已归属池连接，则合并到对应池连接而不重复建项。
		if existingInst, ok := harnessByPID[act.ExclusivePID]; ok {
			existingInst.Sessions = append(existingInst.Sessions, buildSessionBinding(act))
			if existingInst.Topology == corev1.HarnessTopologyKind_HARNESS_TOPOLOGY_KIND_POOLED && len(existingInst.Sessions) > 1 {
				pooledSavedCount++
			}
			if proc, ok := procByPID[act.ExclusivePID]; ok && sid != "" {
				proc.SessionIds = append(proc.SessionIds, sid)
			}
			continue
		}

		root, treeCPU, treeRSS, descCount, alive := aggregateProcessTree(act.ExclusivePID, act.ExclusivePGID)
		if !alive {
			continue
		}
		harnessIOGoroutines += 3

		pgid := root.sample.PGID
		if pgid <= 0 {
			pgid = act.ExclusivePGID
		}
		startedMs := root.sample.StartedUnixMs
		if startedMs == 0 {
			startedMs = act.StartedUnixMs
		}
		displayName := sanitizeMonitorText(act.DisplayName)
		if displayName == "" {
			displayName = sanitizeMonitorText(act.ProviderID)
		}
		lifecycle := corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_ACTIVE
		instID := fmt.Sprintf("dedicated:%s:%d", act.ProviderID, act.ExclusivePID)
		inst := &corev1.HarnessRuntimeInstance{
			InstanceId:             instID,
			HarnessKind:            act.HarnessKind,
			ProviderId:             act.ProviderID,
			DisplayName:            displayName,
			AccountLabel:           sanitizeMonitorText(act.AccountLabel),
			Topology:               corev1.HarnessTopologyKind_HARNESS_TOPOLOGY_KIND_DEDICATED,
			Lifecycle:              lifecycle,
			Pid:                    int32(act.ExclusivePID),
			Pgid:                   int32(pgid),
			DescendantProcessCount: descCount,
			CpuPercent:             treeCPU,
			RssBytes:               treeRSS,
			OpenFds:                root.sample.OpenFDs,
			StartedUnixMs:          startedMs,
			CumulativeSessions:     1,
			Sessions:               []*corev1.HarnessSessionBinding{buildSessionBinding(act)},
		}
		harnesses = append(harnesses, inst)
		harnessByPID[act.ExclusivePID] = inst

		var sids []string
		if sid != "" {
			sids = []string{sid}
		}
		procByPID[act.ExclusivePID] = &corev1.ManagedProcessMetrics{
			Pid:                    int32(act.ExclusivePID),
			Pgid:                   int32(pgid),
			Ppid:                   int32(root.sample.PPID),
			Category:               corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_HARNESS,
			Label:                  displayName,
			ProviderId:             act.ProviderID,
			RelatedInstanceId:      instID,
			SessionIds:             sids,
			CpuPercent:             treeCPU,
			RssBytes:               treeRSS,
			OpenFds:                root.sample.OpenFDs,
			ThreadCount:            root.sample.ThreadCount,
			DescendantProcessCount: descCount,
			StartedUnixMs:          startedMs,
			StateLabel:             lifecycleStateLabel(lifecycle),
		}
	}

	// 4.3 内核内置引擎（Bamboo）：汇聚为单一 IN_PROCESS 实例，严守 pid=0 / cpu=0 / rss=0 防与 Daemon 双计。
	if len(bambooActors) > 0 {
		bindings := make([]*corev1.HarnessSessionBinding, 0, len(bambooActors))
		lifecycle := corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_IDLE
		for _, act := range bambooActors {
			bindings = append(bindings, buildSessionBinding(act))
			if act.HasActiveTurn || act.TurnState == "waiting_approval" {
				lifecycle = corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_ACTIVE
			}
		}
		harnessIOGoroutines += bambooRunningTurns
		harnesses = append(harnesses, &corev1.HarnessRuntimeInstance{
			InstanceId:         "in-process:bamboo",
			HarnessKind:        corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			ProviderId:         "bamboo",
			DisplayName:        "Bamboo",
			AccountLabel:       "in_process",
			Topology:           corev1.HarnessTopologyKind_HARNESS_TOPOLOGY_KIND_IN_PROCESS,
			Lifecycle:          lifecycle,
			Pid:                0,
			Pgid:               0,
			CpuPercent:         0,
			RssBytes:           0,
			OpenFds:            -1,
			StartedUnixMs:      daemonStartedMs,
			CumulativeSessions: uint32(len(bindings)),
			Sessions:           bindings,
		})
	}

	// 5. 补齐 ProcessSupervisor 托管进程（后台 PTY、短命平台推理进程与其他受管命令）。
	for _, rec := range supervisorRecs {
		if rec.PID <= 0 || rec.PID == daemonPID {
			continue
		}
		if _, exists := procByPID[rec.PID]; exists {
			continue
		}
		root, treeCPU, treeRSS, descCount, alive := aggregateProcessTree(rec.PID, rec.PGID)
		if !alive {
			continue
		}
		pgid := root.sample.PGID
		if pgid <= 0 {
			pgid = rec.PGID
		}
		startedMs := root.sample.StartedUnixMs
		if startedMs == 0 && rec.StartTimeUnix > 0 {
			startedMs = rec.StartTimeUnix * 1000
		}
		label := sanitizeMonitorText(rec.Label)
		if label == "" {
			label = sanitizeMonitorText(root.sample.Comm)
		}
		if label == "" {
			label = rec.Scope
		}
		var sids []string
		if sid := strings.TrimSpace(rec.SessionID); sid != "" {
			sids = []string{sid}
		}
		procByPID[rec.PID] = &corev1.ManagedProcessMetrics{
			Pid:                    int32(rec.PID),
			Pgid:                   int32(pgid),
			Ppid:                   int32(root.sample.PPID),
			Category:               mapSupervisorScopeToCategory(rec.Scope),
			Label:                  label,
			ProviderId:             strings.TrimSpace(rec.Scope),
			SessionIds:             sids,
			CpuPercent:             treeCPU,
			RssBytes:               treeRSS,
			OpenFds:                root.sample.OpenFDs,
			ThreadCount:            root.sample.ThreadCount,
			DescendantProcessCount: descCount,
			StartedUnixMs:          startedMs,
			StateLabel:             "running",
		}
	}

	// 6. 补齐非 ProcessSupervisor 受管子进程（GrpcSupervisor 外部插件与 stdioMCPClient 外部 MCP）。
	for _, ext := range extProcInfos {
		if ext.PID <= 0 || ext.PID == daemonPID {
			continue
		}
		if _, exists := procByPID[ext.PID]; exists {
			continue
		}
		root, treeCPU, treeRSS, descCount, alive := aggregateProcessTree(ext.PID, ext.PGID)
		if !alive {
			continue
		}
		pgid := root.sample.PGID
		if pgid <= 0 {
			pgid = ext.PGID
		}
		startedMs := ext.StartedUnixMs
		if startedMs == 0 {
			startedMs = root.sample.StartedUnixMs
		}
		label := sanitizeMonitorText(ext.Label)
		if label == "" {
			label = sanitizeMonitorText(ext.ProviderID)
		}
		stateLabel := strings.TrimSpace(ext.StateLabel)
		if stateLabel == "" {
			stateLabel = "running"
		}
		procByPID[ext.PID] = &corev1.ManagedProcessMetrics{
			Pid:                    int32(ext.PID),
			Pgid:                   int32(pgid),
			Ppid:                   int32(root.sample.PPID),
			Category:               ext.Category,
			Label:                  label,
			ProviderId:             sanitizeMonitorText(ext.ProviderID),
			CpuPercent:             treeCPU,
			RssBytes:               treeRSS,
			OpenFds:                root.sample.OpenFDs,
			ThreadCount:            root.sample.ThreadCount,
			DescendantProcessCount: descCount,
			StartedUnixMs:          startedMs,
			StateLabel:             stateLabel,
		}
	}

	// 7. 清理本帧未再出现的历史 CPU 基线键，防止已退出 PID 长期滞留内存。
	s.pruneCPUHistory(sampledCache)

	// 8. 确定性排序并执行有界截断（<= 128 Harnesses, <= 256 Processes）。
	sortHarnesses(harnesses)
	processes := make([]*corev1.ManagedProcessMetrics, 0, len(procByPID))
	for _, p := range procByPID {
		processes = append(processes, p)
	}
	sortManagedProcesses(processes)

	truncated := false
	if len(harnesses) > MaxHarnessInstances {
		harnesses = harnesses[:MaxHarnessInstances]
		truncated = true
	}
	if len(processes) > MaxManagedProcesses {
		processes = processes[:MaxManagedProcesses]
		truncated = true
	}

	// 9. 汇总六大运行域无冻结协程分布（六域之和恒等于 goroutines_total）。
	var bgGoroutines uint32
	if s.background != nil {
		bgGoroutines = s.background.EstimatedGoroutineCount()
	}
	var pluginMCPGoroutines uint32
	for _, c := range s.pluginMCPCounters {
		if c != nil {
			pluginMCPGoroutines += c.EstimatedGoroutineCount()
		}
	}
	watcherGoroutines := s.daemonWatcherBase
	for _, c := range s.watcherCounters {
		if c != nil {
			watcherGoroutines += c.EstimatedGoroutineCount()
		}
	}
	breakdown := buildGoroutineBreakdown(goMetrics.GoroutinesTotal, goroutineDomainEstimates{
		SessionActors:      poolStats.EstimatedSessionGoroutines,
		HarnessIO:          harnessIOGoroutines,
		BackgroundTasks:    bgGoroutines,
		PluginAndMCP:       pluginMCPGoroutines,
		WatchersSchedulers: watcherGoroutines,
	})

	var runningTasks uint32
	if s.runningTaskCounter != nil {
		runningTasks = s.runningTaskCounter()
	}

	cpuReady := daemonSample.cpuReady || (anyCPUReady && !daemonAlive)
	if !cpuReady {
		totalCPU = 0
	}

	return &corev1.RuntimeMonitorSnapshot{
		SampledUnixMs: now.UnixMilli(),
		IntervalMs:    clampIntervalMs(intervalMs),
		Host: &corev1.HostResourceSummary{
			Os:                   hostInfo.OS,
			Arch:                 hostInfo.Arch,
			LogicalCpuCores:      hostInfo.LogicalCPUCores,
			TotalMemoryBytes:     hostInfo.TotalMemoryBytes,
			VerdorTotalCpuPercent: totalCPU,
			VerdorTotalRssBytes:  totalRSS,
			CpuSampleReady:       cpuReady,
		},
		Daemon: &corev1.DaemonRuntimeMetrics{
			Pid:                    int32(daemonPID),
			DaemonVersion:          s.daemonVersion,
			DaemonEpoch:            s.daemonEpoch,
			StartedUnixMs:          daemonStartedMs,
			UptimeSec:              uptimeSec,
			GoroutinesTotal:        goMetrics.GoroutinesTotal,
			GoroutineBreakdown:     breakdown,
			GoMaxProcs:             goMetrics.GoMaxProcs,
			HeapAllocBytes:         goMetrics.HeapAllocBytes,
			HeapInuseBytes:         goMetrics.HeapInuseBytes,
			HeapSysBytes:           goMetrics.HeapSysBytes,
			StackInuseBytes:        goMetrics.StackInuseBytes,
			NumGc:                  goMetrics.NumGC,
			LastGcPauseNs:          goMetrics.LastGCPauseNs,
			RssBytes:               daemonSample.sample.RSSBytes,
			CpuPercent:             daemonSample.cpuPercent,
			OpenFds:                daemonOpenFDs,
			ActiveSessionActors:    uint32(len(poolStats.ActiveActors)),
			DormantSessionCount:    poolStats.DormantTopLevelSessions,
			ActiveTurnCount:        poolStats.ActiveTurnCount,
			RunningBackgroundTasks: runningTasks,
			WatchStreamCount:       poolStats.WatchStreamCount,
		},
		Harnesses:               harnesses,
		Processes:               processes,
		PooledSavedProcessCount: pooledSavedCount,
		Truncated:               truncated,
	}
}

func (s *Sampler) computeAndRecordCPU(sample osProcSample, now time.Time, logicalCores uint32) (float64, bool) {
	key := cpuBaselineKey{
		pid:             sample.PID,
		startTimeMarker: sample.StartTimeMarker,
	}
	prev, ok := s.cpuHistory[key]
	if !ok {
		s.cpuHistory[key] = cpuBaselineSample{
			cpuSeconds: sample.CPUTimeSeconds,
			sampledAt:  now,
		}
		return 0, false
	}
	dt := now.Sub(prev.sampledAt).Seconds()
	if dt < minCPUSampleDeltaSeconds {
		// 时间间隔过短（< 200ms 或并发同毫秒采样）：保留原有基线时间戳不覆写，
		// 复用上一帧已就绪的 CPU%（若尚未就绪则继续保持 false），防止短间隔抖动与假归零。
		return prev.lastCPUPercent, prev.hasReady
	}
	deltaCPU := sample.CPUTimeSeconds - prev.cpuSeconds
	if deltaCPU < 0 {
		s.cpuHistory[key] = cpuBaselineSample{
			cpuSeconds: sample.CPUTimeSeconds,
			sampledAt:  now,
		}
		return 0, false
	}
	pct := computeCPUPercent(deltaCPU, dt, logicalCores)
	s.cpuHistory[key] = cpuBaselineSample{
		cpuSeconds:     sample.CPUTimeSeconds,
		sampledAt:      now,
		lastCPUPercent: pct,
		hasReady:       true,
	}
	return pct, true
}

func (s *Sampler) pruneCPUHistory(live map[int]sampledPIDMetrics) {
	for k := range s.cpuHistory {
		m, ok := live[k.pid]
		if !ok || m.sample.StartTimeMarker != k.startTimeMarker {
			delete(s.cpuHistory, k)
		}
	}
}

// collectSafeTreePIDs 严格执行 PGID 隔离防双计护栏（design/0101）：
//   - 仅当 rootPGID > 0 && rootPGID != daemonPID && rootPGID != daemonPGID 时，才允许按 PGID 枚举整组进程；
//   - 若子进程与 Daemon 同组（例如未设置 Setsid 的 GrpcSupervisor 插件或 stdioMCPClient），
//     强制仅按 PPID 递归归集其子孙进程，严禁扫入 Daemon 或同组无关兄弟进程；
//   - 在 Windows 下同时合并 [supervisor.ProcessSupervisor.GroupProcessIDs] 返回的 Job Object 成员。
func (s *Sampler) collectSafeTreePIDs(
	rootPID int,
	rootPGID int,
	daemonPID int,
	daemonPGID int,
	frame *osFrameCache,
) []int {
	seen := map[int]struct{}{rootPID: {}}
	out := []int{rootPID}
	addPID := func(pid int) {
		if pid <= 0 || pid == daemonPID {
			return
		}
		if _, dup := seen[pid]; dup {
			return
		}
		seen[pid] = struct{}{}
		out = append(out, pid)
	}

	if s.supervisor != nil {
		if jobPIDs, ok := s.supervisor.GroupProcessIDs(rootPID, rootPGID); ok {
			for _, pid := range jobPIDs {
				addPID(pid)
			}
		}
	}

	if rootPGID > 0 && rootPGID != daemonPID && rootPGID != daemonPGID {
		for _, pid := range s.inspector.GroupPIDs(rootPGID, frame) {
			addPID(pid)
		}
	}

	for _, pid := range s.inspector.DescendantPIDsByPPID(rootPID, frame) {
		addPID(pid)
	}
	return out
}

func buildSessionBinding(act contracts.ActiveSessionRuntimeInfo) *corev1.HarnessSessionBinding {
	return &corev1.HarnessSessionBinding{
		SessionId:        strings.TrimSpace(act.SessionID),
		Title:            sanitizeMonitorText(act.Title),
		ProjectLabel:     sanitizeMonitorPathText(act.ProjectLabel),
		ModelId:          strings.TrimSpace(act.ModelID),
		TurnState:        normalizeTurnState(act.TurnState),
		IsSubSession:     act.IsSubSession,
		ParentSessionId:  strings.TrimSpace(act.ParentSessionID),
		LastActiveUnixMs: act.LastActiveUnixMs,
	}
}

func isInProcessBamboo(act contracts.ActiveSessionRuntimeInfo) bool {
	return act.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO ||
		strings.EqualFold(strings.TrimSpace(act.ProviderID), "bamboo")
}

func normalizeTurnState(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "running", "waiting_approval", "idle", "error":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return "idle"
	}
}

func lifecycleStateLabel(lc corev1.HarnessRuntimeLifecycle) string {
	switch lc {
	case corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_ACTIVE:
		return "active"
	case corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_IDLE:
		return "idle"
	case corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_DRAINING:
		return "draining"
	default:
		return "running"
	}
}

func mapSupervisorScopeToCategory(scope string) corev1.ManagedProcessCategory {
	switch strings.ToLower(strings.TrimSpace(scope)) {
	case "harness", "harness_pool":
		return corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_HARNESS
	case "background", "pty", "terminal", "auth_pty", "session":
		return corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_BACKGROUND_PTY
	case "plugin":
		return corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_PLUGIN
	case "mcp":
		return corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_EXTERNAL_MCP
	default:
		return corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_OTHER
	}
}

func sanitizeMonitorText(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	return redact.SanitizeText(trimmed)
}

func sanitizeMonitorPathText(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	cleaned, _ := redact.SanitizeTextWithOptions(trimmed, redact.Options{MaskHomeDir: true})
	return cleaned
}

func sortHarnesses(list []*corev1.HarnessRuntimeInstance) {
	sort.Slice(list, func(i, j int) bool {
		if list[i].Topology != list[j].Topology {
			return list[i].Topology < list[j].Topology
		}
		if list[i].ProviderId != list[j].ProviderId {
			return list[i].ProviderId < list[j].ProviderId
		}
		return list[i].InstanceId < list[j].InstanceId
	})
}

func sortManagedProcesses(list []*corev1.ManagedProcessMetrics) {
	sort.Slice(list, func(i, j int) bool {
		if list[i].Category != list[j].Category {
			return list[i].Category < list[j].Category
		}
		if list[i].CpuPercent != list[j].CpuPercent {
			return list[i].CpuPercent > list[j].CpuPercent
		}
		if list[i].RssBytes != list[j].RssBytes {
			return list[i].RssBytes > list[j].RssBytes
		}
		return list[i].Pid < list[j].Pid
	})
}
