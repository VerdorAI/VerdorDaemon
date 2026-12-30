package monitor

import (
	"context"
	"math"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type fakeOSInspector struct {
	mu           sync.Mutex
	host         hostStaticInfo
	daemonPGID   int
	procs        map[int]osProcSample
	pgrpMembers  map[int][]int
	ppidChildren map[int][]int
	groupQueries []int
}

func (f *fakeOSInspector) HostInfo() hostStaticInfo { return f.host }
func (f *fakeOSInspector) DaemonPGID() int          { return f.daemonPGID }

func (f *fakeOSInspector) SamplePID(pid int, _ *osFrameCache) (osProcSample, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.procs[pid]
	return s, ok
}

func (f *fakeOSInspector) GroupPIDs(pgid int, _ *osFrameCache) []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.groupQueries = append(f.groupQueries, pgid)
	return append([]int(nil), f.pgrpMembers[pgid]...)
}

func (f *fakeOSInspector) DescendantPIDsByPPID(rootPID int, _ *osFrameCache) []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return collectDescendantsFromPPIDMap(rootPID, f.ppidChildren)
}

type fakeHarnessProvider struct {
	snaps []contracts.PooledHarnessSnapshot
}

func (f fakeHarnessProvider) SnapshotLiveHarnessPools() []contracts.PooledHarnessSnapshot {
	return append([]contracts.PooledHarnessSnapshot(nil), f.snaps...)
}

type fakeSessionPool struct {
	stats contracts.SessionPoolRuntimeStats
}

func (f fakeSessionPool) SnapshotRuntimePoolStats(_ context.Context) contracts.SessionPoolRuntimeStats {
	return f.stats
}

type fakeExternalProcs struct {
	list []contracts.ExternalManagedProcessInfo
}

func (f fakeExternalProcs) SnapshotExternalProcesses() []contracts.ExternalManagedProcessInfo {
	return append([]contracts.ExternalManagedProcessInfo(nil), f.list...)
}

type fakeCounter uint32

func (c fakeCounter) EstimatedGoroutineCount() uint32 { return uint32(c) }

func TestSamplerTwoSourceJoinAndEphemeralAndBambooNoDoubleCount(t *testing.T) {
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	insp := &fakeOSInspector{
		host:       hostStaticInfo{OS: "darwin", Arch: "arm64", LogicalCPUCores: 8, TotalMemoryBytes: 16 << 30},
		daemonPGID: 100,
		procs: map[int]osProcSample{
			100: {PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 1.0, RSSBytes: 50 << 20, OpenFDs: 30},
			201: {PID: 201, PPID: 100, PGID: 201, StartTimeMarker: "p1", CPUTimeSeconds: 2.0, RSSBytes: 100 << 20, OpenFDs: 40},
			202: {PID: 202, PPID: 201, PGID: 201, StartTimeMarker: "p1c", CPUTimeSeconds: 0.5, RSSBytes: 20 << 20, OpenFDs: 10},
			203: {PID: 203, PPID: 100, PGID: 203, StartTimeMarker: "idle1", CPUTimeSeconds: 0.2, RSSBytes: 30 << 20, OpenFDs: 12},
			204: {PID: 204, PPID: 100, PGID: 204, StartTimeMarker: "eph1", CPUTimeSeconds: 0.8, RSSBytes: 40 << 20, OpenFDs: 18},
			301: {PID: 301, PPID: 100, PGID: 301, StartTimeMarker: "ded1", CPUTimeSeconds: 1.5, RSSBytes: 80 << 20, OpenFDs: 25},
		},
		pgrpMembers: map[int][]int{
			201: {201, 202},
			203: {203},
			204: {204},
			301: {301},
		},
	}

	s := NewSampler(SamplerConfig{
		DaemonVersion: "1.2.3",
		DaemonEpoch:   "ep-1",
		StartedAt:     now.Add(-60 * time.Second),
		daemonPID:     100,
		inspector:     insp,
		NowFunc:       func() time.Time { return now },
		Harnesses: fakeHarnessProvider{snaps: []contracts.PooledHarnessSnapshot{
			{
				InstanceID:       "acp-pool:antigravity:201",
				HarnessKind:      corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				ProviderID:       "antigravity",
				DisplayName:      "Google Antigravity",
				Lifecycle:        corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_ACTIVE,
				PID:              201,
				PGID:             201,
				BucketScopeLabel: "token=sk-1234567890abcdef1234567890",
				BoundSessionIDs:  []string{"sess-a", "sess-b"},
			},
			{
				InstanceID:  "acp-pool:antigravity:203",
				HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				ProviderID:  "antigravity",
				DisplayName: "Google Antigravity",
				Lifecycle:   corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_IDLE,
				PID:         203,
				PGID:        203,
			},
			{
				InstanceID:           "codex-pool:204",
				HarnessKind:          corev1.HarnessKind_HARNESS_KIND_CODEX,
				ProviderID:           "codex",
				DisplayName:          "Codex",
				Lifecycle:            corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_ACTIVE,
				PID:                  204,
				PGID:                 204,
				IsEphemeralPlatform:  true,
				EphemeralActiveCount: 2,
			},
		}},
		SessionPool: fakeSessionPool{stats: contracts.SessionPoolRuntimeStats{
			ActiveActors: []contracts.ActiveSessionRuntimeInfo{
				{SessionID: "sess-a", Title: "对话 A", ProjectLabel: "Verdor", ProviderID: "antigravity", TurnState: "running", HasActiveTurn: true},
				{SessionID: "sess-b", Title: "对话 B", ProjectLabel: "Verdor", ProviderID: "antigravity", TurnState: "idle"},
				{SessionID: "sess-claude", Title: "独占 Claude", ProviderID: "claude-code", DisplayName: "Claude Code", HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, TurnState: "waiting_approval", ExclusivePID: 301, ExclusivePGID: 301},
				{SessionID: "sess-bamboo", Title: "内生 Bamboo", ProviderID: "bamboo", DisplayName: "Bamboo", HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO, TurnState: "running", HasActiveTurn: true},
			},
			ActiveTurnCount:            2,
			DormantTopLevelSessions:    14,
			EstimatedSessionGoroutines: 6,
		}},
	})

	// 首帧：cpu_sample_ready 必须为 false 且 CPU 为 0。
	snap1, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("GetSnapshot frame1: %v", err)
	}
	if snap1.GetHost().GetCpuSampleReady() {
		t.Fatal("frame 1 must report cpu_sample_ready=false")
	}
	if snap1.GetHost().GetVerdorTotalCpuPercent() != 0 {
		t.Fatalf("frame 1 cpu = %f, want 0", snap1.GetHost().GetVerdorTotalCpuPercent())
	}

	// 验证总 RSS 精确等于 50 + (100+20) + 30 + 40 + 80 = 320 MiB（Bamboo 不双计）。
	wantRSS := uint64(320 << 20)
	if got := snap1.GetHost().GetVerdorTotalRssBytes(); got != wantRSS {
		t.Fatalf("total RSS = %d, want %d", got, wantRSS)
	}

	// 验证 pooled_saved_process_count = (2-1) [antigravity] + (2-1) [ephemeral codex] = 2。
	if got := snap1.GetPooledSavedProcessCount(); got != 2 {
		t.Fatalf("pooled_saved_process_count = %d, want 2", got)
	}

	// 核验 5 个智能体实例（3 池 + 1 独占 + 1 Bamboo 内生）。
	byID := make(map[string]*corev1.HarnessRuntimeInstance)
	for _, h := range snap1.GetHarnesses() {
		byID[h.GetInstanceId()] = h
	}
	if len(byID) != 5 {
		t.Fatalf("harness count = %d, want 5", len(byID))
	}
	if strings.Contains(byID["acp-pool:antigravity:201"].GetBucketScopeLabel(), "sk-1234567890") {
		t.Fatalf("bucket scope label leaked secret: %q", byID["acp-pool:antigravity:201"].GetBucketScopeLabel())
	}
	if byID["acp-pool:antigravity:201"].GetDescendantProcessCount() != 1 {
		t.Fatalf("pooled descendant count = %d, want 1", byID["acp-pool:antigravity:201"].GetDescendantProcessCount())
	}
	if byID["acp-pool:antigravity:203"].GetLifecycle() != corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_IDLE {
		t.Fatalf("idle pool lost IDLE lifecycle: %v", byID["acp-pool:antigravity:203"].GetLifecycle())
	}
	eph := byID["codex-pool:204"]
	if !eph.GetIsEphemeralPlatformPool() || len(eph.GetSessions()) != 2 {
		t.Fatalf("ephemeral pool = %+v", eph)
	}
	if !eph.GetSessions()[0].GetIsEphemeralPlatformTask() || eph.GetSessions()[0].GetSessionId() != "" {
		t.Fatalf("ephemeral binding = %+v", eph.GetSessions()[0])
	}
	bamboo := byID["in-process:bamboo"]
	if bamboo.GetPid() != 0 || bamboo.GetRssBytes() != 0 || bamboo.GetCpuPercent() != 0 {
		t.Fatalf("bamboo must have zero pid/rss/cpu: %+v", bamboo)
	}

	// 推进 2 秒并增加 CPU 时间，验证第二帧 cpu_sample_ready=true 及准确百分比。
	now = now.Add(2 * time.Second)
	insp.procs[100] = osProcSample{PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 1.5, RSSBytes: 50 << 20} // +0.5s / 2s = 25%
	insp.procs[301] = osProcSample{PID: 301, PPID: 100, PGID: 301, StartTimeMarker: "ded1-reused", CPUTimeSeconds: 9.0, RSSBytes: 80 << 20} // PID 复用应归零重置
	snap2, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("GetSnapshot frame2: %v", err)
	}
	if !snap2.GetHost().GetCpuSampleReady() {
		t.Fatal("frame 2 must report cpu_sample_ready=true")
	}
	if math.Abs(snap2.GetDaemon().GetCpuPercent()-25.0) > 1e-6 {
		t.Fatalf("daemon cpu = %f, want 25.0", snap2.GetDaemon().GetCpuPercent())
	}
	for _, h := range snap2.GetHarnesses() {
		if h.GetInstanceId() == "dedicated:claude-code:301" && h.GetCpuPercent() != 0 {
			t.Fatalf("reused PID should reset cpu to 0, got %f", h.GetCpuPercent())
		}
	}
}

func TestSamplerPGIDGuardAndSeenPIDDeduplication(t *testing.T) {
	now := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC)
	insp := &fakeOSInspector{
		host:       hostStaticInfo{OS: "darwin", Arch: "arm64", LogicalCPUCores: 4},
		daemonPGID: 100,
		procs: map[int]osProcSample{
			100: {PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d", RSSBytes: 10 << 20},
			401: {PID: 401, PPID: 100, PGID: 100, StartTimeMarker: "plug", RSSBytes: 20 << 20},      // 与 Daemon 共享 PGID=100
			402: {PID: 402, PPID: 401, PGID: 100, StartTimeMarker: "plug-kid", RSSBytes: 5 << 20},   // 插件子进程
			499: {PID: 499, PPID: 1, PGID: 100, StartTimeMarker: "unrelated", RSSBytes: 999 << 20},  // 同组无关兄弟，绝不能扫入！
			501: {PID: 501, PPID: 100, PGID: 501, StartTimeMarker: "mcp", RSSBytes: 15 << 20},       // 独立 PGID
		},
		pgrpMembers: map[int][]int{
			100: {100, 401, 402, 499},
			501: {501, 402}, // 刻意制造重叠子孙 402，验证全局 seenPID 去重
		},
		ppidChildren: map[int][]int{
			401: {402},
		},
	}

	s := NewSampler(SamplerConfig{
		daemonPID: 100,
		inspector: insp,
		NowFunc:   func() time.Time { return now },
		ExternalProcesses: []contracts.ExternalProcessSnapshotProvider{
			fakeExternalProcs{list: []contracts.ExternalManagedProcessInfo{
				{PID: 401, PGID: 100, Category: corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_PLUGIN, Label: "ext-plugin"},
				{PID: 501, PGID: 501, Category: corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_EXTERNAL_MCP, Label: "ext-mcp"},
			}},
		},
	})

	snap, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	// 严禁对 daemonPGID(100) 调用 GroupPIDs。
	for _, queriedPGID := range insp.groupQueries {
		if queriedPGID == 100 {
			t.Fatalf("PGID guard violated: queried GroupPIDs for daemonPGID=100")
		}
	}
	// 总 RSS 应为 10(daemon) + 20(401) + 5(402 仅一次!) + 15(501) = 50 MiB，不含 499(999 MiB) 且 402 不双计。
	wantRSS := uint64(50 << 20)
	if got := snap.GetHost().GetVerdorTotalRssBytes(); got != wantRSS {
		t.Fatalf("total RSS = %d, want %d (499 excluded & 402 deduped)", got, wantRSS)
	}
}

func TestGoroutineBreakdownExactSumInvariant(t *testing.T) {
	cases := []struct {
		total uint32
		est   goroutineDomainEstimates
	}{
		{total: 100, est: goroutineDomainEstimates{10, 12, 8, 5, 4}},
		{total: 20, est: goroutineDomainEstimates{15, 12, 9, 6, 3}}, // 估算溢出时自动收敛
		{total: 0, est: goroutineDomainEstimates{3, 2, 1, 1, 1}},
	}
	for _, tc := range cases {
		list := buildGoroutineBreakdown(tc.total, tc.est)
		if len(list) != 6 {
			t.Fatalf("breakdown len = %d, want 6", len(list))
		}
		var sum uint32
		for _, item := range list {
			sum += item.GetCount()
		}
		if sum != tc.total {
			t.Fatalf("sum(breakdown) = %d != total %d (est=%+v)", sum, tc.total, tc.est)
		}
	}
}

func TestSamplerOnDemandLifecycleAndSlowSubscriberDropOldest(t *testing.T) {
	s := NewSampler(SamplerConfig{
		daemonPID:  100,
		inspector:  &fakeOSInspector{host: hostStaticInfo{OS: "darwin", Arch: "arm64", LogicalCPUCores: 4}, daemonPGID: 100, procs: map[int]osProcSample{100: {PID: 100, PGID: 100, StartTimeMarker: "d"}}},
		Background: fakeCounter(2),
	})

	// 零订阅者时采样循环未启动。
	if s.ActiveSubscriberCount() != 0 {
		t.Fatalf("expected 0 active subscribers")
	}

	ctx, cancelCtx := context.WithCancel(context.Background())
	defer cancelCtx()
	ch, cancel, err := s.Subscribe(ctx, 1000, false)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// 首帧应立即推送。
	select {
	case snap := <-ch:
		if snap == nil || snap.GetIntervalMs() != 1000 {
			t.Fatalf("unexpected first snapshot: %+v", snap)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial monitor snapshot")
	}

	// 测试慢消费者 drop-oldest 非阻塞投递。
	slowSub := &monitorSubscriber{ch: make(chan *corev1.RuntimeMonitorSnapshot, subscriberChannelCapacity)}
	for i := int64(1); i <= 5; i++ {
		slowSub.deliver(&corev1.RuntimeMonitorSnapshot{SampledUnixMs: i}, time.Now())
	}
	first := <-slowSub.ch
	second := <-slowSub.ch
	if first.GetSampledUnixMs() != 4 || second.GetSampledUnixMs() != 5 {
		t.Fatalf("drop-oldest retained (%d, %d), want (4, 5)", first.GetSampledUnixMs(), second.GetSampledUnixMs())
	}

	// 取消最后一个订阅者后，共享采样循环立即收敛退出，通道关闭，无协程泄漏。
	beforeG := runtime.NumGoroutine()
	cancel()
	if s.ActiveSubscriberCount() != 0 {
		t.Fatalf("expected 0 subscribers after cancel, got %d", s.ActiveSubscriberCount())
	}
	if _, open := <-ch; open {
		// 可能缓冲里有一帧未读，排干后再确认关闭。
		if _, stillOpen := <-ch; stillOpen {
			t.Fatal("expected subscriber channel to be closed after cancel")
		}
	}
	s.subMu.Lock()
	running := s.loopRunning
	s.subMu.Unlock()
	if running {
		t.Fatal("expected shared sampling loop to stop when last subscriber cancels")
	}
	runtime.Gosched()
	if afterG := runtime.NumGoroutine(); afterG > beforeG+2 {
		t.Fatalf("unexpected goroutine growth after stop: before=%d after=%d", beforeG, afterG)
	}
}

func TestSamplerShortDeltaPreservesCPUBaselineAndIncludeChildrenConsistency(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	insp := &fakeOSInspector{
		host:       hostStaticInfo{OS: "linux", Arch: "amd64", LogicalCPUCores: 4, TotalMemoryBytes: 8 << 30},
		daemonPGID: 100,
		procs: map[int]osProcSample{
			100: {PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 1.0, RSSBytes: 40 << 20, OpenFDs: 10, ThreadCount: 8},
			200: {PID: 200, PPID: 100, PGID: 200, StartTimeMarker: "h1", CPUTimeSeconds: 2.0, RSSBytes: 60 << 20, OpenFDs: 5, ThreadCount: 4},
		},
	}
	s := NewSampler(SamplerConfig{
		daemonPID: 100,
		StartedAt: now.Add(-time.Minute),
		Harnesses: fakeHarnessProvider{
			snaps: []contracts.PooledHarnessSnapshot{
				{
					InstanceID: "codex-pool:200",
					ProviderID: "codex",
					PID:        200,
					PGID:       200,
					Lifecycle:  corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_ACTIVE,
				},
			},
		},
		NowFunc:   func() time.Time { return now },
		inspector: insp,
	})

	// 第 1 帧建立基线：cpuSampleReady = false
	f1, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("f1 failed: %v", err)
	}
	if f1.GetHost().GetCpuSampleReady() {
		t.Fatalf("expected f1 cpuSampleReady=false")
	}

	// 仅推进 50ms（< 200ms）：不覆写基线，继续保持 cpuSampleReady=false
	now = now.Add(50 * time.Millisecond)
	insp.procs[100] = osProcSample{PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 1.01, RSSBytes: 40 << 20, OpenFDs: 10, ThreadCount: 8}
	fShort, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("fShort failed: %v", err)
	}
	if fShort.GetHost().GetCpuSampleReady() {
		t.Fatalf("expected fShort (<200ms) to keep cpuSampleReady=false")
	}

	// 推进至 2.0s：基线未被 50ms 调用破坏，正确算出稳定 CPU%
	now = now.Add(1950 * time.Millisecond)
	insp.procs[100] = osProcSample{PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 1.5, RSSBytes: 40 << 20, OpenFDs: 10, ThreadCount: 8}
	insp.procs[200] = osProcSample{PID: 200, PPID: 100, PGID: 200, StartTimeMarker: "h1", CPUTimeSeconds: 2.5, RSSBytes: 60 << 20, OpenFDs: 5, ThreadCount: 4}
	f2, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("f2 failed: %v", err)
	}
	if !f2.GetHost().GetCpuSampleReady() || f2.GetDaemon().GetCpuPercent() <= 0 {
		t.Fatalf("expected f2 cpu ready > 0, got ready=%v cpu=%v", f2.GetHost().GetCpuSampleReady(), f2.GetDaemon().GetCpuPercent())
	}
	prevDaemonCPU := f2.GetDaemon().GetCpuPercent()

	// 同毫秒再次调用（dt = 0ms）：必须保持 cpuSampleReady=true 并复用上一次 CPU%（P1-5 修复）
	fSameMs, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("fSameMs failed: %v", err)
	}
	if !fSameMs.GetHost().GetCpuSampleReady() || fSameMs.GetDaemon().GetCpuPercent() != prevDaemonCPU {
		t.Fatalf("expected 0ms call to preserve cpuReady=true and cpu=%v, got ready=%v cpu=%v",
			prevDaemonCPU, fSameMs.GetHost().GetCpuSampleReady(), fSameMs.GetDaemon().GetCpuPercent())
	}

	// GetSnapshot(includeChildProcesses=false) 与 Subscribe(false) 语义一致：仅返回 DAEMON 进程行
	fDaemonOnly, err := s.GetSnapshot(context.Background(), false)
	if err != nil {
		t.Fatalf("fDaemonOnly failed: %v", err)
	}
	if len(fDaemonOnly.GetProcesses()) != 1 ||
		fDaemonOnly.GetProcesses()[0].GetCategory() != corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_DAEMON {
		t.Fatalf("GetSnapshot(false) expected only DAEMON process, got %+v", fDaemonOnly.GetProcesses())
	}

	// 验证 nextLoopWait 计算最早到期时间，防止频繁 wakeCh 导致已有订阅者被无限推迟
	subA := &monitorSubscriber{id: 1, intervalMs: 2000, lastSent: now.Add(-1700 * time.Millisecond)}
	subB := &monitorSubscriber{id: 2, intervalMs: 2000, lastSent: now}
	s.subMu.Lock()
	s.subs[1] = subA
	s.subs[2] = subB
	s.subMu.Unlock()
	wait := s.nextLoopWait()
	if wait < 250*time.Millisecond || wait > 350*time.Millisecond {
		t.Fatalf("nextLoopWait = %v, want ~300ms for earliest due subscriber", wait)
	}
	s.subMu.Lock()
	delete(s.subs, 1)
	delete(s.subs, 2)
	s.subMu.Unlock()
}
