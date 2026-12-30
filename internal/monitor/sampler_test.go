package monitor

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

type fakeOSInspector struct {
	mu           sync.Mutex
	host         hostStaticInfo
	daemonPGID   int
	procs        map[int]osProcSample
	rawValidity  bool // 为 true 时保留用例显式指定的 CPUTimeValid / MemoryAvailable，否则默认二者为 true
	pgrpMembers  map[int][]int
	ppidChildren map[int][]int
	groupQueries []int
}

func (f *fakeOSInspector) HostInfo() hostStaticInfo { return f.host }
func (f *fakeOSInspector) DaemonPGID() int          { return f.daemonPGID }

func (f *fakeOSInspector) SamplePID(pid int, _ *osFrameCache, needFD bool) (osProcSample, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.procs[pid]
	if !ok {
		return osProcSample{}, false
	}
	if !f.rawValidity {
		s.CPUTimeValid = true
		s.MemoryAvailable = true
	}
	if !needFD {
		s.OpenFDs = -1
	}
	return s, true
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

	// 推进 2 秒并增加 CPU 时间，验证第二帧 cpu_sample_ready=true 及按 8 核整机归一化百分比。
	now = now.Add(2 * time.Second)
	insp.procs[100] = osProcSample{PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 1.5, RSSBytes: 50 << 20} // +0.5s / (2s * 8 cores) = 3.125%
	insp.procs[301] = osProcSample{PID: 301, PPID: 100, PGID: 301, StartTimeMarker: "ded1-reused", CPUTimeSeconds: 9.0, RSSBytes: 80 << 20} // PID 复用应归零重置
	snap2, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("GetSnapshot frame2: %v", err)
	}
	if !snap2.GetHost().GetCpuSampleReady() {
		t.Fatal("frame 2 must report cpu_sample_ready=true")
	}
	if math.Abs(snap2.GetDaemon().GetCpuPercent()-3.125) > 1e-6 {
		t.Fatalf("daemon cpu = %f, want 3.125", snap2.GetDaemon().GetCpuPercent())
	}
	for _, h := range snap2.GetHarnesses() {
		if strings.HasPrefix(h.GetInstanceId(), "dedicated:claude-code:301") {
			if h.GetCpuPercent() != 0 || h.GetCpuSampleReady() {
				t.Fatalf("reused PID should reset cpu to 0 & ready=false, got cpu=%f ready=%v id=%q",
					h.GetCpuPercent(), h.GetCpuSampleReady(), h.GetInstanceId())
			}
			if h.GetInstanceId() != "dedicated:claude-code:301:ded1-reused" {
				t.Fatalf("expected dedicated instance id to embed StartTimeMarker, got %q", h.GetInstanceId())
			}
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

func TestComputeCPUPercentNormalizedAndCreationGuard(t *testing.T) {
	// 24 核机单核 74.2%（2 秒累计 1.484s CPU）应归一化为 74.2 / 24 ≈ 3.091667%。
	got24 := computeCPUPercent(1.484, 2.0, 24)
	want24 := (1.484 / (2.0 * 24.0)) * 100.0
	if math.Abs(got24-want24) > 1e-6 {
		t.Fatalf("24-core normalized CPU = %f, want %f", got24, want24)
	}
	// 全核打满超抖动应钳位至 100%。
	if capped := computeCPUPercent(50.0, 2.0, 24); capped != 100.0 {
		t.Fatalf("clamped CPU = %f, want 100.0", capped)
	}
	// 逻辑核心为 0 时按单核兜底且钳位至 100%。
	if fallback := computeCPUPercent(0.5, 1.0, 0); math.Abs(fallback-50.0) > 1e-6 {
		t.Fatalf("0-core fallback CPU = %f, want 50.0", fallback)
	}

	// 验证 Windows 防 PID 复用孤儿误挂：只保留 childCT >= parentCT 且可访问的子孙。
	ppidChildren := map[int][]int{
		100: {200, 300, 400},
		200: {201, 202},
		300: {301},
	}
	creation := map[int]uint64{
		100: 1000, // 新启动的根进程（复用了旧 PID 100）
		200: 1010, // 合法子进程（晚于 100）
		201: 1020, // 合法孙进程（晚于 200）
		202: 995,  // PID 复用误挂的旧孤儿（早于 200）
		300: 500,  // PID 复用误挂的旧孤儿（早于 100），其子树 301 也应一并剪除
		301: 1500, // 挂在被剪枝节点 300 下的进程
		// 400 模拟无权访问/已退出的进程
	}
	desc, partial := collectDescendantsWithCreationGuard(100, ppidChildren, func(pid int) (uint64, bool) {
		ct, ok := creation[pid]
		return ct, ok
	})
	if len(desc) != 2 || desc[0] != 200 || desc[1] != 201 {
		t.Fatalf("guarded descendants = %v, want [200 201]", desc)
	}
	if !partial {
		t.Fatal("expected partial=true when child 400 creation time is unreadable")
	}
}

func TestSamplerCPUBaselineIsolationExpiryAndConcurrentCancel(t *testing.T) {
	now := time.Unix(1_700_001_000, 0)
	insp := &fakeOSInspector{
		host:       hostStaticInfo{OS: "darwin", Arch: "arm64", LogicalCPUCores: 4, TotalMemoryBytes: 16 << 30},
		daemonPGID: 100,
		procs: map[int]osProcSample{
			100: {PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 1.0, RSSBytes: 32 << 20, OpenFDs: 8},
			200: {PID: 200, PPID: 100, PGID: 200, StartTimeMarker: "h1", CPUTimeSeconds: 2.0, RSSBytes: 64 << 20, OpenFDs: 6},
			201: {PID: 201, PPID: 200, PGID: 200, StartTimeMarker: "h1c", CPUTimeSeconds: 0.5, RSSBytes: 16 << 20, OpenFDs: 4},
		},
		pgrpMembers: map[int][]int{
			200: {200, 201},
		},
	}
	s := NewSampler(SamplerConfig{
		daemonPID: 100,
		StartedAt: now.Add(-time.Minute),
		Harnesses: fakeHarnessProvider{snaps: []contracts.PooledHarnessSnapshot{{
			InstanceID: "pool:200",
			ProviderID: "codex",
			PID:        200,
			PGID:       200,
			Lifecycle:  corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_ACTIVE,
		}}},
		NowFunc:   func() time.Time { return now },
		inspector: insp,
	})

	// 1. 完整帧建立 100/200/201 基线。
	if _, err := s.GetSnapshot(context.Background(), true); err != nil {
		t.Fatalf("frame1: %v", err)
	}
	// 2. 插入一帧 includeChildProcesses=false，绝不能误删子进程 201 的 CPU 基线。
	now = now.Add(1 * time.Second)
	insp.procs[100] = osProcSample{PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 1.2, RSSBytes: 32 << 20}
	insp.procs[200] = osProcSample{PID: 200, PPID: 100, PGID: 200, StartTimeMarker: "h1", CPUTimeSeconds: 2.4, RSSBytes: 64 << 20}
	insp.procs[201] = osProcSample{PID: 201, PPID: 200, PGID: 200, StartTimeMarker: "h1c", CPUTimeSeconds: 0.9, RSSBytes: 16 << 20}
	if _, err := s.GetSnapshot(context.Background(), false); err != nil {
		t.Fatalf("frameFalse: %v", err)
	}
	// 3. 下一完整帧：子进程 201 基线完好，+0.8s / (2s * 4 cores) = 10%，叠加主进程 200 增量得出稳定 CPU。
	now = now.Add(1 * time.Second)
	insp.procs[100] = osProcSample{PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 1.4, RSSBytes: 32 << 20}
	insp.procs[200] = osProcSample{PID: 200, PPID: 100, PGID: 200, StartTimeMarker: "h1", CPUTimeSeconds: 2.8, RSSBytes: 64 << 20}
	insp.procs[201] = osProcSample{PID: 201, PPID: 200, PGID: 200, StartTimeMarker: "h1c", CPUTimeSeconds: 1.3, RSSBytes: 16 << 20}
	snap, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("frameTrue: %v", err)
	}
	if len(snap.GetHarnesses()) != 1 || !snap.GetHarnesses()[0].GetCpuSampleReady() {
		t.Fatalf("expected harness cpu ready, got %+v", snap.GetHarnesses())
	}
	// 200: +0.4s / (1s*4) = 10%; 201: +0.8s / (2s*4) = 10% -> tree = 20%
	if math.Abs(snap.GetHarnesses()[0].GetCpuPercent()-20.0) > 1e-6 {
		t.Fatalf("harness tree cpu = %f, want 20.0 (child baseline preserved)", snap.GetHarnesses()[0].GetCpuPercent())
	}

	// 4. 超过 30s 暂停后重采：基线过期，必须重置并返回 cpu_sample_ready=false。
	now = now.Add(35 * time.Second)
	insp.procs[100] = osProcSample{PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 5.0, RSSBytes: 32 << 20}
	insp.procs[200] = osProcSample{PID: 200, PPID: 100, PGID: 200, StartTimeMarker: "h1", CPUTimeSeconds: 10.0, RSSBytes: 64 << 20}
	insp.procs[201] = osProcSample{PID: 201, PPID: 200, PGID: 200, StartTimeMarker: "h1c", CPUTimeSeconds: 5.0, RSSBytes: 16 << 20}
	snapExpired, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("frameExpired: %v", err)
	}
	if snapExpired.GetHost().GetCpuSampleReady() || snapExpired.GetHarnesses()[0].GetCpuSampleReady() {
		t.Fatalf("expected expired baseline (>30s) to reset cpu_sample_ready=false")
	}

	// 5. Subscribe 并发 ctx 取消与显式 cancel 竞态回归（-race 下应零数据竞争）。
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancelCtx := context.WithCancel(context.Background())
			defer cancelCtx()
			_, unsub, err := s.Subscribe(ctx, 1000, false)
			if err != nil {
				return
			}
			go cancelCtx()
			unsub()
		}()
	}
	wg.Wait()
	if s.ActiveSubscriberCount() != 0 {
		t.Fatalf("expected 0 active subscribers after concurrent cancels, got %d", s.ActiveSubscriberCount())
	}
}

func TestSamplerLocalClientProcessesOwnershipAndDelta(t *testing.T) {
	now := time.Unix(1_700_002_000, 0)
	insp := &fakeOSInspector{
		host:       hostStaticInfo{OS: "windows", Arch: "amd64", LogicalCPUCores: 8, TotalMemoryBytes: 32 << 30, MemoryMetricKind: memMetricKindPrivateWorkingSet},
		daemonPGID: 100,
		procs: map[int]osProcSample{
			100: {PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", CPUTimeSeconds: 1.0, RSSBytes: 50 << 20},
			500: {PID: 500, PPID: 1, PGID: 500, StartTimeMarker: "desk-main", CPUTimeSeconds: 2.0, RSSBytes: 120 << 20, MemoryMetricKind: memMetricKindPrivateWorkingSet},
			501: {PID: 501, PPID: 500, PGID: 500, StartTimeMarker: "desk-gpu", CPUTimeSeconds: 1.0, RSSBytes: 80 << 20, MemoryMetricKind: memMetricKindPrivateWorkingSet},
			502: {PID: 502, PPID: 501, PGID: 500, StartTimeMarker: "desk-helper", CPUTimeSeconds: 0.5, RSSBytes: 12 << 20, MemoryMetricKind: memMetricKindPrivateWorkingSet},
			999: {PID: 999, PPID: 1, PGID: 999, StartTimeMarker: "other-user-proc", CPUTimeSeconds: 9.0, RSSBytes: 500 << 20},
		},
		ppidChildren: map[int][]int{
			500: {501},
			501: {502},
		},
	}
	s := NewSampler(SamplerConfig{
		daemonPID: 100,
		inspector: insp,
		NowFunc:   func() time.Time { return now },
	})

	// 首帧：仅允许调用方 500 及其子孙 501/502；无关进程 999 必须被静默过滤。
	resp1, err := s.SampleLocalClientProcesses(context.Background(), 500, []int{500, 501, 502, 999, 501})
	if err != nil {
		t.Fatalf("SampleLocalClientProcesses frame1: %v", err)
	}
	if len(resp1.GetSamples()) != 3 {
		t.Fatalf("expected 3 owned client samples (excluding 999 & dup), got %d", len(resp1.GetSamples()))
	}
	for _, item := range resp1.GetSamples() {
		if item.GetPid() == 999 {
			t.Fatal("security violation: sampled non-descendant PID 999")
		}
		if item.GetCpuSampleReady() {
			t.Fatalf("frame1 client sample pid=%d should have cpu_sample_ready=false", item.GetPid())
		}
		if !item.GetMemoryAvailable() || item.GetMemoryMetricKind() != memMetricKindPrivateWorkingSet {
			t.Fatalf("unexpected memory fields on pid=%d: %+v", item.GetPid(), item)
		}
	}

	// 第二帧推进 2 秒：502 CPU +0.8s / (2s * 8 cores) = 5.0%。
	now = now.Add(2 * time.Second)
	insp.procs[502] = osProcSample{PID: 502, PPID: 501, PGID: 500, StartTimeMarker: "desk-helper", CPUTimeSeconds: 1.3, RSSBytes: 14 << 20, MemoryMetricKind: memMetricKindPrivateWorkingSet}
	resp2, err := s.SampleLocalClientProcesses(context.Background(), 500, []int{500, 502})
	if err != nil {
		t.Fatalf("SampleLocalClientProcesses frame2: %v", err)
	}
	var gotHelper *corev1.LocalClientProcessSample
	for _, item := range resp2.GetSamples() {
		if item.GetPid() == 502 {
			gotHelper = item
		}
	}
	if gotHelper == nil || !gotHelper.GetCpuSampleReady() || math.Abs(gotHelper.GetCpuPercent()-5.0) > 1e-6 {
		t.Fatalf("unexpected helper sample frame2: %+v", gotHelper)
	}
}

func TestSamplerSupervisorMarkerMismatchWindowsSoftMaxFDsAndTruncation(t *testing.T) {
	now := time.Unix(1_700_003_000, 0)
	insp := &fakeOSInspector{
		host:       hostStaticInfo{OS: "windows", Arch: "amd64", LogicalCPUCores: 8, TotalMemoryBytes: 32 << 30, MemoryMetricKind: memMetricKindPrivateWorkingSet},
		daemonPGID: 100,
		procs: map[int]osProcSample{
			100: {PID: 100, PPID: 1, PGID: 100, StartTimeMarker: "d1", RSSBytes: 50 << 20, OpenFDs: 420},
			888: {PID: 888, PPID: 1, PGID: 888, StartTimeMarker: "reused-new-marker", RSSBytes: 300 << 20},
		},
	}

	// 构造超出 MaxHarnessInstances(128) 但未超过 MaxManagedProcesses(256) 的 134 个池化实例
	// （其中 1 个挂 20 个临时平台任务，验证真实节省数不受 16 上限截断）。
	const totalPoolCount = MaxHarnessInstances + 6
	snaps := make([]contracts.PooledHarnessSnapshot, 0, totalPoolCount)
	for i := 0; i < totalPoolCount; i++ {
		pid := 1000 + i
		insp.procs[pid] = osProcSample{
			PID:             pid,
			PPID:            100,
			PGID:            pid,
			StartTimeMarker: fmt.Sprintf("m-%d", pid),
			RSSBytes:        uint64(10+i) << 20,
			OpenFDs:         500,
		}
		h := contracts.PooledHarnessSnapshot{
			InstanceID:  fmt.Sprintf("pool:codex:%d", pid),
			ProviderID:  "codex",
			DisplayName: "Codex",
			Lifecycle:   corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_IDLE,
			PID:         pid,
			PGID:        pid,
			SoftMaxFDs:  1024, // Windows 下必须被抑制清零
		}
		if i == 0 {
			h.Lifecycle = corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_ACTIVE
			h.IsEphemeralPlatform = true
			h.EphemeralActiveCount = 20 // 真实并发 20 -> 节省 19 个进程（展示占位仅 16）
		}
		snaps = append(snaps, h)
	}

	sup, err := supervisor.NewProcessSupervisor("", "ep-test")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	mp, err := sup.TrackExternalProcess(888, 888, "pty", "", "stale-pty")
	if err != nil {
		t.Fatalf("TrackExternalProcess: %v", err)
	}
	mp.Record.StartTimeMarker = "old-expected-marker"

	s := NewSampler(SamplerConfig{
		daemonPID:  100,
		inspector:  insp,
		Supervisor: sup,
		Harnesses:  fakeHarnessProvider{snaps: snaps},
		NowFunc:    func() time.Time { return now },
	})

	snap, err := s.GetSnapshot(context.Background(), true)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	// 1. Supervisor StartTimeMarker 不匹配的 888 不应出现在进程表中。
	for _, p := range snap.GetProcesses() {
		if p.GetPid() == 888 {
			t.Fatal("reused PID 888 with mismatched StartTimeMarker must be excluded")
		}
	}
	// 2. 外部智能体截断标志独立：134 > 128 -> HarnessesTruncated=true，Processes(135 <= 256) -> ProcessesTruncated=false。
	if !snap.GetHarnessesTruncated() || snap.GetProcessesTruncated() || !snap.GetTruncated() {
		t.Fatalf("truncation flags = (h:%v, p:%v, all:%v), want (true, false, true)",
			snap.GetHarnessesTruncated(), snap.GetProcessesTruncated(), snap.GetTruncated())
	}
	if snap.GetTotalExternalHarnessCount() != totalPoolCount {
		t.Fatalf("total_external_harness_count = %d, want %d", snap.GetTotalExternalHarnessCount(), totalPoolCount)
	}
	// 3. 活跃的 1000 号实例（含 20 个临时任务）必须被保留且节省计数为 19；Windows SoftMaxFDs 必须为 0。
	if snap.GetPooledSavedProcessCount() != 19 {
		t.Fatalf("pooled_saved_process_count = %d, want 19 (uncapped ephemeral count)", snap.GetPooledSavedProcessCount())
	}
	foundActive := false
	for _, h := range snap.GetHarnesses() {
		if h.GetSoftMaxFds() != 0 {
			t.Fatalf("windows host must suppress SoftMaxFDs, got %d on %s", h.GetSoftMaxFds(), h.GetInstanceId())
		}
		if h.GetPid() == 1000 {
			foundActive = true
		}
	}
	if !foundActive {
		t.Fatal("active harness pid=1000 should be retained by priority truncation")
	}
}
