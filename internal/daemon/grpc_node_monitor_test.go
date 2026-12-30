package daemon

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type stubRuntimeMonitor struct {
	mu             sync.Mutex
	lastInclude    bool
	lastInterval   uint32
	lastCallerPID  int
	lastClientPIDs []int
	canceled       atomic.Bool
	snap           *corev1.RuntimeMonitorSnapshot
	streamSnaps    []*corev1.RuntimeMonitorSnapshot
	localResp      *corev1.SampleLocalClientProcessesResponse
}

func (m *stubRuntimeMonitor) SampleLocalClientProcesses(_ context.Context, callerPID int, pids []int) (*corev1.SampleLocalClientProcessesResponse, error) {
	m.mu.Lock()
	m.lastCallerPID = callerPID
	m.lastClientPIDs = append([]int(nil), pids...)
	resp := m.localResp
	m.mu.Unlock()
	if resp == nil {
		resp = &corev1.SampleLocalClientProcessesResponse{}
	}
	return resp, nil
}

func (m *stubRuntimeMonitor) GetSnapshot(_ context.Context, includeChildProcesses bool) (*corev1.RuntimeMonitorSnapshot, error) {
	m.mu.Lock()
	m.lastInclude = includeChildProcesses
	snap := m.snap
	m.mu.Unlock()
	return snap, nil
}

func (m *stubRuntimeMonitor) Subscribe(ctx context.Context, intervalMs uint32, includeChildProcesses bool) (<-chan *corev1.RuntimeMonitorSnapshot, func(), error) {
	m.mu.Lock()
	m.lastInterval = intervalMs
	m.lastInclude = includeChildProcesses
	items := append([]*corev1.RuntimeMonitorSnapshot(nil), m.streamSnaps...)
	m.mu.Unlock()

	ch := make(chan *corev1.RuntimeMonitorSnapshot, len(items))
	for _, s := range items {
		ch <- s
	}
	close(ch)
	cancel := func() { m.canceled.Store(true) }
	return ch, cancel, nil
}

type fakeWatchMonitorStream struct {
	grpc.ServerStream
	ctx  context.Context
	sent []*corev1.RuntimeMonitorSnapshot
}

func (s *fakeWatchMonitorStream) Context() context.Context       { return s.ctx }
func (s *fakeWatchMonitorStream) SetHeader(metadata.MD) error    { return nil }
func (s *fakeWatchMonitorStream) SendHeader(metadata.MD) error   { return nil }
func (s *fakeWatchMonitorStream) SetTrailer(metadata.MD)         {}
func (s *fakeWatchMonitorStream) Send(m *corev1.RuntimeMonitorSnapshot) error {
	s.sent = append(s.sent, m)
	return nil
}

func TestNodeServerRuntimeMonitorRPCs(t *testing.T) {
	// 未注入 RuntimeMonitor 时，两个 RPC 均须诚实返回 Unimplemented。
	unwired := NewNodeServer(NodeServerConfig{})
	if _, err := unwired.GetRuntimeMonitorSnapshot(context.Background(), &corev1.GetRuntimeMonitorSnapshotRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("unwired GetRuntimeMonitorSnapshot code = %v, want Unimplemented", status.Code(err))
	}
	if err := unwired.WatchRuntimeMonitor(&corev1.WatchRuntimeMonitorRequest{}, &fakeWatchMonitorStream{ctx: context.Background()}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("unwired WatchRuntimeMonitor code = %v, want Unimplemented", status.Code(err))
	}

	stub := &stubRuntimeMonitor{
		snap: &corev1.RuntimeMonitorSnapshot{SampledUnixMs: 12345},
		streamSnaps: []*corev1.RuntimeMonitorSnapshot{
			{SampledUnixMs: 1001},
			{SampledUnixMs: 2002},
		},
	}
	srv := NewNodeServer(NodeServerConfig{RuntimeMonitor: stub})

	resp, err := srv.GetRuntimeMonitorSnapshot(context.Background(), &corev1.GetRuntimeMonitorSnapshotRequest{IncludeChildProcesses: false})
	if err != nil {
		t.Fatalf("GetRuntimeMonitorSnapshot: %v", err)
	}
	if resp.GetSnapshot().GetSampledUnixMs() != 12345 {
		t.Fatalf("unexpected snapshot: %+v", resp.GetSnapshot())
	}
	if stub.lastInclude {
		t.Fatal("expected IncludeChildProcesses=false to be forwarded")
	}

	stream := &fakeWatchMonitorStream{ctx: context.Background()}
	if err := srv.WatchRuntimeMonitor(&corev1.WatchRuntimeMonitorRequest{IntervalMs: 1500, IncludeChildProcesses: true}, stream); err != nil {
		t.Fatalf("WatchRuntimeMonitor: %v", err)
	}
	if len(stream.sent) != 2 || stream.sent[0].GetSampledUnixMs() != 1001 || stream.sent[1].GetSampledUnixMs() != 2002 {
		t.Fatalf("unexpected streamed snapshots: %+v", stream.sent)
	}
	if !stub.canceled.Load() {
		t.Fatal("expected WatchRuntimeMonitor to invoke subscribe cancel on exit")
	}

	// SampleLocalClientProcesses 安全护栏：远端来源与未核验对端一律拒绝，仅放行已核验本机 UDS。
	if _, err := srv.SampleLocalClientProcesses(context.Background(), &corev1.SampleLocalClientProcessesRequest{Pids: []int32{100}}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("missing origin code = %v, want PermissionDenied", status.Code(err))
	}
	remoteCtx := contracts.WithRequestOrigin(context.Background(), contracts.OriginDirectTLS)
	if _, err := srv.SampleLocalClientProcesses(remoteCtx, &corev1.SampleLocalClientProcessesRequest{Pids: []int32{100}}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("remote origin code = %v, want PermissionDenied", status.Code(err))
	}
	localNoPeer := contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)
	if _, err := srv.SampleLocalClientProcesses(localNoPeer, &corev1.SampleLocalClientProcessesRequest{Pids: []int32{100}}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unverified local peer code = %v, want PermissionDenied", status.Code(err))
	}
	stub.localResp = &corev1.SampleLocalClientProcessesResponse{
		Os:               "darwin",
		MemoryMetricKind: "phys_footprint",
		Samples:          []*corev1.LocalClientProcessSample{{Pid: 500, MemoryBytes: 1024, MemoryAvailable: true}},
	}
	localVerified := contracts.WithLocalPeerInfo(localNoPeer, contracts.LocalPeerInfo{PID: 500, Verified: true})
	localResp, err := srv.SampleLocalClientProcesses(localVerified, &corev1.SampleLocalClientProcessesRequest{Pids: []int32{500, 501}})
	if err != nil {
		t.Fatalf("SampleLocalClientProcesses local verified: %v", err)
	}
	if stub.lastCallerPID != 500 || len(stub.lastClientPIDs) != 2 || localResp.GetMemoryMetricKind() != "phys_footprint" {
		t.Fatalf("unexpected local sampling forwarding: caller=%d pids=%v resp=%+v", stub.lastCallerPID, stub.lastClientPIDs, localResp)
	}
}

type stubTopLevelCounterStore struct {
	contracts.Store
	mu    sync.Mutex
	total uint32
	calls int
}

func (s *stubTopLevelCounterStore) CountUnarchivedTopLevelSessions(_ context.Context) (uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return s.total, nil
}

func TestPoolDormantTopLevelSessionsZeroUnderflowWithSubSessions(t *testing.T) {
	st := &stubTopLevelCounterStore{total: 2}
	pool := &DaemonCorePool{
		store:  st,
		actors: make(map[string]*SessionActor),
	}

	// 注入 1 个未归档顶层会话 + 3 个活跃派生 SubSession + 1 个已归档顶层会话（总 Actor=5，大于顶层库总数 2）。
	pool.actors["top-1"] = &SessionActor{
		sessionID:         "top-1",
		subSessionDepth:   0,
		harnessKindMirror: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		providerIDMirror:  "bamboo",
	}
	pool.actors["archived-1"] = &SessionActor{
		sessionID:         "archived-1",
		subSessionDepth:   0,
		archivedMirror:    true,
		harnessKindMirror: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		providerIDMirror:  "bamboo",
	}
	for _, id := range []string{"sub-1", "sub-2", "sub-3"} {
		pool.actors[id] = &SessionActor{
			sessionID:         id,
			parentSessionID:   "top-1",
			subSessionDepth:   1,
			harnessKindMirror: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			providerIDMirror:  "bamboo",
		}
	}

	stats := pool.SnapshotRuntimePoolStats(context.Background())
	if len(stats.ActiveActors) != 5 {
		t.Fatalf("active actors = %d, want 5", len(stats.ActiveActors))
	}
	// 库中未归档顶层=2，活跃未归档顶层=1（仅 top-1），休眠应精确为 1，绝不因 3 个 SubSession 下溢！
	if stats.DormantTopLevelSessions != 1 {
		t.Fatalf("DormantTopLevelSessions = %d, want 1", stats.DormantTopLevelSessions)
	}

	// 5 秒内二次查询命中内存缓存，不重复查库。
	_ = pool.SnapshotRuntimePoolStats(context.Background())
	if st.calls != 1 {
		t.Fatalf("expected 5s cache hit (calls=1), got %d", st.calls)
	}

	// 主动失效后且库中返回 0（模拟极端并发短时差值 < 0），仍须安全钳位为 0 而非 uint32 下溢。
	st.mu.Lock()
	st.total = 0
	st.mu.Unlock()
	pool.invalidateUnarchivedTopLevelCount()
	stats2 := pool.SnapshotRuntimePoolStats(context.Background())
	if stats2.DormantTopLevelSessions != 0 {
		t.Fatalf("expected clamped 0 without uint32 underflow, got %d", stats2.DormantTopLevelSessions)
	}
	if st.calls != 2 {
		t.Fatalf("expected cache miss after invalidation (calls=2), got %d", st.calls)
	}

	// 模拟 TTL 过期自动重查。
	pool.unarchivedCountMu.Lock()
	pool.unarchivedCountAt = time.Now().Add(-10 * time.Second)
	pool.unarchivedCountMu.Unlock()
	_ = pool.SnapshotRuntimePoolStats(context.Background())
	if st.calls != 3 {
		t.Fatalf("expected cache refresh after TTL expiry (calls=3), got %d", st.calls)
	}
}
