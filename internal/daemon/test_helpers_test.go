//go:build unix

package daemon

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/metadata"
)

// ==============================
// 模拟 Harness 与工作区测试夹具
// ==============================

type mockHarnessSession struct {
	kind           corev1.HarnessKind                                                                     // 模拟的 Harness 类型
	caps           *corev1.HarnessCapabilities                                                            // 声明的能力开关
	events         chan contracts.CanonicalEvent                                                          // 规范事件注入通道
	startTurnCount atomic.Int32                                                                           // 记录 StartTurn 被调用次数，用于幂等验证
	resolveCount   atomic.Int32                                                                           // 记录 ResolveApproval 被调用次数，用于仲裁验证
	onStartTurn    func(ctx context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) // 可选回合回调
}

func newMockHarnessSession(kind corev1.HarnessKind, caps *corev1.HarnessCapabilities) *mockHarnessSession {
	return &mockHarnessSession{
		kind:   kind,
		caps:   caps,
		events: make(chan contracts.CanonicalEvent, 1024),
	}
}

func (h *mockHarnessSession) Kind() corev1.HarnessKind                  { return h.kind }
func (h *mockHarnessSession) Capabilities() *corev1.HarnessCapabilities { return h.caps }
func (h *mockHarnessSession) ExternalSessionID() string                 { return "ext-1" }
func (h *mockHarnessSession) Events() <-chan contracts.CanonicalEvent   { return h.events }
func (h *mockHarnessSession) Close(_ context.Context) error             { return nil }
func (h *mockHarnessSession) Steer(_ context.Context, _ string) error {
	if !h.caps.GetSupportsSteer() {
		return contracts.ErrUnsupported
	}
	return nil
}
func (h *mockHarnessSession) FollowUp(_ context.Context, _ string) error {
	if !h.caps.GetSupportsFollowUp() {
		return contracts.ErrUnsupported
	}
	return nil
}
func (h *mockHarnessSession) Interrupt(_ context.Context, _ string, _ string) error { return nil }
func (h *mockHarnessSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	h.resolveCount.Add(1)
	return nil
}
func (h *mockHarnessSession) StartTurn(ctx context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	h.startTurnCount.Add(1)
	if h.onStartTurn != nil {
		go h.onStartTurn(ctx, in, func(ev contracts.CanonicalEvent) {
			h.events <- ev
		})
	}
	return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: "ext-1"}, nil
}

type mockHarnessProvider struct {
	mu      sync.Mutex                                                  // 保护 last 字段
	factory func(opts contracts.OpenSessionOptions) *mockHarnessSession // 构造会话替身的工厂函数
	last    *mockHarnessSession                                         // 最近打开的会话替身
}

func (p *mockHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{
		{
			Kind:         corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			Id:           "bamboo",
			DisplayName:  "Bamboo",
			Available:    true,
			Capabilities: &corev1.HarnessCapabilities{SupportsSteer: true, SupportsFollowUp: true, SupportsCheckpointUndo: true},
		},
	}, nil
}

func (p *mockHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	sess := p.factory(opts)
	p.last = sess
	return sess, nil
}

type mockWorkspace struct {
	contracts.WorkspaceManager
	dirty   bool // 控制 IsDirty 返回的脏工作区状态
	removed bool // 记录 RemoveWorktree 是否被触发
}

func (w *mockWorkspace) ValidateRoot(_ context.Context, root string) (string, error) {
	return root, nil
}
func (w *mockWorkspace) CompleteMention(_ context.Context, _, _ string, _ uint32) ([]*corev1.MentionCandidate, error) {
	return nil, nil
}
func (w *mockWorkspace) GitStatus(_ context.Context, _ string) (*corev1.GetGitStatusResponse, error) {
	return &corev1.GetGitStatusResponse{}, nil
}
func (w *mockWorkspace) ListWorktrees(_ context.Context, _ string) ([]*corev1.WorktreeInfo, error) {
	return nil, nil
}
func (w *mockWorkspace) CreateWorktree(_ context.Context, root, branch, _, _ string) (*corev1.WorktreeInfo, error) {
	safeBranch := strings.ReplaceAll(strings.TrimSpace(branch), "/", "-")
	wtDir := filepath.Join(filepath.Dir(root), ".verdor-worktrees", "wt-"+safeBranch)
	_ = os.MkdirAll(wtDir, 0o700)
	if resolved, err := filepath.EvalSymlinks(wtDir); err == nil {
		wtDir = resolved
	}
	return &corev1.WorktreeInfo{Path: wtDir, Branch: branch}, nil
}
func (w *mockWorkspace) RemoveWorktree(_ context.Context, _, _ string, _ bool) error {
	w.removed = true
	return nil
}
func (w *mockWorkspace) IsDirty(_ context.Context, _ string) (bool, error) { return w.dirty, nil }
func (w *mockWorkspace) ListSkills(_ context.Context, _ string) ([]*corev1.SkillInfo, error) {
	return nil, nil
}
func (w *mockWorkspace) ScanLocalSkills(_ context.Context, _ string) ([]*corev1.LocalSkillCandidate, error) {
	return nil, nil
}
func (w *mockWorkspace) ImportSkill(_ context.Context, _ *corev1.ImportSkillRequest) (*corev1.ImportSkillResponse, error) {
	return &corev1.ImportSkillResponse{}, nil
}

// ==============================
// 模拟订阅流与上下文夹具
// ==============================

type fakeSessionStream struct {
	corev1.SessionService_WatchSessionServer
	ctx     context.Context                 // 流上下文
	blockCh chan struct{}                   // 非 nil 时除附着与缺口帧外均阻塞 Send，用于模拟慢消费者
	mu      sync.Mutex                      // 保护 frames 切片
	frames  []*corev1.SessionServerFrame    // 已录制的输出帧列表
	recvCh  chan *corev1.SessionServerFrame // 供测试按序接收帧的通道
}

func newFakeSessionStream(ctx context.Context, blocking bool) *fakeSessionStream {
	var bch chan struct{}
	if blocking {
		bch = make(chan struct{})
	}
	return &fakeSessionStream{
		ctx:     ctx,
		blockCh: bch,
		recvCh:  make(chan *corev1.SessionServerFrame, 2048),
	}
}

func (s *fakeSessionStream) Context() context.Context { return s.ctx }

func (s *fakeSessionStream) Send(f *corev1.SessionServerFrame) error {
	// 放行 WatchAttachedEvent 与 StreamGapEvent，使慢消费者能够先完成附着与断路验证。
	if s.blockCh != nil && f.GetWatchAttached() == nil && f.GetStreamGap() == nil {
		select {
		case <-s.blockCh:
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
	}
	s.mu.Lock()
	s.frames = append(s.frames, f)
	s.mu.Unlock()
	select {
	case s.recvCh <- f:
	default:
	}
	return nil
}

func withClient(ctx context.Context, kind, id string) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs(
		contracts.MetadataClientKind, kind,
		contracts.MetadataClientID, id,
	))
}
