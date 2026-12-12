package daemon

import (
	"context"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const recapQuiet = 30 * time.Second

// WithSessionRecap 注入仅限会话回顾的授权入口。未配置时仍可读取、清除已有回顾。
func WithSessionRecap(r interface {
	PrepareSessionRecap(context.Context) (*platformai.Assistance, error)
}) PoolOption {
	return func(p *DaemonCorePool) {
		store, ok := p.store.(contracts.SessionRecapStore)
		if !ok || r == nil {
			return
		}
		p.recaps = &recapScheduler{
			ctx: p.reapCtx, store: store, notify: p.notifyRecap,
			states:  make(map[string]*recapState),
			prepare: func(ctx context.Context) (recapGrant, error) { return r.PrepareSessionRecap(ctx) },
		}
		context.AfterFunc(p.reapCtx, p.recaps.stop)
	}
}

type recapGrant interface {
	Valid(context.Context) bool
	GenerateSessionRecap(context.Context, *platformai.Recap, []platformai.VisibleTurn) (platformai.Recap, error)
}

type recapScheduler struct {
	ctx     context.Context
	store   contracts.SessionRecapStore
	prepare func(context.Context) (recapGrant, error)
	notify  func(string)
	mu      sync.Mutex // 仅保护内存调度状态，绝不在锁内读配置、访问数据库或推理。
	states  map[string]*recapState
}

type recapState struct {
	window           []*recapSource
	dropped          uint64
	timer            *time.Timer
	pending, running bool
}

type recapSource struct {
	seq   uint64
	turn  string
	ready chan struct{}
	grant recapGrant
}

func (s *recapScheduler) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, st := range s.states {
		if st.timer != nil {
			st.timer.Stop()
		}
	}
	clear(s.states)
}

func (s *recapScheduler) pause(id string) { s.cancelPending(id, false) }

// 回退和删除已在存储事务中失效，调度层只需释放旧锚点；在途任务仍占用单飞名额。
func (s *recapScheduler) cancelPending(id string, discard bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.states[id]; st != nil {
		if st.timer != nil {
			st.timer.Stop()
			st.timer = nil
		}
		st.pending = false
		if discard {
			st.window = nil
			st.dropped = 0
			if !st.running {
				delete(s.states, id)
			}
		}
	}
}

// enqueue 由 Actor 在落库后调用。仅保留本进程实际投递的最近六个锚点，不持有消息正文。
func (s *recapScheduler) enqueue(id, turn string, seq uint64) {
	if s.ctx.Err() != nil {
		return
	}
	src := &recapSource{seq: seq, turn: turn, ready: make(chan struct{})}
	s.mu.Lock()
	st := s.states[id]
	if st == nil {
		st = &recapState{}
		s.states[id] = st
	}
	if st.timer != nil {
		st.timer.Stop()
	}
	st.pending = false
	if len(st.window) == 6 {
		st.dropped = st.window[0].seq
		st.window = st.window[1:]
	}
	st.window = append(st.window, src)
	st.timer = time.AfterFunc(recapQuiet, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.states[id] != st || st.timer == nil || st.window[len(st.window)-1] != src {
			return
		}
		st.timer = nil
		st.pending = true
		s.startLocked(id, st)
	})
	s.mu.Unlock()
	go func() {
		defer close(src.ready)
		ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
		defer cancel()
		if grant, err := s.prepare(ctx); err == nil && ctx.Err() == nil {
			src.grant = grant
		}
	}()
}

func (s *recapScheduler) startLocked(id string, st *recapState) {
	if st.running || !st.pending || s.ctx.Err() != nil {
		return
	}
	st.pending = false
	st.running = true
	window := append([]*recapSource(nil), st.window...)
	dropped := st.dropped
	go func() {
		saved, disabled := s.generate(id, window, dropped)
		s.mu.Lock()
		defer s.mu.Unlock()
		st.running = false
		if saved || disabled || len(st.window) == 0 {
			last := window[len(window)-1].seq
			for len(st.window) > 0 && st.window[0].seq <= last {
				st.window = st.window[1:]
			}
			if st.dropped <= last {
				st.dropped = 0
			}
			if len(st.window) == 0 {
				delete(s.states, id)
				return
			}
		}
		s.startLocked(id, st)
	}()
}

func (s *recapScheduler) generate(id string, window []*recapSource, dropped uint64) (saved, disabled bool) {
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	latest := window[len(window)-1]
	seqs := make([]uint64, 0, len(window))
	for _, src := range window {
		select {
		case <-ctx.Done():
			return false, false
		case <-src.ready:
		}
		if src.grant == nil || !src.grant.Valid(ctx) {
			seqs = seqs[:0]
			dropped = 0
			continue
		}
		seqs = append(seqs, src.seq)
	}
	if len(seqs) == 0 {
		return false, true
	}
	input, err := s.store.LoadSessionRecapInput(ctx, id, seqs)
	if err != nil || input == nil || len(input.Turns) == 0 {
		return false, false
	}
	previous, turns, partial := recapMaterial(input)
	result, err := latest.grant.GenerateSessionRecap(ctx, previous, turns)
	if err != nil || ctx.Err() != nil || len(result.Done)+len(result.Next)+len(result.Blockers) == 0 {
		return false, false
	}
	if !latest.grant.Valid(ctx) || ctx.Err() != nil {
		return false, true
	}
	recap := &corev1.SessionRecap{
		ThroughSeq: latest.seq, ThroughTurnId: latest.turn,
		GeneratedUnixMs: time.Now().UnixMilli(),
		Partial:         partial || dropped > input.Previous.GetThroughSeq(),
		Done:            result.Done, Next: result.Next, Blockers: result.Blockers,
	}
	saved, err = s.store.SaveSessionRecap(ctx, id, input.Generation, recap)
	if err == nil && saved {
		s.notify(id)
		return true, false
	}
	return false, false
}

// 按 Unicode 字符计数，先保留上一版，再由近及远填充完整问答；末轮过长时为回答留出空间。
func recapMaterial(input *contracts.SessionRecapInput) (*platformai.Recap, []platformai.VisibleTurn, bool) {
	remaining := 8000
	var previous *platformai.Recap
	if p := input.Previous; p != nil {
		previous = &platformai.Recap{Done: p.Done, Next: p.Next, Blockers: p.Blockers}
		for _, list := range [][]string{p.Done, p.Next, p.Blockers} {
			for _, item := range list {
				remaining -= utf8.RuneCountInString(item)
			}
		}
	}
	turns := make([]platformai.VisibleTurn, len(input.Turns))
	for i := len(turns) - 1; i >= 0; i-- {
		t := input.Turns[i]
		// CommitTurnTx 保存的是添加 FormatContextDeltaPrefix 后的有效提示。
		if strings.HasPrefix(t.User, "【本轮上下文变更：用户") {
			_, t.User, _ = strings.Cut(t.User, "】\n\n")
		}
		u, a := utf8.RuneCountInString(t.User), utf8.RuneCountInString(t.Assistant)
		if u+a > remaining {
			if i < len(turns)-1 {
				return previous, turns[i+1:], true
			}
			userLimit := min(u, max(remaining/2, remaining-a))
			turns[i] = platformai.VisibleTurn{User: recapPrefix(t.User, userLimit), Assistant: recapPrefix(t.Assistant, remaining-userLimit)}
			return previous, turns[i:], true
		}
		turns[i] = platformai.VisibleTurn{User: t.User, Assistant: t.Assistant}
		remaining -= u + a
	}
	return previous, turns, input.Previous.GetPartial()
}

func recapPrefix(text string, n int) string {
	for i := range text {
		if n <= 0 {
			return text[:i]
		}
		n--
	}
	return text
}

func (p *DaemonCorePool) notifyRecap(id string) {
	if p.noticeBus != nil {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{SessionId: id, Action: "recap_updated"})
	}
}

// ClearSessionRecap 不唤醒会话；即使后台生成已关闭也可清除。
func (s *SessionServer) ClearSessionRecap(ctx context.Context, req *corev1.ClearSessionRecapRequest) (*corev1.ClearSessionRecapResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	id := strings.TrimSpace(req.GetSessionId())
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	store, ok := s.pool.store.(contracts.SessionRecapStore)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "recap store unavailable")
	}
	if err := store.ClearSessionRecap(ctx, id); err != nil {
		return nil, mapDomainError(err)
	}
	s.pool.notifyRecap(id)
	return &corev1.ClearSessionRecapResponse{}, nil
}
