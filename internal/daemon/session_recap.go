package daemon

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出会话回顾装配选项与 RPC 入口
// ==============================

// WithSessionRecap 注入仅限会话回顾的授权入口。未配置时仍可读取与清除已有回顾（design/0053、design/0067）。
func WithSessionRecap(r interface {
	PrepareSessionRecap(context.Context) (*platformai.Assistance, error)
}) PoolOption {
	return func(p *DaemonCorePool) {
		store, ok := p.store.(contracts.SessionRecapStore)
		if !ok || r == nil {
			return
		}
		var recordSkip func(trigger, errorCode, message string)
		if recorder, ok := r.(platformActivityRecorder); ok {
			recordSkip = func(trigger, errorCode, message string) {
				recorder.RecordActivity(platformai.ActivityRecord{
					Feature:   platformai.FeatureSessionRecap,
					Status:    "skipped",
					Trigger:   trigger,
					ErrorCode: errorCode,
					Message:   message,
				})
			}
		}
		p.recaps = &recapScheduler{
			ctx:        p.reapCtx,
			store:      store,
			notify:     p.notifyRecap,
			recordSkip: recordSkip,
			states:     make(map[string]*recapState),
			statuses:   make(map[string]*corev1.SessionRecapStatus),
			epochs:     make(map[string]uint64),
			prepare:    func(ctx context.Context) (recapGrant, error) { return r.PrepareSessionRecap(ctx) },
		}
		context.AfterFunc(p.reapCtx, p.recaps.stop)
	}
}

// RefreshSessionRecap 按需立即生成或刷新任意顶层主会话的独立回顾（支持存量老会话），
// 并在同会话已有在途生成任务时单飞复用以防重复扣费（design/0067）。
func (p *DaemonCorePool) RefreshSessionRecap(ctx context.Context, req *corev1.RefreshSessionRecapRequest) (*corev1.RefreshSessionRecapResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	refreshStore, ok := p.store.(contracts.SessionRecapRefreshStore)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "recap refresh store unavailable")
	}
	if p.recaps == nil {
		return nil, status.Error(codes.FailedPrecondition, "session recap capability unavailable")
	}
	id := strings.TrimSpace(req.GetSessionId())
	rec, err := p.store.GetSession(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if rec.ParentSessionID != "" || rec.SubSessionDepth != 0 {
		return nil, status.Error(codes.FailedPrecondition, "session recap is only supported for top-level sessions")
	}
	if rec.ArchivedUnixMs != 0 {
		return nil, status.Error(codes.FailedPrecondition, "archived session is read-only")
	}
	return p.recaps.refresh(ctx, id, refreshStore)
}

// RefreshSessionRecap 按需立即生成或刷新指定顶层主会话的独立回顾，委托给 [DaemonCorePool.RefreshSessionRecap]。
func (s *SessionServer) RefreshSessionRecap(ctx context.Context, req *corev1.RefreshSessionRecapRequest) (*corev1.RefreshSessionRecapResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.RefreshSessionRecap(ctx, req)
}

// ClearSessionRecap 幂等清除指定会话的独立回顾并重置内存状态为 IDLE；不唤醒会话，即使后台生成已关闭也可清除。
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
	s.pool.recaps.markCleared(id)
	s.pool.notifyRecap(id)
	return &corev1.ClearSessionRecapResponse{}, nil
}

// ==============================
// 私有回顾调度器、状态追踪与预算裁剪
// ==============================

const (
	// recapQuiet 是主会话回合结算后的默认静默防抖时长（design/0067 §3.2）。
	recapQuiet = 6 * time.Second
	// recapGenerateTimeout 是单次会话回顾推理与写回的超时上限（design/0067 §3.2）。
	recapGenerateTimeout = 20 * time.Second
	// recapPrepareTimeout 是入队时异步校验授权与指纹的超时上限。
	recapPrepareTimeout = 10 * time.Second
)

type recapGrant interface {
	Valid(context.Context) bool
	GenerateSessionRecap(context.Context, *platformai.Recap, []platformai.VisibleTurn) (platformai.Recap, error)
}

type recapScheduler struct {
	ctx        context.Context
	store      contracts.SessionRecapStore
	prepare    func(context.Context) (recapGrant, error)
	notify     func(string)
	recordSkip func(trigger, errorCode, message string)
	quiet      time.Duration // 测试可覆盖；<=0 时使用 recapQuiet
	timeout    time.Duration // 测试可覆盖；<=0 时使用 recapGenerateTimeout

	mu       sync.Mutex // 仅保护内存调度与状态镜像，绝不在锁内读配置、访问数据库或推理。
	states   map[string]*recapState
	statuses map[string]*corev1.SessionRecapStatus
	epochs   map[string]uint64
}

type recapState struct {
	window           []*recapSource
	dropped          uint64
	timer            *time.Timer
	pending, running bool
	inflight         *recapFlight
}

type recapFlight struct {
	done   chan struct{}
	recap  *corev1.SessionRecap
	status *corev1.SessionRecapStatus
	err    error
}

type recapSource struct {
	seq   uint64
	turn  string
	ready chan struct{}
	grant recapGrant
}

type recapGenerateResult struct {
	saved    bool
	disabled bool
	recap    *corev1.SessionRecap
	status   *corev1.SessionRecapStatus
	err      error
}

func (s *recapScheduler) quietDuration() time.Duration {
	if s != nil && s.quiet > 0 {
		return s.quiet
	}
	return recapQuiet
}

func (s *recapScheduler) generateTimeout() time.Duration {
	if s != nil && s.timeout > 0 {
		return s.timeout
	}
	return recapGenerateTimeout
}

func (s *recapScheduler) stop() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, st := range s.states {
		if st.timer != nil {
			st.timer.Stop()
		}
	}
	clear(s.states)
	clear(s.statuses)
	clear(s.epochs)
}

func (s *recapScheduler) pause(id string) { s.cancelPending(id, false) }

// Status 返回指定会话当前的回顾运行态镜像；无内存态时按数据库是否已有回顾推导 READY 或 IDLE。
func (s *recapScheduler) Status(id string, hasRecap bool) *corev1.SessionRecapStatus {
	if s != nil {
		s.mu.Lock()
		st := cloneRecapStatus(s.statuses[id])
		s.mu.Unlock()
		if st != nil {
			return st
		}
	}
	if hasRecap {
		return &corev1.SessionRecapStatus{
			State: corev1.SessionRecapState_SESSION_RECAP_STATE_READY,
		}
	}
	return &corev1.SessionRecapStatus{
		State: corev1.SessionRecapState_SESSION_RECAP_STATE_IDLE,
	}
}

// markCleared 在 ClearSessionRecap 落库后取消待执行防抖、递增隔离代次并重置内存态为 IDLE（调用方负责 notifyRecap）。
func (s *recapScheduler) markCleared(id string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.cancelPendingLocked(id, true)
	if s.epochs == nil {
		s.epochs = make(map[string]uint64)
	}
	s.epochs[id]++
	if s.statuses == nil {
		s.statuses = make(map[string]*corev1.SessionRecapStatus)
	}
	s.statuses[id] = &corev1.SessionRecapStatus{
		State:         corev1.SessionRecapState_SESSION_RECAP_STATE_IDLE,
		UpdatedUnixMs: time.Now().UnixMilli(),
	}
	s.mu.Unlock()
}

// deleteSession 在会话被彻底删除后清理调度器内存状态，防止长期运行产生映射泄漏。
func (s *recapScheduler) deleteSession(id string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.cancelPendingLocked(id, true)
	delete(s.statuses, id)
	delete(s.epochs, id)
	s.mu.Unlock()
}

// 回退和删除已在存储事务中失效，调度层只需释放旧锚点并重置待调度态；在途任务仍占用单飞名额。
func (s *recapScheduler) cancelPending(id string, discard bool) {
	if s == nil {
		return
	}
	notify := false
	s.mu.Lock()
	notify = s.cancelPendingLocked(id, discard)
	if discard {
		if s.epochs == nil {
			s.epochs = make(map[string]uint64)
		}
		s.epochs[id]++
		if s.statuses == nil {
			s.statuses = make(map[string]*corev1.SessionRecapStatus)
		}
		s.statuses[id] = &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_IDLE,
			UpdatedUnixMs: time.Now().UnixMilli(),
		}
	}
	s.mu.Unlock()
	if notify && s.notify != nil {
		s.notify(id)
	}
}

func (s *recapScheduler) cancelPendingLocked(id string, discard bool) bool {
	notify := false
	if st := s.states[id]; st != nil {
		if st.timer != nil {
			st.timer.Stop()
			st.timer = nil
		}
		st.pending = false
		if !st.running && s.statuses[id] != nil && s.statuses[id].GetState() == corev1.SessionRecapState_SESSION_RECAP_STATE_SCHEDULED {
			s.statuses[id] = &corev1.SessionRecapStatus{
				State:         corev1.SessionRecapState_SESSION_RECAP_STATE_IDLE,
				UpdatedUnixMs: time.Now().UnixMilli(),
			}
			notify = true
		}
		if discard {
			st.window = nil
			st.dropped = 0
			if !st.running {
				delete(s.states, id)
			}
		}
	}
	return notify
}

// enqueue 由 Actor 在落库后调用。仅保留本进程实际投递的最近六个锚点，不持有消息正文。
func (s *recapScheduler) enqueue(id, turn string, seq uint64) {
	if s == nil || s.ctx.Err() != nil {
		return
	}
	src := &recapSource{seq: seq, turn: turn, ready: make(chan struct{})}
	s.mu.Lock()
	if s.states == nil {
		s.states = make(map[string]*recapState)
	}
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
	epoch := s.epochs[id]
	st.timer = time.AfterFunc(s.quietDuration(), func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.states[id] != st || st.timer == nil || len(st.window) == 0 || st.window[len(st.window)-1] != src {
			return
		}
		st.timer = nil
		st.pending = true
		s.startLocked(id, st)
	})
	s.mu.Unlock()

	go func() {
		defer close(src.ready)
		ctx, cancel := context.WithTimeout(s.ctx, recapPrepareTimeout)
		defer cancel()
		grant, err := s.prepare(ctx)
		if err != nil || grant == nil || ctx.Err() != nil {
			return
		}
		src.grant = grant

		// 仅当授权通过且本锚点仍在等待防抖定时器时宣告 SCHEDULED，避免能力关闭时向前端广播虚假调度态。
		notify := false
		s.mu.Lock()
		if s.states[id] == st && s.epochs[id] == epoch && !st.running && st.timer != nil && len(st.window) > 0 && st.window[len(st.window)-1] == src {
			if s.statuses == nil {
				s.statuses = make(map[string]*corev1.SessionRecapStatus)
			}
			s.statuses[id] = &corev1.SessionRecapStatus{
				State:         corev1.SessionRecapState_SESSION_RECAP_STATE_SCHEDULED,
				UpdatedUnixMs: time.Now().UnixMilli(),
			}
			notify = true
		}
		s.mu.Unlock()
		if notify && s.notify != nil {
			s.notify(id)
		}
	}()
}

func (s *recapScheduler) startLocked(id string, st *recapState) {
	if st.running || !st.pending || s.ctx.Err() != nil {
		return
	}
	if len(st.window) == 0 {
		st.pending = false
		return
	}
	st.pending = false
	st.running = true
	flight := &recapFlight{done: make(chan struct{})}
	st.inflight = flight
	window := append([]*recapSource(nil), st.window...)
	dropped := st.dropped
	epoch := s.epochs[id]
	go func() {
		res := s.generate(id, window, dropped, epoch)
		notifyScheduled := false
		s.mu.Lock()
		st.running = false
		st.inflight = nil
		flight.recap = cloneSessionRecap(res.recap)
		flight.status = cloneRecapStatus(res.status)
		flight.err = res.err
		close(flight.done)

		if res.saved || res.disabled || len(st.window) == 0 {
			last := window[len(window)-1].seq
			for len(st.window) > 0 && st.window[0].seq <= last {
				st.window = st.window[1:]
			}
			if st.dropped <= last {
				st.dropped = 0
			}
			if len(st.window) == 0 && st.timer == nil {
				delete(s.states, id)
				s.mu.Unlock()
				return
			}
		}
		// 若本轮因被后续新回合取代而未写盘，且后续回合正在等待防抖，切回 SCHEDULED 避免状态停留在 GENERATING。
		if !res.saved && !res.disabled && res.status == nil && s.epochs[id] == epoch && st.timer != nil {
			if s.statuses == nil {
				s.statuses = make(map[string]*corev1.SessionRecapStatus)
			}
			s.statuses[id] = &corev1.SessionRecapStatus{
				State:         corev1.SessionRecapState_SESSION_RECAP_STATE_SCHEDULED,
				UpdatedUnixMs: time.Now().UnixMilli(),
			}
			notifyScheduled = true
		}
		s.startLocked(id, st)
		s.mu.Unlock()
		if notifyScheduled && s.notify != nil {
			s.notify(id)
		}
	}()
}

func (s *recapScheduler) generate(id string, window []*recapSource, dropped, epoch uint64) recapGenerateResult {
	ctx, cancel := context.WithTimeout(s.ctx, s.generateTimeout())
	defer cancel()
	latest := window[len(window)-1]
	seqs := make([]uint64, 0, len(window))
	for _, src := range window {
		select {
		case <-ctx.Done():
			return recapGenerateResult{}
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
		return recapGenerateResult{disabled: true}
	}
	input, err := s.store.LoadSessionRecapInput(ctx, id, seqs)
	if err != nil || input == nil || len(input.Turns) == 0 {
		return recapGenerateResult{}
	}
	if !s.setStatusIfEpoch(id, epoch, &corev1.SessionRecapStatus{
		State:         corev1.SessionRecapState_SESSION_RECAP_STATE_GENERATING,
		UpdatedUnixMs: time.Now().UnixMilli(),
	}) {
		return recapGenerateResult{}
	}

	previous, turns, partial := recapMaterial(input)
	result, err := latest.grant.GenerateSessionRecap(ctx, previous, turns)
	if s.ctx.Err() != nil {
		return recapGenerateResult{}
	}
	if !latest.grant.Valid(ctx) || errors.Is(err, contracts.ErrCapabilityDisabled) {
		s.restoreNonGeneratingStatusIfEpoch(id, epoch, input.Previous)
		return recapGenerateResult{disabled: true}
	}
	if err == nil && ctx.Err() == nil && len(result.Done)+len(result.Next)+len(result.Blockers) == 0 {
		// 简短寒暄或尚无实质推进时模型可能合法返回三空数组；后台自动回顾优雅跳过而非弹出红色错误条。
		slog.Info("session recap skipped empty output", "session_id", id, "trigger", "auto")
		if s.recordSkip != nil {
			s.recordSkip("auto", "empty_recap", "本轮对话暂无可提炼的进展要点")
		}
		s.restoreNonGeneratingStatusIfEpoch(id, epoch, input.Previous)
		return recapGenerateResult{saved: true, recap: input.Previous, status: s.Status(id, input.Previous != nil)}
	}
	if err != nil || ctx.Err() != nil {
		code, msg := classifyRecapError(err, ctx.Err())
		slog.Warn("session recap generation failed",
			"session_id", id,
			"trigger", "auto",
			"error_code", code,
			"err", err,
		)
		failStatus := &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_FAILED,
			UpdatedUnixMs: time.Now().UnixMilli(),
			ErrorCode:     code,
			ErrorMessage:  msg,
		}
		s.setStatusIfEpoch(id, epoch, failStatus)
		return recapGenerateResult{recap: input.Previous, status: failStatus, err: err}
	}

	recap := &corev1.SessionRecap{
		ThroughSeq:      latest.seq,
		ThroughTurnId:   latest.turn,
		GeneratedUnixMs: time.Now().UnixMilli(),
		Partial:         partial || dropped > input.Previous.GetThroughSeq(),
		Done:            result.Done,
		Next:            result.Next,
		Blockers:        result.Blockers,
	}
	saved, saveErr := s.store.SaveSessionRecap(ctx, id, input.Generation, recap)
	if saveErr == nil && saved {
		readyStatus := &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_READY,
			UpdatedUnixMs: recap.GeneratedUnixMs,
		}
		s.setStatusIfEpoch(id, epoch, readyStatus)
		return recapGenerateResult{saved: true, recap: recap, status: readyStatus}
	}
	if saveErr != nil {
		failStatus := &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_FAILED,
			UpdatedUnixMs: time.Now().UnixMilli(),
			ErrorCode:     "storage_error",
			ErrorMessage:  "保存对话回顾失败，请稍后重试",
		}
		s.setStatusIfEpoch(id, epoch, failStatus)
		return recapGenerateResult{recap: input.Previous, status: failStatus, err: saveErr}
	}
	// saveErr == nil && !saved 表示被并发新回合取代或被清除/回退失效；绝不误标为 FAILED。
	return recapGenerateResult{}
}

func (s *recapScheduler) refresh(ctx context.Context, id string, refreshStore contracts.SessionRecapRefreshStore) (*corev1.RefreshSessionRecapResponse, error) {
	if s == nil || s.ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "recap scheduler unavailable")
	}
	grant, err := s.prepare(ctx)
	if err != nil || grant == nil {
		if err == nil || errors.Is(err, contracts.ErrCapabilityDisabled) {
			return nil, status.Error(codes.FailedPrecondition, "session recap capability is disabled or model is not ready")
		}
		return nil, mapDomainError(err)
	}

	for attempt := 0; attempt < 2; attempt++ {
		s.mu.Lock()
		if s.states == nil {
			s.states = make(map[string]*recapState)
		}
		st := s.states[id]
		if st != nil && st.running && st.inflight != nil {
			// 同会话已有在途生成任务：单飞复用结果，防止并发点击或与自动生成叠加造成重复扣费。
			flight := st.inflight
			s.mu.Unlock()
			select {
			case <-flight.done:
				if flight.err != nil && flight.status == nil {
					return nil, flight.err
				}
				if flight.recap != nil || flight.status != nil {
					return &corev1.RefreshSessionRecapResponse{
						Recap:  cloneSessionRecap(flight.recap),
						Status: cloneRecapStatus(flight.status),
					}, nil
				}
				// 在途后台任务因被新回合取代而未落盘，立即继续执行本次手动刷新。
				continue
			case <-ctx.Done():
				return nil, mapDomainError(ctx.Err())
			}
		}

		if st == nil {
			st = &recapState{}
			s.states[id] = st
		}
		if st.timer != nil {
			st.timer.Stop()
			st.timer = nil
		}
		st.pending = false
		st.window = nil
		st.dropped = 0
		st.running = true
		flight := &recapFlight{done: make(chan struct{})}
		st.inflight = flight
		epoch := s.epochs[id]
		s.mu.Unlock()

		go func() {
			recap, stProto, flightErr := s.runManualRefresh(id, grant, refreshStore, epoch)
			s.mu.Lock()
			st.running = false
			st.inflight = nil
			flight.recap = cloneSessionRecap(recap)
			flight.status = cloneRecapStatus(stProto)
			flight.err = flightErr
			close(flight.done)
			if len(st.window) == 0 && st.timer == nil {
				delete(s.states, id)
				s.mu.Unlock()
				return
			}
			s.startLocked(id, st)
			s.mu.Unlock()
		}()

		select {
		case <-flight.done:
			if flight.err != nil {
				return nil, flight.err
			}
			return &corev1.RefreshSessionRecapResponse{
				Recap:  cloneSessionRecap(flight.recap),
				Status: cloneRecapStatus(flight.status),
			}, nil
		case <-ctx.Done():
			return nil, mapDomainError(ctx.Err())
		}
	}
	return nil, status.Error(codes.Aborted, "recap refresh superseded; please retry")
}

func (s *recapScheduler) runManualRefresh(
	id string,
	grant recapGrant,
	refreshStore contracts.SessionRecapRefreshStore,
	epoch uint64,
) (*corev1.SessionRecap, *corev1.SessionRecapStatus, error) {
	runCtx, cancel := context.WithTimeout(s.ctx, s.generateTimeout())
	defer cancel()

	input, err := refreshStore.LoadLatestSessionRecapInput(runCtx, id, 6)
	if err != nil {
		return nil, nil, mapDomainError(err)
	}
	if input == nil || len(input.Turns) == 0 {
		if s.recordSkip != nil {
			s.recordSkip("manual", "material_empty", "当前对话尚无已完成回合，无法生成回顾")
		}
		return nil, nil, status.Error(codes.FailedPrecondition, "session has no completed turns to recap")
	}

	s.setStatusIfEpoch(id, epoch, &corev1.SessionRecapStatus{
		State:         corev1.SessionRecapState_SESSION_RECAP_STATE_GENERATING,
		UpdatedUnixMs: time.Now().UnixMilli(),
	})

	previous, turns, matPartial := recapMaterial(&contracts.SessionRecapInput{
		Generation: input.Generation,
		Previous:   input.Previous,
		Turns:      input.Turns,
	})
	var result platformai.Recap
	if manualGrant, ok := grant.(interface {
		GenerateSessionRecapWithTrigger(context.Context, *platformai.Recap, []platformai.VisibleTurn, string) (platformai.Recap, error)
	}); ok {
		result, err = manualGrant.GenerateSessionRecapWithTrigger(runCtx, previous, turns, "manual")
	} else {
		result, err = grant.GenerateSessionRecap(runCtx, previous, turns)
	}
	if s.ctx.Err() != nil {
		return nil, nil, status.Error(codes.Unavailable, "daemon shutting down")
	}
	if !grant.Valid(runCtx) || errors.Is(err, contracts.ErrCapabilityDisabled) {
		s.restoreNonGeneratingStatusIfEpoch(id, epoch, input.Previous)
		return nil, nil, status.Error(codes.FailedPrecondition, "session recap capability is disabled or model is not ready")
	}
	if err != nil || runCtx.Err() != nil || len(result.Done)+len(result.Next)+len(result.Blockers) == 0 {
		code, msg := classifyRecapError(err, runCtx.Err())
		emptyOutput := err == nil && runCtx.Err() == nil
		if emptyOutput {
			code = "empty_recap"
			msg = "当前对话内容较简短，暂未提炼出回顾要点，可在继续对话后重试"
		}
		slog.Warn("session recap generation failed",
			"session_id", id,
			"trigger", "manual",
			"error_code", code,
			"empty_output", emptyOutput,
			"err", err,
		)
		failStatus := &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_FAILED,
			UpdatedUnixMs: time.Now().UnixMilli(),
			ErrorCode:     code,
			ErrorMessage:  msg,
		}
		if !s.setStatusIfEpoch(id, epoch, failStatus) {
			return nil, s.Status(id, false), nil
		}
		return input.Previous, failStatus, nil
	}

	recap := &corev1.SessionRecap{
		ThroughSeq:      input.LatestSeq,
		ThroughTurnId:   input.LatestTurnID,
		GeneratedUnixMs: time.Now().UnixMilli(),
		Partial:         input.Partial || matPartial,
		Done:            result.Done,
		Next:            result.Next,
		Blockers:        result.Blockers,
	}
	saved, saveErr := refreshStore.SaveManualSessionRecap(runCtx, id, input.Generation, recap)
	if saveErr != nil {
		failStatus := &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_FAILED,
			UpdatedUnixMs: time.Now().UnixMilli(),
			ErrorCode:     "storage_error",
			ErrorMessage:  "保存对话回顾失败，请稍后重试",
		}
		if !s.setStatusIfEpoch(id, epoch, failStatus) {
			return nil, s.Status(id, false), nil
		}
		return input.Previous, failStatus, nil
	}
	if !saved {
		// 会话在生成期间发生清除或回退，返回当前权威状态，绝不复活旧回顾。
		return nil, s.Status(id, false), nil
	}

	readyStatus := &corev1.SessionRecapStatus{
		State:         corev1.SessionRecapState_SESSION_RECAP_STATE_READY,
		UpdatedUnixMs: recap.GeneratedUnixMs,
	}
	s.setStatusIfEpoch(id, epoch, readyStatus)
	return recap, readyStatus, nil
}

func (s *recapScheduler) setStatusIfEpoch(id string, epoch uint64, next *corev1.SessionRecapStatus) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	if s.epochs[id] != epoch {
		s.mu.Unlock()
		return false
	}
	if s.statuses == nil {
		s.statuses = make(map[string]*corev1.SessionRecapStatus)
	}
	s.statuses[id] = cloneRecapStatus(next)
	s.mu.Unlock()
	if s.notify != nil {
		s.notify(id)
	}
	return true
}

func (s *recapScheduler) restoreNonGeneratingStatusIfEpoch(id string, epoch uint64, prev *corev1.SessionRecap) {
	if prev != nil {
		s.setStatusIfEpoch(id, epoch, &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_READY,
			UpdatedUnixMs: prev.GetGeneratedUnixMs(),
		})
		return
	}
	s.setStatusIfEpoch(id, epoch, &corev1.SessionRecapStatus{
		State:         corev1.SessionRecapState_SESSION_RECAP_STATE_IDLE,
		UpdatedUnixMs: time.Now().UnixMilli(),
	})
}

func cloneRecapStatus(st *corev1.SessionRecapStatus) *corev1.SessionRecapStatus {
	if st == nil {
		return nil
	}
	return proto.Clone(st).(*corev1.SessionRecapStatus)
}

func cloneSessionRecap(recap *corev1.SessionRecap) *corev1.SessionRecap {
	if recap == nil {
		return nil
	}
	return proto.Clone(recap).(*corev1.SessionRecap)
}

func classifyRecapError(err, ctxErr error) (code, message string) {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctxErr, context.DeadlineExceeded) {
		return "timeout", "对话回顾生成超时，请稍后重试"
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctxErr, context.Canceled) {
		return "canceled", "对话回顾生成已取消"
	}
	if errors.Is(err, contracts.ErrCapabilityDisabled) {
		return "disabled", "自动回顾未开启或所选模型不可用"
	}
	if err == nil {
		return "invalid_output", "模型未返回有效回顾内容，请稍后重试"
	}
	lower := strings.ToLower(err.Error())
	switch {
	case strings.Contains(lower, "401") || strings.Contains(lower, "403") || strings.Contains(lower, "unauthorized"):
		return "auth_failed", "高阶能力模型鉴权失败，请检查密钥配置"
	case strings.Contains(lower, "429") || strings.Contains(lower, "rate limit"):
		return "rate_limited", "模型服务商触发频率限制，请稍后重试"
	case strings.Contains(lower, "generation failed") || strings.Contains(lower, "invalid output"):
		return "invalid_output", "模型返回格式不符合预期，请检查模型配置或稍后重试"
	default:
		return "failed", "对话回顾生成失败，请稍后重试"
	}
}

// stripContextDeltaPrefix 剥离 CommitTurnTx 拼接的前置上下文变更系统提示，避免污染标题、回顾与标签推理材料。
func stripContextDeltaPrefix(userText string) string {
	if strings.HasPrefix(userText, "【本轮上下文变更：用户") {
		_, userText, _ = strings.Cut(userText, "】\n\n")
	}
	return userText
}

// toPlatformVisibleTurns 将存储层可见问答转换为平台高阶能力入参并剥离系统上下文变更前缀。
func toPlatformVisibleTurns(raw []contracts.RecapTurn) []platformai.VisibleTurn {
	if len(raw) == 0 {
		return nil
	}
	turns := make([]platformai.VisibleTurn, 0, len(raw))
	for _, t := range raw {
		u := strings.TrimSpace(stripContextDeltaPrefix(t.User))
		a := strings.TrimSpace(t.Assistant)
		if u == "" && a == "" {
			continue
		}
		turns = append(turns, platformai.VisibleTurn{
			User:      u,
			Assistant: a,
		})
	}
	return turns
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
		t.User = stripContextDeltaPrefix(t.User)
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
