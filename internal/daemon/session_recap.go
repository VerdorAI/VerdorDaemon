package daemon

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出会话回顾装配选项与 RPC 入口
// ==============================

// WithSessionRecap 注入会话回顾与回合后统一合并整理（回顾 / 下一步推荐 / 智能标签）的授权入口。
// 未配置时仍可读取与清除已有回顾（design/0053、design/0067）。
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
					Feature:   platformai.FeaturePostTurnBundle,
					Status:    "skipped",
					Trigger:   trigger,
					ErrorCode: errorCode,
					Message:   message,
				})
			}
		}
		var prepareBundle func(context.Context, bool) (*platformai.PostTurnGrant, error)
		if bundler, ok := r.(interface {
			PreparePostTurnBundle(context.Context, bool) (*platformai.PostTurnGrant, error)
		}); ok {
			prepareBundle = bundler.PreparePostTurnBundle
		}
		p.recaps = &recapScheduler{
			ctx:             p.reapCtx,
			store:           store,
			fullStore:       p.store,
			noticeBus:       p.noticeBus,
			notify:          p.notifyRecap,
			recordSkip:      recordSkip,
			states:          make(map[string]*recapState),
			statuses:        make(map[string]*corev1.SessionRecapStatus),
			epochs:          make(map[string]uint64),
			prepare:         func(ctx context.Context) (recapGrant, error) { return r.PrepareSessionRecap(ctx) },
			prepareBundle:   prepareBundle,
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
	ctx           context.Context
	store         contracts.SessionRecapStore
	fullStore     contracts.Store
	noticeBus     *NoticeBus
	prepare       func(context.Context) (recapGrant, error)
	prepareBundle func(context.Context, bool) (*platformai.PostTurnGrant, error)
	notify        func(string)
	recordSkip    func(trigger, errorCode, message string)
	quiet         time.Duration // 测试可覆盖；<=0 时使用 recapQuiet
	timeout       time.Duration // 测试可覆盖；<=0 时使用 recapGenerateTimeout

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
	seq          uint64
	turn         string
	ready        chan struct{}
	grant        recapGrant
	bundleGrant  *platformai.PostTurnGrant
	outputLocale string
	uiLocale     string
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
	s.enqueueWithContext(s.ctx, id, turn, seq)
}

// enqueueWithContext 在投递后台防抖整理任务时捕获并固化入站/当前有效输出 locale，
// 防止脱离 RPC 上下文并在防抖期后执行时丢失目标语言偏好（design/0080）。
func (s *recapScheduler) enqueueWithContext(reqCtx context.Context, id, turn string, seq uint64) {
	if s == nil || s.ctx.Err() != nil {
		return
	}
	reqLocale, hasReqLocale := cachedOrHeaderLocale(reqCtx)
	uiLocale := i18n.LocaleFromContext(reqCtx)
	src := &recapSource{seq: seq, turn: turn, ready: make(chan struct{}), uiLocale: uiLocale}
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
		baseCtx := s.ctx
		if hasReqLocale {
			baseCtx = i18n.WithLocale(baseCtx, reqLocale)
		}
		ctx, cancel := context.WithTimeout(baseCtx, recapPrepareTimeout)
		defer cancel()
		authorized := false
		showRecapProgress := true
		if s.prepareBundle != nil {
			bGrant, err := s.prepareBundle(ctx, true)
			if err == nil && bGrant != nil && ctx.Err() == nil {
				src.bundleGrant = bGrant
				src.outputLocale = bGrant.OutputLocale()
				authorized = true
				m := bGrant.Mask()
				showRecapProgress = m.Recap || m.NextActions
			}
		} else if s.prepare != nil {
			grant, err := s.prepare(ctx)
			if err == nil && grant != nil && ctx.Err() == nil {
				src.grant = grant
				if lp, ok := grant.(interface{ OutputLocale() string }); ok {
					src.outputLocale = lp.OutputLocale()
				}
				authorized = true
			}
		}
		if src.outputLocale == "" && hasReqLocale {
			src.outputLocale = reqLocale
		}
		if !authorized || !showRecapProgress {
			return
		}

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
		checkCtx := ctx
		if src.outputLocale != "" {
			checkCtx = i18n.WithLocale(ctx, src.outputLocale)
		}
		valid := false
		if src.bundleGrant != nil {
			valid = src.bundleGrant.Valid(checkCtx)
		} else if src.grant != nil {
			valid = src.grant.Valid(checkCtx)
		}
		if !valid {
			seqs = seqs[:0]
			dropped = 0
			continue
		}
		seqs = append(seqs, src.seq)
	}
	if len(seqs) == 0 {
		return recapGenerateResult{disabled: true}
	}
	if latest.outputLocale != "" {
		ctx = i18n.WithLocale(ctx, latest.outputLocale)
	}
	uiLocale := latest.uiLocale
	if uiLocale == "" {
		uiLocale = i18n.LocaleFromContext(ctx)
	}
	input, err := s.store.LoadSessionRecapInput(ctx, id, seqs)
	if err != nil || input == nil || len(input.Turns) == 0 {
		return recapGenerateResult{}
	}
	if latest.bundleGrant != nil {
		return s.generateBundled(ctx, uiLocale, id, latest, input, dropped, epoch)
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
	if err == nil && ctx.Err() == nil && len(result.Done)+len(result.Next) == 0 {
		// 简短寒暄或尚无实质推进时模型可能合法返回两栏皆空；后台自动回顾优雅跳过而非弹出红色错误条。
		slog.Info("session recap skipped empty output", "session_id", id, "trigger", "auto")
		if s.recordSkip != nil {
			s.recordSkip("auto", "empty_recap", recapText(uiLocale, "empty_recap_auto"))
		}
		s.restoreNonGeneratingStatusIfEpoch(id, epoch, input.Previous)
		return recapGenerateResult{saved: true, recap: input.Previous, status: s.Status(id, input.Previous != nil)}
	}
	if err != nil || ctx.Err() != nil {
		code, msg := classifyRecapErrorForLocale(uiLocale, err, ctx.Err())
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
		Next:            nil,
		Blockers:        nil,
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
			ErrorMessage:  recapText(uiLocale, "storage_error"),
		}
		s.setStatusIfEpoch(id, epoch, failStatus)
		return recapGenerateResult{recap: input.Previous, status: failStatus, err: saveErr}
	}
	// saveErr == nil && !saved 表示被并发新回合取代或被清除/回退失效；绝不误标为 FAILED。
	return recapGenerateResult{}
}

// generateBundled 在回合结束后通过单次合并请求按需执行对话回顾、下一步推荐与已有标签动态增删。
func (s *recapScheduler) generateBundled(
	ctx context.Context,
	uiLocale string,
	id string,
	latest *recapSource,
	input *contracts.SessionRecapInput,
	dropped, epoch uint64,
) recapGenerateResult {
	grant := latest.bundleGrant
	effectiveMask := grant.CurrentMask(ctx)
	if !effectiveMask.Any() {
		return recapGenerateResult{disabled: true}
	}

	var (
		sessionTitle    string
		tagHints        []platformai.ExistingTagHint
		tagSkipReason   string
		requestedTagRun = effectiveMask.AutoTag
	)
	if effectiveMask.AutoTag {
		title, hints, eligible, skipReason := s.loadAutoTagContext(ctx, id)
		if !eligible {
			effectiveMask.AutoTag = false
			tagSkipReason = skipReason
		} else {
			sessionTitle = title
			tagHints = hints
		}
	}
	if !effectiveMask.Any() {
		// 例如仅开启了智能标签，但全局标签库为空或该会话已锁定禁止自动改标：零模型调用优雅跳过。
		if requestedTagRun && tagSkipReason == "empty_tag_library" && s.recordSkip != nil {
			s.recordSkip("auto", "empty_tag_library", recapText(uiLocale, "empty_tag_library"))
		}
		s.restoreNonGeneratingStatusIfEpoch(id, epoch, input.Previous)
		return recapGenerateResult{saved: true, recap: input.Previous, status: s.Status(id, input.Previous != nil)}
	}

	showRecapProgress := effectiveMask.Recap || effectiveMask.NextActions
	if showRecapProgress {
		if !s.setStatusIfEpoch(id, epoch, &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_GENERATING,
			UpdatedUnixMs: time.Now().UnixMilli(),
		}) {
			return recapGenerateResult{}
		}
	}

	previousDone, turns, partial := postTurnBundleMaterial(input, effectiveMask)
	bundleRes, err := grant.Generate(ctx, effectiveMask, platformai.PostTurnBundleInput{
		Title:        sessionTitle,
		PreviousDone: previousDone,
		Turns:        turns,
		ExistingTags: tagHints,
	}, "auto")
	if s.ctx.Err() != nil {
		return recapGenerateResult{}
	}
	finalMask := effectiveMask.Intersect(grant.CurrentMask(ctx))
	if !finalMask.Any() || errors.Is(err, contracts.ErrCapabilityDisabled) {
		if showRecapProgress {
			s.restoreNonGeneratingStatusIfEpoch(id, epoch, input.Previous)
		}
		return recapGenerateResult{disabled: true}
	}
	if err != nil || ctx.Err() != nil {
		code, msg := classifyRecapErrorForLocale(uiLocale, err, ctx.Err())
		slog.Warn("post-turn capability bundle failed",
			"session_id", id,
			"trigger", "auto",
			"error_code", code,
			"err", err,
		)
		if !showRecapProgress {
			// 仅开启智能标签而关闭回顾/推荐时，后台静默失败（调用记录与日志留痕），不污染回顾状态栏。
			return recapGenerateResult{saved: true, recap: input.Previous, status: s.Status(id, input.Previous != nil)}
		}
		failStatus := &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_FAILED,
			UpdatedUnixMs: time.Now().UnixMilli(),
			ErrorCode:     code,
			ErrorMessage:  msg,
		}
		s.setStatusIfEpoch(id, epoch, failStatus)
		return recapGenerateResult{recap: input.Previous, status: failStatus, err: err}
	}

	var doneItems []string
	if finalMask.Recap {
		doneItems = bundleRes.Done
	}
	var nextActions []string
	if finalMask.NextActions {
		nextActions = bundleRes.NextActions
	}
	var appliedTagChanges []*corev1.SessionRecapTagChange
	if finalMask.AutoTag && len(bundleRes.TagSuggestions) > 0 {
		appliedTagChanges = s.applyBundledTags(ctx, id, bundleRes)
	}

	if len(doneItems) == 0 && len(nextActions) == 0 && len(appliedTagChanges) == 0 {
		slog.Info("post-turn bundle produced no updates", "session_id", id, "trigger", "auto")
		if showRecapProgress && s.recordSkip != nil {
			s.recordSkip("auto", "empty_recap", recapText(uiLocale, "empty_bundle_auto"))
		}
		if showRecapProgress {
			s.restoreNonGeneratingStatusIfEpoch(id, epoch, input.Previous)
		}
		return recapGenerateResult{saved: true, recap: input.Previous, status: s.Status(id, input.Previous != nil)}
	}

	recap := &corev1.SessionRecap{
		ThroughSeq:        latest.seq,
		ThroughTurnId:     latest.turn,
		GeneratedUnixMs:   time.Now().UnixMilli(),
		Partial:           partial || dropped > input.Previous.GetThroughSeq(),
		Done:              doneItems,
		Next:              nil,
		Blockers:          nil,
		NextActions:       nextActions,
		AppliedTagChanges: appliedTagChanges,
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
			ErrorMessage:  recapText(uiLocale, "storage_error"),
		}
		s.setStatusIfEpoch(id, epoch, failStatus)
		return recapGenerateResult{recap: input.Previous, status: failStatus, err: saveErr}
	}
	return recapGenerateResult{}
}

func (s *recapScheduler) loadAutoTagContext(ctx context.Context, sessionID string) (string, []platformai.ExistingTagHint, bool, string) {
	if s.fullStore == nil {
		return "", nil, false, "store_unavailable"
	}
	rec, err := s.fullStore.GetSession(ctx, sessionID)
	if err != nil || rec == nil || rec.ArchivedUnixMs != 0 || rec.ParentSessionID != "" || rec.SubSessionDepth != 0 {
		return "", nil, false, "ineligible_session"
	}
	// 用户手动移除或撤回过 AI 标签后（AutoTagState == 2），停止该会话的后续自动打标与改标。
	if rec.AutoTagState == 2 {
		return "", nil, false, "auto_tag_opt_out"
	}
	defs, err := s.fullStore.ListTagDefinitions(ctx)
	if err != nil || len(defs) == 0 {
		return "", nil, false, "empty_tag_library"
	}
	bound, err := s.fullStore.GetSessionTags(ctx, sessionID)
	if err != nil {
		return "", nil, false, "load_tags_failed"
	}
	hints := buildExistingTagHints(defs, bound)
	if len(hints) == 0 {
		return "", nil, false, "empty_tag_library"
	}
	return rec.Title, hints, true, ""
}

// applyBundledTags 严格基于全局已有标签白名单执行会话绑定级 add / remove（BUG 0157），
// 绝不创建/修改/删除全局标签定义，也绝不写入 session_context_deltas。
func (s *recapScheduler) applyBundledTags(ctx context.Context, sessionID string, res platformai.PostTurnBundleResult) []*corev1.SessionRecapTagChange {
	if s.fullStore == nil || len(res.TagSuggestions) == 0 || ctx.Err() != nil {
		return nil
	}
	latestRec, err := s.fullStore.GetSession(ctx, sessionID)
	if err != nil || latestRec == nil || latestRec.ArchivedUnixMs != 0 || latestRec.ParentSessionID != "" || latestRec.SubSessionDepth != 0 || latestRec.AutoTagState == 2 {
		return nil
	}
	defs, err := s.fullStore.ListTagDefinitions(ctx)
	if err != nil || len(defs) == 0 {
		return nil
	}
	defByID := make(map[string]*contracts.TagDefinitionRecord, len(defs))
	for _, d := range defs {
		if d != nil && strings.TrimSpace(d.TagID) != "" {
			defByID[strings.TrimSpace(d.TagID)] = d
		}
	}
	currentBindings, err := s.fullStore.GetSessionTags(ctx, sessionID)
	if err != nil {
		return nil
	}
	boundIDs := make(map[string]struct{}, len(currentBindings))
	for _, b := range currentBindings {
		if b != nil && strings.TrimSpace(b.TagID) != "" {
			boundIDs[strings.TrimSpace(b.TagID)] = struct{}{}
		}
	}

	modelLabel := ""
	if strings.TrimSpace(res.ProviderID) != "" && strings.TrimSpace(res.ModelID) != "" {
		modelLabel = strings.TrimSpace(res.ProviderID) + "/" + strings.TrimSpace(res.ModelID)
	}

	var (
		addBindings   []*contracts.SessionTagBindingRecord
		addChanges    []*corev1.SessionRecapTagChange
		removeTagIDs  []string
		removeChanges []*corev1.SessionRecapTagChange
		seenTagIDs    = make(map[string]struct{}, len(res.TagSuggestions))
	)
	for _, sg := range res.TagSuggestions {
		tagID := strings.TrimSpace(sg.ExistingTagID)
		def := defByID[tagID]
		if def == nil {
			continue
		}
		if _, dup := seenTagIDs[tagID]; dup {
			continue
		}
		seenTagIDs[tagID] = struct{}{}
		_, isBound := boundIDs[tagID]
		switch strings.ToLower(strings.TrimSpace(sg.Action)) {
		case "add":
			if isBound || len(addBindings) >= 2 {
				continue
			}
			addBindings = append(addBindings, &contracts.SessionTagBindingRecord{
				SessionID:     sessionID,
				TagID:         def.TagID,
				Origin:        contracts.TagOriginAI,
				TaggedByModel: modelLabel,
				Reason:        strings.TrimSpace(sg.Reason),
			})
			addChanges = append(addChanges, &corev1.SessionRecapTagChange{
				TagId:      def.TagID,
				Name:       def.Name,
				Icon:       def.Icon,
				ColorToken: def.ColorToken,
				Action:     "add",
				Reason:     strings.TrimSpace(sg.Reason),
			})
		case "remove":
			if !isBound || len(removeTagIDs) >= 2 {
				continue
			}
			removeTagIDs = append(removeTagIDs, def.TagID)
			removeChanges = append(removeChanges, &corev1.SessionRecapTagChange{
				TagId:      def.TagID,
				Name:       def.Name,
				Icon:       def.Icon,
				ColorToken: def.ColorToken,
				Action:     "remove",
				Reason:     strings.TrimSpace(sg.Reason),
			})
		}
	}

	var applied []*corev1.SessionRecapTagChange
	if len(addBindings) > 0 {
		if _, err := s.fullStore.AddSessionTags(ctx, sessionID, addBindings); err == nil {
			applied = append(applied, addChanges...)
		}
	}
	if len(removeTagIDs) > 0 {
		if _, err := s.fullStore.RemoveSessionTags(ctx, sessionID, removeTagIDs); err == nil {
			applied = append(applied, removeChanges...)
		}
	}
	if len(applied) == 0 {
		return nil
	}
	if latestRec.AutoTagState == 0 {
		if enhStore, ok := s.fullStore.(contracts.SessionPlatformEnhancementStore); ok {
			_ = enhStore.SetSessionAutoTagState(ctx, sessionID, 1)
		}
	}
	if s.noticeBus != nil {
		s.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:  sessionID,
			Action:     "updated",
			Title:      latestRec.Title,
			TurnStatus: latestRec.TurnStatus,
			LatestSeq:  latestRec.LatestSeq,
		})
	}
	return applied
}

func (s *recapScheduler) refresh(ctx context.Context, id string, refreshStore contracts.SessionRecapRefreshStore) (*corev1.RefreshSessionRecapResponse, error) {
	if s == nil || s.ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "recap scheduler unavailable")
	}
	var (
		bundleGrant *platformai.PostTurnGrant
		legacyGrant recapGrant
		err         error
	)
	if s.prepareBundle != nil {
		// 手动刷新默认按已勾选子项更新「对话回顾」与「下一步推荐」，不重复改动已稳定的标签。
		bundleGrant, err = s.prepareBundle(ctx, false)
		if err != nil || bundleGrant == nil {
			if err == nil || errors.Is(err, contracts.ErrCapabilityDisabled) {
				return nil, status.Error(codes.FailedPrecondition, "session recap capability is disabled or model is not ready")
			}
			return nil, mapDomainError(err)
		}
	} else {
		legacyGrant, err = s.prepare(ctx)
		if err != nil || legacyGrant == nil {
			if err == nil || errors.Is(err, contracts.ErrCapabilityDisabled) {
				return nil, status.Error(codes.FailedPrecondition, "session recap capability is disabled or model is not ready")
			}
			return nil, mapDomainError(err)
		}
	}

	uiLocale := i18n.LocaleFromContext(ctx)
	outputLocale := ""
	if bundleGrant != nil {
		outputLocale = bundleGrant.OutputLocale()
	} else if lp, ok := legacyGrant.(interface{ OutputLocale() string }); ok {
		outputLocale = lp.OutputLocale()
	}
	if outputLocale == "" {
		outputLocale = uiLocale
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
			var (
				recap     *corev1.SessionRecap
				stProto   *corev1.SessionRecapStatus
				flightErr error
			)
			if bundleGrant != nil {
				recap, stProto, flightErr = s.runManualRefreshBundled(id, bundleGrant, refreshStore, epoch, outputLocale, uiLocale)
			} else {
				recap, stProto, flightErr = s.runManualRefresh(id, legacyGrant, refreshStore, epoch, outputLocale, uiLocale)
			}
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

func (s *recapScheduler) runManualRefreshBundled(
	id string,
	grant *platformai.PostTurnGrant,
	refreshStore contracts.SessionRecapRefreshStore,
	epoch uint64,
	outputLocale, uiLocale string,
) (*corev1.SessionRecap, *corev1.SessionRecapStatus, error) {
	baseCtx := s.ctx
	if outputLocale != "" {
		baseCtx = i18n.WithLocale(baseCtx, outputLocale)
	}
	runCtx, cancel := context.WithTimeout(baseCtx, s.generateTimeout())
	defer cancel()

	effectiveMask := grant.CurrentMask(runCtx)
	effectiveMask.AutoTag = false
	if !effectiveMask.Any() {
		return nil, nil, status.Error(codes.FailedPrecondition, "session recap capability is disabled or model is not ready")
	}

	maxLoadTurns := 6
	if !effectiveMask.Recap {
		maxLoadTurns = postTurnRecentTurnsWindow
	}
	input, err := refreshStore.LoadLatestSessionRecapInput(runCtx, id, maxLoadTurns)
	if err != nil {
		return nil, nil, mapDomainError(err)
	}
	if input == nil || len(input.Turns) == 0 {
		if s.recordSkip != nil {
			s.recordSkip("manual", "material_empty", recapText(uiLocale, "material_empty_manual"))
		}
		return nil, nil, status.Error(codes.FailedPrecondition, "session has no completed turns to recap")
	}

	s.setStatusIfEpoch(id, epoch, &corev1.SessionRecapStatus{
		State:         corev1.SessionRecapState_SESSION_RECAP_STATE_GENERATING,
		UpdatedUnixMs: time.Now().UnixMilli(),
	})

	previousDone, turns, matPartial := postTurnBundleMaterial(&contracts.SessionRecapInput{
		Generation: input.Generation,
		Previous:   input.Previous,
		Turns:      input.Turns,
	}, effectiveMask)

	bundleRes, err := grant.Generate(runCtx, effectiveMask, platformai.PostTurnBundleInput{
		PreviousDone: previousDone,
		Turns:        turns,
	}, "manual")
	if s.ctx.Err() != nil {
		return nil, nil, status.Error(codes.Unavailable, "daemon shutting down")
	}
	finalMask := effectiveMask.Intersect(grant.CurrentMask(runCtx))
	finalMask.AutoTag = false
	if !finalMask.Any() || errors.Is(err, contracts.ErrCapabilityDisabled) {
		s.restoreNonGeneratingStatusIfEpoch(id, epoch, input.Previous)
		return nil, nil, status.Error(codes.FailedPrecondition, "session recap capability is disabled or model is not ready")
	}

	var doneItems []string
	if finalMask.Recap {
		doneItems = bundleRes.Done
	}
	var nextActions []string
	if finalMask.NextActions {
		nextActions = bundleRes.NextActions
	}
	if err != nil || runCtx.Err() != nil || (len(doneItems) == 0 && len(nextActions) == 0) {
		code, msg := classifyRecapErrorForLocale(uiLocale, err, runCtx.Err())
		emptyOutput := err == nil && runCtx.Err() == nil
		if emptyOutput {
			code = "empty_recap"
			msg = recapText(uiLocale, "empty_recap_manual")
		}
		slog.Warn("session recap manual refresh failed",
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

	var preservedTagChanges []*corev1.SessionRecapTagChange
	if input.Previous != nil && input.Previous.GetThroughTurnId() == input.LatestTurnID {
		preservedTagChanges = input.Previous.GetAppliedTagChanges()
	}

	recap := &corev1.SessionRecap{
		ThroughSeq:        input.LatestSeq,
		ThroughTurnId:     input.LatestTurnID,
		GeneratedUnixMs:   time.Now().UnixMilli(),
		Partial:           input.Partial || matPartial,
		Done:              doneItems,
		Next:              nil,
		Blockers:          nil,
		NextActions:       nextActions,
		AppliedTagChanges: preservedTagChanges,
	}
	saved, saveErr := refreshStore.SaveManualSessionRecap(runCtx, id, input.Generation, recap)
	if saveErr != nil {
		failStatus := &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_FAILED,
			UpdatedUnixMs: time.Now().UnixMilli(),
			ErrorCode:     "storage_error",
			ErrorMessage:  recapText(uiLocale, "storage_error"),
		}
		if !s.setStatusIfEpoch(id, epoch, failStatus) {
			return nil, s.Status(id, false), nil
		}
		return input.Previous, failStatus, nil
	}
	if !saved {
		return nil, s.Status(id, false), nil
	}

	readyStatus := &corev1.SessionRecapStatus{
		State:         corev1.SessionRecapState_SESSION_RECAP_STATE_READY,
		UpdatedUnixMs: recap.GeneratedUnixMs,
	}
	s.setStatusIfEpoch(id, epoch, readyStatus)
	return recap, readyStatus, nil
}

func (s *recapScheduler) runManualRefresh(
	id string,
	grant recapGrant,
	refreshStore contracts.SessionRecapRefreshStore,
	epoch uint64,
	outputLocale, uiLocale string,
) (*corev1.SessionRecap, *corev1.SessionRecapStatus, error) {
	baseCtx := s.ctx
	if outputLocale != "" {
		baseCtx = i18n.WithLocale(baseCtx, outputLocale)
	}
	runCtx, cancel := context.WithTimeout(baseCtx, s.generateTimeout())
	defer cancel()

	input, err := refreshStore.LoadLatestSessionRecapInput(runCtx, id, 6)
	if err != nil {
		return nil, nil, mapDomainError(err)
	}
	if input == nil || len(input.Turns) == 0 {
		if s.recordSkip != nil {
			s.recordSkip("manual", "material_empty", recapText(uiLocale, "material_empty_manual"))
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
	if err != nil || runCtx.Err() != nil || len(result.Done)+len(result.Next) == 0 {
		code, msg := classifyRecapErrorForLocale(uiLocale, err, runCtx.Err())
		emptyOutput := err == nil && runCtx.Err() == nil
		if emptyOutput {
			code = "empty_recap"
			msg = recapText(uiLocale, "empty_recap_manual")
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
		Blockers:        nil,
	}
	saved, saveErr := refreshStore.SaveManualSessionRecap(runCtx, id, input.Generation, recap)
	if saveErr != nil {
		failStatus := &corev1.SessionRecapStatus{
			State:         corev1.SessionRecapState_SESSION_RECAP_STATE_FAILED,
			UpdatedUnixMs: time.Now().UnixMilli(),
			ErrorCode:     "storage_error",
			ErrorMessage:  recapText(uiLocale, "storage_error"),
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

func cachedOrHeaderLocale(ctx context.Context) (string, bool) {
	if loc, ok := i18n.CachedLocaleFromContext(ctx); ok {
		return loc, true
	}
	return i18n.HeaderLocaleFromContext(ctx)
}

func classifyRecapError(err, ctxErr error) (code, message string) {
	return classifyRecapErrorForLocale(i18n.LocaleZhCN, err, ctxErr)
}

func classifyRecapErrorForLocale(locale string, err, ctxErr error) (code, message string) {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctxErr, context.DeadlineExceeded) {
		return "timeout", recapText(locale, "err_timeout")
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctxErr, context.Canceled) {
		return "canceled", recapText(locale, "err_canceled")
	}
	if errors.Is(err, contracts.ErrCapabilityDisabled) {
		return "disabled", recapText(locale, "err_disabled")
	}
	if err == nil {
		return "invalid_output", recapText(locale, "err_empty_nil")
	}
	lower := strings.ToLower(err.Error())
	switch {
	case strings.Contains(lower, "401") || strings.Contains(lower, "403") || strings.Contains(lower, "unauthorized"):
		return "auth_failed", recapText(locale, "err_auth_failed")
	case strings.Contains(lower, "429") || strings.Contains(lower, "rate limit"):
		return "rate_limited", recapText(locale, "err_rate_limited")
	case strings.Contains(lower, "generation failed") || strings.Contains(lower, "invalid output"):
		return "invalid_output", recapText(locale, "err_invalid_output")
	default:
		return "failed", recapText(locale, "err_failed")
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

const (
	postTurnMaterialMaxRunes  = 8000
	postTurnRecentTurnsWindow = 3
)

// postTurnBundleMaterial 为回合后单次合并整理（对话回顾 / 下一步推荐 / 智能标签）构造上下文材料：
//   - 当启用下一步推荐或智能标签且新增增量不足 3 轮时，优先使用遵循 valid_after 水位的 RecentTurns 补齐最近 2–3 轮对话，避免上下文脱节；
//   - 仅开启下一步推荐（未开自动回顾）时严格只发送最近最多 3 轮对话，不携带陈旧轮次与 previous_done；
//   - 超出 8000 字符总预算时先丢弃第 4–6 轮更早历史，对最近 3 轮采用按近度加权水满分配（2:3:5）并执行首尾保留裁剪（助手回复保留 35% 开头 + 65% 末尾结论），绝不因末轮较长而一刀切丢弃前 1–2 轮或截掉回复结尾。
func postTurnBundleMaterial(input *contracts.SessionRecapInput, mask platformai.PostTurnMask) ([]string, []platformai.VisibleTurn, bool) {
	if input == nil {
		return nil, nil, false
	}

	remaining := postTurnMaterialMaxRunes
	var previousDone []string
	if mask.Recap && input.Previous != nil && len(input.Previous.Done) > 0 {
		for _, item := range input.Previous.Done {
			if len(previousDone) >= 3 {
				break
			}
			trimmed := strings.TrimSpace(item)
			if trimmed == "" {
				continue
			}
			previousDone = append(previousDone, trimmed)
			remaining -= utf8.RuneCountInString(trimmed)
		}
	}

	recent := input.RecentTurns
	if len(recent) == 0 && len(input.Turns) > 0 {
		start := max(0, len(input.Turns)-postTurnRecentTurnsWindow)
		recent = input.Turns[start:]
	}

	var rawTurns []contracts.RecapTurn
	switch {
	case !mask.Recap:
		rawTurns = recent
	case mask.NextActions || mask.AutoTag:
		if len(recent) > len(input.Turns) {
			rawTurns = recent
		} else {
			rawTurns = input.Turns
		}
	default:
		rawTurns = input.Turns
	}

	cleaned := make([]platformai.VisibleTurn, 0, len(rawTurns))
	for _, t := range rawTurns {
		userText := strings.TrimSpace(stripContextDeltaPrefix(t.User))
		assistantText := strings.TrimSpace(t.Assistant)
		if assistantText == "" {
			continue
		}
		cleaned = append(cleaned, platformai.VisibleTurn{
			User:      userText,
			Assistant: assistantText,
		})
	}
	if len(cleaned) == 0 {
		return previousDone, nil, input.Previous.GetPartial()
	}

	partial := input.Previous.GetPartial()
	if len(cleaned) > 6 {
		cleaned = cleaned[len(cleaned)-6:]
		partial = true
	}

	sizes := make([]int, len(cleaned))
	totalRunes := 0
	for i, t := range cleaned {
		sizes[i] = utf8.RuneCountInString(t.User) + utf8.RuneCountInString(t.Assistant)
		totalRunes += sizes[i]
	}
	if totalRunes <= remaining {
		return previousDone, cleaned, partial
	}

	// 超预算时优先从更早的第 4–6 轮开始收敛，始终保住最近 3 轮对话的上下文完整性。
	partial = true
	for len(cleaned) > postTurnRecentTurnsWindow && totalRunes > remaining {
		totalRunes -= sizes[0]
		cleaned = cleaned[1:]
		sizes = sizes[1:]
	}
	if totalRunes <= remaining {
		return previousDone, cleaned, true
	}

	weights := make([]int, len(cleaned))
	switch len(cleaned) {
	case 1:
		weights[0] = 1
	case 2:
		weights[0], weights[1] = 3, 5
	default:
		weights[0], weights[1], weights[2] = 2, 3, 5
	}
	budgets := allocateTurnBudgets(sizes, weights, remaining)

	out := make([]platformai.VisibleTurn, 0, len(cleaned))
	for i, t := range cleaned {
		if budgets[i] <= 0 {
			continue
		}
		out = append(out, trimTurnHeadTail(t.User, t.Assistant, budgets[i]))
	}
	return previousDone, out, true
}

// allocateTurnBudgets 按权重做水满式预算分配：短轮次吃满原长，盈余预算自动回流给较长轮次，确保总和不超过 totalBudget。
func allocateTurnBudgets(sizes, weights []int, totalBudget int) []int {
	n := len(sizes)
	budgets := make([]int, n)
	if n == 0 || totalBudget <= 0 {
		return budgets
	}
	active := make([]bool, n)
	for i := range n {
		if sizes[i] > 0 {
			active[i] = true
		}
	}
	remBudget := totalBudget
	for remBudget > 0 {
		totalWeight := 0
		for i := range n {
			if active[i] {
				totalWeight += weights[i]
			}
		}
		if totalWeight == 0 {
			break
		}
		progressed := false
		for i := range n {
			if !active[i] || remBudget <= 0 {
				continue
			}
			share := remBudget * weights[i] / totalWeight
			if share <= 0 {
				share = 1
			}
			if share > remBudget {
				share = remBudget
			}
			need := sizes[i] - budgets[i]
			if need <= share {
				budgets[i] += need
				remBudget -= need
				active[i] = false
				progressed = true
			}
		}
		if !progressed {
			allocated := 0
			lastActive := -1
			for i := range n {
				if !active[i] {
					continue
				}
				share := remBudget * weights[i] / totalWeight
				need := sizes[i] - budgets[i]
				if share > need {
					share = need
				}
				budgets[i] += share
				allocated += share
				lastActive = i
			}
			remBudget -= allocated
			if remBudget > 0 && lastActive >= 0 {
				need := sizes[lastActive] - budgets[lastActive]
				extra := min(remBudget, need)
				budgets[lastActive] += extra
				remBudget -= extra
			}
			break
		}
	}
	return budgets
}

// trimTurnHeadTail 在单轮预算内执行首尾保留裁剪：优先保证助手回复非空，并为其保留 35% 开头 + 65% 结尾结论。
func trimTurnHeadTail(user, assistant string, budget int) platformai.VisibleTurn {
	u := utf8.RuneCountInString(user)
	a := utf8.RuneCountInString(assistant)
	if u+a <= budget {
		return platformai.VisibleTurn{User: user, Assistant: assistant}
	}
	if budget <= 1 {
		return platformai.VisibleTurn{User: "", Assistant: trimHeadTailRunes(assistant, max(budget, 1), 35)}
	}
	userLimit := min(u, max(budget/3, budget-a))
	if userLimit >= budget {
		userLimit = budget - 1
	}
	assistantLimit := budget - userLimit
	return platformai.VisibleTurn{
		User:      trimHeadTailRunes(user, userLimit, 40),
		Assistant: trimHeadTailRunes(assistant, assistantLimit, 35),
	}
}

// trimHeadTailRunes 按 headPercent 比例保留文本首尾并以 "\n…\n" 衔接，避免只取开头丢掉助手回复末尾结论与待办选项。
func trimHeadTailRunes(text string, limit, headPercent int) string {
	if limit <= 0 {
		return ""
	}
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	const (
		ellipsis    = "\n…\n"
		ellipsisLen = 3
	)
	if limit <= ellipsisLen+2 {
		return strings.TrimSpace(string(runes[len(runes)-limit:]))
	}
	avail := limit - ellipsisLen
	headLen := avail * headPercent / 100
	if headLen < 1 {
		headLen = 1
	}
	if headLen >= avail {
		headLen = avail - 1
	}
	tailLen := avail - headLen
	head := strings.TrimRightFunc(string(runes[:headLen]), unicode.IsSpace)
	tail := strings.TrimLeftFunc(string(runes[len(runes)-tailLen:]), unicode.IsSpace)
	if head == "" {
		return strings.TrimSpace(string(runes[len(runes)-limit:]))
	}
	if tail == "" {
		return strings.TrimSpace(string(runes[:limit]))
	}
	out := head + ellipsis + tail
	if utf8.RuneCountInString(out) > limit {
		r := []rune(out)
		out = string(r[:limit])
	}
	return out
}

// 按 Unicode 字符计数，先保留上一版，再由近及远填充完整问答；末轮过长时为回答留出空间。
func recapMaterial(input *contracts.SessionRecapInput) (*platformai.Recap, []platformai.VisibleTurn, bool) {
	remaining := 8000
	var previous *platformai.Recap
	if p := input.Previous; p != nil {
		previous = &platformai.Recap{Done: p.Done}
		for _, item := range p.Done {
			remaining -= utf8.RuneCountInString(item)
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
