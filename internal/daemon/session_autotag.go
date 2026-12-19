package daemon

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出智能标签装配选项与 RPC 入口
// ==============================

// WithAutoTagger 注入平台内置高阶智能标签建议执行器（design/0067、design/0027）。
// 未注入时后台不触发自动打标，手动 SuggestSessionTags 返回前置条件失败。
func WithAutoTagger(r *platformai.Runner) PoolOption {
	return func(p *DaemonCorePool) {
		if r == nil || p.store == nil {
			return
		}
		p.autoTagger = newAutoTagScheduler(p.reapCtx, p.store, p.noticeBus, r)
		context.AfterFunc(p.reapCtx, p.autoTagger.stop)
	}
}

// SuggestSessionTags 基于顶层主会话标题、最近最多 3 轮可见问答与现有全局标签库返回最多 3 枚候选标签（只读建议，绝不写库，design/0067）。
//
// 当 session_id 为空时返回 [codes.InvalidArgument]；子会话、已归档会话、无可见问答或未启用 auto_tag 时返回 [codes.FailedPrecondition]。
func (p *DaemonCorePool) SuggestSessionTags(ctx context.Context, req *corev1.SuggestSessionTagsRequest) (*corev1.SuggestSessionTagsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	if p.autoTagger == nil {
		return nil, status.Error(codes.FailedPrecondition, "auto_tag capability unavailable")
	}
	sid := strings.TrimSpace(req.GetSessionId())
	rec, err := p.store.GetSession(ctx, sid)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if rec.ParentSessionID != "" || rec.SubSessionDepth != 0 {
		return nil, status.Error(codes.FailedPrecondition, "tag suggestions are only supported for top-level sessions")
	}
	if rec.ArchivedUnixMs != 0 {
		return nil, status.Error(codes.FailedPrecondition, "archived session is read-only")
	}
	return p.autoTagger.suggestManual(ctx, rec)
}

// SuggestSessionTags 为指定顶层主会话按需返回智能标签建议列表（不写库），委托给 [DaemonCorePool.SuggestSessionTags]。
func (s *SessionServer) SuggestSessionTags(ctx context.Context, req *corev1.SuggestSessionTagsRequest) (*corev1.SuggestSessionTagsResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.SuggestSessionTags(ctx, req)
}

// ==============================
// 私有后台单飞打标调度器与建议解析
// ==============================

const (
	// defaultAutoTagDelay 是主会话首轮成功结算后异步自动打标的默认错峰延迟（design/0067 §3.3）。
	defaultAutoTagDelay = 2 * time.Second
	// autoTagRunTimeout 是单次后台自动打标的总体执行超时上限。
	autoTagRunTimeout = 20 * time.Second
	// maxAutoTagAdopt 是后台自动打标单次最多采纳落盘的标签数量（防标签爆炸，design/0067 §3.3）。
	maxAutoTagAdopt = 2
	// maxAutoTagExistingHints 是传入高阶模型的现有全局标签提示条数上限。
	maxAutoTagExistingHints = 50
)

type autoTagGrant interface {
	Valid(context.Context) bool
	SuggestSessionTags(ctx context.Context, title string, turns []platformai.VisibleTurn, existing []platformai.ExistingTagHint, trigger string) ([]platformai.TagSuggestion, error)
}

type autoTagState struct {
	timer   *time.Timer
	running bool
}

type autoTagScheduler struct {
	ctx               context.Context
	store             contracts.Store
	noticeBus         *NoticeBus
	prepare           func(context.Context) (autoTagGrant, error)
	resolveModelLabel func(context.Context) string
	recordSkip        func(trigger, errorCode, message string)
	delay             time.Duration // 可由测试覆盖；默认 defaultAutoTagDelay

	mu     sync.Mutex // 仅保护内存单飞与定时器表，绝不在锁内读库或推理。
	states map[string]*autoTagState
}

func newAutoTagScheduler(ctx context.Context, store contracts.Store, noticeBus *NoticeBus, runner *platformai.Runner) *autoTagScheduler {
	if ctx == nil {
		ctx = context.Background()
	}
	return &autoTagScheduler{
		ctx:       ctx,
		store:     store,
		noticeBus: noticeBus,
		delay:     defaultAutoTagDelay,
		states:    make(map[string]*autoTagState),
		prepare: func(c context.Context) (autoTagGrant, error) {
			return runner.PrepareAutoTag(c)
		},
		resolveModelLabel: func(c context.Context) string {
			st := runner.CapabilityStatus(c)
			prov := strings.TrimSpace(st.GetProviderId())
			model := strings.TrimSpace(st.GetModelId())
			switch {
			case prov != "" && model != "":
				return prov + "/" + model
			case model != "":
				return model
			default:
				return "platform-ai"
			}
		},
		recordSkip: func(trigger, errorCode, message string) {
			runner.RecordActivity(platformai.ActivityRecord{
				Feature:   platformai.FeatureAutoTag,
				Status:    "skipped",
				Trigger:   trigger,
				ErrorCode: errorCode,
				Message:   message,
			})
		},
	}
}

func (s *autoTagScheduler) stop() {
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
}

func (s *autoTagScheduler) cancel(sessionID string) {
	if s == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.states[sessionID]; st != nil {
		if st.timer != nil {
			st.timer.Stop()
			st.timer = nil
		}
		if !st.running {
			delete(s.states, sessionID)
		}
	}
}

// schedule 仅保留作单测兼容；生产回合结算后的智能标签已统一收口至 recapScheduler 的单次合并请求（design/0067）。
func (s *autoTagScheduler) schedule(sessionID string) {
	if s == nil || s.ctx.Err() != nil {
		return
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.states == nil {
		s.states = make(map[string]*autoTagState)
	}
	if existing := s.states[sid]; existing != nil && (existing.running || existing.timer != nil) {
		return
	}
	st := &autoTagState{}
	s.states[sid] = st
	wait := s.delay
	if wait < 0 {
		wait = 0
	}
	st.timer = time.AfterFunc(wait, func() {
		s.mu.Lock()
		if s.states[sid] != st || st.running || s.ctx.Err() != nil {
			s.mu.Unlock()
			return
		}
		st.timer = nil
		st.running = true
		s.mu.Unlock()

		defer func() {
			s.mu.Lock()
			st.running = false
			if s.states[sid] == st && st.timer == nil {
				delete(s.states, sid)
			}
			s.mu.Unlock()
		}()

		s.runAutoTag(sid)
	})
}

func (s *autoTagScheduler) runAutoTag(sessionID string) {
	if s == nil || s.store == nil || s.ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, autoTagRunTimeout)
	defer cancel()

	// 1. 校验会话仍有效、为未归档顶层主会话，且尚未执行过自动打标（auto_tag_state == 0）且尚无任何标签。
	rec, err := s.store.GetSession(ctx, sessionID)
	if err != nil || rec == nil || rec.ArchivedUnixMs != 0 || rec.ParentSessionID != "" || rec.SubSessionDepth != 0 || rec.AutoTagState != 0 {
		return
	}
	existingTags, err := s.store.GetSessionTags(ctx, sessionID)
	if err != nil || len(existingTags) > 0 {
		return
	}

	// 2. 校验 auto_tag 授权与可见历史问答材料。
	grant, err := s.prepare(ctx)
	if err != nil || grant == nil {
		return
	}
	refreshStore, ok := s.store.(contracts.SessionRecapRefreshStore)
	if !ok {
		return
	}
	rawTurns, err := refreshStore.LoadRecentVisibleTurns(ctx, sessionID, 3)
	if err != nil {
		return
	}
	visibleTurns := toPlatformVisibleTurns(rawTurns)
	if len(visibleTurns) == 0 {
		return
	}
	defs, err := s.store.ListTagDefinitions(ctx)
	if err != nil {
		return
	}
	hints := buildExistingTagHints(defs, nil)
	// 全局已有标签库为空时直接跳过，绝不发起无效模型调用或静默新建标签（BUG 0157）。
	if len(hints) == 0 {
		if s.recordSkip != nil {
			s.recordSkip("auto", "empty_tag_library", "全局标签库为空，已跳过自动打标")
		}
		return
	}

	// 3. 仅基于已有标签库生成最多 3 条候选，后台自动写入最多采纳 2 条已有标签的添加绑定。
	suggestions, err := grant.SuggestSessionTags(ctx, rec.Title, visibleTurns, hints, "auto")
	if err != nil || len(suggestions) == 0 || ctx.Err() != nil {
		return
	}

	// 4. 写回前复核授权指纹与会话最新标签状态，避免并发手动改标或关闭开关后错误覆盖。
	if !grant.Valid(ctx) || ctx.Err() != nil {
		return
	}
	latestRec, err := s.store.GetSession(ctx, sessionID)
	if err != nil || latestRec == nil || latestRec.ArchivedUnixMs != 0 || latestRec.ParentSessionID != "" || latestRec.SubSessionDepth != 0 || latestRec.AutoTagState != 0 {
		return
	}
	latestTags, err := s.store.GetSessionTags(ctx, sessionID)
	if err != nil || len(latestTags) > 0 {
		return
	}

	modelLabel := ""
	if s.resolveModelLabel != nil {
		modelLabel = strings.TrimSpace(s.resolveModelLabel(ctx))
	}
	bindings := make([]*contracts.SessionTagBindingRecord, 0, maxAutoTagAdopt)
	seenTagIDs := make(map[string]struct{}, maxAutoTagAdopt)

	for _, sg := range suggestions {
		if len(bindings) >= maxAutoTagAdopt {
			break
		}
		action := strings.ToLower(strings.TrimSpace(sg.Action))
		if action != "" && action != "add" {
			continue
		}
		tagID := s.resolveExistingTagDefinition(ctx, sg)
		if tagID == "" {
			continue
		}
		if _, dup := seenTagIDs[tagID]; dup {
			continue
		}
		seenTagIDs[tagID] = struct{}{}
		bindings = append(bindings, &contracts.SessionTagBindingRecord{
			SessionID:     sessionID,
			TagID:         tagID,
			Origin:        contracts.TagOriginAI,
			TaggedByModel: modelLabel,
			Reason:        strings.TrimSpace(sg.Reason),
		})
	}
	if len(bindings) == 0 {
		return
	}

	// 严格仅写入会话标签绑定表，绝不新建/修改/删除全局标签定义，也不写入 session_context_deltas（BUG 0157、design/0027）。
	if _, err := s.store.AddSessionTags(ctx, sessionID, bindings); err != nil {
		return
	}
	if enhStore, ok := s.store.(contracts.SessionPlatformEnhancementStore); ok {
		_ = enhStore.SetSessionAutoTagState(ctx, sessionID, 1)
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
}

// resolveExistingTagDefinition 严格仅解析全局标签库中已存在的标签定义，绝不创建、修改或删除标签（BUG 0157）。
func (s *autoTagScheduler) resolveExistingTagDefinition(ctx context.Context, sg platformai.TagSuggestion) string {
	if existingID := strings.TrimSpace(sg.ExistingTagID); existingID != "" {
		if def, err := s.store.GetTagDefinition(ctx, existingID); err == nil && def != nil {
			return def.TagID
		}
	}
	if name := strings.TrimSpace(sg.Name); name != "" {
		if def, err := s.store.GetTagDefinitionByName(ctx, name); err == nil && def != nil {
			return def.TagID
		}
	}
	return ""
}

func (s *autoTagScheduler) suggestManual(ctx context.Context, rec *contracts.SessionRecord) (*corev1.SuggestSessionTagsResponse, error) {
	grant, err := s.prepare(ctx)
	if err != nil || grant == nil {
		if err == nil || errors.Is(err, contracts.ErrCapabilityDisabled) {
			return nil, status.Error(codes.FailedPrecondition, "auto_tag capability is disabled or model is not ready")
		}
		return nil, mapDomainError(err)
	}
	refreshStore, ok := s.store.(contracts.SessionRecapRefreshStore)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "session history reader unavailable")
	}
	rawTurns, err := refreshStore.LoadRecentVisibleTurns(ctx, rec.SessionID, 3)
	if err != nil {
		return nil, mapDomainError(err)
	}
	visibleTurns := toPlatformVisibleTurns(rawTurns)
	if len(visibleTurns) == 0 {
		if s.recordSkip != nil {
			s.recordSkip("manual", "material_empty", "当前对话尚无可见消息，无法建议标签")
		}
		return nil, status.Error(codes.FailedPrecondition, "session has no visible conversation turns")
	}
	defs, err := s.store.ListTagDefinitions(ctx)
	if err != nil {
		return nil, mapDomainError(err)
	}
	boundTags, err := s.store.GetSessionTags(ctx, rec.SessionID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	hints := buildExistingTagHints(defs, boundTags)
	if len(hints) == 0 {
		if s.recordSkip != nil {
			s.recordSkip("manual", "empty_tag_library", "当前还没有可用标签，请先手动新建标签")
		}
		return &corev1.SuggestSessionTagsResponse{Suggestions: nil}, nil
	}

	suggestions, err := grant.SuggestSessionTags(ctx, rec.Title, visibleTurns, hints, "manual")
	if err != nil {
		if errors.Is(err, contracts.ErrCapabilityDisabled) {
			return nil, status.Error(codes.FailedPrecondition, "auto_tag capability is disabled or model is not ready")
		}
		return nil, mapDomainError(err)
	}
	defByID := make(map[string]*contracts.TagDefinitionRecord, len(defs))
	for _, d := range defs {
		if d != nil && strings.TrimSpace(d.TagID) != "" {
			defByID[strings.TrimSpace(d.TagID)] = d
		}
	}
	out := make([]*corev1.SessionTagSuggestion, 0, len(suggestions))
	for _, sg := range suggestions {
		tagID := strings.TrimSpace(sg.ExistingTagID)
		def := defByID[tagID]
		if def == nil {
			continue
		}
		action := strings.ToLower(strings.TrimSpace(sg.Action))
		if action == "" {
			action = "add"
		}
		if action != "add" && action != "remove" {
			continue
		}
		out = append(out, &corev1.SessionTagSuggestion{
			ExistingTagId: def.TagID,
			Name:          def.Name,
			Icon:          def.Icon,
			ColorToken:    def.ColorToken,
			Reason:        sg.Reason,
			Action:        action,
		})
	}
	return &corev1.SuggestSessionTagsResponse{Suggestions: out}, nil
}

func buildExistingTagHints(defs []*contracts.TagDefinitionRecord, bound []*contracts.SessionTagBindingRecord) []platformai.ExistingTagHint {
	if len(defs) == 0 {
		return nil
	}
	boundIDs := make(map[string]struct{}, len(bound))
	for _, b := range bound {
		if b != nil && strings.TrimSpace(b.TagID) != "" {
			boundIDs[strings.TrimSpace(b.TagID)] = struct{}{}
		}
	}
	limit := min(len(defs), maxAutoTagExistingHints)
	hints := make([]platformai.ExistingTagHint, 0, limit)
	for _, d := range defs {
		if d == nil || strings.TrimSpace(d.TagID) == "" || strings.TrimSpace(d.Name) == "" {
			continue
		}
		_, isBound := boundIDs[strings.TrimSpace(d.TagID)]
		hints = append(hints, platformai.ExistingTagHint{
			TagID:        strings.TrimSpace(d.TagID),
			Name:         d.Name,
			Icon:         d.Icon,
			ColorToken:   d.ColorToken,
			AlreadyBound: isBound,
		})
		if len(hints) >= limit {
			break
		}
	}
	return hints
}
