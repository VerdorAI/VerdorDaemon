package external

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
)

// ==============================
// 私有常量、契约断言与版本准入
// ==============================

const (
	// agyACPServerName 是官方 Antigravity ACP 服务在 initialize.agentInfo.name 中宣告的固定标识。
	agyACPServerName = "Antigravity ACP Server"
	// agyMinSteerVersion 是 Antigravity ACP 实测支持同会话重入 Prompt 交接的最低版本（design/0054 §2.3）。
	agyMinSteerVersion = "1.5.15"
	// agyWaitingForAnswerText 是 agy 在待决权限/提问卡未应答时拒绝并发 Prompt 的特征错误片段。
	agyWaitingForAnswerText = "the running prompt is waiting for a permission or question answer"
	// agyWaitingForAnswerMaxRetries 用于吸收 ResolveApproval 刚写回管道后的短暂异步解锁窗口。
	agyWaitingForAnswerMaxRetries = 3
	// agyWaitingForAnswerRetryDelay 是上述解锁窗口内的单次重试间隔。
	agyWaitingForAnswerRetryDelay = 50 * time.Millisecond
)

var (
	_ delivery.TurnSteererWithID          = (*acpSession)(nil)
	_ delivery.SteerConsumptionReporter   = (*acpSession)(nil)
	_ delivery.SteerAfterApprovalResolver = (*acpSession)(nil)
	_ delivery.SteerHandoffAwaiter        = (*acpSession)(nil)
	_ contracts.AsyncWaitTurnHandoffer    = (*acpSession)(nil)
)

// supportsACPSteering 按实测协议版本与服务端身份动态判定同轮插入准入（design/0054 §2.3）。
//
// Antigravity ACP 从 1.5.15 起支持在活跃 session/prompt 在途时向同一 sessionId 发送新 Prompt，
// 服务端会令旧请求以 end_turn 交接并由新请求继续承接剩余输出与工具执行；同品牌的 stream-json
// 或其他未验证 ACP 代理不继承此能力。
func supportsACPSteering(kind corev1.HarnessKind, resp acp.InitializeResponse) bool {
	h := inspectACPSteering("stdio", resp)
	if kind != corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY {
		return verifiedACPReentrantPrompts[h]
	}
	return h.protocol == 1 && h.name == agyACPServerName && agyVersionAtLeast(h.version, agyMinSteerVersion)
}

// hasAgyTurnUsageCapability 检查 Antigravity ACP 握手是否宣告按轮汇总的 turnUsage 能力（1.5.32+ / 1.6.0+）。
func hasAgyTurnUsageCapability(resp acp.InitializeResponse) bool {
	var meta struct {
		TurnUsage bool `json:"turnUsage"`
	}
	return resp.AgentCapabilities.Meta.Get("antigravity", &meta) == nil && meta.TurnUsage
}

// hasAgySystemPromptAppendCapability 检查 Antigravity ACP 握手是否声明了
// agentCapabilities._meta.antigravity.systemPrompt.append == true（agy 1.6.5 实证锁定，design/0095）。
func hasAgySystemPromptAppendCapability(resp acp.InitializeResponse) bool {
	var meta struct {
		SystemPrompt *struct {
			Append bool `json:"append"`
		} `json:"systemPrompt"`
	}
	return resp.AgentCapabilities.Meta.Get("antigravity", &meta) == nil &&
		meta.SystemPrompt != nil &&
		meta.SystemPrompt.Append
}

// agyVersionAtLeast 按 SemVer 2.0.0 三段主次修订号与预发布规则比较 actual >= minimum。
// 允许可选的 "v" 前缀与 "+build" 构建元数据；无法解析为有效三段版本号时返回 false。
func agyVersionAtLeast(actual, minimum string) bool {
	a, okA := parseAgySemver(actual)
	m, okM := parseAgySemver(minimum)
	if !okA || !okM {
		return false
	}
	if a.major != m.major {
		return a.major > m.major
	}
	if a.minor != m.minor {
		return a.minor > m.minor
	}
	if a.patch != m.patch {
		return a.patch > m.patch
	}
	if a.prerelease != m.prerelease {
		return !a.prerelease
	}
	return true
}

type agySemver struct {
	major      int
	minor      int
	patch      int
	prerelease bool
}

func parseAgySemver(raw string) (agySemver, bool) {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "v")
	if s == "" {
		return agySemver{}, false
	}
	if idx := strings.IndexByte(s, '+'); idx >= 0 {
		s = s[:idx]
	}
	prerelease := false
	if idx := strings.IndexByte(s, '-'); idx >= 0 {
		prerelease = idx+1 < len(s)
		s = s[:idx]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return agySemver{}, false
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	patch, err3 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || err3 != nil || major < 0 || minor < 0 || patch < 0 {
		return agySemver{}, false
	}
	return agySemver{major: major, minor: minor, patch: patch, prerelease: prerelease}, true
}

// isAgyWaitingForAnswerError 识别 agy 在当前回合等待权限审批或提问卡应答时明确拒收新 Prompt 的错误。
func isAgyWaitingForAnswerError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(strings.ToLower(err.Error()), agyWaitingForAnswerText)
}

// isAgyDefinitePreHandoffRejection 判断在交接前收到的错误是否属于对端明确拒收（未接收、未消费）。
// 仅当收到 JSON-RPC RequestError 或特征权限等待错误时返回 true；断连、超时等传输异常返回 false 以保留 unknown 语义。
func isAgyDefinitePreHandoffRejection(err error) bool {
	if err == nil {
		return false
	}
	if isAgyWaitingForAnswerError(err) {
		return true
	}
	var rpcErr *acp.RequestError
	return errors.As(err, &rpcErr)
}

// ==============================
// 私有 Antigravity PromptChain 交接状态与用量累加
// ==============================

// agyPromptChain 维护单轮 Antigravity ACP 的 Prompt 接力链，状态变更由 acpSession.mu 保护。
//
// gate 是容量为 1 的令牌通道，串行化连续同轮插入：每次新插入只与已被 agy 接纳的当前活跃 Prompt 竞速交接，
// 避免并发发送多条尚未确认的 Prompt 导致乱序或误拒（design/0054 §2.3）。
type agyPromptChain struct {
	ctx            context.Context
	ready          chan struct{}
	gate           chan struct{}
	next           *agyHandoff
	turnHandoff    *agyTurnHandoff
	pendingConsume []string
}

func newAgyPromptChain(ctx context.Context) *agyPromptChain {
	gate := make(chan struct{}, 1)
	gate <- struct{}{}
	return &agyPromptChain{
		ctx:   ctx,
		ready: make(chan struct{}),
		gate:  gate,
	}
}

func (c *agyPromptChain) releaseGate() {
	select {
	case c.gate <- struct{}{}:
	default:
	}
}

type agyHandoff struct {
	id          string
	ack         chan error
	result      chan agyPromptResult
	releaseOnce sync.Once
}

func (h *agyHandoff) release(gate chan struct{}) {
	h.releaseOnce.Do(func() {
		select {
		case gate <- struct{}{}:
		default:
		}
	})
}

type agyPromptResult struct {
	resp acp.PromptResponse
	err  error
}

type agyTurnHandoffAck struct {
	prevUsage     *contracts.UsageTotals
	prevCtxWindow *contracts.ContextWindowSnapshot
	err           error
}

// agyTurnHandoff 承载前景异步等待态（WAITING_ASYNC）下从旧逻辑回合热交接至全新逻辑回合的上下文：
// 旧 Prompt 返回 end_turn 后不中止活跃子代理与定时任务，而是将 s.activeTurn / s.promptGroup 原子切换至新回合，
// 由新回合承接后续输出与后台异步唤醒；交接窗口内到达的主线通知缓存在 bufferedEvents 中，待切换完成后按严格归属补发。
type agyTurnHandoff struct {
	nextTurn            *activeTurnState
	nextGroup           *acpPromptGroup
	nextCtx             context.Context
	sessionID           acp.SessionId
	blocks              []acp.ContentBlock
	imageFallbackBlocks []acp.ContentBlock
	bufferedEvents      []contracts.CanonicalEvent
	ack                 chan agyTurnHandoffAck
	ackOnce             sync.Once
	result              chan agyPromptResult
	releaseOnce         sync.Once
}

func (h *agyTurnHandoff) sendAck(ack agyTurnHandoffAck) {
	if h == nil {
		return
	}
	h.ackOnce.Do(func() {
		h.ack <- ack
	})
}

func (h *agyTurnHandoff) release(gate chan struct{}) {
	h.releaseOnce.Do(func() {
		select {
		case gate <- struct{}{}:
		default:
		}
	})
}

// ReportsSteerConsumption 表示经准入的 Antigravity ACP 会话区分交接回执与整轮消费确认（BUG 0147）。
func (s *acpSession) ReportsSteerConsumption() bool {
	return s.kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY && s.caps.GetSupportsSteer()
}

// DefersSteerUntilApprovalResolved 表示 Antigravity ACP 在权限/提问卡未应答前会拒收并发 Prompt，
// 宿主须先调用 ResolveApproval 解除底层阻塞，再在审批副作用完成后刷出暂存的同轮插入（design/0054 §2.3）。
func (s *acpSession) DefersSteerUntilApprovalResolved() bool {
	return s.ReportsSteerConsumption()
}

// AwaitsTurnStepForSteerAck 表示 Antigravity ACP 的同轮重入 Prompt 需等待当前活跃步自然返回 end_turn
// 才完成交接回执，宿主不得以 15 秒短 RPC 超时截断而误标为 unknown。
func (s *acpSession) AwaitsTurnStepForSteerAck() bool {
	return s.ReportsSteerConsumption()
}

// CanHandoffAsyncWaitTurn 报告当前 Antigravity ACP 活跃回合是否允许在前景异步等待期
// （主对话已静默、仅后台 SubAgent / schedule 挂起等待唤醒）直接热交接开启全新逻辑回合。
func (s *acpSession) CanHandoffAsyncWaitTurn(activeTurnID string) bool {
	if !s.ReportsSteerConsumption() {
		return false
	}
	if s.sharedConn != nil && s.sharedConn.isDead() {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.closed || s.exited || s.boundary != nil {
		return false
	}
	turn, group := s.activeTurn, s.promptGroup
	if turn == nil || turn.id != activeTurnID || turn.isInterrupted() {
		return false
	}
	if group == nil || group.sealed || group.agy == nil {
		return false
	}
	if group.agy.next != nil || group.agy.turnHandoff != nil || len(group.agy.pendingConsume) > 0 {
		return false
	}
	if len(s.pendingApprovals) > 0 || len(s.pendingElicitations) > 0 {
		return false
	}
	return true
}

// HandoffAsyncWaitTurn 在前景异步等待态下向同一 Antigravity ACP 会话发起全新 Prompt（完整支持文字、
// 图片、文件附件与引用），等待旧挂起 Prompt 以 end_turn 完成热交接并原子切至新回合，同时无损保留在途子代理与定时任务。
//
// 若新 Prompt 已发往对端且调用方 ctx 提前结束，绝不取消底层 turn2Ctx（避免误杀共享会话里的子代理），
// 而是返回 [*contracts.AsyncWaitHandoffInFlightError] 交由 SessionActor 异步收敛最终结果（BUG 0195 Q-01）。
func (s *acpSession) HandoffAsyncWaitTurn(
	ctx context.Context,
	activeTurnID string,
	nextInput contracts.TurnInput,
) (contracts.TurnHandoffResult, error) {
	if !s.ReportsSteerConsumption() {
		return contracts.TurnHandoffResult{}, contracts.ErrUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return contracts.TurnHandoffResult{}, ctx.Err()
	}
	if s.sharedConn != nil && s.sharedConn.isDead() {
		return contracts.TurnHandoffResult{}, fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}

	blocks, blockErr := buildACPPromptBlocksWithCapabilities(nextInput, s.allowsPromptImage())
	if blockErr != nil {
		return contracts.TurnHandoffResult{}, blockErr
	}
	var imageFallbackBlocks []acp.ContentBlock
	if hasACPImageBlocks(blocks) {
		if fb, fbErr := buildACPPromptBlocksWithCapabilities(nextInput, false); fbErr == nil {
			imageFallbackBlocks = fb
		}
	}

	nextTurnID := strings.TrimSpace(nextInput.TurnID)
	if nextTurnID == "" {
		nextTurnID = "turn_" + strings.TrimSpace(activeTurnID) + "_next"
	}

	s.mu.Lock()
	turn, group := s.activeTurn, s.promptGroup
	if turn == nil || turn.id != activeTurnID || group == nil || group.agy == nil || group.sealed || turn.isInterrupted() || s.closing || s.closed || s.exited || s.boundary != nil || len(group.agy.pendingConsume) > 0 {
		s.mu.Unlock()
		return contracts.TurnHandoffResult{}, contracts.ErrPreconditionFailed
	}
	chain := group.agy
	extID := s.externalSessionID
	s.mu.Unlock()

	select {
	case <-chain.ready:
	case <-chain.ctx.Done():
		return contracts.TurnHandoffResult{}, contracts.ErrPreconditionFailed
	case <-ctx.Done():
		return contracts.TurnHandoffResult{}, ctx.Err()
	}

	select {
	case <-chain.gate:
	case <-chain.ctx.Done():
		return contracts.TurnHandoffResult{}, contracts.ErrPreconditionFailed
	case <-ctx.Done():
		return contracts.TurnHandoffResult{}, ctx.Err()
	}

	s.mu.Lock()
	if s.activeTurn != turn || group.sealed || turn.isInterrupted() || s.closing || s.closed || s.exited || s.boundary != nil || chain.next != nil || chain.turnHandoff != nil || len(chain.pendingConsume) > 0 || ctx.Err() != nil {
		s.mu.Unlock()
		chain.releaseGate()
		return contracts.TurnHandoffResult{}, contracts.ErrPreconditionFailed
	}
	if len(s.pendingApprovals) > 0 || len(s.pendingElicitations) > 0 {
		s.mu.Unlock()
		chain.releaseGate()
		return contracts.TurnHandoffResult{}, fmt.Errorf("%w: %s", contracts.ErrPreconditionFailed, agyWaitingForAnswerText)
	}

	turn2Ctx, turn2Cancel := context.WithCancel(context.Background())
	nextTurn := &activeTurnState{
		id:       nextTurnID,
		cancel:   turn2Cancel,
		cancelCh: make(chan struct{}),
		done:     make(chan struct{}),
	}
	nextGroup := &acpPromptGroup{
		agy: newAgyPromptChain(turn2Ctx),
	}
	ho := &agyTurnHandoff{
		nextTurn:            nextTurn,
		nextGroup:           nextGroup,
		nextCtx:             turn2Ctx,
		sessionID:           acp.SessionId(extID),
		blocks:              blocks,
		imageFallbackBlocks: imageFallbackBlocks,
		ack:                 make(chan agyTurnHandoffAck, 1),
		result:              make(chan agyPromptResult, 1),
	}
	chain.turnHandoff = ho
	s.mu.Unlock()

	s.invalidateStagedPreForkForTurnStart()

	go func() {
		resp, err := s.conn.Prompt(turn2Ctx, acp.PromptRequest{
			SessionId: ho.sessionID,
			Prompt:    blocks,
		})
		if err != nil {
			s.mu.Lock()
			if chain.turnHandoff == ho {
				chain.turnHandoff = nil
				buffered := ho.bufferedEvents
				ho.bufferedEvents = nil
				shouldDrain := s.enqueueBufferedFlushLocked(turn.id, buffered, nil)
				s.mu.Unlock()
				if shouldDrain {
					s.drainBufferedEvents()
				}
				ho.release(chain.gate)
				nextTurn.cancel()
				close(nextTurn.done)
				ackErr := err
				if isAgyDefinitePreHandoffRejection(err) {
					ackErr = fmt.Errorf("%w: %v", contracts.ErrPreconditionFailed, err)
				}
				ho.sendAck(agyTurnHandoffAck{err: ackErr})
				ho.result <- agyPromptResult{resp: resp, err: err}
				return
			}
			s.mu.Unlock()
		}
		ho.result <- agyPromptResult{resp: resp, err: err}
	}()

	buildResult := func(ack agyTurnHandoffAck) (contracts.TurnHandoffResult, error) {
		if ack.err != nil {
			return contracts.TurnHandoffResult{}, ack.err
		}
		return contracts.TurnHandoffResult{
			Handle: contracts.TurnHandle{
				TurnID:            nextTurnID,
				ExternalSessionID: extID,
			},
			PrevTurnID:        activeTurnID,
			PrevTurnUsage:     ack.prevUsage,
			PrevContextWindow: ack.prevCtxWindow,
		}, nil
	}

	select {
	case ack := <-ho.ack:
		return buildResult(ack)
	case <-ctx.Done():
		// 消除 Go select 同时就绪的伪随机偏向：若交接回执已到达则优先直接返回成功。
		select {
		case ack := <-ho.ack:
			return buildResult(ack)
		default:
		}
		waitCh := make(chan contracts.AsyncWaitLateHandoffEvent, 1)
		go func() {
			ack := <-ho.ack
			res, resErr := buildResult(ack)
			waitCh <- contracts.AsyncWaitLateHandoffEvent{Result: res, Err: resErr}
		}()
		return contracts.TurnHandoffResult{}, &contracts.AsyncWaitHandoffInFlightError{
			Cause:  ctx.Err(),
			WaitCh: waitCh,
		}
	}
}

// SteerTurnWithID 在已确认主请求启动后向同一会话串行追加一条接力 Prompt（design/0054 §2.3）。
//
// 底层 Prompt 绑定回合生命周期 chain.ctx，确保调用方上下文超时或取消绝不触发 SDK 补发 session/cancel。
// 若对端在交接前明确拒收（如等待权限/提问卡应答），会干净回滚槽位且不破坏原活跃回合；
// 若拒收发生在审批刚解除后的极短解锁窗口内且本地已无未决审批，将按受控退避自动重试。
func (s *acpSession) SteerTurnWithID(ctx context.Context, turnID, deliveryID, text string) error {
	if !s.ReportsSteerConsumption() {
		return s.steerReentrantPrompt(ctx, turnID, text)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	turn, group := s.activeTurn, s.promptGroup
	if turn == nil || turn.id != turnID || group == nil || group.agy == nil || strings.TrimSpace(text) == "" {
		s.mu.Unlock()
		return contracts.ErrPreconditionFailed
	}
	chain := group.agy
	s.mu.Unlock()

	select {
	case <-chain.ready:
	case <-chain.ctx.Done():
		return contracts.ErrPreconditionFailed
	case <-ctx.Done():
		return ctx.Err()
	}

	for attempt := 0; ; attempt++ {
		err := s.steerAgyOnce(ctx, turn, group, chain, deliveryID, text)
		if err == nil {
			return nil
		}
		if !isAgyWaitingForAnswerError(err) || attempt >= agyWaitingForAnswerMaxRetries || s.hasPendingAgyInteractiveCard() {
			return err
		}
		timer := time.NewTimer(agyWaitingForAnswerRetryDelay)
		select {
		case <-timer.C:
		case <-chain.ctx.Done():
			timer.Stop()
			return contracts.ErrPreconditionFailed
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func (s *acpSession) hasPendingAgyInteractiveCard() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pendingApprovals) > 0 || len(s.pendingElicitations) > 0
}

func (s *acpSession) steerAgyOnce(
	ctx context.Context,
	turn *activeTurnState,
	group *acpPromptGroup,
	chain *agyPromptChain,
	deliveryID, text string,
) error {
	select {
	case <-chain.gate:
	case <-chain.ctx.Done():
		return contracts.ErrPreconditionFailed
	case <-ctx.Done():
		return ctx.Err()
	}

	s.mu.Lock()
	if s.activeTurn != turn || group.sealed || turn.isInterrupted() || s.closing || s.closed || s.exited || chain.next != nil || chain.turnHandoff != nil || ctx.Err() != nil {
		s.mu.Unlock()
		chain.releaseGate()
		return contracts.ErrPreconditionFailed
	}
	if len(s.pendingApprovals) > 0 || len(s.pendingElicitations) > 0 {
		s.mu.Unlock()
		chain.releaseGate()
		return fmt.Errorf("%w: %s", contracts.ErrPreconditionFailed, agyWaitingForAnswerText)
	}
	next := &agyHandoff{
		id:     deliveryID,
		ack:    make(chan error, 1),
		result: make(chan agyPromptResult, 1),
	}
	chain.next = next
	sid := acp.SessionId(s.externalSessionID)
	s.mu.Unlock()

	go func() {
		resp, err := s.conn.Prompt(chain.ctx, acp.PromptRequest{
			SessionId: sid,
			Prompt:    buildACPPromptBlocks(contracts.TurnInput{Prompt: text}),
		})
		// 新请求在交接前被拒收或断连：原请求仍在运行，回滚槽位并归还串行令牌，绝不中断原回合。
		if err != nil {
			s.mu.Lock()
			if chain.next == next {
				chain.next = nil
				s.mu.Unlock()
				next.release(chain.gate)
				ackErr := err
				if isAgyDefinitePreHandoffRejection(err) {
					ackErr = fmt.Errorf("%w: %v", contracts.ErrPreconditionFailed, err)
				}
				next.ack <- ackErr
				next.result <- agyPromptResult{resp: resp, err: err}
				return
			}
			s.mu.Unlock()
		}
		next.result <- agyPromptResult{resp: resp, err: err}
	}()

	select {
	case err := <-next.ack:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// followAgyPromptsLocked 在持锁状态进出，等待协议回包时释放锁，返回合并全链用量后的终态响应及实际交接段数。
//
// 实测 agy 1.6.0 行为：
//   - 若首段在首个模型步完成前被接棒（纯流式阶段插入），旧 Prompt 返回无 usage 的 end_turn，全量 usage 落在后续 Prompt；
//   - 若首段已在工具调用前完成过模型步（工具执行阶段插入），旧 Prompt 返回该段已发生 usage，新 Prompt 重新累加后续步；
//
// 因此每段交接均只校验无错、StopReason==end_turn 且未中断，并将链上各段 usage 累加为整轮准确用量；
// 消费确认保持保守策略：仅在末段正常以 end_turn 结束（且宣告 turnUsage 时末段自身携带 usage）后才批量发射
// CanonicalEventSteerConsumed，中断或异常收敛交由 SessionActor 按 unknown 对账（BUG 0147）。
func (s *acpSession) followAgyPromptsLocked(
	turn *activeTurnState,
	group *acpPromptGroup,
	resp acp.PromptResponse,
	err error,
) (acp.PromptResponse, error, int) {
	var (
		totalUsage *acp.Usage
		handoffs   int
	)
	for group.agy.next != nil {
		next := group.agy.next
		group.agy.next = nil
		totalUsage = addACPUsage(totalUsage, resp.Usage)
		if err != nil || resp.StopReason != acp.StopReasonEndTurn || turn.isInterrupted() {
			group.sealed = true
			next.release(group.agy.gate)
			next.ack <- fmt.Errorf("antigravity: prompt handoff not confirmed")
		} else {
			if next.id != "" {
				group.agy.pendingConsume = append(group.agy.pendingConsume, next.id)
			}
			handoffs++
			next.release(group.agy.gate)
			next.ack <- nil
		}
		s.mu.Unlock()
		result := <-next.result
		s.mu.Lock()
		if s.activeTurn != turn || group.sealed {
			if totalUsage != nil {
				resp.Usage = totalUsage
			}
			return resp, err, handoffs
		}
		resp, err = result.resp, result.err
	}
	if group.agy.turnHandoff != nil {
		// 热交接至新逻辑回合时暂不封死 group，交由 finishTurnAfterPrompt 按 turnHandoff 分支原子切换 s.activeTurn。
		totalUsage = addACPUsage(totalUsage, resp.Usage)
		if totalUsage != nil {
			resp.Usage = totalUsage
		}
		return resp, err, handoffs
	}
	group.sealed = true
	finalHasUsage := resp.Usage != nil
	totalUsage = addACPUsage(totalUsage, resp.Usage)
	if totalUsage != nil {
		resp.Usage = totalUsage
	}
	remaining := group.agy.pendingConsume
	group.agy.pendingConsume = nil
	if err == nil && resp.StopReason == acp.StopReasonEndTurn && (!s.agyTurnUsage || finalHasUsage) &&
		!turn.isInterrupted() && !s.closed && !s.exited {
		for _, id := range remaining {
			if id != "" {
				s.mu.Unlock()
				s.emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventSteerConsumed, TurnID: turn.id, ItemID: id})
				s.mu.Lock()
			}
		}
	}
	return resp, err, handoffs
}

// addACPUsage 合并两段 ACP PromptResponse.Usage，用于汇总 Antigravity PromptChain 全链 Token 用量。
func addACPUsage(base, extra *acp.Usage) *acp.Usage {
	if extra == nil {
		return base
	}
	if base == nil {
		cp := *extra
		if extra.CachedReadTokens != nil {
			v := *extra.CachedReadTokens
			cp.CachedReadTokens = &v
		}
		if extra.CachedWriteTokens != nil {
			v := *extra.CachedWriteTokens
			cp.CachedWriteTokens = &v
		}
		if extra.ThoughtTokens != nil {
			v := *extra.ThoughtTokens
			cp.ThoughtTokens = &v
		}
		return &cp
	}
	base.InputTokens += extra.InputTokens
	base.OutputTokens += extra.OutputTokens
	base.TotalTokens += extra.TotalTokens
	base.CachedReadTokens = addInt64Ptr(base.CachedReadTokens, extra.CachedReadTokens)
	base.CachedWriteTokens = addInt64Ptr(base.CachedWriteTokens, extra.CachedWriteTokens)
	base.ThoughtTokens = addInt64Ptr(base.ThoughtTokens, extra.ThoughtTokens)
	return base
}

func addInt64Ptr(a, b *int64) *int64 {
	if b == nil {
		return a
	}
	if a == nil {
		v := *b
		return &v
	}
	v := *a + *b
	return &v
}
