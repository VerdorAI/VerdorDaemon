package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有 Codex 原生无损回退（thread/fork & Turn 1 thread/start）与分叉实现（design/0040 & design/0049）
// ==============================

type codexRollbackStrategy struct {
	sess *codexSession
}

var _ contracts.RollbackStrategy = (*codexRollbackStrategy)(nil)

// Capabilities 实现 [contracts.RollbackStrategy]，声明 Codex 原生支持线程分叉回退且无需回合前外部备份。
func (r *codexRollbackStrategy) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{
		SupportsConversation:   true,
		RequiresPreTurnCapture: false,
	}
}

// BeforeTurn 实现 [contracts.RollbackStrategy]，记录上一已完成远端回合标识作为回合前回退锚点。
func (r *codexRollbackStrategy) BeforeTurn(_ context.Context, turnIndex int, turnID string) (*contracts.TurnRollbackAnchor, error) {
	if r == nil || r.sess == nil || r.sess.isClosed() {
		return nil, nil
	}
	r.sess.stateMu.Lock()
	lastTurn := strings.TrimSpace(r.sess.lastCompletedTurnID)
	r.sess.stateMu.Unlock()

	if turnIndex == 0 {
		return &contracts.TurnRollbackAnchor{
			SessionID:       r.sess.sessionID,
			TurnID:          turnID,
			ExternalEntryID: "",
		}, nil
	}
	return &contracts.TurnRollbackAnchor{
		SessionID:       r.sess.sessionID,
		TurnID:          turnID,
		ExternalEntryID: lastTurn,
	}, nil
}

// Rollback 实现 [contracts.RollbackStrategy]，Turn 1 走 thread/start，后续回合走 thread/fork 无损切至目标分支。
func (r *codexRollbackStrategy) Rollback(
	ctx context.Context,
	isFirstTurn bool,
	anchor contracts.TurnRollbackAnchor,
	_ []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if r == nil || r.sess == nil || r.sess.isClosed() || r.sess.conn == nil || r.sess.conn.isClosed() {
		return nil, fmt.Errorf("%w: codex session is closed", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	r.sess.stateMu.Lock()
	oldThreadID := strings.TrimSpace(r.sess.threadID)
	model := r.sess.currentModel
	mode := r.sess.currentMode
	roots := append([]string(nil), r.sess.writableRoots...)
	r.sess.stateMu.Unlock()

	_, approvalPolicy, sandboxMode, _ := mapVerdorModeToCodex(mode, roots)
	lastTurnID := strings.TrimSpace(anchor.ExternalEntryID)

	var rawResp json.RawMessage
	var err error
	// 严格遵守 design/0049 §二.5.2 红线：Turn 1 回退严禁传 lastTurnId: null 给 thread/fork，必须走 thread/start 建新空线程。
	if isFirstTurn || lastTurnID == "" {
		rawResp, err = r.sess.conn.call(ctx, "thread/start", codexThreadStartParams{
			CWD:                   r.sess.effectiveCWD,
			Model:                 model,
			ApprovalPolicy:        approvalPolicy,
			Sandbox:               sandboxMode,
			DeveloperInstructions: r.sess.devInstructions,
		})
	} else {
		rawResp, err = r.sess.conn.call(ctx, "thread/fork", codexThreadForkParams{
			ThreadID:              oldThreadID,
			LastTurnID:            &lastTurnID,
			CWD:                   r.sess.effectiveCWD,
			Model:                 model,
			ApprovalPolicy:        approvalPolicy,
			Sandbox:               sandboxMode,
			DeveloperInstructions: r.sess.devInstructions,
			ExcludeTurns:          true,
		})
	}
	if err != nil {
		return nil, fmt.Errorf("codex rollback thread switch: %w", err)
	}

	var env codexThreadEnvelope
	if err := json.Unmarshal(rawResp, &env); err != nil {
		return nil, fmt.Errorf("codex rollback decode thread: %w", err)
	}
	newThreadID := strings.TrimSpace(env.Thread.ID)
	if newThreadID == "" {
		return nil, errors.New("codex rollback response missing thread.id")
	}

	r.sess.rebindThreadID(newThreadID)
	r.sess.stateMu.Lock()
	r.sess.lastCompletedTurnID = lastTurnID
	r.sess.stateMu.Unlock()

	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: newThreadID,
		RedoToken: contracts.RollbackRedoToken{
			PreviousExternalSessionID: oldThreadID,
			WorkingCopyExternalID:     newThreadID,
		},
	}, nil
}

// Redo 实现 [contracts.RollbackStrategy]，经 thread/resume 切回原线程并标记临时分叉线程待异步清理。
func (r *codexRollbackStrategy) Redo(
	ctx context.Context,
	token contracts.RollbackRedoToken,
	_ []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if r == nil || r.sess == nil || r.sess.isClosed() || r.sess.conn == nil || r.sess.conn.isClosed() {
		return nil, fmt.Errorf("%w: codex session is closed", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	prevThreadID := strings.TrimSpace(token.PreviousExternalSessionID)
	if prevThreadID == "" {
		return nil, fmt.Errorf("%w: codex redo missing previous thread id", contracts.ErrInvalidArgument)
	}

	r.sess.stateMu.Lock()
	model := r.sess.currentModel
	mode := r.sess.currentMode
	roots := append([]string(nil), r.sess.writableRoots...)
	r.sess.stateMu.Unlock()
	_, approvalPolicy, sandboxMode, _ := mapVerdorModeToCodex(mode, roots)

	if _, err := r.sess.conn.call(ctx, "thread/resume", codexThreadResumeParams{
		ThreadID:              prevThreadID,
		CWD:                   r.sess.effectiveCWD,
		Model:                 model,
		ApprovalPolicy:        approvalPolicy,
		Sandbox:               sandboxMode,
		DeveloperInstructions: r.sess.devInstructions,
		ExcludeTurns:          true,
	}); err != nil {
		return nil, fmt.Errorf("codex redo thread/resume %q: %w", prevThreadID, err)
	}

	r.sess.rebindThreadID(prevThreadID)

	var discarded []contracts.TurnRollbackAnchor
	if wcID := strings.TrimSpace(token.WorkingCopyExternalID); wcID != "" && wcID != prevThreadID {
		discarded = append(discarded, contracts.TurnRollbackAnchor{
			SessionID:         r.sess.sessionID,
			PreTurnExternalID: wcID,
		})
	}
	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: prevThreadID,
		DiscardedAnchors:         discarded,
	}, nil
}

// BuildPurgeTargets 实现 [contracts.RollbackStrategy]，将废弃的 Codex 线程锚点映射为外部清理目标列表。
func (r *codexRollbackStrategy) BuildPurgeTargets(anchors []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	if r == nil || r.sess == nil || len(anchors) == 0 {
		return nil
	}
	isoMode := contracts.HarnessIsolationModePassthrough
	if r.sess.skillIsolation {
		isoMode = contracts.HarnessIsolationModeVerdorManaged
	}
	profRaw, _ := json.Marshal(struct {
		EffectiveCWD  string `json:"effective_cwd,omitempty"`
		IsolationMode string `json:"isolation_mode,omitempty"`
	}{
		EffectiveCWD:  r.sess.effectiveCWD,
		IsolationMode: isoMode,
	})
	profJSON := string(profRaw)

	out := make([]contracts.HarnessStoragePurgeTarget, 0, len(anchors))
	for _, a := range anchors {
		extID := strings.TrimSpace(a.PreTurnExternalID)
		if extID == "" {
			continue
		}
		out = append(out, contracts.HarnessStoragePurgeTarget{
			OriginSessionID:   a.SessionID,
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
			ProviderID:        "codex",
			ExternalSessionID: extID,
			LaunchProfileJSON: profJSON,
		})
	}
	return out
}

// ListForkPoints 通过 `thread/turns/list` 枚举当前 Codex 线程各历史回合标识，供原生分叉选择。
func (s *codexSession) ListForkPoints(ctx context.Context) ([]*corev1.SessionForkPoint, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isClosed() || s.conn == nil || s.conn.isClosed() {
		return nil, fmt.Errorf("%w: codex session is closed", contracts.ErrPreconditionFailed)
	}
	raw, err := s.conn.call(ctx, "thread/turns/list", map[string]any{
		"threadId": s.ExternalSessionID(),
	})
	if err != nil {
		return nil, fmt.Errorf("codex thread/turns/list: %w", err)
	}
	var resp struct {
		Turns []codexTurnObject `json:"turns"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, err
	}
	points := make([]*corev1.SessionForkPoint, 0, len(resp.Turns))
	for _, t := range resp.Turns {
		if strings.TrimSpace(t.ID) == "" {
			continue
		}
		var preview string
		for _, item := range t.Items {
			if item.Type == "userMessage" && strings.TrimSpace(item.Text) != "" {
				preview = strings.TrimSpace(item.Text)
				break
			}
		}
		points = append(points, &corev1.SessionForkPoint{
			EntryId: strings.TrimSpace(t.ID),
			Text:    preview,
		})
	}
	return points, nil
}

// ForkSession 基于指定历史回合 `entryID`（为空时克隆整条线程末梢）调用原生 `thread/fork` 派生新线程。
func (s *codexSession) ForkSession(ctx context.Context, entryID string) (*contracts.ForkSessionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isClosed() || s.conn == nil || s.conn.isClosed() {
		return nil, fmt.Errorf("%w: codex session is closed", contracts.ErrPreconditionFailed)
	}

	s.stateMu.Lock()
	tid := s.threadID
	model := s.currentModel
	mode := s.currentMode
	roots := append([]string(nil), s.writableRoots...)
	s.stateMu.Unlock()
	_, approvalPolicy, sandboxMode, _ := mapVerdorModeToCodex(mode, roots)

	params := codexThreadForkParams{
		ThreadID:              tid,
		CWD:                   s.effectiveCWD,
		Model:                 model,
		ApprovalPolicy:        approvalPolicy,
		Sandbox:               sandboxMode,
		DeveloperInstructions: s.devInstructions,
		ExcludeTurns:          true,
	}
	if trimmed := strings.TrimSpace(entryID); trimmed != "" {
		params.LastTurnID = &trimmed
	}
	raw, err := s.conn.call(ctx, "thread/fork", params)
	if err != nil {
		return nil, fmt.Errorf("codex fork thread: %w", err)
	}
	var env codexThreadEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, err
	}
	newID := strings.TrimSpace(env.Thread.ID)
	if newID == "" {
		return nil, errors.New("codex thread/fork response missing thread.id")
	}
	return &contracts.ForkSessionResult{
		NewExternalSessionID: newID,
	}, nil
}
