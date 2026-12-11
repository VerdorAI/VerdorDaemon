package external

import (
	"context"
	"fmt"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出 ACP 会话回退策略挂载与共享连接换绑（design/0040）
// ==============================

var _ contracts.RollbackCapableSession = (*acpSession)(nil)

// RollbackStrategy 返回绑定到当前 ACP 会话的零损预分叉回退策略实现。
func (s *acpSession) RollbackStrategy() contracts.RollbackStrategy {
	return &acpRollbackStrategy{sess: s}
}

// PurgeExternalSession 实现 [contracts.HarnessStoragePurger]，尝试通过当前连接池中同类型存活且支持
// `session/delete` 的热连接异步清理已废弃的 ACP 外部会话快照；无可用热连接时静默幂等返回 nil。
func (d *ACPDriver) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	sid := strings.TrimSpace(target.ExternalSessionID)
	if d == nil || sid == "" {
		return nil
	}
	return d.muxPool().TryDeleteExternalSession(ctx, acp.SessionId(sid))
}

// TryDeleteExternalSession 在连接池内查找任意存活且支持 `session/delete` 的热连接发送异步删除请求；
// 严禁在持有池锁或连接锁期间发起 RPC（防 incidents/0006）。
func (p *acpMuxPool) TryDeleteExternalSession(ctx context.Context, sid acp.SessionId) error {
	if p == nil || sid == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	p.mu.RLock()
	var candidate *acpMuxConnection
	for _, bucket := range p.buckets {
		if bucket == nil {
			continue
		}
		for _, c := range bucket.conns {
			if c != nil && c.supportsDelete && c.isLive() && c.conn != nil {
				candidate = c
				break
			}
		}
		if candidate != nil {
			break
		}
	}
	p.mu.RUnlock()

	if candidate == nil {
		return nil
	}

	rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := candidate.conn.DeleteSession(rpcCtx, acp.DeleteSessionRequest{
		SessionId: sid,
	})
	if err != nil {
		// 对端返回不存在类错误视为幂等成功。
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "not found") || strings.Contains(lower, "unknown session") || strings.Contains(lower, "-32601") {
			return nil
		}
		return err
	}
	return nil
}

// rebindLogicalSession 在共享多路复用连接上原子将逻辑会话的外部路由从 oldID 切换至 newID，
// 同时级联清理 oldID 名下的历史外部子代理路由，严格遵守连接锁序。
func (c *acpMuxConnection) rebindLogicalSession(oldID, newID acp.SessionId, sess *acpSession) error {
	if c == nil || sess == nil || newID == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.exited || c.closed {
		return errACPMuxConnClosed
	}
	if existing := c.sessions[newID]; existing != nil && existing != sess {
		return fmt.Errorf("%w: %q", errACPDuplicateSessionID, newID)
	}
	if oldID != "" && c.sessions[oldID] == sess {
		delete(c.sessions, oldID)
	}
	for childID, binding := range c.childSessions {
		if binding == nil || binding.Parent == sess {
			delete(c.childSessions, childID)
		}
	}
	c.sessions[newID] = sess
	return nil
}

// ==============================
// 私有 ACP 零损预分叉回退策略实现
// ==============================

type acpRollbackStrategy struct {
	sess *acpSession
}

var _ contracts.RollbackStrategy = (*acpRollbackStrategy)(nil)

func (a *acpRollbackStrategy) Capabilities() contracts.RollbackStrategyCapabilities {
	if a == nil || a.sess == nil {
		return contracts.RollbackStrategyCapabilities{}
	}
	supported := a.sess.supportsFork && (a.sess.supportsResume || a.sess.supportsLoad)
	return contracts.RollbackStrategyCapabilities{
		SupportsConversation:   supported,
		RequiresPreTurnCapture: true,
	}
}

func (a *acpRollbackStrategy) BeforeTurn(ctx context.Context, turnIndex int, turnID string) (*contracts.TurnRollbackAnchor, error) {
	if a == nil || a.sess == nil || turnIndex == 0 {
		return nil, nil
	}
	if !a.Capabilities().SupportsConversation {
		return nil, nil
	}
	curID, conn, err := a.sess.snapshotActiveConn()
	if err != nil {
		return nil, err
	}

	forkResp, err := conn.UnstableForkSession(ctx, acp.UnstableForkSessionRequest{
		SessionId:             acp.SessionId(curID),
		Cwd:                   a.sess.effectiveCWD,
		McpServers:            a.sess.mcpServers,
		AdditionalDirectories: a.sess.addDirs,
		SystemPrompt:          a.sess.sysPrompt,
	})
	if err != nil {
		return nil, fmt.Errorf("acp pre-turn session/fork failed: %w", err)
	}
	snapID := strings.TrimSpace(string(forkResp.SessionId))
	if snapID == "" {
		return nil, fmt.Errorf("acp pre-turn session/fork returned empty sessionId")
	}

	// 立即关闭克隆出的检查点会话句柄以释放远端活跃内存，仅保留持久化冷快照（如 .db）。
	if a.sess.supportsClose {
		closeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, _ = conn.CloseSession(closeCtx, acp.CloseSessionRequest{
			SessionId: acp.SessionId(snapID),
		})
		cancel()
	}

	return &contracts.TurnRollbackAnchor{
		TurnID:            turnID,
		PreTurnExternalID: snapID,
	}, nil
}

func (a *acpRollbackStrategy) Rollback(
	ctx context.Context,
	isFirstTurn bool,
	anchor contracts.TurnRollbackAnchor,
	_ []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if a == nil || a.sess == nil {
		return nil, fmt.Errorf("%w: acp session is nil", contracts.ErrPreconditionFailed)
	}
	if !a.Capabilities().SupportsConversation {
		return nil, fmt.Errorf("%w: acp agent does not support session/fork + resume/load", contracts.ErrUnsupported)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	curID, conn, err := a.sess.snapshotActiveConn()
	if err != nil {
		return nil, err
	}
	prevConfigOpts := a.sess.ConfigOptions()

	// 先将当前活跃分支优雅休眠，保留其持久化状态供 /redo 秒切回。
	if a.sess.supportsClose && curID != "" {
		closeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, _ = conn.CloseSession(closeCtx, acp.CloseSessionRequest{
			SessionId: acp.SessionId(curID),
		})
		cancel()
	}

	var (
		workID           acp.SessionId
		newConfigOptions []acp.SessionConfigOption
		newModeState     *acp.SessionModeState
	)

	if isFirstTurn {
		newResp, err := conn.NewSession(ctx, acp.NewSessionRequest{
			Cwd:                   a.sess.effectiveCWD,
			McpServers:            a.sess.mcpServers,
			AdditionalDirectories: a.sess.addDirs,
			SystemPrompt:          a.sess.sysPrompt,
		})
		if err != nil {
			return nil, fmt.Errorf("acp rollback session/new failed: %w", err)
		}
		workID = newResp.SessionId
		newConfigOptions = newResp.ConfigOptions
		newModeState = newResp.Modes
	} else {
		snapID := acp.SessionId(strings.TrimSpace(anchor.PreTurnExternalID))
		if snapID == "" {
			return nil, fmt.Errorf("%w: missing pre-turn ACP snapshot ID for turn %q", contracts.ErrPreconditionFailed, anchor.TurnID)
		}
		resOpts, resModes, err := a.sess.resumeOrLoadExternalSession(ctx, conn, snapID)
		if err != nil {
			return nil, fmt.Errorf("acp rollback resume snapshot %q failed: %w", snapID, err)
		}

		// 从冷快照派生独立可写工作副本，随后重新休眠原冷快照以保持快照幂等可复用。
		forkResp, forkErr := conn.UnstableForkSession(ctx, acp.UnstableForkSessionRequest{
			SessionId:             snapID,
			Cwd:                   a.sess.effectiveCWD,
			McpServers:            a.sess.mcpServers,
			AdditionalDirectories: a.sess.addDirs,
			SystemPrompt:          a.sess.sysPrompt,
		})
		if forkErr == nil && strings.TrimSpace(string(forkResp.SessionId)) != "" {
			workID = forkResp.SessionId
			newConfigOptions = forkResp.ConfigOptions
			newModeState = forkResp.Modes
			if a.sess.supportsClose {
				closeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				_, _ = conn.CloseSession(closeCtx, acp.CloseSessionRequest{
					SessionId: snapID,
				})
				cancel()
			}
		} else {
			// 若代理不支持对刚恢复快照二次 fork，则直接使用已唤醒快照作为工作副本。
			workID = snapID
			newConfigOptions = resOpts
			newModeState = resModes
		}
	}

	if err := a.sess.rebindExternalSession(acp.SessionId(curID), workID, newConfigOptions, newModeState); err != nil {
		return nil, err
	}
	a.sess.replayConfigOptionsBestEffort(ctx, prevConfigOpts)

	workStr := strings.TrimSpace(string(workID))
	redoWorkingCopy := workStr
	if !isFirstTurn && workStr == strings.TrimSpace(anchor.PreTurnExternalID) {
		// 若直接复用了原冷快照作为工作副本，绝不在 Redo 时误删原快照。
		redoWorkingCopy = ""
	}
	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: workStr,
		RedoToken: contracts.RollbackRedoToken{
			PreviousExternalSessionID: curID,
			WorkingCopyExternalID:     redoWorkingCopy,
		},
	}, nil
}

func (a *acpRollbackStrategy) Redo(
	ctx context.Context,
	token contracts.RollbackRedoToken,
	_ []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if a == nil || a.sess == nil {
		return nil, fmt.Errorf("%w: acp session is nil", contracts.ErrPreconditionFailed)
	}
	prevID := acp.SessionId(strings.TrimSpace(token.PreviousExternalSessionID))
	if prevID == "" {
		return nil, fmt.Errorf("%w: missing previous ACP session ID for redo", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	curID, conn, err := a.sess.snapshotActiveConn()
	if err != nil {
		return nil, err
	}
	prevConfigOpts := a.sess.ConfigOptions()

	if a.sess.supportsClose && curID != "" && curID != string(prevID) {
		closeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, _ = conn.CloseSession(closeCtx, acp.CloseSessionRequest{
			SessionId: acp.SessionId(curID),
		})
		cancel()
	}

	resOpts, resModes, err := a.sess.resumeOrLoadExternalSession(ctx, conn, prevID)
	if err != nil {
		return nil, fmt.Errorf("acp redo resume session %q failed: %w", prevID, err)
	}
	if err := a.sess.rebindExternalSession(acp.SessionId(curID), prevID, resOpts, resModes); err != nil {
		return nil, err
	}
	a.sess.replayConfigOptionsBestEffort(ctx, prevConfigOpts)

	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: string(prevID),
	}, nil
}

func (a *acpRollbackStrategy) BuildPurgeTargets(anchors []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	if a == nil || a.sess == nil || len(anchors) == 0 {
		return nil
	}
	out := make([]contracts.HarnessStoragePurgeTarget, 0, len(anchors))
	for _, anchor := range anchors {
		extID := strings.TrimSpace(anchor.PreTurnExternalID)
		if extID == "" {
			continue
		}
		out = append(out, contracts.HarnessStoragePurgeTarget{
			OriginSessionID:   anchor.SessionID,
			HarnessKind:       a.sess.kind,
			ProviderID:        contracts.ResolveEffectiveProviderID(a.sess.providerID, a.sess.kind),
			ExternalSessionID: extID,
			LaunchProfileJSON: a.sess.purgeProfileJSON,
		})
	}
	return out
}

func (s *acpSession) snapshotActiveConn() (string, *acp.ClientSideConnection, error) {
	if s.sharedConn != nil && s.sharedConn.isDead() {
		return "", nil, fmt.Errorf("%w: ACP shared connection is closed", contracts.ErrPreconditionFailed)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.closed || s.exited || s.conn == nil {
		return "", nil, fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}
	if s.activeTurn != nil {
		return "", nil, fmt.Errorf("%w: cannot roll back while ACP turn is running", contracts.ErrPreconditionFailed)
	}
	return s.externalSessionID, s.conn, nil
}

func (s *acpSession) resumeOrLoadExternalSession(
	ctx context.Context,
	conn *acp.ClientSideConnection,
	sid acp.SessionId,
) ([]acp.SessionConfigOption, *acp.SessionModeState, error) {
	if s.supportsResume {
		resp, err := conn.ResumeSession(ctx, acp.ResumeSessionRequest{
			SessionId:             sid,
			Cwd:                   s.effectiveCWD,
			McpServers:            s.mcpServers,
			AdditionalDirectories: s.addDirs,
			SystemPrompt:          s.sysPrompt,
		})
		if err == nil {
			return resp.ConfigOptions, resp.Modes, nil
		}
		if !s.supportsLoad {
			return nil, nil, err
		}
	}
	if s.supportsLoad {
		resp, err := conn.LoadSession(ctx, acp.LoadSessionRequest{
			SessionId:             sid,
			Cwd:                   s.effectiveCWD,
			McpServers:            s.mcpServers,
			AdditionalDirectories: s.addDirs,
			SystemPrompt:          s.sysPrompt,
		})
		if err != nil {
			return nil, nil, err
		}
		return resp.ConfigOptions, resp.Modes, nil
	}
	return nil, nil, fmt.Errorf("%w: ACP agent supports neither session/resume nor session/load", contracts.ErrUnsupported)
}

func (s *acpSession) rebindExternalSession(
	oldID, newID acp.SessionId,
	configOptions []acp.SessionConfigOption,
	modeState *acp.SessionModeState,
) error {
	if s.pooled && s.sharedConn != nil {
		if err := s.sharedConn.rebindLogicalSession(oldID, newID, s); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.externalSessionID = string(newID)
	s.subagents = nil
	s.nativeSubagentsActive = false
	s.toolCallToL1Child = nil
	s.metaSubagents = nil
	s.compactions = nil
	if modeState != nil {
		s.availableModes = append([]acp.SessionMode(nil), modeState.AvailableModes...)
		s.currentMode = string(modeState.CurrentModeId)
	}
	if len(configOptions) > 0 {
		s.configOptions = convertACPConfigOptions(configOptions, s.autoApprovePermissions)
	}
	s.mu.Unlock()
	return nil
}

func (s *acpSession) replayConfigOptionsBestEffort(ctx context.Context, desired []*corev1.SessionConfigOption) {
	if len(desired) == 0 {
		return
	}
	current := s.ConfigOptions()
	curMap := make(map[string]*corev1.SessionConfigOption, len(current))
	for _, opt := range current {
		if opt != nil {
			curMap[opt.GetId()] = opt
		}
	}
	for _, want := range desired {
		if want == nil || strings.TrimSpace(want.GetId()) == "" {
			continue
		}
		cur := curMap[want.GetId()]
		if cur == nil {
			continue
		}
		isBool := strings.EqualFold(want.GetKind(), "boolean") || strings.EqualFold(want.GetKind(), "bool")
		if isBool {
			if cur.GetCurrentBool() == want.GetCurrentBool() {
				continue
			}
		} else if cur.GetCurrentValue() == want.GetCurrentValue() {
			continue
		}
		replayCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, _ = s.SetConfigOption(replayCtx, want.GetId(), want.GetCurrentValue(), want.GetCurrentBool(), isBool)
		cancel()
	}
}
