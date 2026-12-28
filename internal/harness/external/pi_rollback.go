package external

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出 Pi 回退策略挂载与安全副本清理（design/0040）
// ==============================

var _ contracts.RollbackCapableSession = (*piSession)(nil)

// RollbackStrategy 返回绑定到当前 Pi 会话的零损原位回退策略实现。
func (s *piSession) RollbackStrategy() contracts.RollbackStrategy {
	return &piRollbackStrategy{sess: s}
}

// PurgeExternalSession 实现 [contracts.HarnessStoragePurger]，用于安全清理 Pi 无桥接扩展兜底分叉产生的
// 孤立 `.jsonl` 会话副本文件。
//
// 安全约束（design/0040 & design/0042）：
//   - 拒绝空路径、非 `.jsonl` 文件及符号链接；
//   - 使用 Go 1.24+ [os.OpenRoot] 锚定父目录读取首行，确认包含 Pi 会话头签名（`"type":"session"`）后再物理删除；
//   - 目标文件已不存在时直接返回 nil 保证发件箱幂等。
func (d *PiDriver) PurgeExternalSession(_ context.Context, target contracts.HarnessStoragePurgeTarget) error {
	path := strings.TrimSpace(target.ExternalSessionPath)
	if path == "" {
		// 仅传入 sessionId 且不是绝对 .jsonl 路径时不误删任何文件。
		candidate := strings.TrimSpace(target.ExternalSessionID)
		if filepath.IsAbs(candidate) && strings.HasSuffix(strings.ToLower(candidate), ".jsonl") {
			path = candidate
		}
	}
	if path == "" {
		// 冷态只有 ID 时仅在默认受管目录精确匹配文件名，随后还需验证头部 ID。
		id := strings.TrimSpace(target.ExternalSessionID)
		dir := resolvePiSessionDir(resolvePiDaemonDir(nil), nil, contracts.OpenSessionOptions{})
		entries, err := os.ReadDir(dir)
		if err != nil {
			return fmt.Errorf("pi purge locate session: %w", err)
		}
		for _, entry := range entries {
			if id != "" && strings.HasSuffix(entry.Name(), "_"+id+".jsonl") {
				if path != "" {
					return fmt.Errorf("pi purge ambiguous session file")
				}
				path = filepath.Join(dir, entry.Name())
			}
		}
		if path == "" {
			return fmt.Errorf("pi purge session path unresolved")
		}
	}
	cleanPath := filepath.Clean(path)
	if !filepath.IsAbs(cleanPath) || !strings.HasSuffix(strings.ToLower(cleanPath), ".jsonl") {
		return fmt.Errorf("pi purge invalid session path")
	}

	fi, err := os.Lstat(cleanPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("pi purge lstat %q: %w", cleanPath, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 || fi.IsDir() {
		return fmt.Errorf("pi purge refused symlink or directory: %q", cleanPath)
	}

	dir := filepath.Dir(cleanPath)
	base := filepath.Base(cleanPath)
	root, err := os.OpenRoot(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("pi purge open root %q: %w", dir, err)
	}
	defer func() { _ = root.Close() }()

	f, err := root.Open(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("pi purge open %q: %w", cleanPath, err)
	}
	reader := bufio.NewReaderSize(f, 4096)
	firstLine, readErr := reader.ReadString('\n')
	_ = f.Close()
	if readErr != nil && len(strings.TrimSpace(firstLine)) == 0 {
		return fmt.Errorf("pi purge read header: %w", readErr)
	}
	if id := strings.TrimSpace(target.ExternalSessionID); id != "" && !filepath.IsAbs(id) {
		var header struct {
			ID string `json:"id"`
		}
		if json.Unmarshal([]byte(firstLine), &header) != nil || header.ID != id {
			return fmt.Errorf("pi purge refused mismatched session ID")
		}
	}
	if !isPiSessionHeaderLine(firstLine) {
		return fmt.Errorf("pi purge refused file without pi session header signature: %q", cleanPath)
	}

	if err := root.Remove(base); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("pi purge remove %q: %w", cleanPath, err)
	}
	return nil
}

// ==============================
// 私有 Pi 原位树导航与 RPC Fork 兜底回退策略
// ==============================

type piBridgeRewindResult struct {
	OK       bool   `json:"ok"`
	TargetID string `json:"targetId,omitempty"`
	Error    string `json:"error,omitempty"`
}

type piRollbackStrategy struct {
	sess *piSession
}

var _ contracts.RollbackStrategy = (*piRollbackStrategy)(nil)

// Capabilities 实现 [contracts.RollbackStrategy]，声明 Pi 原生支持树导航/分叉回退且无需回合前外部备份。
func (p *piRollbackStrategy) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{
		SupportsConversation:   true,
		RequiresPreTurnCapture: false,
	}
}

// BeforeTurn 实现 [contracts.RollbackStrategy]，查询当前 Pi 对话树叶节点 ID 作为回合前回退锚点。
func (p *piRollbackStrategy) BeforeTurn(ctx context.Context, turnIndex int, turnID string) (*contracts.TurnRollbackAnchor, error) {
	if p == nil || p.sess == nil || p.sess.isDone() {
		return nil, nil
	}
	if turnIndex == 0 {
		return &contracts.TurnRollbackAnchor{TurnID: turnID}, nil
	}
	leafID, err := p.sess.queryCurrentTreeLeafID(ctx)
	if err != nil {
		return nil, err
	}
	return &contracts.TurnRollbackAnchor{
		TurnID:          turnID,
		ExternalEntryID: leafID,
	}, nil
}

// Rollback 实现 [contracts.RollbackStrategy]，优先经桥接扩展原位 navigateTree，否则走新会话或 fork 回退。
func (p *piRollbackStrategy) Rollback(
	ctx context.Context,
	isFirstTurn bool,
	anchor contracts.TurnRollbackAnchor,
	_ []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if p == nil || p.sess == nil || p.sess.isDone() {
		return nil, fmt.Errorf("%w: pi session is closed", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	prevLeaf, _ := p.sess.queryCurrentTreeLeafID(ctx)
	prevFile := p.sess.queryCurrentSessionFile(ctx)

	// 1. 回退第 1 轮（清空到起点）：通过 Pi new_session 创建干净空上下文，保留原 sessionFile 供 /redo 秒切回。
	if isFirstTurn {
		newFile, err := p.sess.switchToFreshEmptySession(ctx)
		if err != nil {
			return nil, err
		}
		return &contracts.RollbackApplyResult{
			UpdatedExternalSessionID: newFile,
			RedoToken: contracts.RollbackRedoToken{
				PreviousExternalSessionID: prevFile,
				NativeTreeLeafID:          prevLeaf,
				WorkingCopyExternalID:     newFile,
				WorkingCopyExternalPath:   newFile,
			},
		}, nil
	}

	targetEntryID := strings.TrimSpace(anchor.ExternalEntryID)

	// 2. 首选路径：已加载 verdor_bridge.mjs 扩展且有树游标锚点，零额外文件原地 navigateTree + appendEntry。
	p.sess.stateMu.Lock()
	bridgeReady := p.sess.bridgeReady
	p.sess.stateMu.Unlock()

	if bridgeReady && targetEntryID != "" {
		if err := p.sess.navigateTreeViaBridge(ctx, targetEntryID); err == nil {
			return &contracts.RollbackApplyResult{
				RedoToken: contracts.RollbackRedoToken{
					PreviousExternalSessionID: prevFile,
					NativeTreeLeafID:          prevLeaf,
				},
			}, nil
		}
	}

	// 3. 兜底路径（无桥接扩展或旧版 Pi）：调用标准 RPC fork(entryId) 切至新分支文件并保留旧文件供 Redo。
	if targetEntryID == "" {
		return nil, fmt.Errorf("%w: missing pi tree entry anchor for turn %q", contracts.ErrPreconditionFailed, anchor.TurnID)
	}
	newFile, err := p.sess.forkInPlaceFallback(ctx, targetEntryID)
	if err != nil {
		return nil, err
	}
	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: newFile,
		RedoToken: contracts.RollbackRedoToken{
			PreviousExternalSessionID: prevFile,
			NativeTreeLeafID:          prevLeaf,
			WorkingCopyExternalID:     newFile,
			WorkingCopyExternalPath:   newFile,
		},
	}, nil
}

// Redo 实现 [contracts.RollbackStrategy]，切换回原会话文件或导航至原树叶节点以重做已回退分支。
func (p *piRollbackStrategy) Redo(
	ctx context.Context,
	token contracts.RollbackRedoToken,
	_ []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if p == nil || p.sess == nil || p.sess.isDone() {
		return nil, fmt.Errorf("%w: pi session is closed", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	curFile := p.sess.queryCurrentSessionFile(ctx)
	prevFile := strings.TrimSpace(token.PreviousExternalSessionID)
	if prevFile != "" && prevFile != curFile {
		if err := p.sess.switchToSessionFile(ctx, prevFile); err != nil {
			return nil, err
		}
		return &contracts.RollbackApplyResult{
			UpdatedExternalSessionID: prevFile,
		}, nil
	}

	targetLeaf := strings.TrimSpace(token.NativeTreeLeafID)
	if targetLeaf != "" {
		if err := p.sess.navigateTreeViaBridge(ctx, targetLeaf); err != nil {
			return nil, err
		}
		return &contracts.RollbackApplyResult{}, nil
	}

	return nil, fmt.Errorf("%w: pi redo token contains neither session file nor tree leaf anchor", contracts.ErrPreconditionFailed)
}

// BuildPurgeTargets 实现 [contracts.RollbackStrategy]，将废弃的 Pi 会话文件路径映射为外部清理目标列表。
func (p *piRollbackStrategy) BuildPurgeTargets(anchors []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	out := make([]contracts.HarnessStoragePurgeTarget, 0, len(anchors))
	for _, a := range anchors {
		path := strings.TrimSpace(a.PreTurnExternalPath)
		if path == "" && filepath.IsAbs(strings.TrimSpace(a.PreTurnExternalID)) {
			path = strings.TrimSpace(a.PreTurnExternalID)
		}
		if path == "" && p != nil && p.sess != nil {
			p.sess.stateMu.Lock()
			if a.PreTurnExternalID != "" && a.PreTurnExternalID == p.sess.externalSessionID {
				path = p.sess.sessionFile
			}
			p.sess.stateMu.Unlock()
		}
		if path == "" && strings.TrimSpace(a.PreTurnExternalID) == "" {
			continue
		}
		out = append(out, contracts.HarnessStoragePurgeTarget{
			OriginSessionID:     a.SessionID,
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_PI,
			ExternalSessionID:   strings.TrimSpace(a.PreTurnExternalID),
			ExternalSessionPath: path,
		})
	}
	return out
}

func (s *piSession) queryCurrentTreeLeafID(ctx context.Context) (string, error) {
	resp, err := s.sendCommand(ctx, piRPCRequest{Type: "get_tree"})
	if err != nil {
		return "", fmt.Errorf("pi get_tree: %w", err)
	}
	if !resp.Success {
		return "", fmt.Errorf("pi get_tree rejected: %s", resp.Error)
	}
	var treeData struct {
		LeafID string `json:"leafId"`
	}
	if len(resp.Data) > 0 {
		_ = json.Unmarshal(resp.Data, &treeData)
	}
	return strings.TrimSpace(treeData.LeafID), nil
}

func (s *piSession) queryCurrentSessionFile(ctx context.Context) string {
	if resp, err := s.sendCommand(ctx, piRPCRequest{Type: "get_state"}); err == nil && resp.Success && len(resp.Data) > 0 {
		var st piStateResponseData
		if json.Unmarshal(resp.Data, &st) == nil {
			if sf := strings.TrimSpace(st.SessionFile); sf != "" {
				return sf
			}
			if sid := strings.TrimSpace(st.SessionID); sid != "" {
				return sid
			}
		}
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if strings.TrimSpace(s.sessionFile) != "" {
		return strings.TrimSpace(s.sessionFile)
	}
	return strings.TrimSpace(s.externalSessionID)
}

func (s *piSession) navigateTreeViaBridge(ctx context.Context, targetEntryID string) error {
	waiter := make(chan piBridgeRewindResult, 1)
	s.stateMu.Lock()
	s.rewindWaiter = waiter
	s.stateMu.Unlock()
	defer func() {
		s.stateMu.Lock()
		if s.rewindWaiter == waiter {
			s.rewindWaiter = nil
		}
		s.stateMu.Unlock()
	}()

	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:    "prompt",
		Message: "/verdor-rewind " + targetEntryID,
	})
	if err != nil {
		return fmt.Errorf("pi /verdor-rewind: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("pi /verdor-rewind rejected: %s", resp.Error)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	select {
	case res := <-waiter:
		if !res.OK {
			return fmt.Errorf("pi bridge navigateTree failed: %s", res.Error)
		}
		return nil
	case <-waitCtx.Done():
		return fmt.Errorf("pi /verdor-rewind timed out: %w", waitCtx.Err())
	}
}

func (s *piSession) switchToFreshEmptySession(ctx context.Context) (string, error) {
	s.stateMu.Lock()
	origMode := normalizePiPermissionMode(s.permissionMode)
	origBridgeReady := s.bridgeReady
	s.stateMu.Unlock()

	resp, err := s.sendCommand(ctx, piRPCRequest{Type: "new_session"})
	if err != nil {
		return "", fmt.Errorf("pi new_session: %w", err)
	}
	if !resp.Success {
		return "", fmt.Errorf("pi new_session rejected: %s", resp.Error)
	}
	newFile := s.queryCurrentSessionFile(ctx)
	s.stateMu.Lock()
	s.sessionFile = newFile
	if newFile != "" {
		s.externalSessionID = newFile
	}
	s.stateMu.Unlock()

	if origBridgeReady && origMode != "" {
		_, _ = s.sendCommand(ctx, piRPCRequest{
			Type:    "prompt",
			Message: "/verdor-set-mode " + origMode,
		})
	}
	return newFile, nil
}

func (s *piSession) switchToSessionFile(ctx context.Context, sessionPath string) error {
	s.stateMu.Lock()
	origMode := normalizePiPermissionMode(s.permissionMode)
	origBridgeReady := s.bridgeReady
	s.stateMu.Unlock()

	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:        "switch_session",
		SessionPath: sessionPath,
	})
	if err != nil {
		return fmt.Errorf("pi switch_session: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("pi switch_session rejected: %s", resp.Error)
	}
	s.stateMu.Lock()
	s.sessionFile = sessionPath
	s.externalSessionID = sessionPath
	s.stateMu.Unlock()

	if origBridgeReady && origMode != "" {
		_, _ = s.sendCommand(ctx, piRPCRequest{
			Type:    "prompt",
			Message: "/verdor-set-mode " + origMode,
		})
	}
	return nil
}

func (s *piSession) forkInPlaceFallback(ctx context.Context, entryID string) (string, error) {
	s.stateMu.Lock()
	origMode := normalizePiPermissionMode(s.permissionMode)
	origBridgeReady := s.bridgeReady
	s.stateMu.Unlock()

	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:    "fork",
		EntryID: entryID,
	})
	if err != nil {
		return "", fmt.Errorf("pi fork fallback: %w", err)
	}
	if !resp.Success {
		return "", fmt.Errorf("pi fork fallback rejected: %s", resp.Error)
	}
	newFile := s.queryCurrentSessionFile(ctx)
	s.stateMu.Lock()
	s.sessionFile = newFile
	if newFile != "" {
		s.externalSessionID = newFile
	}
	s.stateMu.Unlock()

	if origBridgeReady && origMode != "" {
		_, _ = s.sendCommand(ctx, piRPCRequest{
			Type:    "prompt",
			Message: "/verdor-set-mode " + origMode,
		})
	}
	return newFile, nil
}

func isPiSessionHeaderLine(line string) bool {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return false
	}
	var hdr struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal([]byte(trimmed), &hdr); err != nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(hdr.Type), "session")
}
