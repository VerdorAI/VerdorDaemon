package external

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有 Claude Code 无损回退与原生分叉实现（design/0040 & design/0048）
// ==============================

type claudeRollbackStrategy struct {
	sess *claudeSession
}

var _ contracts.RollbackStrategy = (*claudeRollbackStrategy)(nil)

// Capabilities 实现 [contracts.RollbackStrategy]，声明 Claude Code 支持无损分叉回退且无需回合前外部捕获。
func (r *claudeRollbackStrategy) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{
		SupportsConversation:   true,
		RequiresPreTurnCapture: false,
	}
}

// BeforeTurn 实现 [contracts.RollbackStrategy]，记录当前会话末条消息 UUID 作为回合前回退锚点。
func (r *claudeRollbackStrategy) BeforeTurn(_ context.Context, turnIndex int, turnID string) (*contracts.TurnRollbackAnchor, error) {
	if r == nil || r.sess == nil || r.sess.isClosed() {
		return nil, nil
	}
	r.sess.stateMu.Lock()
	lastAssistant := strings.TrimSpace(r.sess.lastAssistantUUID)
	lastUser := strings.TrimSpace(r.sess.lastUserUUID)
	r.sess.stateMu.Unlock()

	anchorUUID := lastAssistant
	if anchorUUID == "" {
		anchorUUID = lastUser
	}
	if turnIndex == 0 {
		return &contracts.TurnRollbackAnchor{
			SessionID:       r.sess.launchCfg.SessionID,
			TurnID:          turnID,
			ExternalEntryID: "",
		}, nil
	}
	return &contracts.TurnRollbackAnchor{
		SessionID:       r.sess.launchCfg.SessionID,
		TurnID:          turnID,
		ExternalEntryID: anchorUUID,
	}, nil
}

// Rollback 实现 [contracts.RollbackStrategy]，非破坏性复制源 JSONL 前缀至新外部会话并重启接续。
func (r *claudeRollbackStrategy) Rollback(
	ctx context.Context,
	isFirstTurn bool,
	anchor contracts.TurnRollbackAnchor,
	_ []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if r == nil || r.sess == nil || r.sess.isClosed() {
		return nil, fmt.Errorf("%w: claude session is closed", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	prevExtID := strings.TrimSpace(r.sess.ExternalSessionID())
	if prevExtID == "" {
		return nil, fmt.Errorf("%w: claude external session id is empty", contracts.ErrPreconditionFailed)
	}

	newExtID := uuid.NewString()
	var copiedPath string
	resumeNew := false

	if !isFirstTurn && strings.TrimSpace(anchor.ExternalEntryID) != "" {
		srcPath, err := resolveClaudeSessionJSONLPath(
			r.sess.launchCfg.HomeDir,
			prevExtID,
			r.sess.launchCfg.EffectiveCWD,
			r.sess.launchCfg.WorkspaceRoot,
		)
		if err != nil {
			return nil, fmt.Errorf("claude rollback locate source jsonl %q: %w", prevExtID, err)
		}
		dstPath, err := copyClaudeSessionJSONLPrefix(srcPath, strings.TrimSpace(anchor.ExternalEntryID), newExtID)
		if err != nil {
			return nil, fmt.Errorf("claude rollback prefix copy: %w", err)
		}
		copiedPath = dstPath
		resumeNew = true
	}

	if err := r.sess.restartWithExternalSession(ctx, newExtID, resumeNew); err != nil {
		if copiedPath != "" {
			_ = removeClaudeRegularFileNoSymlink(copiedPath)
		}
		return nil, fmt.Errorf("claude rollback restart session: %w", err)
	}

	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: newExtID,
		RedoToken: contracts.RollbackRedoToken{
			PreviousExternalSessionID: prevExtID,
			WorkingCopyExternalID:     newExtID,
			WorkingCopyExternalPath:   copiedPath,
		},
	}, nil
}

// Redo 实现 [contracts.RollbackStrategy]，切回回退前保留的原外部会话并标记临时分叉文件待清理。
func (r *claudeRollbackStrategy) Redo(
	ctx context.Context,
	token contracts.RollbackRedoToken,
	_ []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if r == nil || r.sess == nil || r.sess.isClosed() {
		return nil, fmt.Errorf("%w: claude session is closed", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	targetExtID := strings.TrimSpace(token.PreviousExternalSessionID)
	if targetExtID == "" {
		return nil, fmt.Errorf("%w: claude redo missing previous external session id", contracts.ErrInvalidArgument)
	}

	if err := r.sess.restartWithExternalSession(ctx, targetExtID, true); err != nil {
		return nil, fmt.Errorf("claude redo resume %q: %w", targetExtID, err)
	}

	var discarded []contracts.TurnRollbackAnchor
	if strings.TrimSpace(token.WorkingCopyExternalID) != "" || strings.TrimSpace(token.WorkingCopyExternalPath) != "" {
		discarded = append(discarded, contracts.TurnRollbackAnchor{
			SessionID:           r.sess.launchCfg.SessionID,
			PreTurnExternalID:   strings.TrimSpace(token.WorkingCopyExternalID),
			PreTurnExternalPath: strings.TrimSpace(token.WorkingCopyExternalPath),
		})
	}
	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: targetExtID,
		DiscardedAnchors:         discarded,
	}, nil
}

// BuildPurgeTargets 实现 [contracts.RollbackStrategy]，将废弃的分叉快照映射为 Claude 磁盘清理目标列表。
func (r *claudeRollbackStrategy) BuildPurgeTargets(anchors []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	if r == nil || r.sess == nil || len(anchors) == 0 {
		return nil
	}
	profJSON := buildClaudePurgeLaunchProfileJSON(r.sess.launchCfg)
	out := make([]contracts.HarnessStoragePurgeTarget, 0, len(anchors))
	for _, a := range anchors {
		extID := strings.TrimSpace(a.PreTurnExternalID)
		extPath := strings.TrimSpace(a.PreTurnExternalPath)
		if extID == "" && extPath == "" {
			continue
		}
		out = append(out, contracts.HarnessStoragePurgeTarget{
			OriginSessionID:     a.SessionID,
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			ProviderID:          "claude-code",
			ExternalSessionID:   extID,
			ExternalSessionPath: extPath,
			LaunchProfileJSON:   profJSON,
		})
	}
	return out
}

// ListForkPoints 扫描当前 Claude 会话 JSONL 轨迹中的所有用户发言节点，供会话原生分叉选择。
func (s *claudeSession) ListForkPoints(_ context.Context) ([]*corev1.SessionForkPoint, error) {
	extID := strings.TrimSpace(s.ExternalSessionID())
	if extID == "" {
		return nil, nil
	}
	srcPath, err := resolveClaudeSessionJSONLPath(s.launchCfg.HomeDir, extID, s.launchCfg.EffectiveCWD, s.launchCfg.WorkspaceRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	f, err := os.Open(srcPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	var points []*corev1.SessionForkPoint
	if err := forEachClaudeJSONLLine(f, func(line []byte) (bool, error) {
		uuidVal, _, text, isUser := extractClaudeSessionEntryMetadata(line)
		if !isUser || uuidVal == "" || strings.TrimSpace(text) == "" {
			return false, nil
		}
		preview := strings.TrimSpace(text)
		if len(preview) > 120 {
			preview = preview[:120]
		}
		points = append(points, &corev1.SessionForkPoint{
			EntryId: uuidVal,
			Text:    preview,
		})
		return false, nil
	}); err != nil {
		return nil, err
	}
	return points, nil
}

// ForkSession 从指定历史消息 UUID 非破坏性地派生新 Claude 会话 `.jsonl` 文件，不篡改原会话（design/0048 §二.5）。
func (s *claudeSession) ForkSession(_ context.Context, entryID string) (*contracts.ForkSessionResult, error) {
	extID := strings.TrimSpace(s.ExternalSessionID())
	if extID == "" {
		return nil, fmt.Errorf("%w: claude external session id is empty", contracts.ErrPreconditionFailed)
	}
	srcPath, err := resolveClaudeSessionJSONLPath(s.launchCfg.HomeDir, extID, s.launchCfg.EffectiveCWD, s.launchCfg.WorkspaceRoot)
	if err != nil {
		return nil, fmt.Errorf("claude fork locate source jsonl: %w", err)
	}

	newExtID := uuid.NewString()
	targetEntry := strings.TrimSpace(entryID)
	forkedPrompt := ""
	if targetEntry != "" {
		forkedPrompt, _ = readClaudeForkEntryPrompt(srcPath, targetEntry)
	}
	if _, err := copyClaudeSessionJSONLPrefix(srcPath, targetEntry, newExtID); err != nil {
		return nil, fmt.Errorf("claude fork copy jsonl: %w", err)
	}
	return &contracts.ForkSessionResult{
		NewExternalSessionID: newExtID,
		ForkedPrompt:         forkedPrompt,
	}, nil
}

// copyClaudeSessionJSONLPrefix 非破坏性复制 Claude 会话 JSONL 至指定 stopUUID（为空则复制全部），
// 并将每行 JSON 的 `sessionId` 重写为 newSessionID 后原子写入同目录下的 `<newSessionID>.jsonl`（0600）。
func copyClaudeSessionJSONLPrefix(srcPath, stopUUID, newSessionID string) (string, error) {
	safeNewID, err := validateSafeClaudeSessionID(newSessionID)
	if err != nil {
		return "", err
	}
	srcInfo, err := os.Lstat(srcPath)
	if err != nil {
		return "", err
	}
	if srcInfo.Mode()&os.ModeSymlink != 0 || !srcInfo.Mode().IsRegular() {
		return "", fmt.Errorf("refusing symlink or non-regular claude session file %q", srcPath)
	}

	rawBytes, err := os.ReadFile(srcPath)
	if err != nil {
		return "", err
	}

	var outBuf bytes.Buffer
	foundStop := stopUUID == ""
	if err := forEachClaudeJSONLLine(bytes.NewReader(rawBytes), func(line []byte) (bool, error) {
		var obj map[string]any
		if json.Unmarshal(line, &obj) != nil {
			return false, nil
		}
		if _, hasSID := obj["sessionId"]; hasSID {
			obj["sessionId"] = safeNewID
		}
		rewritten, mErr := json.Marshal(obj)
		if mErr != nil {
			return false, nil
		}
		outBuf.Write(rewritten)
		outBuf.WriteByte('\n')

		if stopUUID != "" {
			if lineUUID, _ := obj["uuid"].(string); strings.TrimSpace(lineUUID) == stopUUID {
				foundStop = true
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		return "", err
	}
	if !foundStop {
		return "", fmt.Errorf("%w: claude rollback anchor uuid %q not found in %s", contracts.ErrNotFound, stopUUID, filepath.Base(srcPath))
	}

	dir := filepath.Dir(srcPath)
	dstPath := filepath.Join(dir, safeNewID+".jsonl")
	tmpFile, err := os.CreateTemp(dir, ".fork-*.tmp")
	if err != nil {
		return "", err
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmpFile.Write(outBuf.Bytes()); err != nil {
		_ = tmpFile.Close()
		return "", err
	}
	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return "", err
	}
	if err := tmpFile.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		return "", err
	}
	cleanupTmp = false
	_ = os.Chmod(dstPath, 0o600)
	return dstPath, nil
}

func readClaudeForkEntryPrompt(srcPath, targetUUID string) (string, error) {
	f, err := os.Open(srcPath)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	var found string
	err = forEachClaudeJSONLLine(f, func(line []byte) (bool, error) {
		uuidVal, _, text, isUser := extractClaudeSessionEntryMetadata(line)
		if isUser && uuidVal == targetUUID {
			found = text
			return true, nil
		}
		return false, nil
	})
	return found, err
}

// forEachClaudeJSONLLine 使用无行长度上限的 bufio.Reader 逐行遍历 JSONL，避免大工具输出触发 Scanner 截断（incidents/0008）。
func forEachClaudeJSONLLine(r io.Reader, fn func(line []byte) (stop bool, err error)) error {
	br := bufio.NewReaderSize(r, 64*1024)
	for {
		raw, err := br.ReadBytes('\n')
		line := bytes.TrimSpace(raw)
		if len(line) > 0 {
			stop, cbErr := fn(line)
			if cbErr != nil {
				return cbErr
			}
			if stop {
				return nil
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}
