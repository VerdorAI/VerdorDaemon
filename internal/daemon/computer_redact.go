package daemon

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 受控 Computer Use 轮次上下文与结束收尾助手（C2 / C5）
// ==============================

type computerTurnSubmissionKey struct{}

type computerTurnSubmission struct {
	targetAlias       string
	targetFingerprint string
	onTurnAllocated   func(ctx context.Context, turnID, harnessKind string) (*contracts.ComputerTurnCredential, error)
}

func withComputerTurnSubmission(ctx context.Context, sub *computerTurnSubmission) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if sub == nil {
		return ctx
	}
	return context.WithValue(ctx, computerTurnSubmissionKey{}, sub)
}

func computerTurnSubmissionFromContext(ctx context.Context) *computerTurnSubmission {
	if ctx == nil {
		return nil
	}
	sub, _ := ctx.Value(computerTurnSubmissionKey{}).(*computerTurnSubmission)
	return sub
}

func (a *SessionActor) resetComputerTurnState() {
	a.activeComputerTurnID = ""
	a.computerToolCalls = make(map[string]string)
	a.nonComputerToolCalls = make(map[string]bool)
}

func (a *SessionActor) endComputerTurn(ctx context.Context, turnID, reason string) {
	endedTurnID := a.activeComputerTurnID
	if endedTurnID != "" {
		if turnID != "" && turnID != endedTurnID {
			return
		}
		a.resetComputerTurnState()
	} else if a.parentSessionID == "" && turnID != "" {
		// 自主选窗模式下，普通顶层回合可能由模型在执行过程中按需绑定了桌面窗口；
		// 回合结束、中断或切换时同步通知后端释放本轮租约与光幕。
		endedTurnID = turnID
		a.resetComputerTurnState()
	} else {
		return
	}
	if a.onComputerTurnEnded != nil {
		endCtx := ctx
		if endCtx == nil {
			endCtx = context.Background()
		}
		a.onComputerTurnEnded(endCtx, a.sessionID, endedTurnID, reason)
	}
}

func (a *SessionActor) standbyBrowserTurn(ctx context.Context, reason string) {
	if a == nil || a.onBrowserTurnEnded == nil {
		return
	}
	endCtx := ctx
	if endCtx == nil {
		endCtx = context.Background()
	}
	a.onBrowserTurnEnded(endCtx, a.sessionID, reason)
}

func (a *SessionActor) releaseArtifactTurnLocks(turnID, reason string) {
	if a == nil || a.onArtifactTurnEnded == nil {
		return
	}
	a.onArtifactTurnEnded(a.sessionID, turnID, reason)
}

// ==============================
// Computer Use 持久化与历史广播强制脱敏助手（C5 红线）
// ==============================

const computerToolPrefix = "verdor_computer_"

// canonicalComputerToolName 识别裸名（verdor_computer_*）及带外部 MCP 服务前缀
// （如 mcp__verdor-core__verdor_computer_observe、verdor-core/verdor_computer_act）的桌面控制工具名，
// 并归约返回规范名称与是否匹配。
func canonicalComputerToolName(name string) (string, bool) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "", false
	}
	if strings.HasPrefix(trimmed, computerToolPrefix) {
		return trimmed, true
	}
	for _, sep := range []string{"__" + computerToolPrefix, "/" + computerToolPrefix, ":" + computerToolPrefix, "." + computerToolPrefix} {
		if idx := strings.LastIndex(trimmed, sep); idx >= 0 {
			return trimmed[idx+len(sep)-len(computerToolPrefix):], true
		}
	}
	return "", false
}

// isComputerToolName 判断工具名是否属于内置桌面控制（Computer Use）工具集合。
func isComputerToolName(name string) bool {
	_, ok := canonicalComputerToolName(name)
	return ok
}

func classifyComputerToolOperation(toolName string) string {
	canon, ok := canonicalComputerToolName(toolName)
	if !ok {
		return "desktop"
	}
	op := strings.TrimPrefix(canon, computerToolPrefix)
	switch op {
	case "status", "list_windows", "select_window", "open_app", "observe", "act", "release":
		return op
	default:
		return "desktop"
	}
}

// resolveComputerToolCall 检查当前事件是否属于 Computer Use 调用，并按槽位追踪未带工具名的流式碎片。
func (a *SessionActor) resolveComputerToolCall(turnID, slot, toolName string) (canonicalTool string, isComputer bool) {
	trimmed := strings.TrimSpace(toolName)
	if canon, ok := canonicalComputerToolName(trimmed); ok {
		if slot != "" {
			if a.computerToolCalls == nil {
				a.computerToolCalls = make(map[string]string)
			}
			a.computerToolCalls[slot] = canon
		}
		return canon, true
	}
	if slot != "" && a.computerToolCalls != nil {
		if prev, ok := a.computerToolCalls[slot]; ok {
			return prev, true
		}
	}
	if trimmed != "" {
		if slot != "" {
			if a.nonComputerToolCalls == nil {
				a.nonComputerToolCalls = make(map[string]bool)
			}
			a.nonComputerToolCalls[slot] = true
		}
		return trimmed, false
	}
	// 当前轮处于受控 Computer Use 轮次且收到未归类/缺名工具载荷时，按 C5 原则 Fail-Closed 脱敏。
	if turnID != "" && turnID == a.activeComputerTurnID {
		if slot == "" || !a.nonComputerToolCalls[slot] {
			if slot != "" {
				if a.computerToolCalls == nil {
					a.computerToolCalls = make(map[string]string)
				}
				a.computerToolCalls[slot] = "verdor_computer_desktop"
			}
			return "verdor_computer_desktop", true
		}
	}
	return "", false
}

// redactComputerToolInput 严格剥离桌面用户输入文本、控件 ref、snapshot、窗口标题、坐标与图像数据，
// 仅保留脱敏后的工具名与白名单操作分类标识。
func redactComputerToolInput(toolName, rawInputJSON string) string {
	canonName := strings.TrimSpace(toolName)
	if canonName == "" {
		canonName = "verdor_computer_desktop"
	}
	op := classifyComputerToolOperation(canonName)
	action := op

	if op == "act" && strings.TrimSpace(rawInputJSON) != "" {
		var parsed struct {
			Action string `json:"action"`
		}
		if json.Unmarshal([]byte(rawInputJSON), &parsed) == nil {
			switch strings.TrimSpace(parsed.Action) {
			case "press", "set_value", "click", "type", "key", "scroll":
				action = strings.TrimSpace(parsed.Action)
			}
		}
	}

	b, _ := json.Marshal(struct {
		Tool     string `json:"tool"`
		Category string `json:"action"`
		Redacted bool   `json:"redacted"`
	}{
		Tool:     canonName,
		Category: action,
		Redacted: true,
	})
	return string(b)
}

// redactComputerToolOutput 严格剥离无障碍树文本、屏幕字符、控件值、窗口标题、Base64/PNG 字节与错误回显，
// 仅保留工具名、分类、成败状态、合法投递枚举与耗时。
func redactComputerToolOutput(toolName, rawOutput string, isError bool, durationMs int64) string {
	canonName := strings.TrimSpace(toolName)
	if canonName == "" {
		canonName = "verdor_computer_desktop"
	}
	statusLabel := "ok"
	if isError {
		statusLabel = "error"
	}

	delivery := sanitizeComputerDeliveryToken(rawOutput)
	out := struct {
		Tool       string `json:"tool"`
		Category   string `json:"action"`
		Status     string `json:"status"`
		Delivery   string `json:"delivery,omitempty"`
		DurationMs int64  `json:"duration_ms,omitempty"`
		Redacted   bool   `json:"redacted"`
	}{
		Tool:       canonName,
		Category:   classifyComputerToolOperation(canonName),
		Status:     statusLabel,
		Delivery:   delivery,
		DurationMs: durationMs,
		Redacted:   true,
	}
	b, _ := json.Marshal(out)
	return string(b)
}

func sanitizeComputerDeliveryToken(rawOutput string) string {
	trimmed := strings.TrimSpace(rawOutput)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return ""
	}
	var parsed struct {
		Delivery string `json:"delivery"`
	}
	if json.Unmarshal([]byte(trimmed), &parsed) != nil {
		return ""
	}
	switch contracts.ComputerDeliveryOutcome(strings.ToLower(strings.TrimSpace(parsed.Delivery))) {
	case contracts.ComputerDeliveryNotDispatched:
		return string(contracts.ComputerDeliveryNotDispatched)
	case contracts.ComputerDeliveryDispatched:
		return string(contracts.ComputerDeliveryDispatched)
	case contracts.ComputerDeliveryUnknown:
		return string(contracts.ComputerDeliveryUnknown)
	default:
		return ""
	}
}
