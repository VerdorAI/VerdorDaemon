package daemon

import (
	"context"
	"encoding/json"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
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

// canonicalComputerToolName 通过单一真源 [nativetool.Unwrap] 识别裸名（verdor_computer_*）、
// 带外部 MCP 服务前缀及代理壳内的桌面控制工具名，归约返回规范名称与是否匹配。
func canonicalComputerToolName(name string) (string, bool) {
	u := nativetool.Unwrap(name, "")
	if u.Origin == corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE && u.Domain == corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER {
		return u.CanonicalName, true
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

// resolveComputerToolCall 检查当前事件是否属于 Computer Use 调用，经 [nativetool.Unwrap] 穿透
// Antigravity `call_mcp_tool` / `use_mcp_tool` / `mcp_call` 包装，并在受控轮次遇到空参/未完整代理调用时
// 按 C5 Fail-Closed 原则强制触发脱敏（design/0093 §工作方式.5.4）。
func (a *SessionActor) resolveComputerToolCall(turnID, slot, toolName, rawInputJSON string) (canonicalTool string, isComputer bool) {
	trimmed := strings.TrimSpace(toolName)
	unwrapped := nativetool.Unwrap(trimmed, rawInputJSON)
	if unwrapped.Origin == corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE &&
		unwrapped.Domain == corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER {
		if slot != "" {
			if a.computerToolCalls == nil {
				a.computerToolCalls = make(map[string]string)
			}
			a.computerToolCalls[slot] = unwrapped.CanonicalName
			delete(a.nonComputerToolCalls, slot)
		}
		return unwrapped.CanonicalName, true
	}
	if slot != "" && a.computerToolCalls != nil {
		if prev, ok := a.computerToolCalls[slot]; ok {
			return prev, true
		}
	}
	if slot != "" && a.nativeTools != nil {
		if meta := a.nativeTools.MetaForSlot(slot); meta != nil &&
			meta.GetNativeDomain() == corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER {
			canon := strings.TrimSpace(meta.GetCanonicalName())
			if canon == "" {
				canon = "verdor_computer_desktop"
			}
			if a.computerToolCalls == nil {
				a.computerToolCalls = make(map[string]string)
			}
			a.computerToolCalls[slot] = canon
			delete(a.nonComputerToolCalls, slot)
			return canon, true
		}
	}
	// 受控 Computer Use 轮次中遇到未展开/空参代理工具（如 Antigravity 乱序/流式空参 call_mcp_tool），
	// 严禁写入 nonComputerToolCalls，直接按 Fail-Closed C5 触发脱敏。
	if turnID != "" && turnID == a.activeComputerTurnID {
		if unwrapped.ProxyIncomplete || (nativetool.IsMCPProxyToolName(trimmed) && nativetool.IsEmptyArgsJSON(rawInputJSON)) {
			return "verdor_computer_desktop", true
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
// 仅保留脱敏后的工具名与白名单操作分类标识（兼容穿透 call_mcp_tool 代理壳入参）。
func redactComputerToolInput(toolName, rawInputJSON string) string {
	unwrapped := nativetool.Unwrap(toolName, rawInputJSON)
	canonName := strings.TrimSpace(toolName)
	if unwrapped.Origin == corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE &&
		unwrapped.Domain == corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER &&
		unwrapped.CanonicalName != "" {
		canonName = unwrapped.CanonicalName
	}
	if canonName == "" {
		canonName = "verdor_computer_desktop"
	}
	op := classifyComputerToolOperation(canonName)
	action := op

	effectiveArgs := strings.TrimSpace(unwrapped.UnwrappedArgs)
	if effectiveArgs == "" {
		effectiveArgs = strings.TrimSpace(rawInputJSON)
	}
	if op == "act" && effectiveArgs != "" {
		var parsed struct {
			Action string `json:"action"`
		}
		if json.Unmarshal([]byte(effectiveArgs), &parsed) == nil {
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
