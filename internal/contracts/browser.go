package contracts

import (
	"context"
	"errors"
)

// ==============================
// Browser Use 哨兵错误与控制状态枚举（design/0061）
// ==============================

var (
	// ErrBrowserUseDisabled 表示宿主设置已关闭 Browser Use 总开关。
	ErrBrowserUseDisabled = errors.New("browser use is disabled by host settings")
	// ErrBrowserClientUnavailable 表示当前无可用的在线 Electron 桌面端内置浏览器后端。
	ErrBrowserClientUnavailable = errors.New("no controllable desktop browser client is attached")
	// ErrBrowserAmbiguousClient 表示多个桌面端同时在线且无法确定目标归属。
	ErrBrowserAmbiguousClient = errors.New("multiple desktop browser clients attached; open session on target window")
	// ErrBrowserTabNotFound 表示目标 tab_id 未绑定到当前会话或持有客户端已下线。
	ErrBrowserTabNotFound = errors.New("browser tab not bound to current session")
	// ErrBrowserPausedByHuman 表示用户已接管该浏览器标签页，智能体操作已暂停。
	ErrBrowserPausedByHuman = errors.New("browser tab is paused by human takeover")
	// ErrBrowserDevToolsAttached 表示用户打开了开发者工具导致调试通道占用。
	ErrBrowserDevToolsAttached = errors.New("browser tab is paused because DevTools is attached")
	// ErrBrowserStaleRef 表示元素句柄 ref 所属快照代次已失效，需重新抓取快照。
	ErrBrowserStaleRef = errors.New("browser element ref is stale; take a fresh snapshot")
	// ErrBrowserDialogOpen 表示目标页面存在未处理的原生 JavaScript 弹窗，需先调用 verdor_browser_handle_dialog。
	ErrBrowserDialogOpen = errors.New("browser page has an open JavaScript dialog; handle it first")
)

const (
	// BrowserTempReleasePausePrefix 为智能体调用 verdor_browser_temporary_release 主动临时释放控制权时的 PauseReason 前缀。
	BrowserTempReleasePausePrefix = "temp_release:"
	// BrowserTempReleaseCompletedPrefix 为对话回合结束后用户在桌面端点击「完成并继续」上报的一次性恢复完成信号前缀。
	BrowserTempReleaseCompletedPrefix = "temp_release_completed:"
)

// ExtractBrowserTempReleaseReason 判断 pauseReason 是否表示智能体主动发起的临时释放等待态，并返回对应的释放原因说明。
func ExtractBrowserTempReleaseReason(pauseReason string) (string, bool) {
	if len(pauseReason) < len(BrowserTempReleasePausePrefix) {
		return "", false
	}
	if pauseReason[:len(BrowserTempReleasePausePrefix)] != BrowserTempReleasePausePrefix {
		return "", false
	}
	return pauseReason[len(BrowserTempReleasePausePrefix):], true
}

// ExtractBrowserTempReleaseCompletedReason 判断 pauseReason 是否携带回合结束后的临时释放完成信号，并返回原始释放原因。
func ExtractBrowserTempReleaseCompletedReason(pauseReason string) (string, bool) {
	if len(pauseReason) < len(BrowserTempReleaseCompletedPrefix) {
		return "", false
	}
	if pauseReason[:len(BrowserTempReleaseCompletedPrefix)] != BrowserTempReleaseCompletedPrefix {
		return "", false
	}
	return pauseReason[len(BrowserTempReleaseCompletedPrefix):], true
}

// BrowserControlState 描述受管内置浏览器标签页的控制归属状态。
type BrowserControlState string

// 受管内置浏览器标签页的控制状态枚举值（design/0061 · design/0090）。
const (
	BrowserControlStateIdle            BrowserControlState = "idle"               // 未处于智能体受控态的普通浏览标签
	BrowserControlStateAgentControlled BrowserControlState = "agent_controlled"   // 智能体正积极操控中（输入锁定、展示受控光幕）
	BrowserControlStateAgentStandby    BrowserControlState = "agent_standby"      // 单轮结束后的待命锁定态（保留会话归属，下轮可继续接管）
	BrowserControlStatePausedByHuman   BrowserControlState = "paused_by_human"    // 用户点击接管或智能体主动临时释放后的人工操作态
	BrowserControlStatePausedByDevTool BrowserControlState = "paused_by_devtools" // 开发者工具附着占用调试通道导致的互斥暂停态
)

// ==============================
// Browser Use 纯领域数据结构与后端抽象
// ==============================

// BrowserTabBinding 描述单个已绑定或受控的内置浏览器标签页摘要（脱敏，不含敏感查询参数）。
type BrowserTabBinding struct {
	TabID             string              `json:"tab_id"`                 // 桌面端内置浏览器标签页唯一标识
	OwnerSessionID    string              `json:"owner_session_id"`       // 当前占用该标签页的会话 ID
	HandedOffFromUser bool                `json:"handed_off_from_user"`   // 是否由用户显式移交已有标签页而非智能体新建
	ControlState      BrowserControlState `json:"control_state"`          // 当前控制归属状态
	ControlEpoch      uint64              `json:"control_epoch"`          // 单调递增的控制代次（用于并发接管防竞态）
	DisplayHost       string              `json:"display_host"`           // 脱敏后的当前页面主机名
	Title             string              `json:"title"`                  // 当前页面标题
	PauseReason       string              `json:"pause_reason,omitempty"` // 暂停或临时释放时的受控原因编码
}

// BrowserCommandRequest 描述从 Daemon MCP 工具下发至浏览器执行后端的单次原子指令。
type BrowserCommandRequest struct {
	RequestID            string // 单次指令调用唯一标识
	SessionID            string // 发起调用的会话 ID
	TabID                string // 目标浏览器标签页 ID（打开新标签时可为空）
	Action               string // 标准浏览器动作名称（navigate/click/fill/scroll/snapshot 等）
	PayloadJSON          string // 动作参数 JSON 载荷
	TimeoutMs            uint32 // 单次动作执行超时毫秒预算
	ExpectedControlEpoch uint64 // 期望的控制代次（防止在用户接管后执行迟到命令）
}

// BrowserCommandResponse 描述浏览器执行后端回传的结构化结果与可选截图字节。
type BrowserCommandResponse struct {
	RequestID    string // 对应的指令请求标识
	OK           bool   // 浏览器动作是否执行成功
	ErrorCode    string // 失败时的机器可读错误码
	ErrorMessage string // 失败时的可读说明文本
	ResultJSON   string // 成功时的结构化回执 JSON（如 AXTree 快照、页面指标）
	ImagePNG     []byte // 可选的页面截图 PNG 原始字节
}

// BrowserControlStatusSummary 描述指定会话当前可见的内置浏览器控制状态。
type BrowserControlStatusSummary struct {
	DesktopClientAvailable bool                // 当前是否存在可受控的在线 Electron 桌面端浏览器后端
	BrowserUseEnabled      bool                // 宿主机设置是否已启用 Browser Use 总开关
	FullCDPEnabled         bool                // 是否启用高级 CDP 调试透传能力
	SessionTabs            []BrowserTabBinding // 当前归属于该会话的受控标签页绑定列表
}

// BrowserBackend 定义与传输协议解耦的内置浏览器执行后端纯契约（Phase 1 由 ClientBridgeHub 实现，
// Phase 2 可无侵入接入 Daemon 侧无头浏览器后端）。
type BrowserBackend interface {
	// ExecuteCommand 在 sessionID 作用域内执行单次浏览器动作并等待结果或超时/取消。
	ExecuteCommand(ctx context.Context, req BrowserCommandRequest) (BrowserCommandResponse, error)
	// Status 返回指定会话视角下的客户端可用性与已绑定受控标签列表。
	Status(ctx context.Context, sessionID string) BrowserControlStatusSummary
	// UpdateTabControl 处理用户发起的移交、暂停、恢复或收回控制权动作。
	UpdateTabControl(ctx context.Context, sessionID, tabID, action string) (BrowserTabBinding, error)
	// StandbySession 在单轮对话结束或中断时将该会话名下活跃受控标签页置为灰色待命锁定态（保留归属与输入锁定）。
	StandbySession(ctx context.Context, sessionID, reason string)
	// ReleaseSession 在会话删除/归档时释放该会话名下全部受控绑定。
	ReleaseSession(ctx context.Context, sessionID string)
	// RevokeAll 在全局开关关闭时中止在途动作并撤销全部受控绑定。
	RevokeAll(ctx context.Context, reason string)
}
