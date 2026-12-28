package contracts

import (
	"context"
	"errors"
	"strings"
)

// ==============================
// Computer Use 哨兵错误、控制状态与投递结果枚举（design/0062）
// ==============================

var (
	// ErrComputerUseDisabled 表示宿主设置尚未开启本机桌面控制总开关。
	ErrComputerUseDisabled = errors.New("computer use is disabled by host settings")
	// ErrComputerUnavailable 表示本机图形桌面控制端未连接、权限缺失或不支持当前操作。
	ErrComputerUnavailable = errors.New("no verified local desktop computer-use client is available")
	// ErrComputerBusy 表示本机当前已有活跃窗口占用或正在处理另一条操作请求。
	ErrComputerBusy = errors.New("computer use desktop is busy with another active lease or request")
	// ErrComputerTargetLost 表示获准窗口已关闭、应用重启或发生同名替换。
	ErrComputerTargetLost = errors.New("authorized target window is no longer available")
	// ErrComputerStaleSnapshot 表示快照或控件引用已失效，或新轮次尚未执行首次观察。
	ErrComputerStaleSnapshot = errors.New("computer use snapshot or control reference is stale; observe again")
	// ErrComputerAwaitingElevation 仅阻止本次请求，不终止租约或本轮凭据。
	ErrComputerAwaitingElevation = errors.New("awaiting_elevation: Windows 正在请求管理员权限（UAC），请在本机确认或取消后重新查看窗口。不要重复启动或代替用户确认；管理员窗口无法自动操作")
	// ErrComputerElevatedTarget 表示目标权限过高，不得自动操作。
	ErrComputerElevatedTarget = errors.New("elevated_target: 目标窗口以管理员权限运行或受系统保护，无法自动操作，请手动操作或选择普通权限窗口")
	// ErrComputerPaused 表示本轮桌面控制已因人工接管或目标失焦而暂停撤销。
	ErrComputerPaused = errors.New("computer use lease paused by human takeover")
	// ErrComputerDenied 表示用户在本机明确拒绝了本次写入、确认或发送图片请求。
	ErrComputerDenied = errors.New("computer use action denied by user")
	// ErrComputerStopped 表示本轮桌面控制已被用户停止或超时撤销，禁止恢复。
	ErrComputerStopped = errors.New("computer use lease has been stopped")
	// ErrComputerDeliveryUnknown 表示请求已跨越派发点但未能确认结果，禁止重试或补发。
	ErrComputerDeliveryUnknown = errors.New("computer use action delivery outcome is unknown; verify target state manually")
	// ErrComputerCallerUnauthorized 表示调用方未使用当前轮次顶层执行通道绑定的有效凭据。
	ErrComputerCallerUnauthorized = errors.New("caller is not authorized for the active computer use turn")
	// ErrComputerNoActiveWindow 表示当前会话尚未选定或绑定桌面窗口。
	ErrComputerNoActiveWindow = errors.New("no desktop window is currently selected; call verdor_computer_list_windows and verdor_computer_select_window (or verdor_computer_open_app) first")
	// ErrComputerLocalPeerDenied 表示连接未通过本机图形登录会话或受信任端验证。
	ErrComputerLocalPeerDenied = errors.New("computer use local peer verification failed")
)

// ComputerControlState 描述本机桌面单窗口租约当前所处的控制状态。
type ComputerControlState string

// 本机桌面控制租约状态枚举值（design/0062）。
const (
	ComputerControlStateIdle                 ComputerControlState = "idle"                  // 无活跃窗口租约
	ComputerControlStateActive               ComputerControlState = "active"                // 已绑定单窗口租约且处于受控操作态
	ComputerControlStateAwaitingConfirmation ComputerControlState = "awaiting_confirmation" // 等待用户本机确认高危操作或首次应用授权
	ComputerControlStatePausedByHuman        ComputerControlState = "paused_by_human"       // 用户人工接管或窗口失焦导致的暂停态
	ComputerControlStateStopped              ComputerControlState = "stopped"               // 已被用户显式停止或超时撤销，不可恢复
	ComputerControlStateUnknown              ComputerControlState = "unknown"               // 派发边界异常导致的未知状态，禁止自动重试
)

// ComputerDeliveryOutcome 描述单次有副作用动作在派发边界的最终确认状态。
type ComputerDeliveryOutcome string

// 本机桌面操作派发边界确认枚举值（design/0062）。
const (
	ComputerDeliveryNotDispatched ComputerDeliveryOutcome = "not_dispatched" // 动作尚未越过派发点，可安全重试或报错
	ComputerDeliveryDispatched    ComputerDeliveryOutcome = "dispatched"     // 动作已明确投递至操作系统窗口
	ComputerDeliveryUnknown       ComputerDeliveryOutcome = "unknown"        // 跨派发点断连导致结果未知，禁止自动补发
)

// ==============================
// Computer Use 配置与默认安全策略（design/0062）
// ==============================

// ComputerAutonomousLeasePrefix 标识由顶层会话自动签发的按需选窗逐轮令牌前缀（如 "auto:<turnID>"）。
const ComputerAutonomousLeasePrefix = "auto:"

// ComputerUseConfig 定义 ~/.verdor/daemon/settings.json 中 computer_use 分区的配置。
// 所有开关采用指针语义以兼容局部更新，默认严格关闭（false）。
type ComputerUseConfig struct {
	Enabled       *bool     `json:"enabled,omitempty"`        // 是否开启本机桌面窗口控制总开关（默认 false）
	ImagesEnabled *bool     `json:"images_enabled,omitempty"` // 是否允许单窗截图随观察发往模型（默认 false）
	AllowedApps   *[]string `json:"allowed_apps,omitempty"`   // 已通过首次授权的软件规范化标识列表（跨会话持久化，随时可撤销）
}

// NormalizeComputerAppID 将各平台应用标识（Bundle ID / 可执行名 / Desktop ID / 应用名）归一化为稳定小写键。
func NormalizeComputerAppID(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return ""
	}
	return trimmed
}

// ResolveComputerUseAllowedApps 解析并返回去重归一化后的已授权软件标识列表拷贝。
func ResolveComputerUseAllowedApps(cfg *ComputerUseConfig) []string {
	if cfg == nil || cfg.AllowedApps == nil || len(*cfg.AllowedApps) == 0 {
		return nil
	}
	out := make([]string, 0, len(*cfg.AllowedApps))
	seen := make(map[string]struct{}, len(*cfg.AllowedApps))
	for _, raw := range *cfg.AllowedApps {
		id := NormalizeComputerAppID(raw)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// ResolveComputerUseEnabled 解析 Computer Use 总开关；未显式开启时严格返回 false。
func ResolveComputerUseEnabled(cfg *ComputerUseConfig) bool {
	if cfg == nil || cfg.Enabled == nil {
		return false
	}
	return *cfg.Enabled
}

// ResolveComputerUseImagesEnabled 解析 Computer Use 单窗截图开关；仅当总开关与图像开关均开启时返回 true。
func ResolveComputerUseImagesEnabled(cfg *ComputerUseConfig) bool {
	if !ResolveComputerUseEnabled(cfg) || cfg.ImagesEnabled == nil {
		return false
	}
	return *cfg.ImagesEnabled
}

// ==============================
// 逐轮调用绑定凭据、工具调用上下文与后端抽象
// ==============================

// ComputerTurnTokenBinding 描述绑定至单轮顶层执行通道的桌面控制凭据元信息（C2）。
type ComputerTurnTokenBinding struct {
	SessionID            string // 真实受管顶层会话 ID
	TurnID               string // 当前活动回合 ID
	LeaseID              string // 原子生成的桌面占用租约 ID
	ConnectionGeneration uint64 // 已绑定的本地 Desktop 连接代际
	ControlEpoch         uint64 // 单调递增的本机控制代次
	Caller               string // 授权通道标识（如 "bamboo_top_level"）
	HarnessKind          string // 绑定的驱动大类
}

// ComputerTurnCredential 封装仅限本轮顶层执行通道使用的 Loopback MCP 一次性凭据。
// 明文 Token 禁止写入提示词、日志、消息历史或持久化存储。
type ComputerTurnCredential struct {
	Token       string                   `json:"-"` // 逐轮签发的高熵一次性 Loopback 令牌
	EndpointURL string                   `json:"-"` // 绑定的本机 MCP 网关端点地址
	Binding     ComputerTurnTokenBinding `json:"-"` // 凭据绑定的会话、回合、租约与连接代际上下文
}

// ComputerStatusSummary 描述本机桌面控制能力与当前占用的脱敏摘要。
type ComputerStatusSummary struct {
	ComputerUseEnabled  bool                 // 宿主机设置是否开启本机桌面控制总开关
	ImagesEnabled       bool                 // 是否允许单窗截图随观察发往模型
	LocalClientAttached bool                 // 经过内核校验的本机桌面控制端是否在线
	ActiveLeaseID       string               // 当前活跃单窗口租约 ID（空闲为空）
	ActiveSessionID     string               // 持有当前活跃租约的会话 ID
	ActiveTurnID        string               // 持有当前活跃租约的回合 ID
	State               ComputerControlState // 当前桌面控制状态
	ControlEpoch        uint64               // 单调递增的控制代次
	TargetAlias         string               // 当前受控目标窗口的脱敏别名
	MissingRequirements []string             // 缺失的系统权限或前置条件列表（如辅助功能/录屏权限）
	AllowedApps         []string             // 已通过首次授权的软件规范化标识列表
}

// ComputerToolCallParams 封装通过受限网关鉴权后下发至桌面执行器的调用参数。
type ComputerToolCallParams struct {
	Auth          MCPCallAuthContext // 通过逐次鉴权校验后的调用方身份上下文
	Operation     string             // 动作类别（"status" | "observe" | "act" | "release"）
	ArgumentsJSON string             // 原始工具入参 JSON
	IncludeImage  bool               // 是否请求附带受控窗口截图
}

// ComputerToolCallOutcome 封装桌面执行器返回的结构化工具结果与可选已确认图像字节。
type ComputerToolCallOutcome struct {
	Delivery      ComputerDeliveryOutcome // 动作派发边界的最终确认态
	ErrorCode     string                  // 失败时的机器可读错误码
	ErrorMessage  string                  // 失败时的可读说明
	ResultJSON    string                  // 成功时的结构化回执 JSON
	ImagePNG      []byte                  // 可选的单窗截图二进制图像载荷
	ImageMimeType string                  // 截图 MIME 类型（如 image/png）
}

// ComputerBackend 定义与具体 gRPC 流或测试替身解耦的本机 Computer Use 控制仲裁契约。
type ComputerBackend interface {
	// Status 返回本机桌面能力、可用性与对调用方会话可见的脱敏状态。
	Status(ctx context.Context, auth MCPCallAuthContext) ComputerStatusSummary
	// VerifyTurnCaller 核对调用方凭据是否严格匹配当前活跃会话、轮次、租约、代际与通道归属（C2）。
	VerifyTurnCaller(ctx context.Context, auth MCPCallAuthContext) error
	// ExecuteOperation 在通过归属与串行占用校验后执行单次 status/observe/act/release 请求。
	ExecuteOperation(ctx context.Context, params ComputerToolCallParams) (ComputerToolCallOutcome, error)
	// InvalidatePreparedForSession 在接受普通投递、追加或切换控制指令前销毁待兑换预登记票据。
	InvalidatePreparedForSession(sessionID, reason string)
	// RevokeTurn 在回合结束、中断或切换时立即撤销对应轮次的桌面占用与凭据。
	RevokeTurn(ctx context.Context, sessionID, turnID, reason string)
	// RevokeSession 在会话删除、归档或连接失联时释放该会话名下全部预登记与活跃占用。
	RevokeSession(ctx context.Context, sessionID, reason string)
	// RevokeAll 在全局开关关闭或守护进程退出时立即撤销全部占用与预登记。
	RevokeAll(ctx context.Context, reason string)
}
