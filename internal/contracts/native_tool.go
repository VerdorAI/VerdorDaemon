package contracts

import (
	"context"
	"log/slog"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 内建工具专用通道与强类型投影契约（design/0093）
// ==============================

// MCPTokenAuthenticator 暴露只读令牌上下文校验，供内生 Bamboo 内存直通 Computer Use
// 每次执行时实时校验 C2 逐轮高熵令牌尚未被吊销。
type MCPTokenAuthenticator interface {
	// AuthenticateContext 校验 Bearer Token 有效性并解析出包含作用域与轮次绑定的调用上下文。
	AuthenticateContext(token string) (MCPCallAuthContext, bool)
}

// BuiltinToolEnumerator 由所有第一方内置工具提供者实现，用于无视会话开关与动态裁剪静态枚举全部内建工具定义，
// 供 CI 门禁单测验证 64 项第一方工具 100% 登记于 NativeToolCatalog。
type BuiltinToolEnumerator interface {
	// AllBuiltinToolDefinitions 返回该提供者可能暴露的全部第一方内置工具定义静态全集。
	AllBuiltinToolDefinitions() []MCPToolDefinition
}

// NativeToolEventKind 区分第一方内建工具在执行现场发出的离散生命周期阶段。
type NativeToolEventKind string

const (
	// NativeToolEventStarted 表示工具已在 Daemon 执行现场受理并进入执行阶段。
	NativeToolEventStarted NativeToolEventKind = "started"
	// NativeToolEventUpdated 表示执行中态离散跃迁（如进入审批挂起、等待人工协助或落定产物 ID）。
	NativeToolEventUpdated NativeToolEventKind = "updated"
	// NativeToolEventCompleted 表示工具执行完毕并产出权威强类型投影或终态失败/拒绝结果。
	NativeToolEventCompleted NativeToolEventKind = "completed"
)

// NativeToolEvent 由 mcpbridge.Router 执行现场经无锁异步通道直达目标 SessionActor。
// 本结构实现 [slog.LogValuer]，严格屏蔽 RawArgsJSON，严防原始入参或敏感字符落入日志与诊断导出包。
type NativeToolEvent struct {
	Kind          NativeToolEventKind        // 离散生命周期事件类型
	SessionID     string                     // 经 Bearer Token 或进程内会话鉴权解析的真实会话 ID
	TurnID        string                     // 可选：归属回合 ID（为空时由 SessionActor 绑定至当前 ActiveTurnID）
	ExecutionID   string                     // 执行现场分配的全局唯一执行标识（nt_<uuid>）
	ToolCallID    string                     // 可选：可信进程内直通的 L0 精确 tool_call_id（外部 MCP 通常为空）
	CanonicalName string                     // 经 NativeToolCatalog 归约后的权威规范工具名
	RawArgsJSON   string                     // 仅供 L1 未翻译原始入参哈希归并，绝不落日志或持久化给 Computer 域
	Meta          *corev1.ToolInvocationMeta // 经体量与安全守卫校验的权威强类型投影载荷
	DurationMs    int64                      // 执行耗时（毫秒，仅 Completed 填充）
	IsError       bool                       // 是否以失败或被拒绝告终
	TimestampMs   int64                      // 事件产生时的 Unix 毫秒时间戳
}

// LogValue 实现 [slog.LogValuer]，确保任意日志输出仅暴露脱敏元数据、彻底隐藏 RawArgsJSON。
func (e NativeToolEvent) LogValue() slog.Value {
	attrs := []slog.Attr{
		slog.String("kind", string(e.Kind)),
		slog.String("session_id", e.SessionID),
		slog.String("execution_id", e.ExecutionID),
		slog.String("canonical_name", e.CanonicalName),
		slog.Bool("is_error", e.IsError),
		slog.Int64("duration_ms", e.DurationMs),
	}
	if e.ToolCallID != "" {
		attrs = append(attrs, slog.String("tool_call_id", e.ToolCallID))
	}
	if e.Meta != nil {
		attrs = append(attrs,
			slog.String("origin", e.Meta.GetOrigin().String()),
			slog.String("domain", e.Meta.GetNativeDomain().String()),
			slog.String("phase", e.Meta.GetPhase().String()),
		)
	}
	return slog.GroupValue(attrs...)
}

// NativeToolObserver 定义零循环依赖的单向异步观测接口，由装配层连接 mcpbridge.Router 与 DaemonCorePool。
// 实现方必须保证调用非阻塞或极短限时投递，严禁在回调内同步等待 SessionActor 落盘或反向持锁。
type NativeToolObserver interface {
	// OnNativeToolEvent 异步接收单条执行现场离散事件。
	OnNativeToolEvent(ev NativeToolEvent)
}

// NativeToolExecutionHandle 随 context.Context 注入单次工具执行调用链，供审批门控、
// Browser 临时释放与 Artifact 写入进度在执行中途上报离散阶段跃迁与关联执行标识。
type NativeToolExecutionHandle interface {
	// ExecutionID 返回当前执行现场唯一标识（nt_<uuid>）。
	ExecutionID() string
	// UpdatePhase 上报执行中离散阶段跃迁（如 WAITING_APPROVAL、WAITING_HUMAN、RUNNING），
	// 可附带最新的强类型投影快照（meta 为 nil 时沿用最近一次已知结构仅更新 phase）。
	UpdatePhase(phase corev1.NativeToolPhase, meta *corev1.ToolInvocationMeta)
}

type nativeToolExecutionHandleKey struct{}

// WithNativeToolExecutionHandle 将当前工具执行的 [NativeToolExecutionHandle] 绑定到 ctx。
func WithNativeToolExecutionHandle(ctx context.Context, handle NativeToolExecutionHandle) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if handle == nil {
		return ctx
	}
	return context.WithValue(ctx, nativeToolExecutionHandleKey{}, handle)
}

// NativeToolExecutionHandleFromContext 从 ctx 提取当前工具执行句柄；未注入时返回 nil。
func NativeToolExecutionHandleFromContext(ctx context.Context) NativeToolExecutionHandle {
	if ctx == nil {
		return nil
	}
	h, _ := ctx.Value(nativeToolExecutionHandleKey{}).(NativeToolExecutionHandle)
	return h
}
