package plugin

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 开放插件 AI 工具实时进度上报配置与活跃票据管理（design/0097）
// ==============================

const (
	toolProgressThrottleInterval   = 200 * time.Millisecond // 单次执行最小广播间隔（最大 5 Hz，首帧免节流）
	maxPluginToolProgressBytes     = 8 * 1024               // 单帧 PluginToolProgressCallback 序列化硬上限（8 KiB）
	maxPluginToolProgressBadges    = 4                      // 单帧实时进度徽标数量上限
	maxPluginToolProgressSteps     = 6                      // 单帧实时进度子动作轨迹条数上限
	maxPluginToolProgressTotalStep = 99                     // 单次执行总步数上限
	defaultPluginToolProgressTTLMs = 30000                  // 建议前端断流清理 TTL（毫秒，兼容 10s 级阻塞轮询零闪烁）
)

// ActiveToolExecRegistration 描述进入 CallTool 执行窗口的单次开放插件 AI 工具活跃上下文。
type ActiveToolExecRegistration struct {
	ExecutionID       string // 宿主签发并与 NativeToolChannel 同源的唯一执行 ID
	PluginID          string // 所属插件 ID（宿主权威签发，绝不信任插件自报）
	PluginDisplayName string // 插件展示名称
	WorkspaceRoot     string // 绑定授权作用域的插件工作区根目录（全局/内置插件为空串）
	ToolName          string // 插件内部原始工具名
	CanonicalName     string // 全局限定工具名（plugin__<id>__<tool>）
	SessionID         string // 关联受管会话 ID（为空时禁止向全局流广播）
	TurnID            string // 关联活跃回合 ID
	DefaultIcon       string // 清单预投影默认图标（未报图标时兜底）
}

type activeToolExecEntry struct {
	ActiveToolExecRegistration
	StartedAt time.Time

	mu            sync.Mutex
	seq           uint64
	lastBroadcast time.Time
	hasReported   bool
}

// WithCallbackToolProgressPublisher 为 [HostCallbackHub] 注入纯内存实时进度广播器（通常为 CallbackBus）。
func WithCallbackToolProgressPublisher(pub contracts.PluginToolProgressPublisher) HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.progressPub = pub
	}
}

// WithCallbackToolCallSlotResolver 为 [HostCallbackHub] 注入无阻塞 tool_call_id 回查函数（design/0097）。
func WithCallbackToolCallSlotResolver(resolver contracts.ToolCallSlotResolver) HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.slotResolver = resolver
	}
}

// SetToolProgressPublisher 动态注入或替换纯内存插件工具实时进度广播器。
func (h *HostCallbackHub) SetToolProgressPublisher(pub contracts.PluginToolProgressPublisher) {
	if h == nil {
		return
	}
	h.progressMu.Lock()
	h.progressPub = pub
	h.progressMu.Unlock()
}

// SetToolCallSlotResolver 动态注入或替换无阻塞 tool_call_id 只读回查函数。
func (h *HostCallbackHub) SetToolCallSlotResolver(resolver contracts.ToolCallSlotResolver) {
	if h == nil {
		return
	}
	h.progressMu.Lock()
	h.slotResolver = resolver
	h.progressMu.Unlock()
}

// RegisterActiveToolExec 登记一次进入执行窗口的插件 AI 工具活跃票据，
// 仅在执行窗口内允许同源插件按该 execution_id 上报实时进度（design/0097）。
func (h *HostCallbackHub) RegisterActiveToolExec(reg ActiveToolExecRegistration) {
	if h == nil {
		return
	}
	execID := strings.TrimSpace(reg.ExecutionID)
	if execID == "" {
		return
	}
	reg.ExecutionID = execID
	reg.PluginID = strings.TrimSpace(reg.PluginID)
	reg.WorkspaceRoot = strings.TrimSpace(reg.WorkspaceRoot)
	reg.SessionID = strings.TrimSpace(reg.SessionID)
	reg.TurnID = strings.TrimSpace(reg.TurnID)
	reg.ToolName = strings.TrimSpace(reg.ToolName)
	reg.CanonicalName = strings.TrimSpace(reg.CanonicalName)
	reg.DefaultIcon = nativetool.NormalizePluginTimelineIcon(reg.DefaultIcon)

	entry := &activeToolExecEntry{
		ActiveToolExecRegistration: reg,
		StartedAt:                  h.progressNow(),
	}
	h.progressMu.Lock()
	if h.activeToolExecs == nil {
		h.activeToolExecs = make(map[string]*activeToolExecEntry)
	}
	h.activeToolExecs[execID] = entry
	h.progressMu.Unlock()
}

// UnregisterActiveToolExec 注销指定 executionID 的活跃工具执行票据，
// 并返回本次执行窗口内插件是否成功上报过有效实时进度（供持久化卡片 has_live_progress 标记使用）。
func (h *HostCallbackHub) UnregisterActiveToolExec(executionID string) bool {
	if h == nil {
		return false
	}
	execID := strings.TrimSpace(executionID)
	if execID == "" {
		return false
	}
	h.progressMu.Lock()
	entry := h.activeToolExecs[execID]
	delete(h.activeToolExecs, execID)
	h.progressMu.Unlock()
	if entry == nil {
		return false
	}
	entry.mu.Lock()
	reported := entry.hasReported
	entry.mu.Unlock()
	return reported
}

// ReportToolProgress 校验 gRPC 入站令牌后委托 [HostCallbackHub.ReportToolProgressForAuth] 处理第 61 项 Unary 宿主回调。
func (h *HostCallbackHub) ReportToolProgress(ctx context.Context, req *pluginv1.ReportToolProgressRequest) (*pluginv1.ReportToolProgressResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ReportToolProgressForAuth(ctx, auth, req)
}

// ReportToolProgressForAuth 为 builtin、grpc 与 wasm 三运行时提供统一的实时进度鉴权、节流、清洗与扇出入口（design/0097 §2.2）。
//
// 严格执行六步防线：
//  1. 校验调用方声明提供 ai.tools@v1 能力且授权修订未撤销；
//  2. 校验 execution_id 处于活跃执行表且归属当前 (PluginID, WorkspaceRoot)；
//  3. 首帧免节流，后续 200ms 节流保护并统一推进 lastBroadcast（非致命返回 Throttled=true）；
//  4. 空 session_id 零构造短路，防止向全局无过滤流串流；
//  5. 无活跃订阅者零构造短路；
//  6. 经只读镜像 O(1) 无锁回填 tool_call_id，完成 <= 8 KiB 安全清洗后沿纯内存 CallbackBus 扇出。
func (h *HostCallbackHub) ReportToolProgressForAuth(
	_ context.Context,
	auth *PluginSessionAuth,
	req *pluginv1.ReportToolProgressRequest,
) (*pluginv1.ReportToolProgressResponse, error) {
	if h == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "host callback hub is unavailable")
	}
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.Manifest.HasProvidedAbility(pluginsdk.AbilityAITools) {
		return nil, pluginErr(
			pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q does not provide %s", auth.PluginID, pluginsdk.AbilityAITools),
		)
	}
	if req == nil || strings.TrimSpace(req.GetExecutionId()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "execution_id is required")
	}
	execID := strings.TrimSpace(req.GetExecutionId())

	h.progressMu.Lock()
	entry := h.activeToolExecs[execID]
	pub := h.progressPub
	slotResolver := h.slotResolver
	h.progressMu.Unlock()

	if entry == nil {
		msg := fmt.Sprintf("tool execution %q is not active", execID)
		st := status.New(codes.FailedPrecondition, msg)
		if detailed, err := st.WithDetails(&pluginv1.PluginErrorInfo{
			Code:    pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND,
			Message: msg,
		}); err == nil {
			return nil, detailed.Err()
		}
		return nil, st.Err()
	}
	if entry.PluginID != strings.TrimSpace(auth.PluginID) ||
		entry.WorkspaceRoot != strings.TrimSpace(auth.WorkspaceRoot) {
		return nil, pluginErr(
			pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("tool execution %q does not belong to plugin %q in current workspace", execID, auth.PluginID),
		)
	}

	now := h.progressNow()

	entry.mu.Lock()
	if !entry.lastBroadcast.IsZero() {
		elapsed := now.Sub(entry.lastBroadcast)
		if elapsed < toolProgressThrottleInterval {
			rem := toolProgressThrottleInterval - elapsed
			retryAfterMs := uint32(rem.Milliseconds())
			if retryAfterMs == 0 {
				retryAfterMs = 1
			}
			entry.mu.Unlock()
			return &pluginv1.ReportToolProgressResponse{
				Accepted:     false,
				Throttled:    true,
				RetryAfterMs: retryAfterMs,
			}, nil
		}
	}
	entry.lastBroadcast = now

	// 空 session_id 或无活跃订阅者在统一节流记账后零构造短路，防止空载高频打爆或向全局流串流。
	if entry.SessionID == "" {
		entry.mu.Unlock()
		return &pluginv1.ReportToolProgressResponse{
			Accepted:             true,
			DeliveredSubscribers: 0,
		}, nil
	}
	if pub == nil || !pub.HasPluginToolProgressSubscribers(entry.SessionID, entry.PluginID) {
		entry.hasReported = true
		entry.mu.Unlock()
		return &pluginv1.ReportToolProgressResponse{
			Accepted:             true,
			DeliveredSubscribers: 0,
		}, nil
	}
	entry.seq++
	seq := entry.seq
	entry.hasReported = true
	entry.mu.Unlock()

	toolCallID := ""
	if slotResolver != nil {
		toolCallID = strings.TrimSpace(slotResolver(entry.SessionID, entry.ExecutionID))
	}

	cb := buildSanitizedToolProgressCallback(entry, toolCallID, seq, req)
	delivered := pub.PublishPluginToolProgress(entry.SessionID, entry.TurnID, now.UnixMilli(), cb)
	return &pluginv1.ReportToolProgressResponse{
		Accepted:             true,
		DeliveredSubscribers: delivered,
	}, nil
}

// ==============================
// 私有时间源与实时进度帧 <= 8 KiB 安全清洗辅助
// ==============================

func (h *HostCallbackHub) progressNow() time.Time {
	if h != nil && h.nowFn != nil {
		return h.nowFn()
	}
	return time.Now()
}

func (h *HostCallbackHub) clearActiveToolExecs() {
	if h == nil {
		return
	}
	h.progressMu.Lock()
	h.activeToolExecs = nil
	h.progressMu.Unlock()
}

func buildSanitizedToolProgressCallback(
	entry *activeToolExecEntry,
	toolCallID string,
	seq uint64,
	req *pluginv1.ReportToolProgressRequest,
) *corev1.PluginToolProgressCallback {
	phase := corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING
	if req.GetWaitingHuman() {
		phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_HUMAN
	}

	icon := nativetool.NormalizePluginTimelineIcon(req.GetIcon())
	if icon == "" {
		icon = entry.DefaultIcon
	}
	if icon == "" {
		icon = "puzzle"
	}

	var percentPtr *int32
	if req.Percent != nil {
		pct := *req.Percent
		if pct < 0 {
			pct = 0
		} else if pct > 100 {
			pct = 100
		}
		percentPtr = &pct
	}

	totalSteps := req.GetTotalSteps()
	if totalSteps > maxPluginToolProgressTotalStep {
		totalSteps = maxPluginToolProgressTotalStep
	}
	currentStep := req.GetCurrentStep()
	if totalSteps > 0 && currentStep > totalSteps {
		currentStep = totalSteps
	} else if currentStep > maxPluginToolProgressTotalStep {
		currentStep = maxPluginToolProgressTotalStep
	}

	var badges []*corev1.PluginToolBadge
	if rawBadges := req.GetBadges(); len(rawBadges) > 0 {
		badges = make([]*corev1.PluginToolBadge, 0, min(len(rawBadges), maxPluginToolProgressBadges))
		for _, b := range rawBadges {
			if b == nil {
				continue
			}
			lbl := nativetool.SanitizePluginText(b.GetLabel(), 32)
			if lbl == "" {
				continue
			}
			badges = append(badges, &corev1.PluginToolBadge{
				Label: lbl,
				Tone:  nativetool.NormalizePluginTone(b.GetTone()),
			})
			if len(badges) >= maxPluginToolProgressBadges {
				break
			}
		}
	}

	var steps []*corev1.PluginToolProgressStep
	if rawSteps := req.GetSteps(); len(rawSteps) > 0 {
		steps = make([]*corev1.PluginToolProgressStep, 0, min(len(rawSteps), maxPluginToolProgressSteps))
		for _, st := range rawSteps {
			if st == nil {
				continue
			}
			lbl := nativetool.SanitizePluginText(st.GetLabel(), 96)
			if lbl == "" {
				continue
			}
			steps = append(steps, &corev1.PluginToolProgressStep{
				Id:     truncateProgressRunes(strings.TrimSpace(st.GetId()), 48),
				Label:  lbl,
				Status: mapProgressStepStatus(st.GetStatus()),
				Detail: nativetool.SanitizePluginText(st.GetDetail(), 128),
			})
			if len(steps) >= maxPluginToolProgressSteps {
				break
			}
		}
	}

	var spinningPtr *bool
	if req.Spinning != nil {
		v := *req.Spinning
		spinningPtr = &v
	}

	cb := &corev1.PluginToolProgressCallback{
		ExecutionId:       entry.ExecutionID,
		ToolCallId:        truncateProgressRunes(toolCallID, 128),
		PluginId:          entry.PluginID,
		PluginDisplayName: nativetool.SanitizePluginText(entry.PluginDisplayName, 96),
		ToolName:          entry.ToolName,
		Seq:               seq,
		Phase:             phase,
		Headline:          nativetool.SanitizePluginText(req.GetHeadline(), 120),
		DetailText:        nativetool.SanitizePluginText(req.GetDetailText(), 180),
		Icon:              icon,
		Tone:              nativetool.NormalizePluginTone(req.GetTone()),
		Percent:           percentPtr,
		CurrentStep:       currentStep,
		TotalSteps:        totalSteps,
		Badges:            badges,
		Steps:             steps,
		TtlMs:             defaultPluginToolProgressTTLMs,
		Spinning:          spinningPtr,
	}
	boundProgressCallbackBytes(cb, maxPluginToolProgressBytes)
	return cb
}

func mapProgressStepStatus(raw string) corev1.PluginToolStepStatus {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "pending":
		return corev1.PluginToolStepStatus_PLUGIN_TOOL_STEP_STATUS_PENDING
	case "running":
		return corev1.PluginToolStepStatus_PLUGIN_TOOL_STEP_STATUS_RUNNING
	case "done", "completed", "succeeded":
		return corev1.PluginToolStepStatus_PLUGIN_TOOL_STEP_STATUS_DONE
	case "failed", "error":
		return corev1.PluginToolStepStatus_PLUGIN_TOOL_STEP_STATUS_FAILED
	default:
		return corev1.PluginToolStepStatus_PLUGIN_TOOL_STEP_STATUS_UNSPECIFIED
	}
}

func boundProgressCallbackBytes(cb *corev1.PluginToolProgressCallback, limit int) {
	if cb == nil || limit <= 0 || proto.Size(cb) <= limit {
		return
	}
	for _, st := range cb.Steps {
		if st != nil {
			st.Detail = ""
		}
	}
	if proto.Size(cb) <= limit {
		return
	}
	for len(cb.Steps) > 0 && proto.Size(cb) > limit {
		cb.Steps = cb.Steps[:len(cb.Steps)-1]
	}
	if proto.Size(cb) <= limit {
		return
	}
	cb.Badges = nil
	if proto.Size(cb) <= limit {
		return
	}
	cb.DetailText = ""
	if proto.Size(cb) <= limit {
		return
	}
	cb.Headline = truncateProgressRunes(cb.Headline, 64)
}

func truncateProgressRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || len(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes])
}
