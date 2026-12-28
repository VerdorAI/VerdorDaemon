package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 跨渠道对话接续与运行段纯契约（design/0050）
// ==============================

// SessionSegmentState 枚举 SQLite session_segments.state 合法取值。
const (
	SessionSegmentStatePreparing = "preparing" // 目标候选段准备与首轮投递中
	SessionSegmentStateActive    = "active"    // 当前唯一活跃运行段
	SessionSegmentStateClosed    = "closed"    // 已被后续接续替代的历史运行段
	SessionSegmentStateIsolated  = "isolated"  // 失败或未决核对后已隔离、不可接收命令的运行段
)

// ContinuationPhase 持久化字符串取值，对应 SQLite session_continuations.phase 列约束。
const (
	ContinuationPhaseDBPreparing         = "preparing"
	ContinuationPhaseDBOpeningTarget     = "opening_target"
	ContinuationPhaseDBDispatching       = "dispatching"
	ContinuationPhaseDBCommitted         = "committed"
	ContinuationPhaseDBFailed            = "failed"
	ContinuationPhaseDBCancelled         = "cancelled"
	ContinuationPhaseDBReconcileRequired = "reconcile_required"
)

// ContinuationPhaseToDB 将线协议 ContinuationPhase 映射为 SQLite 持久化文本。
func ContinuationPhaseToDB(p corev1.ContinuationPhase) string {
	switch p {
	case corev1.ContinuationPhase_CONTINUATION_PHASE_PREPARING:
		return ContinuationPhaseDBPreparing
	case corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET:
		return ContinuationPhaseDBOpeningTarget
	case corev1.ContinuationPhase_CONTINUATION_PHASE_DISPATCHING:
		return ContinuationPhaseDBDispatching
	case corev1.ContinuationPhase_CONTINUATION_PHASE_COMMITTED:
		return ContinuationPhaseDBCommitted
	case corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED:
		return ContinuationPhaseDBFailed
	case corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED:
		return ContinuationPhaseDBCancelled
	case corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED:
		return ContinuationPhaseDBReconcileRequired
	default:
		return ContinuationPhaseDBPreparing
	}
}

// ContinuationPhaseFromDB 将 SQLite 持久化文本映射为线协议 ContinuationPhase。
func ContinuationPhaseFromDB(s string) corev1.ContinuationPhase {
	switch s {
	case ContinuationPhaseDBPreparing:
		return corev1.ContinuationPhase_CONTINUATION_PHASE_PREPARING
	case ContinuationPhaseDBOpeningTarget:
		return corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET
	case ContinuationPhaseDBDispatching:
		return corev1.ContinuationPhase_CONTINUATION_PHASE_DISPATCHING
	case ContinuationPhaseDBCommitted:
		return corev1.ContinuationPhase_CONTINUATION_PHASE_COMMITTED
	case ContinuationPhaseDBFailed:
		return corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED
	case ContinuationPhaseDBCancelled:
		return corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED
	case ContinuationPhaseDBReconcileRequired:
		return corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED
	default:
		return corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED
	}
}

// ContinuationSummaryTurnPrefix 为摘要调用单独记入 usage_turn_ledger 时的 turn_id 前缀。
const ContinuationSummaryTurnPrefix = "continuation_summary:"

// SessionSegmentRecord 映射 SQLite session_segments 表的一条会话运行段记录。
type SessionSegmentRecord struct {
	SessionID           string                        // 所属会话 ID
	SegmentID           uint64                        // 会话内单调递增的运行段编号（从 1 起）
	PrevSegmentID       uint64                        // 前驱运行段编号（首段为 0）
	ProviderID          string                        // 本段绑定的规范逻辑助手标识（design/0046）
	HarnessKind         corev1.HarnessKind            // 本段绑定的执行引擎大类枚举
	ModelProvider       string                        // 本段使用的模型提供商 ID
	ModelID             string                        // 本段使用的模型 ID
	AccountRef          string                        // 本段脱敏后的稳定账号引用标识
	RecipientLabel      string                        // 面向用户展示的目标接收方别名
	NamespaceKey        string                        // 稳定、无密钥的外部句柄命名空间键
	ExternalSessionID   string                        // 本段关联的外部引擎会话 ID
	ExternalSessionPath string                        // 本段关联的外部会话本地文件路径（如 Pi 会话文件）
	LaunchProfileJSON   string                        // 脱敏后的启动配置快照 JSON（用于断线核对与恢复）
	ConfigOptions       []*corev1.SessionConfigOption // 本段生效的动态配置项列表
	StartSeq            uint64                        // 本段首条事件序号
	EndSeq              uint64                        // 本段关闭时的末条事件序号（活跃段为 0）
	State               string                        // 运行段状态（取 SessionSegmentState* 常量）
	CreatedUnixMs       int64                         // 运行段创建 Unix 毫秒时间戳
	ActivatedUnixMs     int64                         // 运行段转为 active 的 Unix 毫秒时间戳
	ClosedUnixMs        int64                         // 运行段关闭或隔离的 Unix 毫秒时间戳
}

// TurnSegmentRecord 映射 SQLite session_turn_segments 表的一条轮次归属记录。
type TurnSegmentRecord struct {
	SessionID     string             // 所属会话 ID
	TurnID        string             // 归属的交互回合 ID
	SegmentID     uint64             // 该回合执行时所处的运行段编号
	ProviderID    string             // 该回合执行时的规范逻辑助手标识
	AccountID     string             // 该回合执行时的规范账号 ID（design/0068）
	HarnessKind   corev1.HarnessKind // 该回合执行时的执行引擎大类枚举
	ModelProvider string             // 该回合当轮使用的模型提供商 ID
	ModelID       string             // 该回合当轮使用的模型 ID
	CreatedUnixMs int64              // 轮次归属记录写入 Unix 毫秒时间戳
}

// ContinuationOperationRecord 映射 SQLite session_continuations 表的一条接续操作账本记录。
type ContinuationOperationRecord struct {
	SessionID            string                       // 所属会话 ID
	OperationID          string                       // 接续操作唯一标识
	ClientID             string                       // 发起本次接续操作的客户端标识
	SourceSegmentID      uint64                       // 接续前的源运行段编号
	TargetSegmentID      uint64                       // 预分配的目标运行段编号
	Mode                 corev1.ContinuationMode      // 接续内容构造模式（全文净化或摘要压缩）
	HistoryVersion       string                       // 净化历史快照版本号（用于防历史漂移校验）
	CutoffTurnID         string                       // 纳入接续范围的截止回合 ID
	CutoffSeq            uint64                       // 纳入接续范围的截止事件序号
	RequestDigestSHA256  string                       // 接续请求归一化载荷 SHA-256 摘要（用于幂等去重）
	RecipientFingerprint string                       // 目标接收方确定性指纹（用于防配置漂移校验）
	Phase                corev1.ContinuationPhase     // 当前接续状态机阶段
	TargetTurnID         string                       // 目标运行段首轮投递分配的回合 ID
	TargetAckRef         string                       // 目标引擎确认接纳首轮时返回的回执引用
	ErrorCode            corev1.ContinuationErrorCode // 失败或中止时的结构化接续错误码
	ErrorMessage         string                       // 失败或中止时的可读错误说明
	CreatedUnixMs        int64                        // 操作创建 Unix 毫秒时间戳
	UpdatedUnixMs        int64                        // 操作最近更新 Unix 毫秒时间戳
	CompletedUnixMs      int64                        // 操作进入终态的 Unix 毫秒时间戳（未终结为 0）
}

// ToProto 将操作记录转换为线协议 ContinuationOperation（可选挂载 marker）。
func (o *ContinuationOperationRecord) ToProto(marker *corev1.ContinuationMarker) *corev1.ContinuationOperation {
	if o == nil {
		return nil
	}
	return &corev1.ContinuationOperation{
		SessionId:       o.SessionID,
		OperationId:     o.OperationID,
		SourceSegmentId: o.SourceSegmentID,
		TargetSegmentId: o.TargetSegmentID,
		Mode:            o.Mode,
		Phase:           o.Phase,
		TargetTurnId:    o.TargetTurnID,
		ErrorCode:       o.ErrorCode,
		ErrorMessage:    o.ErrorMessage,
		Marker:          marker,
		UpdatedUnixMs:   o.UpdatedUnixMs,
	}
}

// ContinuationMarkerRecord 映射 SQLite session_continuation_markers 表的一条永久切换标记。
type ContinuationMarkerRecord struct {
	SessionID               string                    // 所属会话 ID
	OperationID             string                    // 触发本次切换的接续操作 ID
	FirstTurnID             string                    // 目标运行段成功接纳的首个回合 ID
	MarkerSeq               uint64                    // 切换标记落盘分配的会话事件序号
	SourceSegmentID         uint64                    // 切换前的源运行段编号
	TargetSegmentID         uint64                    // 切换后的目标运行段编号
	Reason                  corev1.ContinuationReason // 发起本次跨渠道接续的原因枚举
	Mode                    corev1.ContinuationMode   // 接续上下文构造模式（全文或摘要）
	SourceProviderID        string                    // 源运行段的逻辑助手标识
	SourceAccountID         string                    // 源运行段的规范账号 ID
	SourceAccountLabel      string                    // 源运行段的账号展示别名
	SourceHarnessKind       corev1.HarnessKind        // 源运行段的执行引擎枚举
	SourceModelProvider     string                    // 源运行段的模型提供商 ID
	SourceModelID           string                    // 源运行段的模型 ID
	TargetProviderID        string                    // 目标运行段的逻辑助手标识
	TargetAccountID         string                    // 目标运行段的规范账号 ID
	TargetAccountLabel      string                    // 目标运行段的账号展示别名
	TargetHarnessKind       corev1.HarnessKind        // 目标运行段的执行引擎枚举
	TargetModelProvider     string                    // 目标运行段的模型提供商 ID
	TargetModelID           string                    // 目标运行段的模型 ID
	TargetRecipientLabel    string                    // 面向用户展示的目标接收方别名
	IncludedTurnCount       uint32                    // 纳入本次接续上下文的有效历史回合数
	ThroughTurnID           string                    // 纳入接续范围的最后一个源回合 ID
	FirstSourceMessageID    string                    // 纳入接续范围的首条源消息 ID
	LastSourceMessageID     string                    // 纳入接续范围的末条源消息 ID
	IncludedAttachmentNames []string                  // 随接续上下文附带的附件文件名列表
	OmittedAttachmentNames  []string                  // 因超限或不支持而省略的附件文件名列表
	ConfirmedSummaryText    string                    // 摘要模式下经用户确认的压缩摘要正文
	SupersededBySeq         uint64                    // 被回退软归档时记录的替代事件序号（活跃标记为 0）
	CreatedUnixMs           int64                     // 切换标记创建 Unix 毫秒时间戳
}

// ToProto 将切换标记记录转换为线协议 ContinuationMarker。
func (m *ContinuationMarkerRecord) ToProto() *corev1.ContinuationMarker {
	if m == nil {
		return nil
	}
	return &corev1.ContinuationMarker{
		OperationId:             m.OperationID,
		FirstTurnId:             m.FirstTurnID,
		MarkerSeq:               m.MarkerSeq,
		SourceSegmentId:         m.SourceSegmentID,
		TargetSegmentId:         m.TargetSegmentID,
		Reason:                  m.Reason,
		Mode:                    m.Mode,
		SourceProviderId:        m.SourceProviderID,
		SourceAccountId:         m.SourceAccountID,
		SourceAccountLabel:      m.SourceAccountLabel,
		SourceHarnessKind:       m.SourceHarnessKind,
		SourceModelProvider:     m.SourceModelProvider,
		SourceModelId:           m.SourceModelID,
		TargetProviderId:        m.TargetProviderID,
		TargetAccountId:         m.TargetAccountID,
		TargetAccountLabel:      m.TargetAccountLabel,
		TargetHarnessKind:       m.TargetHarnessKind,
		TargetModelProvider:     m.TargetModelProvider,
		TargetModelId:           m.TargetModelID,
		TargetRecipientLabel:    m.TargetRecipientLabel,
		IncludedTurnCount:       m.IncludedTurnCount,
		ThroughTurnId:           m.ThroughTurnID,
		FirstSourceMessageId:    m.FirstSourceMessageID,
		LastSourceMessageId:     m.LastSourceMessageID,
		IncludedAttachmentNames: append([]string(nil), m.IncludedAttachmentNames...),
		OmittedAttachmentNames:  append([]string(nil), m.OmittedAttachmentNames...),
		ConfirmedSummaryText:    m.ConfirmedSummaryText,
		CreatedUnixMs:           m.CreatedUnixMs,
	}
}

// ActiveMessageCursor 为一致性只读流式分页的三列复合游标 (seq, created_unix_ms, message_id)。
type ActiveMessageCursor struct {
	Seq           uint64 // 游标定位的消息事件序号
	CreatedUnixMs int64  // 游标定位的消息创建 Unix 毫秒时间戳
	MessageID     string // 游标定位的消息唯一 ID（用于同序号并列消歧）
}

// PrepareContinuationSegmentParams 描述事务内登记候选运行段（含首次接续懒建初始段）的参数。
type PrepareContinuationSegmentParams struct {
	SessionID         string                      // 目标会话 ID
	ExpectedSourceID  uint64                      // 若尚未建段则为 0 或 1；已建段时必须匹配当前 active segment_id
	InitialNamespace  string                      // 首次懒建第 1 段时使用的源段命名空间键
	InitialAccountRef string                      // 首次懒建第 1 段时使用的源段脱敏账号引用
	InitialRecipient  string                      // 首次懒建第 1 段时使用的源段接收方展示别名
	InitialLaunchJSON string                      // 首次懒建第 1 段时记录的脱敏启动配置 JSON
	TargetSegment     SessionSegmentRecord        // 待预登记的目标候选运行段元数据
	Operation         ContinuationOperationRecord // 待写入账本的接续操作初始记录
	TimestampUnixMs   int64                       // 统一写入时间戳（Unix 毫秒）
}

// PrepareContinuationSegmentResult 返回实际分配的源段号、目标段号及操作记录。
type PrepareContinuationSegmentResult struct {
	SourceSegmentID uint64                       // 确认的源运行段编号
	TargetSegmentID uint64                       // 分配的目标候选运行段编号
	Operation       *ContinuationOperationRecord // 持久化后的接续操作账本记录
	Duplicate       bool                         // 为 true 表示命中相同操作 ID 与摘要的幂等重放
}

// CommitContinuationSegmentParams 描述收到目标首轮接纳回执后的单事务原子换段参数。
type CommitContinuationSegmentParams struct {
	SessionID              string                        // 目标会话 ID
	OperationID            string                        // 待提交的接续操作 ID
	SourceSegmentID        uint64                        // 将被关闭的源运行段编号
	TargetSegmentID        uint64                        // 将被激活为唯一活跃段的目标运行段编号
	TargetExternalID       string                        // 目标引擎分配的外部会话 ID
	TargetExternalPath     string                        // 目标引擎关联的外部会话本地文件路径
	TargetConfigOptions    []*corev1.SessionConfigOption // 目标引擎水合的动态配置项列表
	TargetCapabilities     *corev1.HarnessCapabilities   // 目标引擎声明的能力集合快照
	TargetTurnID           string                        // 目标运行段首轮回合 ID
	TargetAckRef           string                        // 目标引擎首轮接纳回执引用
	Marker                 *ContinuationMarkerRecord     // 同事务落盘的永久切换标记记录
	UserMessage            *StoredMessage                // 同事务落盘的目标段首条用户消息
	CommittedEvent         *StoredEvent                  // 跨渠道接续提交事件帧
	UserTurnCommittedEvent *StoredEvent                  // 新首轮用户回合提交事件帧
	TimestampUnixMs        int64                         // 原子换段统一时间戳（Unix 毫秒）
}

// CommitContinuationSegmentResult 返回原子换段事务落盘后的关键序号与最新会话投影。
type CommitContinuationSegmentResult struct {
	MarkerSeq         uint64                       // 切换标记分配的事件序号
	UserTurnSeq       uint64                       // 新首轮用户消息提交事件序号
	UpdatedSession    *SessionRecord               // 换段后的最新会话元数据投影
	PersistedMarker   *ContinuationMarkerRecord    // 已落盘的永久切换标记记录
	PersistedOpRecord *ContinuationOperationRecord // 已转为 committed 态的接续操作记录
}

// ContinuationStore 是可选跨渠道接续持久化能力契约（由 SQLiteStore 实现，不强迫旧测试替身实现）。
type ContinuationStore interface {
	// StreamActiveMessagesForContinuation 在一致性只读视图下按 (seq, created_unix_ms, message_id) 升序分页读取有效主线消息。
	StreamActiveMessagesForContinuation(
		ctx context.Context,
		sessionID string,
		cutoffSeq uint64,
		after *ActiveMessageCursor,
		limit int,
	) ([]*StoredMessage, *ActiveMessageCursor, bool, error)

	// ListSessionSegments 返回指定会话全部运行段（按 segment_id 升序）。
	ListSessionSegments(ctx context.Context, sessionID string) ([]*SessionSegmentRecord, error)

	// GetActiveSessionSegment 返回指定会话当前唯一 active 段；未建段返回 nil, nil。
	GetActiveSessionSegment(ctx context.Context, sessionID string) (*SessionSegmentRecord, error)

	// GetTurnSegment 返回指定轮次的归属段记录；不存在时返回 nil, nil。
	GetTurnSegment(ctx context.Context, sessionID, turnID string) (*TurnSegmentRecord, error)

	// RecordTurnSegment 在用户回合启动时写入轮次归属段与当轮模型快照（幂等）。
	RecordTurnSegment(ctx context.Context, rec TurnSegmentRecord) error

	// PrepareContinuationSegmentTx 原子登记候选运行段与接续操作；若会话尚未建段则同事务懒建第 1 段并回填存量轮次。
	PrepareContinuationSegmentTx(ctx context.Context, params PrepareContinuationSegmentParams) (*PrepareContinuationSegmentResult, error)

	// UpdateContinuationDispatchingTx 在发出目标首轮前持久化 dispatching 阶段与外部句柄定位信息。
	UpdateContinuationDispatchingTx(
		ctx context.Context,
		sessionID, operationID string,
		targetSegmentID uint64,
		externalID, externalPath, launchProfileJSON, targetTurnID string,
		nowMs int64,
	) error

	// CommitContinuationSegmentTx 收到首轮接纳回执后在单事务内完成原子换段、写标记、新首轮消息与主表投影。
	CommitContinuationSegmentTx(ctx context.Context, params CommitContinuationSegmentParams) (*CommitContinuationSegmentResult, error)

	// FailOrIsolateContinuationTx 将未提交的接续操作收敛为 failed / cancelled / reconcile_required，并按需将候选段标为 isolated 及入队外部清理。
	FailOrIsolateContinuationTx(
		ctx context.Context,
		sessionID, operationID string,
		targetSegmentID uint64,
		phase corev1.ContinuationPhase,
		errCode corev1.ContinuationErrorCode,
		errMsg string,
		purge *PendingExternalPurge,
		nowMs int64,
	) error

	// GetContinuationOperation 查询单条接续操作账本记录。
	GetContinuationOperation(ctx context.Context, sessionID, operationID string) (*ContinuationOperationRecord, error)

	// GetLatestOpenContinuation 返回会话最近一条未终结的接续操作（preparing/opening_target/dispatching/reconcile_required）。
	GetLatestOpenContinuation(ctx context.Context, sessionID string) (*ContinuationOperationRecord, error)

	// ListOpenContinuations 启动恢复时列举所有未终结接续操作。
	ListOpenContinuations(ctx context.Context) ([]*ContinuationOperationRecord, error)

	// ListContinuationMarkers 返回指定会话未软归档的全部永久切换标记（按 marker_seq 升序）。
	ListContinuationMarkers(ctx context.Context, sessionID string) ([]*ContinuationMarkerRecord, error)

	// IsExternalHandleOwnedByActiveSegment 供 ExternalPurgeWorker 重试前校验目标句柄是否已被活跃/准备段重新绑定。
	IsExternalHandleOwnedByActiveSegment(ctx context.Context, namespaceKey, externalID, externalPath string) (bool, error)

	// RecordContinuationSummaryUsage 将平台摘要调用消耗以独立 turn_id 记入 usage_turn_ledger。
	RecordContinuationSummaryUsage(ctx context.Context, rec UsageLedgerRecord) error
}

// ==============================
// 驱动级接续能力解析与断线核对契约（design/0050 §2.5）
// ==============================

// ContinuationTargetSpec 描述待解析的目标渠道、模型与会话上下文。
type ContinuationTargetSpec struct {
	ProviderID     string             // 目标逻辑助手标识（design/0046）
	AccountID      string             // 可选目标账号 ID（design/0068，空串由 Registry 解析为该引擎默认账号）
	AccountLabel   string             // 可选目标账号展示别名（由 Registry 从配置水合）
	HarnessKind    corev1.HarnessKind // 目标执行引擎大类枚举
	ModelProvider  string             // 目标模型提供商 ID
	ModelID        string             // 目标模型 ID
	WorkspaceRoot  string             // 会话工作区根目录绝对路径
	EffectiveCWD   string             // 会话执行引擎有效工作目录绝对路径
	HarnessOptions map[string]string  // 合并后的目标引擎扩展配置选项
}

// ResolvedContinuationTarget 描述驱动解析后的目标接收方、稳定命名空间键与窗口预算。
type ResolvedContinuationTarget struct {
	ProviderID            string             // 规范化后的目标逻辑助手标识
	AccountID             string             // 规范化后的目标账号 ID（design/0068，默认账号为 "default"）
	HarnessKind           corev1.HarnessKind // 规范化后的目标执行引擎大类枚举
	ModelProvider         string             // 解析确定的模型提供商 ID
	ModelID               string             // 解析确定的模型 ID
	NamespaceKey          string             // 稳定、无密钥、不含模型名与段号的外部句柄命名空间键
	AccountRef            string             // 脱敏稳定账号引用
	RecipientDisplayLabel string             // 面向用户展示的接收方别名（如 "Anthropic · 工作账号"）
	RecipientProvider     string             // 服务商显示名
	RecipientAccountAlias string             // 脱敏账号别名
	RecipientFingerprint  string             // 确定性接收方指纹（防配置漂移）
	ContextWindowTokens   uint64             // 0 表示无法可靠估算（需前端提示未知）
	ReservedOutputTokens  uint64             // 预留给模型输出生成的 Token 预算
	SystemOverheadTokens  uint64             // 系统提示词与工具声明占用的估算 Token 开销
	SupportsImageAttach   bool               // 目标渠道是否支持多模态图片附件
	SupportsFileAttach    bool               // 目标渠道是否支持文件附件或路径引用
	SupportsNativeSwitch  bool               // 同渠道同接收方换模型是否可保留上下文热切
	SupportsContinuation  bool               // 是否已验证并允许作为跨渠道接续目标
	BlockedReason         string             // 不允许接续时的可读阻断原因
	SanitizedLaunchJSON   string             // 已脱敏的目标驱动启动配置快照 JSON
}

// ContinuationReconcileTarget 描述崩溃恢复或回执丢失时用于核对目标是否已接纳首轮的定位信息。
type ContinuationReconcileTarget struct {
	SessionID           string             // 所属会话 ID
	OperationID         string             // 待核对的接续操作 ID
	TargetTurnID        string             // 目标运行段首轮回合 ID
	ProviderID          string             // 目标逻辑助手标识
	HarnessKind         corev1.HarnessKind // 目标执行引擎大类枚举
	NamespaceKey        string             // 目标外部句柄命名空间键
	ExternalSessionID   string             // 目标外部引擎会话 ID
	ExternalSessionPath string             // 目标外部会话本地文件路径
	LaunchProfileJSON   string             // 脱敏后的启动配置快照 JSON
}

// ContinuationReconcileStatus 枚举目标首轮投递核对结论。
type ContinuationReconcileStatus string

const (
	ContinuationReconcileAccepted    ContinuationReconcileStatus = "accepted"     // 确认目标已接纳本次首轮
	ContinuationReconcileNotReceived ContinuationReconcileStatus = "not_received" // 确认目标未收到本次首轮
	ContinuationReconcileUnknown     ContinuationReconcileStatus = "unknown"      // 无法判定，必须进入 reconcile_required
)

// ContinuationReconcileOutcome 封装驱动核对结果。
type ContinuationReconcileOutcome struct {
	Status       ContinuationReconcileStatus // 目标首轮投递核对结论（accepted / not_received / unknown）
	TargetAckRef string                      // 核对确认已接纳时返回的目标回执引用
	Detail       string                      // 核对过程的脱敏诊断说明
}

// ContinuationTargetResolver 由 Registry 实现，供 Daemon 统一解析任意已注册驱动的接续能力与核对状态。
type ContinuationTargetResolver interface {
	// ResolveContinuationTarget 解析目标渠道与模型的接收方指纹、窗口预算及接续支持能力。
	ResolveContinuationTarget(ctx context.Context, spec ContinuationTargetSpec) (*ResolvedContinuationTarget, error)
	// ReconcileContinuationTurn 核对目标外部引擎在崩溃恢复或回执丢失场景下是否已接纳指定首轮投递。
	ReconcileContinuationTurn(ctx context.Context, target ContinuationReconcileTarget) (ContinuationReconcileOutcome, error)
}
