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
	SessionID           string
	SegmentID           uint64
	PrevSegmentID       uint64
	ProviderID          string
	HarnessKind         corev1.HarnessKind
	ModelProvider       string
	ModelID             string
	AccountRef          string
	RecipientLabel      string
	NamespaceKey        string
	ExternalSessionID   string
	ExternalSessionPath string
	LaunchProfileJSON   string
	ConfigOptions       []*corev1.SessionConfigOption
	StartSeq            uint64
	EndSeq              uint64
	State               string
	CreatedUnixMs       int64
	ActivatedUnixMs     int64
	ClosedUnixMs        int64
}

// TurnSegmentRecord 映射 SQLite session_turn_segments 表的一条轮次归属记录。
type TurnSegmentRecord struct {
	SessionID     string
	TurnID        string
	SegmentID     uint64
	ProviderID    string
	AccountID     string
	HarnessKind   corev1.HarnessKind
	ModelProvider string
	ModelID       string
	CreatedUnixMs int64
}

// ContinuationOperationRecord 映射 SQLite session_continuations 表的一条接续操作账本记录。
type ContinuationOperationRecord struct {
	SessionID            string
	OperationID          string
	ClientID             string
	SourceSegmentID      uint64
	TargetSegmentID      uint64
	Mode                 corev1.ContinuationMode
	HistoryVersion       string
	CutoffTurnID         string
	CutoffSeq            uint64
	RequestDigestSHA256  string
	RecipientFingerprint string
	Phase                corev1.ContinuationPhase
	TargetTurnID         string
	TargetAckRef         string
	ErrorCode            corev1.ContinuationErrorCode
	ErrorMessage         string
	CreatedUnixMs        int64
	UpdatedUnixMs        int64
	CompletedUnixMs      int64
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
	SessionID               string
	OperationID             string
	FirstTurnID             string
	MarkerSeq               uint64
	SourceSegmentID         uint64
	TargetSegmentID         uint64
	Reason                  corev1.ContinuationReason
	Mode                    corev1.ContinuationMode
	SourceProviderID        string
	SourceAccountID         string
	SourceAccountLabel      string
	SourceHarnessKind       corev1.HarnessKind
	SourceModelProvider     string
	SourceModelID           string
	TargetProviderID        string
	TargetAccountID         string
	TargetAccountLabel      string
	TargetHarnessKind       corev1.HarnessKind
	TargetModelProvider     string
	TargetModelID           string
	TargetRecipientLabel    string
	IncludedTurnCount       uint32
	ThroughTurnID           string
	FirstSourceMessageID    string
	LastSourceMessageID     string
	IncludedAttachmentNames []string
	OmittedAttachmentNames  []string
	ConfirmedSummaryText    string
	SupersededBySeq         uint64
	CreatedUnixMs           int64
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
	Seq           uint64
	CreatedUnixMs int64
	MessageID     string
}

// PrepareContinuationSegmentParams 描述事务内登记候选运行段（含首次接续懒建初始段）的参数。
type PrepareContinuationSegmentParams struct {
	SessionID         string
	ExpectedSourceID  uint64 // 若尚未建段则为 0 或 1；已建段时必须匹配当前 active segment_id
	InitialNamespace  string // 首次懒建第 1 段时使用的源段命名空间键
	InitialAccountRef string
	InitialRecipient  string
	InitialLaunchJSON string
	TargetSegment     SessionSegmentRecord
	Operation         ContinuationOperationRecord
	TimestampUnixMs   int64
}

// PrepareContinuationSegmentResult 返回实际分配的源段号、目标段号及操作记录。
type PrepareContinuationSegmentResult struct {
	SourceSegmentID uint64
	TargetSegmentID uint64
	Operation       *ContinuationOperationRecord
	Duplicate       bool
}

// CommitContinuationSegmentParams 描述收到目标首轮接纳回执后的单事务原子换段参数。
type CommitContinuationSegmentParams struct {
	SessionID              string
	OperationID            string
	SourceSegmentID        uint64
	TargetSegmentID        uint64
	TargetExternalID       string
	TargetExternalPath     string
	TargetConfigOptions    []*corev1.SessionConfigOption
	TargetCapabilities     *corev1.HarnessCapabilities
	TargetTurnID           string
	TargetAckRef           string
	Marker                 *ContinuationMarkerRecord
	UserMessage            *StoredMessage
	CommittedEvent         *StoredEvent
	UserTurnCommittedEvent *StoredEvent
	TimestampUnixMs        int64
}

// CommitContinuationSegmentResult 返回原子换段事务落盘后的关键序号与最新会话投影。
type CommitContinuationSegmentResult struct {
	MarkerSeq         uint64
	UserTurnSeq       uint64
	UpdatedSession    *SessionRecord
	PersistedMarker   *ContinuationMarkerRecord
	PersistedOpRecord *ContinuationOperationRecord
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
	ProviderID     string
	AccountID      string // 可选目标账号 ID（design/0068，空串由 Registry 解析为该引擎默认账号）
	AccountLabel   string // 可选目标账号展示别名（由 Registry 从配置水合）
	HarnessKind    corev1.HarnessKind
	ModelProvider  string
	ModelID        string
	WorkspaceRoot  string
	EffectiveCWD   string
	HarnessOptions map[string]string
}

// ResolvedContinuationTarget 描述驱动解析后的目标接收方、稳定命名空间键与窗口预算。
type ResolvedContinuationTarget struct {
	ProviderID            string
	AccountID             string // 规范化后的目标账号 ID（design/0068，默认账号为 "default"）
	HarnessKind           corev1.HarnessKind
	ModelProvider         string
	ModelID               string
	NamespaceKey          string // 稳定、无密钥、不含模型名与段号的外部句柄命名空间键
	AccountRef            string // 脱敏稳定账号引用
	RecipientDisplayLabel string // 面向用户展示的接收方别名（如 "Anthropic · 工作账号"）
	RecipientProvider     string // 服务商显示名
	RecipientAccountAlias string // 脱敏账号别名
	RecipientFingerprint  string // 确定性接收方指纹（防配置漂移）
	ContextWindowTokens   uint64 // 0 表示无法可靠估算（需前端提示未知）
	ReservedOutputTokens  uint64
	SystemOverheadTokens  uint64
	SupportsImageAttach   bool
	SupportsFileAttach    bool
	SupportsNativeSwitch  bool // 同渠道同接收方换模型是否可保留上下文热切
	SupportsContinuation  bool // 是否已验证并允许作为跨渠道接续目标
	BlockedReason         string
	SanitizedLaunchJSON   string
}

// ContinuationReconcileTarget 描述崩溃恢复或回执丢失时用于核对目标是否已接纳首轮的定位信息。
type ContinuationReconcileTarget struct {
	SessionID           string
	OperationID         string
	TargetTurnID        string
	ProviderID          string
	HarnessKind         corev1.HarnessKind
	NamespaceKey        string
	ExternalSessionID   string
	ExternalSessionPath string
	LaunchProfileJSON   string
}

// ContinuationReconcileStatus 枚举目标首轮投递核对结论。
type ContinuationReconcileStatus string

const (
	ContinuationReconcileAccepted    ContinuationReconcileStatus = "accepted"    // 确认目标已接纳本次首轮
	ContinuationReconcileNotReceived ContinuationReconcileStatus = "not_received" // 确认目标未收到本次首轮
	ContinuationReconcileUnknown     ContinuationReconcileStatus = "unknown"     // 无法判定，必须进入 reconcile_required
)

// ContinuationReconcileOutcome 封装驱动核对结果。
type ContinuationReconcileOutcome struct {
	Status       ContinuationReconcileStatus
	TargetAckRef string
	Detail       string
}

// ContinuationTargetResolver 由 Registry 实现，供 Daemon 统一解析任意已注册驱动的接续能力与核对状态。
type ContinuationTargetResolver interface {
	ResolveContinuationTarget(ctx context.Context, spec ContinuationTargetSpec) (*ResolvedContinuationTarget, error)
	ReconcileContinuationTurn(ctx context.Context, target ContinuationReconcileTarget) (ContinuationReconcileOutcome, error)
}
