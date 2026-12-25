package contracts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出用量与订阅配额领域常量、错误与结构体
// ==============================

// 费用来源标注常量（对应 usage_turn_ledger.cost_source CHECK 约束）。
const (
	UsageCostSourceReported  = "reported"  // 上游引擎或内生模型直接实报费用
	UsageCostSourceEstimated = "estimated" // 由本地 modelcatalog 按公开单价估算
	UsageCostSourceUnknown   = "unknown"   // 暂无公开单价或未知模型
)

// 存量 sessions 表迁移回填 usage_turn_ledger 时使用的幂等虚拟回合标识。
const LegacyUsageBackfillTurnID = "__legacy_session_backfill__"

// ErrQuotaUnsupported 表示当前驱动或当前鉴权模式（如 BYOK API Key）不支持上游订阅配额探测。
var ErrQuotaUnsupported = errors.New("quota probe unsupported for provider")

// UsageLedgerRecord 描述 usage_turn_ledger 表中的单回合消耗事实（design/0056 §三.2）。
type UsageLedgerRecord struct {
	SessionID        string
	TurnID           string
	ProviderID       string
	AccountID        string
	HarnessKind      corev1.HarnessKind
	ModelProvider    string
	ModelID          string
	ProjectID        string
	InputTokens      uint64
	OutputTokens     uint64
	CacheReadTokens  uint64
	CacheWriteTokens uint64
	ThoughtTokens    uint64
	CostUSD          float64
	CostSource       string
	RecordedUnixMs   int64
}

// UsageQuotaCacheEntry 描述 usage_quota_cache 表中的脱敏只读配额缓存行（严禁包含任何凭据）。
type UsageQuotaCacheEntry struct {
	ProviderID          string
	AccountID           string
	SnapshotProto       []byte
	FetchedAtUnixMs     int64
	CooldownUntilUnixMs int64
	UpdatedUnixMs       int64
}

// UsageProviderRangeTotals 汇总单个智能体在指定时间范围内的本地台账统计。
type UsageProviderRangeTotals struct {
	ProviderID   string
	Usage        *corev1.UsageMetrics
	TurnCount    uint32
	SessionCount uint32
}

// UsageOverviewAggregation 汇聚指定时间范围与时区偏移下的全量本地消耗统计结果。
type UsageOverviewAggregation struct {
	Summary       *corev1.UsageLocalSummary
	ByProvider    map[string]*UsageProviderRangeTotals
	DailyBuckets  []*corev1.UsageDailyBucket
	TopModels     []*corev1.ModelUsageRow
	TopProjects   []*corev1.ProjectUsageRow
}

// ProviderUsageDetailAggregation 汇聚单个智能体在指定时间范围内的模型分布、高消耗会话与每日趋势。
type ProviderUsageDetailAggregation struct {
	RangeTotals  *UsageProviderRangeTotals
	Models       []*corev1.ModelUsageRow
	TopSessions  []*corev1.TopUsageSessionRow
	DailyBuckets []*corev1.UsageDailyBucket
}

// UsageStore 定义用量回合台账聚合与脱敏配额缓存持久化契约（由 internal/storage 实现）。
type UsageStore interface {
	// QueryUsageOverview 按时间下界（0 表示全部）与客户端时区偏移（分钟）聚合全量本地消耗与分布。
	QueryUsageOverview(ctx context.Context, sinceUnixMs int64, tzOffsetMinutes int32) (*UsageOverviewAggregation, error)
	// QueryProviderUsageDetail 聚合单个智能体在指定时间范围与时区偏移下的模型、高消耗会话与每日趋势。
	QueryProviderUsageDetail(ctx context.Context, providerID string, sinceUnixMs int64, tzOffsetMinutes int32) (*ProviderUsageDetailAggregation, error)
	// UpsertQuotaCache 原子写入单个智能体的脱敏配额快照缓存。
	UpsertQuotaCache(ctx context.Context, entry UsageQuotaCacheEntry) error
	// ListQuotaCache 读取全部已落盘的脱敏配额快照缓存。
	ListQuotaCache(ctx context.Context) ([]UsageQuotaCacheEntry, error)
}

// QuotaThresholdEvent 描述某智能体窗口首次跨越 85%/95% 阈值时发往 NoticeBus 的轻量告警载荷。
type QuotaThresholdEvent struct {
	ProviderID     string
	AccountID      string
	AccountLabel   string
	DisplayName    string
	WindowID       string
	UsedPercent    float64
	ResetsAtUnixMs int64
	Level          string // "warning" | "critical"
}

// AccountUsageStore 是可选扩展接口，供支持按 (provider_id, account_id) 细分聚合查询的存储层实现（design/0068）。
type AccountUsageStore interface {
	QueryProviderAccountUsageDetail(ctx context.Context, providerID, accountID string, sinceUnixMs int64, tzOffsetMinutes int32) (*ProviderUsageDetailAggregation, error)
	DeleteQuotaCache(ctx context.Context, providerID, accountID string) error
	CountSessionsByProviderAccount(ctx context.Context, providerID, accountID string) (uint32, error)
}

// UsageWindowBounds 描述一次用量台账聚合查询的左闭右开时间窗口与趋势分桶粒度（design/0056）。
//
// SinceUnixMs <= 0 表示无下界；UntilUnixMs <= 0 表示无上界；
// HourlyBuckets 为 true 时（今天 / 昨天 / 近 24 小时），趋势桶键按客户端时区格式化为 "2006-01-02T15:00"，否则为自然日 "2006-01-02"。
type UsageWindowBounds struct {
	SinceUnixMs   int64
	UntilUnixMs   int64
	HourlyBuckets bool
}

// WindowedUsageStore 是可选扩展接口，供支持有上界窗口（如「昨天」）与小时级趋势分桶的存储层实现（design/0056）。
type WindowedUsageStore interface {
	QueryUsageOverviewWindow(ctx context.Context, bounds UsageWindowBounds, tzOffsetMinutes int32) (*UsageOverviewAggregation, error)
	QueryProviderAccountUsageDetailWindow(ctx context.Context, providerID, accountID string, bounds UsageWindowBounds, tzOffsetMinutes int32) (*ProviderUsageDetailAggregation, error)
}

// QuotaObserver 定义接收活跃会话旁路捕获配额快照的回调接口（由 UsageQuotaManager 实现）。
type QuotaObserver interface {
	// RecordObserved 异步接纳活跃会话被动捕获的配额快照（调用方严禁持锁调用）。
	RecordObserved(ctx context.Context, providerID string, snapshot *corev1.ProviderQuotaSnapshot)
}

// ComputeQuotaAccountIdentityHash 在脱敏前为订阅配额账号计算稳定的 32 位小写十六进制匿名主体哈希（design/0082）。
//
// 规范：SHA256("verdor-quota-subject-v1:" + normProvider + ":" + normRaw)[:16] hex。
// 当任一入参为空或 rawIdentity 已含掩码字符（'*' 或 '•'）时返回空字符串，防止脱敏碰撞。
func ComputeQuotaAccountIdentityHash(providerID, rawIdentity string) string {
	normProvider := strings.ToLower(strings.TrimSpace(providerID))
	normRaw := strings.ToLower(strings.TrimSpace(rawIdentity))
	if normProvider == "" || normRaw == "" {
		return ""
	}
	if strings.ContainsAny(normRaw, "*•") {
		return ""
	}
	sum := sha256.Sum256([]byte("verdor-quota-subject-v1:" + normProvider + ":" + normRaw))
	return hex.EncodeToString(sum[:16])
}

// IsValidQuotaAccountIdentityHash 判断 s 是否为合法的 32 位小写十六进制账号主体哈希。
func IsValidQuotaAccountIdentityHash(s string) bool {
	if len(s) != 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}
