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
	SessionID        string             // 所属会话 ID
	TurnID           string             // 所属回合 ID（历史回填行使用 LegacyUsageBackfillTurnID）
	ProviderID       string             // 规范化智能体逻辑标识
	AccountID        string             // 关联账号标识（default 或 acct_*）
	HarnessKind      corev1.HarnessKind // 执行引擎大类
	ModelProvider    string             // 模型上游提供商标识
	ModelID          string             // 实际消耗所用的模型 ID
	ProjectID        string             // 关联虚拟项目 ID（可选）
	InputTokens      uint64             // 本回合输入 Token 消耗量
	OutputTokens     uint64             // 本回合输出 Token 消耗量
	CacheReadTokens  uint64             // 本回合缓存命中读取 Token 量
	CacheWriteTokens uint64             // 本回合缓存写入 Token 量
	ThoughtTokens    uint64             // 本回合推理思考 Token 量
	CostUSD          float64            // 本回合折算费用（美元）
	CostSource       string             // 费用来源标注（reported / estimated / unknown）
	RecordedUnixMs   int64              // 落盘记录时的 Unix 毫秒时间戳
}

// UsageQuotaCacheEntry 描述 usage_quota_cache 表中的脱敏只读配额缓存行（严禁包含任何凭据）。
type UsageQuotaCacheEntry struct {
	ProviderID          string // 智能体逻辑标识
	AccountID           string // 账号标识（default 或 acct_*）
	SnapshotProto       []byte // 序列化的 corev1.ProviderQuotaSnapshot 脱敏快照载荷
	FetchedAtUnixMs     int64  // 最近一次成功拉取配额的 Unix 毫秒时间戳
	CooldownUntilUnixMs int64  // 上游限流冷却截止的 Unix 毫秒时间戳
	UpdatedUnixMs       int64  // 缓存行最近更新的 Unix 毫秒时间戳
}

// UsageProviderRangeTotals 汇总单个智能体在指定时间范围内的本地台账统计。
type UsageProviderRangeTotals struct {
	ProviderID   string               // 智能体逻辑标识
	Usage        *corev1.UsageMetrics // 聚合后的 Token 与费用总量
	TurnCount    uint32               // 统计窗口内计入的回合总数
	SessionCount uint32               // 统计窗口内涉及的去重会话总数
}

// UsageOverviewAggregation 汇聚指定时间范围与时区偏移下的全量本地消耗统计结果。
type UsageOverviewAggregation struct {
	Summary      *corev1.UsageLocalSummary            // 全节点汇总消耗指标
	ByProvider   map[string]*UsageProviderRangeTotals // 按智能体分组的范围汇总统计
	DailyBuckets []*corev1.UsageDailyBucket           // 按日或按小时分桶的趋势序列
	TopModels    []*corev1.ModelUsageRow              // 消耗排名前列的模型明细行
	TopProjects  []*corev1.ProjectUsageRow            // 消耗排名前列的项目明细行
}

// ProviderUsageDetailAggregation 汇聚单个智能体在指定时间范围内的模型分布、高消耗会话与每日趋势。
type ProviderUsageDetailAggregation struct {
	RangeTotals  *UsageProviderRangeTotals    // 该智能体在窗口内的汇总总量
	Models       []*corev1.ModelUsageRow      // 按模型拆分的消耗明细
	TopSessions  []*corev1.TopUsageSessionRow // 高消耗会话排行榜
	DailyBuckets []*corev1.UsageDailyBucket   // 按日或按小时分桶的趋势序列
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
	ProviderID     string  // 触发告警的智能体逻辑标识
	AccountID      string  // 触发告警的账号标识
	AccountLabel   string  // 账号展示别名
	DisplayName    string  // 智能体展示名称
	WindowID       string  // 跨越阈值的订阅配额窗口标识
	UsedPercent    float64 // 当前窗口已使用百分比（0..100）
	ResetsAtUnixMs int64   // 该配额窗口预计重置的 Unix 毫秒时间戳
	Level          string  // 告警等级（"warning" | "critical"）
}

// AccountUsageStore 是可选扩展接口，供支持按 (provider_id, account_id) 细分聚合查询的存储层实现（design/0068）。
type AccountUsageStore interface {
	// QueryProviderAccountUsageDetail 按 (providerID, accountID) 聚合单账号范围消耗明细。
	QueryProviderAccountUsageDetail(ctx context.Context, providerID, accountID string, sinceUnixMs int64, tzOffsetMinutes int32) (*ProviderUsageDetailAggregation, error)
	// DeleteQuotaCache 删除指定智能体账号的落盘配额快照缓存。
	DeleteQuotaCache(ctx context.Context, providerID, accountID string) error
	// CountSessionsByProviderAccount 统计历史关联到指定 (providerID, accountID) 的会话总数。
	CountSessionsByProviderAccount(ctx context.Context, providerID, accountID string) (uint32, error)
}

// UsageWindowBounds 描述一次用量台账聚合查询的左闭右开时间窗口与趋势分桶粒度（design/0056）。
//
// SinceUnixMs <= 0 表示无下界；UntilUnixMs <= 0 表示无上界；
// HourlyBuckets 为 true 时（今天 / 昨天 / 近 24 小时），趋势桶键按客户端时区格式化为 "2006-01-02T15:00"，否则为自然日 "2006-01-02"。
type UsageWindowBounds struct {
	SinceUnixMs   int64 // 查询窗口包含起始 Unix 毫秒时间戳（<=0 表示无下界）
	UntilUnixMs   int64 // 查询窗口不含结束 Unix 毫秒时间戳（<=0 表示无上界）
	HourlyBuckets bool  // 是否按小时分桶输出趋势序列（false 按自然日分桶）
}

// WindowedUsageStore 是可选扩展接口，供支持有上界窗口（如「昨天」）与小时级趋势分桶的存储层实现（design/0056）。
type WindowedUsageStore interface {
	// QueryUsageOverviewWindow 按左闭右开时间窗口与分桶粒度聚合全节点用量概览。
	QueryUsageOverviewWindow(ctx context.Context, bounds UsageWindowBounds, tzOffsetMinutes int32) (*UsageOverviewAggregation, error)
	// QueryProviderAccountUsageDetailWindow 按时间窗口与分桶粒度聚合单个智能体账号的用量明细。
	QueryProviderAccountUsageDetailWindow(ctx context.Context, providerID, accountID string, bounds UsageWindowBounds, tzOffsetMinutes int32) (*ProviderUsageDetailAggregation, error)
}

// QuotaObserver 定义接收活跃会话旁路捕获配额快照的回调接口（由 UsageQuotaManager 实现）。
type QuotaObserver interface {
	// RecordObserved 异步接纳活跃会话被动捕获的配额快照（调用方严禁持锁调用）。
	RecordObserved(ctx context.Context, providerID string, snapshot *corev1.ProviderQuotaSnapshot)
}

// ComputeQuotaAccountIdentityHash 在脱敏前为订阅配额账号计算稳定的 32 位小写十六进制匿名主体哈希（design/0085）。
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
