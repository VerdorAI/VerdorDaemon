package contracts

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// SessionRecapInput 是同一历史代次中已授权的可见回合与上一版回顾（design/0053 · design/0067）。
type SessionRecapInput struct {
	Generation  uint64               // 防止并发清空/回退覆写结果的回顾代次号
	Previous    *corev1.SessionRecap // 上一版已落盘的会话回顾（首次生成为 nil）
	Turns       []RecapTurn          // 待增量吸收的授权可见问答回合列表（seq > max(valid_after, Previous.ThroughSeq)）
	RecentTurns []RecapTurn          // 遵守 valid_after 水位与本批锚点上限的最近最多 3 轮可见问答，保障下一步推荐具备近 2–3 轮对话语境
}

// RecapTurn 不携带任何非文本块或内部事件。
type RecapTurn struct {
	User      string // 用户提问的纯文本摘要
	Assistant string // 助手回答的纯文本摘要
}

// SessionRecapStore 是可选的会话回顾读写契约，不参与对话消息与事件流水。
type SessionRecapStore interface {
	// LoadSessionRecapInput 读取指定结算序号集合对应的可见问答与上一版回顾快照。
	LoadSessionRecapInput(ctx context.Context, sessionID string, sequences []uint64) (*SessionRecapInput, error)
	// SaveSessionRecap 在历史代次与最新成功回合锚点匹配时原子落盘回顾，返回是否写入成功。
	SaveSessionRecap(ctx context.Context, sessionID string, generation uint64, recap *corev1.SessionRecap) (bool, error)
	// ClearSessionRecap 幂等清空独立回顾并推进水位与代次号。
	ClearSessionRecap(ctx context.Context, sessionID string) error
}

// SessionRecapManualInput 描述按需手动生成/刷新会话回顾时的上下文与并发代次。
type SessionRecapManualInput struct {
	Generation   uint64               // 读取时锁定的回顾代次号
	LatestTurnID string               // 纳入回顾的最后一轮回合 ID
	LatestSeq    uint64               // 纳入回顾的最后一条可见消息序号
	Previous     *corev1.SessionRecap // 既有历史回顾（可选）
	Turns        []RecapTurn          // 按时间升序排列的近期可见问答列表
	Partial      bool                 // 实际可见回合超过窗口上限发生截断时为 true
}

// SessionRecapRefreshStore 为按需手动刷新回顾及可见问答读取提供扩展契约（支持存量全引擎主会话）。
type SessionRecapRefreshStore interface {
	// LoadLatestSessionRecapInput 读取最近最多 maxTurns 轮可见问答用于手动刷新回顾。
	LoadLatestSessionRecapInput(ctx context.Context, sessionID string, maxTurns int) (*SessionRecapManualInput, error)
	// SaveManualSessionRecap 在代次守卫下保存按需手动生成的会话回顾。
	SaveManualSessionRecap(ctx context.Context, sessionID string, generation uint64, recap *corev1.SessionRecap) (bool, error)
	// LoadRecentVisibleTurns 按时间升序读取近期可见问答，供标题重生成与自动打标复用。
	LoadRecentVisibleTurns(ctx context.Context, sessionID string, maxTurns int) ([]RecapTurn, error)
}

// SessionPlatformEnhancementStore 为 Bamboo 压缩摘要持久化与自动打标状态提供窄存储契约。
type SessionPlatformEnhancementStore interface {
	// UpdateSessionCompaction 持久化最近一次上下文压缩的序号水位与摘要正文。
	UpdateSessionCompaction(ctx context.Context, sessionID string, compactedThroughSeq uint64, summary string) error
	// SetSessionAutoTagState 更新会话自动打标状态机（0=未执行、1=已推荐、2=用户移除锁定）。
	SetSessionAutoTagState(ctx context.Context, sessionID string, state int) error
}

// RecapText 提取消息中的普通文本块与快捷终端命令块摘要，不递归展开工具、附件或思考块。
func RecapText(msg *StoredMessage) string {
	var parts []string
	if msg != nil {
		for _, block := range msg.Blocks {
			if block == nil {
				continue
			}
			if text := strings.TrimSpace(block.GetText().GetText()); text != "" {
				parts = append(parts, text)
				continue
			}
			if qs := block.GetQuickShell(); qs != nil {
				var qParts []string
				if cmd := strings.TrimSpace(qs.GetCommand()); cmd != "" {
					qParts = append(qParts, "$ "+cmd)
				}
				if note := strings.TrimSpace(qs.GetUserNote()); note != "" {
					qParts = append(qParts, note)
				}
				if len(qParts) > 0 {
					parts = append(parts, strings.Join(qParts, "\n"))
				}
			}
		}
	}
	return strings.Join(parts, "\n")
}
