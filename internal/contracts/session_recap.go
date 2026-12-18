package contracts

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// SessionRecapInput 是同一历史代次中已授权的可见回合与上一版回顾。
type SessionRecapInput struct {
	Generation uint64
	Previous   *corev1.SessionRecap
	Turns      []RecapTurn
}

// RecapTurn 不携带任何非文本块或内部事件。
type RecapTurn struct{ User, Assistant string }

// SessionRecapStore 是可选的会话回顾读写契约，不参与对话消息与事件流水。
type SessionRecapStore interface {
	LoadSessionRecapInput(ctx context.Context, sessionID string, sequences []uint64) (*SessionRecapInput, error)
	SaveSessionRecap(ctx context.Context, sessionID string, generation uint64, recap *corev1.SessionRecap) (bool, error)
	ClearSessionRecap(ctx context.Context, sessionID string) error
}

// SessionRecapManualInput 描述按需手动生成/刷新会话回顾时的上下文与并发代次。
type SessionRecapManualInput struct {
	Generation   uint64
	LatestTurnID string
	LatestSeq    uint64
	Previous     *corev1.SessionRecap
	Turns        []RecapTurn
	Partial      bool
}

// SessionRecapRefreshStore 为按需手动刷新回顾及可见问答读取提供扩展契约（支持存量全引擎主会话）。
type SessionRecapRefreshStore interface {
	LoadLatestSessionRecapInput(ctx context.Context, sessionID string, maxTurns int) (*SessionRecapManualInput, error)
	SaveManualSessionRecap(ctx context.Context, sessionID string, generation uint64, recap *corev1.SessionRecap) (bool, error)
	LoadRecentVisibleTurns(ctx context.Context, sessionID string, maxTurns int) ([]RecapTurn, error)
}

// SessionPlatformEnhancementStore 为 Bamboo 压缩摘要持久化与自动打标状态提供窄存储契约。
type SessionPlatformEnhancementStore interface {
	UpdateSessionCompaction(ctx context.Context, sessionID string, compactedThroughSeq uint64, summary string) error
	SetSessionAutoTagState(ctx context.Context, sessionID string, state int) error
}

// RecapText 只允许消息本身的普通文本块，不递归展开工具、附件或思考块。
func RecapText(msg *StoredMessage) string {
	var parts []string
	if msg != nil {
		for _, block := range msg.Blocks {
			if text := strings.TrimSpace(block.GetText().GetText()); text != "" {
				parts = append(parts, text)
			}
		}
	}
	return strings.Join(parts, "\n")
}
