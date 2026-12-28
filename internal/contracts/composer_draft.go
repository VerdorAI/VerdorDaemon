package contracts

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// WelcomeDraftKey 标识新建对话（欢迎页 / 虚拟工作区）全局唯一草稿键。
const WelcomeDraftKey = "welcome"

// SessionDraftKeyPrefix 标识绑定到具体会话的草稿键前缀。
const SessionDraftKeyPrefix = "session:"

// SessionDraftKey 根据会话 ID 构造规范化的草稿键。
func SessionDraftKey(sessionID string) string {
	return SessionDraftKeyPrefix + strings.TrimSpace(sessionID)
}

// ComposerDraftRecord 表示持久化在 Daemon SQLite 中的单条输入框草稿（BUG 0133）。
type ComposerDraftRecord struct {
	DraftKey      string                   // 草稿唯一键（WelcomeDraftKey 或 "session:<session_id>"）
	SessionID     string                   // 关联会话 ID（欢迎页草稿为空）
	Markup        string                   // 富文本/引用标记正文内容
	Attachments   []*corev1.TurnAttachment // 暂存的待发图片/文件附件元数据列表
	PayloadJSON   string                   // 扩展前端草稿状态 JSON（如选区与引用芯片载荷）
	UpdatedUnixMs int64                    // 最近保存时的 Unix 毫秒时间戳
}

// ToProto 将领域草稿记录转换为 gRPC 传输结构。
func (r *ComposerDraftRecord) ToProto() *corev1.ComposerDraft {
	if r == nil {
		return nil
	}
	return &corev1.ComposerDraft{
		DraftKey:      r.DraftKey,
		SessionId:     r.SessionID,
		Markup:        r.Markup,
		Attachments:   r.Attachments,
		PayloadJson:   r.PayloadJSON,
		UpdatedUnixMs: r.UpdatedUnixMs,
	}
}

// ComposerDraftStore 是会话存储可选的输入框草稿持久化能力（与 session_deliveries 同库双表协同）。
type ComposerDraftStore interface {
	// GetComposerDraft 按草稿键读取已保存草稿；不存在时返回 nil, nil。
	GetComposerDraft(ctx context.Context, draftKey string) (*ComposerDraftRecord, error)
	// UpsertComposerDraft 幂等写入或更新草稿；当内容与附件均为空时自动删除并返回 nil, nil。
	UpsertComposerDraft(ctx context.Context, record ComposerDraftRecord) (*ComposerDraftRecord, error)
	// DeleteComposerDraft 幂等删除指定草稿键，不存在时视为成功。
	DeleteComposerDraft(ctx context.Context, draftKey string) error
}
