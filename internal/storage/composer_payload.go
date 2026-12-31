package storage

import (
	"encoding/base64"
	"encoding/json"
	"fmt"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// maxComposerPayloadBytes 限制单条草稿或待发记录持久化 JSON 的体积上限（8 MiB），
// 防止异常超大二进制直接撑爆 SQLite WAL。
const maxComposerPayloadBytes = 8 << 20

// persistedTurnAttachment 是 session_deliveries 与 session_drafts 共享的附件 JSON 落盘格式（BUG 0133）。
type persistedTurnAttachment struct {
	Name            string `json:"name,omitempty"`
	MimeType        string `json:"mime_type,omitempty"`
	Kind            int32  `json:"kind,omitempty"`
	DataBase64      string `json:"data_base64,omitempty"`
	LocalPath       string `json:"local_path,omitempty"`
	SizeBytes       uint64 `json:"size_bytes,omitempty"`
	ThumbnailBase64 string `json:"thumbnail_base64,omitempty"`
}

// persistedDeliveryPayload 保存 session_deliveries 中除基础文本列外的富载荷字段。
type persistedDeliveryPayload struct {
	Mentions           []string                  `json:"mentions,omitempty"`
	ModelProvider      string                    `json:"model_provider,omitempty"`
	ModelID            string                    `json:"model_id,omitempty"`
	Attachments        []persistedTurnAttachment `json:"attachments,omitempty"`
	IsDecisionReply    bool                      `json:"is_decision_reply,omitempty"`
	QuickShellTaskID   string                    `json:"quick_shell_task_id,omitempty"`
	QuickShellUserNote string                    `json:"quick_shell_user_note,omitempty"`
}

// persistedDraftPayload 保存 session_drafts 中的附件列表与扩展 JSON 字段。
type persistedDraftPayload struct {
	Attachments []persistedTurnAttachment `json:"attachments,omitempty"`
	ExtraJSON   string                    `json:"extra_json,omitempty"`
}

func encodeTurnAttachments(atts []*corev1.TurnAttachment) []persistedTurnAttachment {
	if len(atts) == 0 {
		return nil
	}
	out := make([]persistedTurnAttachment, 0, len(atts))
	for _, att := range atts {
		if att == nil {
			continue
		}
		item := persistedTurnAttachment{
			Name:      att.GetName(),
			MimeType:  att.GetMimeType(),
			Kind:      int32(att.GetKind()),
			LocalPath: att.GetLocalPath(),
			SizeBytes: att.GetSizeBytes(),
		}
		if len(att.GetData()) > 0 {
			item.DataBase64 = base64.StdEncoding.EncodeToString(att.GetData())
		}
		if len(att.GetThumbnailData()) > 0 {
			item.ThumbnailBase64 = base64.StdEncoding.EncodeToString(att.GetThumbnailData())
		}
		out = append(out, item)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func decodeTurnAttachments(items []persistedTurnAttachment) ([]*corev1.TurnAttachment, error) {
	if len(items) == 0 {
		return nil, nil
	}
	out := make([]*corev1.TurnAttachment, 0, len(items))
	for _, item := range items {
		att := &corev1.TurnAttachment{
			Name:      item.Name,
			MimeType:  item.MimeType,
			Kind:      corev1.AttachmentKind(item.Kind),
			LocalPath: item.LocalPath,
			SizeBytes: item.SizeBytes,
		}
		if item.DataBase64 != "" {
			raw, err := base64.StdEncoding.DecodeString(item.DataBase64)
			if err != nil {
				return nil, fmt.Errorf("decode attachment data: %w", err)
			}
			att.Data = raw
		}
		if item.ThumbnailBase64 != "" {
			thumb, err := base64.StdEncoding.DecodeString(item.ThumbnailBase64)
			if err != nil {
				return nil, fmt.Errorf("decode attachment thumbnail: %w", err)
			}
			att.ThumbnailData = thumb
		}
		out = append(out, att)
	}
	return out, nil
}

func encodeDeliveryPayloadJSON(r contracts.DeliveryRecord) (string, error) {
	p := persistedDeliveryPayload{
		Mentions:           r.Mentions,
		ModelProvider:      r.ModelProvider,
		ModelID:            r.ModelID,
		Attachments:        encodeTurnAttachments(r.Attachments),
		IsDecisionReply:    r.IsDecisionReply,
		QuickShellTaskID:   r.QuickShellTaskID,
		QuickShellUserNote: r.QuickShellUserNote,
	}
	if len(p.Mentions) == 0 && p.ModelProvider == "" && p.ModelID == "" && len(p.Attachments) == 0 && !p.IsDecisionReply && p.QuickShellTaskID == "" && p.QuickShellUserNote == "" {
		return "", nil
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("marshal delivery payload: %w", err)
	}
	if len(raw) > maxComposerPayloadBytes {
		return "", fmt.Errorf("%w: delivery payload exceeds %d bytes", contracts.ErrInvalidArgument, maxComposerPayloadBytes)
	}
	return string(raw), nil
}

func applyDeliveryPayloadJSON(r *contracts.DeliveryRecord, payloadJSON string) error {
	if payloadJSON == "" {
		return nil
	}
	var p persistedDeliveryPayload
	if err := json.Unmarshal([]byte(payloadJSON), &p); err != nil {
		return fmt.Errorf("unmarshal delivery payload: %w", err)
	}
	atts, err := decodeTurnAttachments(p.Attachments)
	if err != nil {
		return err
	}
	r.Mentions = p.Mentions
	r.ModelProvider = p.ModelProvider
	r.ModelID = p.ModelID
	r.Attachments = atts
	r.IsDecisionReply = p.IsDecisionReply
	r.QuickShellTaskID = p.QuickShellTaskID
	r.QuickShellUserNote = p.QuickShellUserNote
	return nil
}

func encodeDraftPayloadJSON(atts []*corev1.TurnAttachment, extraJSON string) (string, error) {
	p := persistedDraftPayload{
		Attachments: encodeTurnAttachments(atts),
		ExtraJSON:   extraJSON,
	}
	if len(p.Attachments) == 0 && p.ExtraJSON == "" {
		return "", nil
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("marshal composer draft payload: %w", err)
	}
	if len(raw) > maxComposerPayloadBytes {
		return "", fmt.Errorf("%w: composer draft payload exceeds %d bytes", contracts.ErrInvalidArgument, maxComposerPayloadBytes)
	}
	return string(raw), nil
}

func decodeDraftPayloadJSON(payloadJSON string) ([]*corev1.TurnAttachment, string, error) {
	if payloadJSON == "" {
		return nil, "", nil
	}
	var p persistedDraftPayload
	if err := json.Unmarshal([]byte(payloadJSON), &p); err != nil {
		return nil, "", fmt.Errorf("unmarshal composer draft payload: %w", err)
	}
	atts, err := decodeTurnAttachments(p.Attachments)
	if err != nil {
		return nil, "", err
	}
	return atts, p.ExtraJSON, nil
}
