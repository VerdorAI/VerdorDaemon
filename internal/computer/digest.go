package computer

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 回合提交参数确定性摘要（C1 预检与落盘一致校验）
// ==============================

const submitTurnDigestVersionTag = "verdor.computer.submit_turn.v1\x00"

// ComputeSubmitTurnDigest 计算 SubmitTurnCommand 关键载荷的确定性 SHA-256 十六进制摘要。
// 该摘要与预检票据绑定，用于阻止 StartTurn 阶段篡改提示词、模型、提及项或附件内容。
func ComputeSubmitTurnDigest(cmd *corev1.SubmitTurnCommand) string {
	h := sha256.New()
	_, _ = h.Write([]byte(submitTurnDigestVersionTag))
	if cmd == nil {
		return hex.EncodeToString(h.Sum(nil))
	}

	writeLengthPrefixedString(h, cmd.GetPrompt())
	writeUint32(h, uint32(len(cmd.GetMentions())))
	for _, m := range cmd.GetMentions() {
		writeLengthPrefixedString(h, m)
	}
	writeLengthPrefixedString(h, cmd.GetModelProvider())
	writeLengthPrefixedString(h, cmd.GetModelId())
	if cmd.GetIsDecisionReply() {
		_, _ = h.Write([]byte{1})
	} else {
		_, _ = h.Write([]byte{0})
	}

	attachments := cmd.GetAttachments()
	writeUint32(h, uint32(len(attachments)))
	for _, att := range attachments {
		if att == nil {
			_, _ = h.Write([]byte{0})
			continue
		}
		_, _ = h.Write([]byte{1})
		writeUint32(h, uint32(att.GetKind()))
		writeLengthPrefixedString(h, att.GetName())
		writeLengthPrefixedString(h, att.GetMimeType())
		writeLengthPrefixedString(h, att.GetLocalPath())
		writeUint64(h, att.GetSizeBytes())
		dataSum := sha256.Sum256(att.GetData())
		_, _ = h.Write(dataSum[:])
	}

	return hex.EncodeToString(h.Sum(nil))
}

func writeUint32(h hash.Hash, v uint32) {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], v)
	_, _ = h.Write(buf[:])
}

func writeUint64(h hash.Hash, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	_, _ = h.Write(buf[:])
}

func writeLengthPrefixedString(h hash.Hash, s string) {
	writeUint32(h, uint32(len(s)))
	_, _ = h.Write([]byte(s))
}
