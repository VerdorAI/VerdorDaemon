package daemon

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 跨渠道接续统一净化、脱敏与历史附件核查（design/0050 §2.4.2）
// ==============================

const (
	maxToolResultSummaryRunes = 320
	continuationRedactedToken = "[REDACTED]"
)

// PurifiedContinuationSnapshot 是跨渠道接续预览、摘要与正式提交共享的净化单一真源。
type PurifiedContinuationSnapshot struct {
	SessionID               string                                    // 所属会话 ID
	SourceSegmentID         uint64                                    // 净化取样时的源运行段编号
	HistoryVersion          string                                    // 净化内容版本标识（用于预览与提交一致性校验）
	PurifiedContentSHA256   string                                    // 净化后全文内容的 SHA-256 十六进制摘要
	IncludedTurnCount       uint32                                    // 纳入本次接续的有效历史对话回合数
	CutoffTurnID            string                                    // 纳入接续范围的截止回合 ID
	CutoffSeq               uint64                                    // 纳入接续范围的截止事件序号
	FirstSourceMessageID    string                                    // 纳入接续范围的首条源消息 ID
	LastSourceMessageID     string                                    // 纳入接续范围的末条源消息 ID
	Turns                   []PurifiedContinuationTurn                // 按顺序排列的净化后对话轮次列表
	Records                 []*corev1.ContinuationPreviewRecord       // 供前端分页预览的扁平化净化记录列表
	Exclusions              *corev1.ContinuationExclusionSummary      // 净化阶段剔除或脱敏内容的统计摘要
	HistoryAttachments      []*corev1.ContinuationAttachmentCandidate // 历史消息中扫描出的可选附件候选清单
	SelectedAttachments     []PurifiedSelectedAttachment              // 通过安全与目标能力校验的已勾选附件列表
	IncludedAttachmentNames []string                                  // 实际随接续投递的附件文件名列表
	OmittedAttachmentNames  []string                                  // 因未勾选、超限或目标不支持而省略的附件文件名列表
	FullTranscriptBody      string                                    // 拼装完成可直接供全文模式投递或摘要模式输入的净化全文
}

// PurifiedContinuationTurn 表示净化后的单个有序对话轮次。
type PurifiedContinuationTurn struct {
	TurnNumber  uint32                              // 净化后从 1 递增的逻辑轮次编号
	TurnID      string                              // 原始会话回合 ID
	Interrupted bool                                // 标识该轮次是否曾被中断未完整结算
	Records     []*corev1.ContinuationPreviewRecord // 归属于该轮次的有序净化内容记录列表
}

// PurifiedSelectedAttachment 描述经用户显式勾选且通过本机安全与目标能力校验的历史附件。
type PurifiedSelectedAttachment struct {
	AttachmentKey string                // 附件在本次快照内的唯一选择键
	MessageID     string                // 来源消息 ID
	TurnNumber    uint32                // 来源逻辑轮次编号
	Name          string                // 附件原始文件名
	MimeType      string                // 附件 MIME 类型
	Kind          corev1.AttachmentKind // 附件载体分流类型（图片 / 文件链接 / 内联文件）
	LocalPath     string                // 经安全边界校验的本机物理绝对路径
	SizeBytes     uint64                // 附件字节大小
}

var (
	// 常见敏感凭据与私钥脱敏正则，按高特异性优先排序，确保完整遮蔽无残留。
	continuationSecretPatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`),
		regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}`),
		regexp.MustCompile(`(?i)\b(?:x-api-key|api[-_]?key)\s*[:=]\s*['"]?[A-Za-z0-9._-]{16,}['"]?`),
		regexp.MustCompile(`\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{16,}\b`),
		regexp.MustCompile(`\b(?:gh[pousr]_[A-Za-z0-9]{16,}|github_pat_[A-Za-z0-9_]{20,})\b`),
		regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{20,}\b`),
		regexp.MustCompile(`\bvhub_[A-Za-z0-9._-]{12,}\b`),
		regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`),
		regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9-]{10,}\b`),
	}

	// 内部系统提示与审批授权剥离正则。
	continuationInternalBlockPatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?is)<system[-_]reminder>.*?</system[-_]reminder>`),
		regexp.MustCompile(`(?is)<verdor[-_]system[-_]note>.*?</verdor[-_]system[-_]note>`),
		regexp.MustCompile(`(?im)^\s*\[(?:approval_(?:granted|denied|resolved)|verdor_approval)[^\]]*\].*$`),
	}
)

// purifyContinuationHistory 对一致性提取的历史轮次执行统一净化、密钥脱敏、历史附件安全核查，
// 并生成确定性的 purified_content_sha256 与 FullTranscriptBody（预览、摘要与提交单一真源）。
func purifyContinuationHistory(
	extracted *extractedContinuationHistory,
	target *contracts.ResolvedContinuationTarget,
	selectedAttachmentKeys []string,
) *PurifiedContinuationSnapshot {
	return purifyContinuationHistoryWithLocale(i18n.LocaleZhCN, extracted, target, selectedAttachmentKeys)
}

func purifyContinuationHistoryWithLocale(
	locale string,
	extracted *extractedContinuationHistory,
	target *contracts.ResolvedContinuationTarget,
	selectedAttachmentKeys []string,
) *PurifiedContinuationSnapshot {
	exclusions := &corev1.ContinuationExclusionSummary{}
	if extracted == nil {
		return &PurifiedContinuationSnapshot{
			Exclusions:            exclusions,
			PurifiedContentSHA256: utility.SHA256Hex(nil),
		}
	}

	exclusions.StrippedSystemCount = extracted.StrippedSystemCount
	exclusions.RolledBackMessageCount = extracted.RolledBackCount

	selectedKeySet := make(map[string]struct{}, len(selectedAttachmentKeys))
	for _, rawKey := range selectedAttachmentKeys {
		if k := strings.TrimSpace(rawKey); k != "" {
			selectedKeySet[k] = struct{}{}
		}
	}

	snap := &PurifiedContinuationSnapshot{
		SessionID:            extracted.SessionID,
		SourceSegmentID:      extracted.SourceSegmentID,
		HistoryVersion:       extracted.HistoryVersion,
		CutoffTurnID:         extracted.CutoffTurnID,
		CutoffSeq:            extracted.CutoffSeq,
		FirstSourceMessageID: extracted.FirstSourceMessageID,
		LastSourceMessageID:  extracted.LastSourceMessageID,
		Exclusions:           exclusions,
		Turns:                make([]PurifiedContinuationTurn, 0, len(extracted.Turns)),
	}

	for _, turn := range extracted.Turns {
		pTurn := PurifiedContinuationTurn{
			TurnNumber:  turn.TurnNumber,
			TurnID:      turn.TurnID,
			Interrupted: turn.Interrupted,
		}
		hasAssistantRecord := false

		for _, msg := range turn.Messages {
			if msg == nil {
				continue
			}
			if msg.Role == corev1.MessageRole_MESSAGE_ROLE_SYSTEM || msg.Role == corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED {
				exclusions.StrippedSystemCount++
				continue
			}

			var textParts []string
			var toolSummaries []string
			var omittedAtts []string

			for blockIdx, blk := range msg.Blocks {
				if blk == nil {
					continue
				}
				switch b := blk.Block.(type) {
				case *corev1.ContentBlock_Text:
					if b.Text == nil {
						continue
					}
					cleaned, sysStripped := stripInternalPromptsAndApprovals(b.Text.GetText())
					exclusions.StrippedSystemCount += sysStripped
					redacted, secretCount := redactContinuationSecrets(cleaned)
					exclusions.RedactedSecretCount += secretCount
					if strings.TrimSpace(redacted) != "" {
						textParts = append(textParts, strings.TrimSpace(redacted))
					}

				case *corev1.ContentBlock_Thinking:
					// 强制彻底剥离全部隐藏思考正文与签名。
					exclusions.HiddenThinkingCount++

				case *corev1.ContentBlock_ToolUse:
					// 严禁带入原始 tool_call_id 与 input_json（其中常含凭据/环境变量/授权参数）。
					continue

				case *corev1.ContentBlock_ToolResult:
					if b.ToolResult == nil {
						continue
					}
					summary, secretCount := formatPurifiedToolResultWithLocale(locale, b.ToolResult)
					exclusions.RedactedSecretCount += secretCount
					if summary != "" {
						toolSummaries = append(toolSummaries, summary)
					}

				case *corev1.ContentBlock_Attachment:
					if b.Attachment == nil {
						continue
					}
					attKey := fmt.Sprintf("%s:%d", msg.MessageID, blockIdx)
					candidate, resolvedPath := inspectContinuationAttachmentCandidateWithLocale(
						locale,
						attKey,
						msg.MessageID,
						turn.TurnNumber,
						b.Attachment,
						target,
					)
					snap.HistoryAttachments = append(snap.HistoryAttachments, candidate)

					_, wantsInclude := selectedKeySet[attKey]
					if wantsInclude && candidate.AvailableLocally && candidate.SupportedByTarget {
						snap.SelectedAttachments = append(snap.SelectedAttachments, PurifiedSelectedAttachment{
							AttachmentKey: candidate.AttachmentKey,
							MessageID:     candidate.MessageId,
							TurnNumber:    candidate.TurnNumber,
							Name:          candidate.Name,
							MimeType:      candidate.MimeType,
							Kind:          candidate.Kind,
							LocalPath:     resolvedPath,
							SizeBytes:     candidate.SizeBytes,
						})
						snap.IncludedAttachmentNames = append(snap.IncludedAttachmentNames, candidate.Name)
					} else {
						omittedAtts = append(omittedAtts, continuationOmittedAttachmentLabel(locale, candidate.Name))
						snap.OmittedAttachmentNames = append(snap.OmittedAttachmentNames, candidate.Name)
						exclusions.OmittedAttachmentCount++
					}

				case *corev1.ContentBlock_QuickShell:
					if b.QuickShell == nil {
						continue
					}
					var qParts []string
					if cmd := strings.TrimSpace(b.QuickShell.GetCommand()); cmd != "" {
						redCmd, sc := redactContinuationSecrets(cmd)
						exclusions.RedactedSecretCount += sc
						qParts = append(qParts, "$ "+redCmd)
					}
					if b.QuickShell.GetHasExitCode() {
						qParts = append(qParts, fmt.Sprintf("[exit %d]", b.QuickShell.GetExitCode()))
					}
					if prev := strings.TrimSpace(b.QuickShell.GetOutputPreview()); prev != "" {
						redPrev, sc := redactContinuationSecrets(prev)
						exclusions.RedactedSecretCount += sc
						qParts = append(qParts, redPrev)
					}
					if note := strings.TrimSpace(b.QuickShell.GetUserNote()); note != "" {
						redNote, sc := redactContinuationSecrets(note)
						exclusions.RedactedSecretCount += sc
						qParts = append(qParts, redNote)
					}
					if len(qParts) > 0 {
						textParts = append(textParts, strings.Join(qParts, "\n"))
					}
				}
			}

			purifiedText := strings.Join(textParts, "\n\n")
			if purifiedText == "" && len(toolSummaries) == 0 && len(omittedAtts) == 0 {
				continue
			}

			interruptedRecord := turn.Interrupted && msg.Role == corev1.MessageRole_MESSAGE_ROLE_ASSISTANT
			if msg.Role == corev1.MessageRole_MESSAGE_ROLE_ASSISTANT {
				hasAssistantRecord = true
			}

			rec := &corev1.ContinuationPreviewRecord{
				TurnNumber:         turn.TurnNumber,
				MessageId:          msg.MessageID,
				Role:               msg.Role,
				AuthorLabel:        formatContinuationAuthorLabelWithLocale(locale, msg),
				PurifiedText:       purifiedText,
				Interrupted:        interruptedRecord,
				ToolSummaries:      toolSummaries,
				OmittedAttachments: omittedAtts,
			}
			pTurn.Records = append(pTurn.Records, rec)
			snap.Records = append(snap.Records, rec)
		}

		if turn.Interrupted && !hasAssistantRecord && len(pTurn.Records) > 0 {
			rec := &corev1.ContinuationPreviewRecord{
				TurnNumber:   turn.TurnNumber,
				Role:         corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
				AuthorLabel:  continuationText(locale, "author_assistant"),
				PurifiedText: continuationInterruptedMarker(locale),
				Interrupted:  true,
			}
			pTurn.Records = append(pTurn.Records, rec)
			snap.Records = append(snap.Records, rec)
		}

		if len(pTurn.Records) > 0 {
			snap.Turns = append(snap.Turns, pTurn)
		}
	}

	snap.IncludedTurnCount = uint32(len(snap.Turns))
	snap.FullTranscriptBody = renderPurifiedTranscriptWithLocale(locale, snap.Turns)
	snap.PurifiedContentSHA256 = computePurifiedContentSHA256(snap)
	return snap
}

// redactContinuationSecrets 对可见文本执行常见密钥/凭据模式脱敏，替换为 [REDACTED] 并返回命中次数。
func redactContinuationSecrets(text string) (string, uint32) {
	if text == "" {
		return "", 0
	}
	var count uint32
	out := text
	for _, re := range continuationSecretPatterns {
		matches := re.FindAllStringIndex(out, -1)
		if len(matches) == 0 {
			continue
		}
		count += uint32(len(matches))
		out = re.ReplaceAllString(out, continuationRedactedToken)
	}
	return out, count
}

// summaryRecipientMatchesTarget 判断平台摘要服务与目标渠道是否为同一上游服务商接收方，
// 用于在前端知情披露「该服务生成摘要时也会收到原文」。
func summaryRecipientMatchesTarget(
	summary *platformai.ContextSummaryRecipient,
	target *contracts.ResolvedContinuationTarget,
) bool {
	if summary == nil || target == nil {
		return false
	}
	if summary.RecipientFingerprint != "" && summary.RecipientFingerprint == target.RecipientFingerprint {
		return true
	}
	sameModelProvider := strings.TrimSpace(summary.ProviderID) != "" &&
		strings.EqualFold(strings.TrimSpace(summary.ProviderID), strings.TrimSpace(target.ModelProvider))
	sameProviderLabel := strings.TrimSpace(summary.ProviderLabel) != "" &&
		strings.EqualFold(strings.TrimSpace(summary.ProviderLabel), strings.TrimSpace(target.RecipientProvider))
	sameAccount := strings.TrimSpace(summary.AccountAlias) == "" ||
		strings.TrimSpace(target.RecipientAccountAlias) == "" ||
		normalizeRecipientAccountAliasForMatch(summary.AccountAlias) == normalizeRecipientAccountAliasForMatch(target.RecipientAccountAlias)

	return (sameModelProvider || sameProviderLabel) && sameAccount
}

func normalizeRecipientAccountAliasForMatch(alias string) string {
	v := strings.ToLower(strings.TrimSpace(alias))
	switch v {
	case "api 密钥", "api key":
		return "api_key"
	case "已登录账号", "本机已登录账号", "signed-in account", "local signed-in account":
		return "oauth"
	case "免鉴权本地服务", "local endpoint (no auth)":
		return "local_no_auth"
	case "默认配置", "default configuration":
		return "default"
	default:
		return v
	}
}

// ==============================
// 私有净化渲染、工具摘要与历史附件安全核查辅助
// ==============================

func stripInternalPromptsAndApprovals(text string) (string, uint32) {
	var count uint32
	out, wrapperCount := stripContinuationWrapperAndDelta(text)
	count += wrapperCount
	for _, re := range continuationInternalBlockPatterns {
		matches := re.FindAllStringIndex(out, -1)
		if len(matches) == 0 {
			continue
		}
		count += uint32(len(matches))
		out = re.ReplaceAllString(out, "")
	}
	return strings.TrimSpace(out), count
}

func formatPurifiedToolResult(tr *corev1.ToolResultContentBlock) (string, uint32) {
	return formatPurifiedToolResultWithLocale(i18n.LocaleZhCN, tr)
}

func formatPurifiedToolResultWithLocale(locale string, tr *corev1.ToolResultContentBlock) (string, uint32) {
	toolName := strings.TrimSpace(tr.GetToolMeta().GetCanonicalName())
	if toolName == "" {
		toolName = strings.TrimSpace(tr.GetToolName())
	}
	if toolName == "" {
		toolName = continuationText(locale, "tool_default_name")
	}
	statusLabel := continuationText(locale, "tool_ok")
	if tr.GetIsError() {
		statusLabel = continuationText(locale, "tool_err")
	}

	rawOutput := strings.TrimSpace(tr.GetOutput())
	redacted, secretCount := redactContinuationSecrets(rawOutput)
	collapsed := collapseCompactWhitespace(redacted)
	if collapsed == "" {
		return continuationToolSummary(locale, toolName, statusLabel, ""), secretCount
	}
	excerpt := truncateRunesWithEllipsis(collapsed, maxToolResultSummaryRunes)
	return continuationToolSummary(locale, toolName, statusLabel, excerpt), secretCount
}

func collapseCompactWhitespace(s string) string {
	fields := strings.Fields(s)
	return strings.Join(fields, " ")
}

func truncateRunesWithEllipsis(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return strings.TrimSpace(string(runes[:maxRunes])) + "…"
}

func formatContinuationAuthorLabel(msg *contracts.StoredMessage) string {
	return formatContinuationAuthorLabelWithLocale(i18n.LocaleZhCN, msg)
}

func formatContinuationAuthorLabelWithLocale(locale string, msg *contracts.StoredMessage) string {
	if msg == nil {
		return ""
	}
	switch msg.Role {
	case corev1.MessageRole_MESSAGE_ROLE_USER:
		return continuationText(locale, "author_user")
	case corev1.MessageRole_MESSAGE_ROLE_TOOL:
		return continuationText(locale, "author_tool")
	case corev1.MessageRole_MESSAGE_ROLE_ASSISTANT:
		prov := strings.TrimSpace(msg.SegmentProviderID)
		modelProv := strings.TrimSpace(msg.RequestedModel.GetModelProvider())
		modelID := strings.TrimSpace(msg.RequestedModel.GetModelId())
		switch {
		case prov != "" && modelID != "":
			return fmt.Sprintf("%s · %s", prov, modelID)
		case modelProv != "" && modelID != "":
			return fmt.Sprintf("%s · %s", modelProv, modelID)
		case modelID != "":
			return modelID
		case prov != "":
			return prov
		default:
			return continuationText(locale, "author_assistant")
		}
	default:
		return continuationText(locale, "author_message")
	}
}

func inspectContinuationAttachmentCandidate(
	attKey string,
	messageID string,
	turnNumber uint32,
	att *corev1.AttachmentContentBlock,
	target *contracts.ResolvedContinuationTarget,
) (*corev1.ContinuationAttachmentCandidate, string) {
	return inspectContinuationAttachmentCandidateWithLocale(i18n.LocaleZhCN, attKey, messageID, turnNumber, att, target)
}

func inspectContinuationAttachmentCandidateWithLocale(
	locale string,
	attKey string,
	messageID string,
	turnNumber uint32,
	att *corev1.AttachmentContentBlock,
	target *contracts.ResolvedContinuationTarget,
) (*corev1.ContinuationAttachmentCandidate, string) {
	name := sanitizeAttachmentName(att.GetName(), 0)
	mimeType := strings.TrimSpace(att.GetMimeType())
	kind := att.GetKind()
	if kind == corev1.AttachmentKind_ATTACHMENT_KIND_UNSPECIFIED {
		if strings.HasPrefix(strings.ToLower(mimeType), "image/") {
			kind = corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE
		} else {
			kind = corev1.AttachmentKind_ATTACHMENT_KIND_FILE_LINK
		}
	}

	sizeBytes := att.GetSizeBytes()
	localPath := normalizeAttachmentLocalPath(att.GetLocalPath())

	supported := false
	if target != nil {
		if kind == corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE {
			supported = target.SupportsImageAttach
		} else {
			supported = target.SupportsFileAttach
		}
	}

	available, actualSize, localReason := verifyLocalAttachmentReadableNoSymlinkEscapeWithLocale(locale, localPath, kind)
	if available && actualSize > 0 {
		sizeBytes = actualSize
	}

	unavailableReason := ""
	switch {
	case !available:
		unavailableReason = localReason
	case !supported:
		if kind == corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE {
			unavailableReason = continuationText(locale, "att_image_unsupported")
		} else {
			unavailableReason = continuationText(locale, "att_file_unsupported")
		}
	}

	return &corev1.ContinuationAttachmentCandidate{
		AttachmentKey:     attKey,
		MessageId:         messageID,
		TurnNumber:        turnNumber,
		Name:              name,
		MimeType:          mimeType,
		Kind:              kind,
		SizeBytes:         sizeBytes,
		AvailableLocally:  available,
		SupportedByTarget: supported,
		UnavailableReason: unavailableReason,
	}, localPath
}

// verifyLocalAttachmentReadableNoSymlinkEscape 校验历史附件本机路径可读、非符号链接（含目录逃逸）且在大小上限内。
func verifyLocalAttachmentReadableNoSymlinkEscape(localPath string, kind corev1.AttachmentKind) (bool, uint64, string) {
	return verifyLocalAttachmentReadableNoSymlinkEscapeWithLocale(i18n.LocaleZhCN, localPath, kind)
}

func verifyLocalAttachmentReadableNoSymlinkEscapeWithLocale(locale, localPath string, kind corev1.AttachmentKind) (bool, uint64, string) {
	if localPath == "" || !filepath.IsAbs(localPath) {
		return false, 0, continuationText(locale, "att_not_local")
	}
	cleanPath := filepath.Clean(localPath)

	info, err := os.Lstat(cleanPath)
	if err != nil {
		return false, 0, continuationText(locale, "att_missing")
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return false, 0, continuationText(locale, "att_symlink_rejected")
	}

	// 检查父目录是否存在符号链接逃逸（兼容 macOS /var -> /private/var 与 /tmp -> /private/tmp 系统前缀）。
	dir := filepath.Dir(cleanPath)
	if dirInfo, dErr := os.Lstat(dir); dErr != nil || dirInfo.Mode()&os.ModeSymlink != 0 {
		return false, 0, continuationText(locale, "att_symlink_dir_rejected")
	}
	evalPath, err := filepath.EvalSymlinks(cleanPath)
	if err != nil {
		return false, 0, continuationText(locale, "att_eval_failed")
	}
	if !pathsMatchAllowingDarwinPrivatePrefix(cleanPath, evalPath) {
		return false, 0, continuationText(locale, "att_symlink_escape")
	}

	maxLimit := uint64(maxInlineFileBytes)
	if kind == corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE {
		maxLimit = uint64(maxInlineImageBytes)
	}
	if info.Size() < 0 || uint64(info.Size()) > maxLimit {
		return false, uint64(max(info.Size(), 0)), continuationText(locale, "att_too_large")
	}

	f, err := os.Open(cleanPath)
	if err != nil {
		return false, 0, continuationText(locale, "att_unreadable")
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil || !os.SameFile(info, stat) {
		return false, 0, continuationText(locale, "att_changed")
	}

	return true, uint64(stat.Size()), ""
}

func pathsMatchAllowingDarwinPrivatePrefix(cleanPath, evalPath string) bool {
	if cleanPath == evalPath {
		return true
	}
	// macOS 上 /var 与 /tmp 是 /private/var 与 /private/tmp 的系统级符号链接。
	if strings.HasPrefix(cleanPath, "/var/") || strings.HasPrefix(cleanPath, "/tmp/") {
		return "/private"+cleanPath == evalPath
	}
	return false
}

func renderPurifiedTranscript(turns []PurifiedContinuationTurn) string {
	return renderPurifiedTranscriptWithLocale(i18n.LocaleZhCN, turns)
}

func renderPurifiedTranscriptWithLocale(locale string, turns []PurifiedContinuationTurn) string {
	if len(turns) == 0 {
		return ""
	}
	parts := make([]string, 0, len(turns))
	for _, turn := range turns {
		parts = append(parts, renderPurifiedTurnWithLocale(locale, turn))
	}
	return strings.Join(parts, "\n\n")
}

func renderPurifiedTurn(turn PurifiedContinuationTurn) string {
	return renderPurifiedTurnWithLocale(i18n.LocaleZhCN, turn)
}

func renderPurifiedTurnWithLocale(locale string, turn PurifiedContinuationTurn) string {
	var b strings.Builder
	b.WriteString(continuationTurnHeading(locale, turn.TurnNumber))
	for _, rec := range turn.Records {
		if rec == nil {
			continue
		}
		b.WriteString("\n[")
		label := strings.TrimSpace(rec.GetAuthorLabel())
		if label == "" {
			label = continuationText(locale, "author_message")
		}
		b.WriteString(label)
		b.WriteString("]\n")
		if txt := strings.TrimSpace(rec.GetPurifiedText()); txt != "" {
			b.WriteString(txt)
		}
		for _, ts := range rec.GetToolSummaries() {
			if strings.TrimSpace(ts) == "" {
				continue
			}
			if b.Len() > 0 && !strings.HasSuffix(b.String(), "\n") {
				b.WriteByte('\n')
			}
			b.WriteString("- ")
			b.WriteString(ts)
		}
		for _, omitted := range rec.GetOmittedAttachments() {
			if strings.TrimSpace(omitted) == "" {
				continue
			}
			if b.Len() > 0 && !strings.HasSuffix(b.String(), "\n") {
				b.WriteByte('\n')
			}
			b.WriteString("[")
			b.WriteString(omitted)
			b.WriteString("]")
		}
		if rec.GetInterrupted() && !containsInterruptedMarker(rec.GetPurifiedText()) {
			if !strings.HasSuffix(b.String(), "\n") {
				b.WriteByte('\n')
			}
			b.WriteString(continuationInterruptedMarker(locale))
		}
	}
	return strings.TrimSpace(b.String())
}

func computePurifiedContentSHA256(snap *PurifiedContinuationSnapshot) string {
	h := sha256.New()
	writeLenStr(h, snap.HistoryVersion)
	writeUint64(h, uint64(snap.IncludedTurnCount))
	writeLenStr(h, snap.CutoffTurnID)
	writeUint64(h, snap.CutoffSeq)
	writeLenStr(h, snap.FullTranscriptBody)

	sortedSelected := slices.Clone(snap.SelectedAttachments)
	slices.SortFunc(sortedSelected, func(a, b PurifiedSelectedAttachment) int {
		return strings.Compare(a.AttachmentKey, b.AttachmentKey)
	})
	writeUint64(h, uint64(len(sortedSelected)))
	for _, att := range sortedSelected {
		writeLenStr(h, att.AttachmentKey)
		writeLenStr(h, att.Name)
		writeLenStr(h, att.MimeType)
		writeUint64(h, uint64(att.Kind))
		writeUint64(h, att.SizeBytes)
	}
	return hex.EncodeToString(h.Sum(nil))
}
