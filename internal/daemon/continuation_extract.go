package daemon

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 跨渠道对话接续一致性历史提取与多跳去嵌套（design/0050 §2.4.1–§2.4.2）
// ==============================

const (
	defaultContinuationExtractPageSize = 100
	defaultContinuationEventPageSize   = 500

	continuationContextOpenTag  = "<verdor_continuation_context"
	continuationContextCloseTag = "</verdor_continuation_context>"
	continuationMarkerTagPrefix = "[verdor_continuation_marker]"
	contextDeltaPrefixStart     = "【本轮上下文变更：用户"
	contextDeltaPrefixEnd       = "】\n\n"
)

// extractedContinuationHistory 表示从持久化存储一致性提取的当前有效分支原始轮次快照。
type extractedContinuationHistory struct {
	SessionID            string
	SourceSegmentID      uint64
	CutoffSeq            uint64
	CutoffTurnID         string
	HistoryVersion       string
	FirstSourceMessageID string
	LastSourceMessageID  string
	Turns                []extractedContinuationTurn
	StrippedSystemCount  uint32
	RolledBackCount      uint32
}

// extractedContinuationTurn 表示按有效主线消息顺序组织的一轮对话及其结算状态。
type extractedContinuationTurn struct {
	TurnNumber  uint32
	TurnID      string
	Interrupted bool
	Messages    []*contracts.StoredMessage
}

// extractContinuationHistory 从持久化存储流式提取指定会话当前有效分支的全部主线消息，
// 按 (seq, created_unix_ms, message_id) 确定性定序去重、排除系统注入与旧接续包装、
// 识别已中断/失败轮次，并计算确定性 history_version（SHA-256）。
func extractContinuationHistory(
	ctx context.Context,
	store contracts.Store,
	session *contracts.SessionRecord,
) (*extractedContinuationHistory, error) {
	return extractContinuationHistoryWithPageSize(ctx, store, session, defaultContinuationExtractPageSize)
}

func extractContinuationHistoryWithPageSize(
	ctx context.Context,
	store contracts.Store,
	session *contracts.SessionRecord,
	pageSize int,
) (*extractedContinuationHistory, error) {
	if store == nil || session == nil || strings.TrimSpace(session.SessionID) == "" {
		return nil, fmt.Errorf("%w: store and valid session are required", contracts.ErrInvalidArgument)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if pageSize <= 0 {
		pageSize = defaultContinuationExtractPageSize
	}

	cutoffSeq := session.LatestSeq
	rawMessages, err := loadActiveMessagesOrdered(ctx, store, session.SessionID, cutoffSeq, pageSize)
	if err != nil {
		return nil, err
	}

	maxObservedSeq := cutoffSeq
	for _, msg := range rawMessages {
		if msg != nil && msg.Seq > maxObservedSeq {
			maxObservedSeq = msg.Seq
		}
	}
	if cutoffSeq == 0 {
		cutoffSeq = maxObservedSeq
	}

	turnStatuses, err := loadTurnStatusesUpToSeq(ctx, store, session.SessionID, cutoffSeq)
	if err != nil {
		return nil, err
	}

	rolledBackCount := session.RedoCount
	if counter, ok := store.(interface {
		CountSupersededMessages(ctx context.Context, sessionID string) (uint32, error)
	}); ok {
		if c, cErr := counter.CountSupersededMessages(ctx, session.SessionID); cErr == nil {
			rolledBackCount = c
		}
	}

	sourceSegmentID := session.ActiveSegmentID
	if sourceSegmentID == 0 {
		sourceSegmentID = 1
	}

	res := &extractedContinuationHistory{
		SessionID:       session.SessionID,
		SourceSegmentID: sourceSegmentID,
		CutoffSeq:       cutoffSeq,
		RolledBackCount: rolledBackCount,
	}

	var (
		turnIndexByID = make(map[string]int)
		keptMessages  = make([]*contracts.StoredMessage, 0, len(rawMessages))
	)

	for _, msg := range rawMessages {
		if msg == nil {
			continue
		}
		if msg.Role == corev1.MessageRole_MESSAGE_ROLE_SYSTEM || msg.Role == corev1.MessageRole_MESSAGE_ROLE_UNSPECIFIED {
			res.StrippedSystemCount++
			continue
		}

		cleanedMsg, strippedCount, skipEntireMsg := stripLegacyContinuationWrappers(msg)
		res.StrippedSystemCount += strippedCount
		if skipEntireMsg || cleanedMsg == nil {
			continue
		}

		keptMessages = append(keptMessages, cleanedMsg)

		turnKey := strings.TrimSpace(cleanedMsg.TurnID)
		var turnIdx int
		if turnKey != "" {
			if existing, ok := turnIndexByID[turnKey]; ok {
				turnIdx = existing
			} else {
				turnIdx = len(res.Turns)
				turnIndexByID[turnKey] = turnIdx
				res.Turns = append(res.Turns, extractedContinuationTurn{
					TurnNumber: uint32(turnIdx + 1),
					TurnID:     turnKey,
				})
			}
		} else {
			if cleanedMsg.Role == corev1.MessageRole_MESSAGE_ROLE_USER || len(res.Turns) == 0 {
				turnIdx = len(res.Turns)
				res.Turns = append(res.Turns, extractedContinuationTurn{
					TurnNumber: uint32(turnIdx + 1),
					TurnID:     "",
				})
			} else {
				turnIdx = len(res.Turns) - 1
			}
		}
		res.Turns[turnIdx].Messages = append(res.Turns[turnIdx].Messages, cleanedMsg)
	}

	// 标注已中断或失败轮次。
	for i := range res.Turns {
		tid := res.Turns[i].TurnID
		if st, ok := turnStatuses[tid]; ok && isInterruptedTurnStatus(st) {
			res.Turns[i].Interrupted = true
		}
	}
	if len(res.Turns) > 0 {
		lastIdx := len(res.Turns) - 1
		lastTurn := &res.Turns[lastIdx]
		if _, hasExplicit := turnStatuses[lastTurn.TurnID]; !hasExplicit && isInterruptedTurnStatus(session.TurnStatus) {
			lastTurn.Interrupted = true
		}
		res.CutoffTurnID = lastTurn.TurnID
	}

	if len(keptMessages) > 0 {
		res.FirstSourceMessageID = keptMessages[0].MessageID
		res.LastSourceMessageID = keptMessages[len(keptMessages)-1].MessageID
	}

	res.HistoryVersion = computeContinuationHistoryVersion(
		res.SessionID,
		res.SourceSegmentID,
		res.CutoffSeq,
		res.Turns,
	)
	return res, nil
}

// ==============================
// 私有流式分页加载、去嵌套与版本哈希辅助
// ==============================

func loadActiveMessagesOrdered(
	ctx context.Context,
	store contracts.Store,
	sessionID string,
	cutoffSeq uint64,
	pageSize int,
) ([]*contracts.StoredMessage, error) {
	seen := make(map[string]struct{})
	out := make([]*contracts.StoredMessage, 0, pageSize)

	if cs, ok := store.(contracts.ContinuationStore); ok {
		var cursor *contracts.ActiveMessageCursor
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			batch, nextCursor, hasMore, err := cs.StreamActiveMessagesForContinuation(ctx, sessionID, cutoffSeq, cursor, pageSize)
			if err != nil {
				return nil, err
			}
			added := 0
			for _, msg := range batch {
				if msg == nil {
					continue
				}
				if cutoffSeq > 0 && msg.Seq > cutoffSeq {
					continue
				}
				if msg.MessageID != "" {
					if _, dup := seen[msg.MessageID]; dup {
						continue
					}
					seen[msg.MessageID] = struct{}{}
				}
				out = append(out, msg)
				added++
			}
			if !hasMore || len(batch) == 0 || nextCursor == nil {
				break
			}
			if cursor != nil && *cursor == *nextCursor {
				break
			}
			if added == 0 && len(batch) > 0 && nextCursor == nil {
				break
			}
			cp := *nextCursor
			cursor = &cp
		}
		sortStoredMessagesCanonical(out)
		return out, nil
	}

	all, err := store.ListAllActiveMessages(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	for _, msg := range all {
		if msg == nil {
			continue
		}
		if cutoffSeq > 0 && msg.Seq > cutoffSeq {
			continue
		}
		if msg.MessageID != "" {
			if _, dup := seen[msg.MessageID]; dup {
				continue
			}
			seen[msg.MessageID] = struct{}{}
		}
		out = append(out, msg)
	}
	sortStoredMessagesCanonical(out)
	return out, nil
}

func sortStoredMessagesCanonical(msgs []*contracts.StoredMessage) {
	slices.SortStableFunc(msgs, func(a, b *contracts.StoredMessage) int {
		if c := cmp.Compare(a.Seq, b.Seq); c != 0 {
			return c
		}
		if c := cmp.Compare(a.CreatedUnixMs, b.CreatedUnixMs); c != 0 {
			return c
		}
		return cmp.Compare(a.MessageID, b.MessageID)
	})
}

func loadTurnStatusesUpToSeq(
	ctx context.Context,
	store contracts.Store,
	sessionID string,
	cutoffSeq uint64,
) (map[string]corev1.TurnStatus, error) {
	statuses := make(map[string]corev1.TurnStatus)
	var afterSeq uint64
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		events, err := store.ListEventsAfter(ctx, sessionID, afterSeq, defaultContinuationEventPageSize)
		if err != nil {
			return nil, err
		}
		if len(events) == 0 {
			break
		}
		advanced := false
		for _, ev := range events {
			if ev == nil {
				continue
			}
			if ev.Seq > afterSeq {
				afterSeq = ev.Seq
				advanced = true
			}
			if cutoffSeq > 0 && ev.Seq > cutoffSeq {
				return statuses, nil
			}
			if ev.Frame != nil {
				if ts := ev.Frame.GetTurnSettled(); ts != nil {
					tid := strings.TrimSpace(ev.TurnID)
					if tid == "" {
						tid = strings.TrimSpace(ev.Frame.GetTurnId())
					}
					if tid != "" {
						statuses[tid] = ts.GetStatus()
					}
				}
			}
		}
		if len(events) < defaultContinuationEventPageSize || !advanced {
			break
		}
	}
	return statuses, nil
}

func isInterruptedTurnStatus(st corev1.TurnStatus) bool {
	return st == corev1.TurnStatus_TURN_STATUS_ABORTED || st == corev1.TurnStatus_TURN_STATUS_FAILED
}

// stripLegacyContinuationWrappers 去除旧接续包装、切换标记与内部上下文增量前缀，绝不原地修改入参指针。
func stripLegacyContinuationWrappers(msg *contracts.StoredMessage) (*contracts.StoredMessage, uint32, bool) {
	if msg == nil {
		return nil, 0, true
	}
	var stripped uint32
	changed := false
	newBlocks := make([]*corev1.ContentBlock, 0, len(msg.Blocks))
	hadTextBlock := false
	keptNonTextBlock := false

	for _, blk := range msg.Blocks {
		if blk == nil {
			continue
		}
		tb := blk.GetText()
		if tb == nil {
			keptNonTextBlock = true
			newBlocks = append(newBlocks, blk)
			continue
		}
		hadTextBlock = true
		orig := tb.GetText()
		cleaned, cnt := stripContinuationWrapperAndDelta(orig)
		if cnt > 0 {
			stripped += cnt
			changed = true
		}
		if strings.TrimSpace(cleaned) == "" {
			if cnt > 0 {
				continue
			}
			newBlocks = append(newBlocks, blk)
			continue
		}
		if changed && cleaned != orig {
			newBlocks = append(newBlocks, &corev1.ContentBlock{
				Block: &corev1.ContentBlock_Text{
					Text: &corev1.TextContentBlock{Text: cleaned},
				},
			})
		} else {
			newBlocks = append(newBlocks, blk)
		}
	}

	if stripped > 0 && hadTextBlock && len(newBlocks) == 0 && !keptNonTextBlock {
		return nil, stripped, true
	}
	if !changed {
		return msg, stripped, false
	}
	cp := *msg
	cp.Blocks = newBlocks
	return &cp, stripped, false
}

// stripContinuationWrapperAndDelta 剥离嵌套的 <verdor_continuation_context> 区块、旧接续标记与内部上下文变更前缀。
func stripContinuationWrapperAndDelta(text string) (string, uint32) {
	var count uint32
	out := text

	// 1. 剥离纯标记行或旧标记前缀。
	trimmed := strings.TrimSpace(out)
	if strings.HasPrefix(trimmed, continuationMarkerTagPrefix) {
		return "", 1
	}

	// 2. 循环剥离任意嵌套的 <verdor_continuation_context ...>...</verdor_continuation_context> 区块。
	for {
		start := strings.Index(out, continuationContextOpenTag)
		if start < 0 {
			break
		}
		end := strings.Index(out[start:], continuationContextCloseTag)
		if end < 0 {
			// 未闭合的残余接续包装同样全部剥离，防止旧包装泄露。
			out = strings.TrimSpace(out[:start])
			count++
			break
		}
		after := start + end + len(continuationContextCloseTag)
		prefix := strings.TrimSpace(out[:start])
		suffix := strings.TrimSpace(out[after:])
		// 若紧随其后是平台拼装首轮时的固定导语，一并剥离以还原用户原话。
		suffix = trimContinuationUserLeadIn(suffix)
		switch {
		case prefix != "" && suffix != "":
			out = prefix + "\n\n" + suffix
		case suffix != "":
			out = suffix
		default:
			out = prefix
		}
		count++
	}

	// 3. 剥离 CommitTurnTx 注入的上下文变更前缀（【本轮上下文变更：用户...】\n\n）。
	if strings.HasPrefix(out, contextDeltaPrefixStart) {
		if _, rest, ok := strings.Cut(out, contextDeltaPrefixEnd); ok {
			out = rest
			count++
		}
	}

	return out, count
}

func trimContinuationUserLeadIn(s string) string {
	for _, lead := range []string{
		continuationLeadInTranscriptZh,
		continuationLeadInSummaryZh,
		continuationLeadInTranscriptEn,
		continuationLeadInSummaryEn,
	} {
		if strings.HasPrefix(s, lead) {
			return strings.TrimSpace(strings.TrimPrefix(s, lead))
		}
	}
	return s
}

func computeContinuationHistoryVersion(
	sessionID string,
	sourceSegmentID uint64,
	cutoffSeq uint64,
	turns []extractedContinuationTurn,
) string {
	h := sha256.New()
	writeLenStr(h, sessionID)
	writeUint64(h, sourceSegmentID)
	writeUint64(h, cutoffSeq)

	det := proto.MarshalOptions{Deterministic: true}
	for _, turn := range turns {
		writeUint64(h, uint64(turn.TurnNumber))
		writeLenStr(h, turn.TurnID)
		if turn.Interrupted {
			_, _ = h.Write([]byte{1})
		} else {
			_, _ = h.Write([]byte{0})
		}
		for _, msg := range turn.Messages {
			if msg == nil {
				continue
			}
			writeLenStr(h, msg.MessageID)
			writeLenStr(h, msg.TurnID)
			writeUint64(h, msg.Seq)
			writeUint64(h, uint64(msg.CreatedUnixMs))
			writeUint64(h, uint64(msg.Role))
			writeUint64(h, uint64(len(msg.Blocks)))
			for _, blk := range msg.Blocks {
				if blk == nil {
					writeUint64(h, 0)
					continue
				}
				raw, err := det.Marshal(blk)
				if err != nil {
					writeLenStr(h, blk.String())
					continue
				}
				writeUint64(h, uint64(len(raw)))
				_, _ = h.Write(raw)
			}
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func writeLenStr(h interface{ Write([]byte) (int, error) }, s string) {
	writeUint64(h, uint64(len(s)))
	_, _ = h.Write([]byte(s))
}

func writeUint64(h interface{ Write([]byte) (int, error) }, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	_, _ = h.Write(buf[:])
}
