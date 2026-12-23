package daemon

import (
	"container/list"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 有界短期接续预览缓存与摘要幂等缓存（design/0050 §2.4.2）
// ==============================

const (
	defaultContinuationPreviewTTL      = 10 * time.Minute
	defaultContinuationPreviewMaxItems = 64
	defaultContinuationPreviewMaxBytes = 32 * 1024 * 1024 // 32 MiB 总字节预算上限
	defaultContinuationPreviewPageSize = 20
	maxContinuationPreviewPageSize     = 100
)

// continuationPreviewEntry 绑定单次 PrepareContinuation 产出的净化快照与全部防漂移指纹。
type continuationPreviewEntry struct {
	PreviewID                   string
	ClientID                    string
	SessionID                   string
	Locale                      string
	SourceSegmentID             uint64
	HistoryVersion              string
	PurifiedSHA256              string
	TargetRecipientFingerprint  string
	SummaryRecipientFingerprint string
	ProjectRevision             string
	Target                      *contracts.ResolvedContinuationTarget
	SummaryRecipient            *platformai.ContextSummaryRecipient
	Budget                      *corev1.ContinuationBudget
	Reason                      corev1.ContinuationReason
	DraftVersion                uint64
	DraftCharCount              uint64
	NewAttachmentsBytes         uint64
	Snapshot                    *PurifiedContinuationSnapshot
	CreatedAt                   time.Time
	ExpiresAt                   time.Time
	EstimatedBytes              int64
}

// continuationSummaryCacheEntry 保存按 summary_request_id 幂等复用的平台摘要生成结果。
type continuationSummaryCacheEntry struct {
	SummaryRequestID       string
	PreviewID              string
	FinalSummaryText       string
	EstimatedSummaryTokens uint64
	FitsTargetBudget       bool
	TotalChunks            uint32
	InputTokens            uint64
	OutputTokens           uint64
	ProviderID             string
	ModelID                string
	CreatedAt              time.Time
}

// continuationPreviewCache 是线程安全的有界短期预览缓存，支持 TTL、条目上限、总字节预算 LRU 驱逐
// 与内置按 summary_request_id 索引的摘要幂等缓存。
type continuationPreviewCache struct {
	mu           sync.Mutex
	ttl          time.Duration
	maxItems     int
	maxBytes     int64
	nowFn        func() time.Time
	lru          *list.List
	byID         map[string]*list.Element
	totalBytes   int64
	summaryCache map[string]*continuationSummaryCacheEntry // key = previewID + "\x00" + summaryRequestID
}

func newContinuationPreviewCache() *continuationPreviewCache {
	return newContinuationPreviewCacheWithLimits(
		defaultContinuationPreviewTTL,
		defaultContinuationPreviewMaxItems,
		defaultContinuationPreviewMaxBytes,
		time.Now,
	)
}

func newContinuationPreviewCacheWithLimits(
	ttl time.Duration,
	maxItems int,
	maxBytes int64,
	nowFn func() time.Time,
) *continuationPreviewCache {
	if ttl <= 0 {
		ttl = defaultContinuationPreviewTTL
	}
	if maxItems <= 0 {
		maxItems = defaultContinuationPreviewMaxItems
	}
	if maxBytes <= 0 {
		maxBytes = defaultContinuationPreviewMaxBytes
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &continuationPreviewCache{
		ttl:          ttl,
		maxItems:     maxItems,
		maxBytes:     maxBytes,
		nowFn:        nowFn,
		lru:          list.New(),
		byID:         make(map[string]*list.Element),
		summaryCache: make(map[string]*continuationSummaryCacheEntry),
	}
}

// Put 写入或覆盖一条接续预览记录，按 TTL、条目数上限与总字节预算执行 LRU/超时驱逐。
func (c *continuationPreviewCache) Put(entry *continuationPreviewEntry) error {
	if c == nil || entry == nil || strings.TrimSpace(entry.PreviewID) == "" || strings.TrimSpace(entry.SessionID) == "" {
		return fmt.Errorf("%w: preview_id and session_id are required", contracts.ErrInvalidArgument)
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn()
	c.evictExpiredLocked(now)

	cp := *entry
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = now
	}
	if cp.ExpiresAt.IsZero() {
		cp.ExpiresAt = cp.CreatedAt.Add(c.ttl)
	}
	if cp.EstimatedBytes <= 0 {
		cp.EstimatedBytes = estimatePreviewEntryBytes(&cp)
	}
	if cp.EstimatedBytes > c.maxBytes {
		return fmt.Errorf("%w: preview payload exceeds cache byte budget", contracts.ErrPreconditionFailed)
	}

	if oldElem, exists := c.byID[cp.PreviewID]; exists {
		c.removeElementLocked(oldElem)
	}

	elem := c.lru.PushFront(&cp)
	c.byID[cp.PreviewID] = elem
	c.totalBytes += cp.EstimatedBytes

	for len(c.byID) > c.maxItems || c.totalBytes > c.maxBytes {
		oldest := c.lru.Back()
		if oldest == nil {
			break
		}
		c.removeElementLocked(oldest)
	}
	return nil
}

// Get 按 (previewID, sessionID, clientID) 强绑定校验并读取未过期的预览记录。
func (c *continuationPreviewCache) Get(previewID, sessionID, clientID string) (*continuationPreviewEntry, bool) {
	if c == nil || strings.TrimSpace(previewID) == "" {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn()
	elem, ok := c.byID[previewID]
	if !ok {
		return nil, false
	}
	entry := elem.Value.(*continuationPreviewEntry)
	if !now.Before(entry.ExpiresAt) {
		c.removeElementLocked(elem)
		return nil, false
	}
	if sessionID != "" && entry.SessionID != sessionID {
		return nil, false
	}
	if entry.ClientID != "" && clientID != entry.ClientID {
		return nil, false
	}
	if clientID != "" && entry.ClientID != "" && entry.ClientID != clientID {
		return nil, false
	}
	c.lru.MoveToFront(elem)
	cp := *entry
	return &cp, true
}

// Delete 删除指定 previewID 及其关联的摘要幂等缓存条目。
func (c *continuationPreviewCache) Delete(previewID string) {
	if c == nil || strings.TrimSpace(previewID) == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.byID[previewID]; ok {
		c.removeElementLocked(elem)
	}
}

// DeleteBySession 清除指定会话的全部短期预览记录与关联摘要缓存（会话变更/回退/换段时调用）。
func (c *continuationPreviewCache) DeleteBySession(sessionID string) {
	if c == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var toRemove []*list.Element
	for elem := c.lru.Front(); elem != nil; elem = elem.Next() {
		if elem.Value.(*continuationPreviewEntry).SessionID == sessionID {
			toRemove = append(toRemove, elem)
		}
	}
	for _, elem := range toRemove {
		c.removeElementLocked(elem)
	}
}

// Paginate 按游标分页读取指定 previewID 的净化记录（供 ReadContinuationPreview 使用）。
func (c *continuationPreviewCache) Paginate(
	previewID, cursor string,
	pageSize uint32,
) (*corev1.ReadContinuationPreviewResponse, error) {
	return c.PaginateForClient(previewID, "", "", cursor, pageSize)
}

// PaginateForClient 带调用方 (sessionID, clientID) 绑定的分页读取方法。
func (c *continuationPreviewCache) PaginateForClient(
	previewID, sessionID, clientID, cursor string,
	pageSize uint32,
) (*corev1.ReadContinuationPreviewResponse, error) {
	if c == nil || strings.TrimSpace(previewID) == "" {
		return nil, fmt.Errorf("%w: preview_id is required", contracts.ErrInvalidArgument)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn()
	elem, ok := c.byID[previewID]
	if !ok {
		return nil, fmt.Errorf("%w: continuation preview not found or expired", contracts.ErrNotFound)
	}
	entry := elem.Value.(*continuationPreviewEntry)
	if !now.Before(entry.ExpiresAt) {
		c.removeElementLocked(elem)
		return nil, fmt.Errorf("%w: continuation preview expired", contracts.ErrNotFound)
	}
	if sessionID != "" && entry.SessionID != sessionID {
		return nil, fmt.Errorf("%w: continuation preview session mismatch", contracts.ErrNotFound)
	}
	if entry.ClientID != "" && clientID != "" && entry.ClientID != clientID {
		return nil, fmt.Errorf("%w: continuation preview client mismatch", contracts.ErrNotFound)
	}
	c.lru.MoveToFront(elem)

	offset := 0
	if trimmed := strings.TrimSpace(cursor); trimmed != "" {
		parsed, err := strconv.Atoi(trimmed)
		if err != nil || parsed < 0 {
			return nil, fmt.Errorf("%w: invalid preview cursor", contracts.ErrInvalidArgument)
		}
		offset = parsed
	}

	limit := int(pageSize)
	if limit <= 0 {
		limit = defaultContinuationPreviewPageSize
	}
	if limit > maxContinuationPreviewPageSize {
		limit = maxContinuationPreviewPageSize
	}

	var allRecords []*corev1.ContinuationPreviewRecord
	var exclusions *corev1.ContinuationExclusionSummary
	if entry.Snapshot != nil {
		allRecords = entry.Snapshot.Records
		if entry.Snapshot.Exclusions != nil {
			exclusions = proto.Clone(entry.Snapshot.Exclusions).(*corev1.ContinuationExclusionSummary)
		}
	}

	if offset >= len(allRecords) {
		return &corev1.ReadContinuationPreviewResponse{
			Records:    nil,
			NextCursor: "",
			HasMore:    false,
			Exclusions: exclusions,
		}, nil
	}

	end := min(offset+limit, len(allRecords))
	records := make([]*corev1.ContinuationPreviewRecord, 0, end-offset)
	for _, rec := range allRecords[offset:end] {
		if rec == nil {
			continue
		}
		records = append(records, proto.Clone(rec).(*corev1.ContinuationPreviewRecord))
	}

	hasMore := end < len(allRecords)
	nextCursor := ""
	if hasMore {
		nextCursor = strconv.Itoa(end)
	}
	return &corev1.ReadContinuationPreviewResponse{
		Records:    records,
		NextCursor: nextCursor,
		HasMore:    hasMore,
		Exclusions: exclusions,
	}, nil
}

// GetSummary 按 (previewID, summaryRequestID) 查询幂等缓存的摘要结果。
func (c *continuationPreviewCache) GetSummary(previewID, summaryRequestID string) (*continuationSummaryCacheEntry, bool) {
	if c == nil || strings.TrimSpace(previewID) == "" || strings.TrimSpace(summaryRequestID) == "" {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn()
	elem, ok := c.byID[previewID]
	if !ok {
		return nil, false
	}
	entry := elem.Value.(*continuationPreviewEntry)
	if !now.Before(entry.ExpiresAt) {
		c.removeElementLocked(elem)
		return nil, false
	}
	cached, ok := c.summaryCache[summaryCacheKey(previewID, summaryRequestID)]
	if !ok || cached == nil {
		return nil, false
	}
	cp := *cached
	return &cp, true
}

// PutSummary 写入指定 previewID 与 summaryRequestID 的摘要结果（若预览已失效则忽略）。
func (c *continuationPreviewCache) PutSummary(previewID string, res *continuationSummaryCacheEntry) {
	if c == nil || res == nil || strings.TrimSpace(previewID) == "" || strings.TrimSpace(res.SummaryRequestID) == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn()
	elem, ok := c.byID[previewID]
	if !ok {
		return
	}
	entry := elem.Value.(*continuationPreviewEntry)
	if !now.Before(entry.ExpiresAt) {
		c.removeElementLocked(elem)
		return
	}
	cp := *res
	cp.PreviewID = previewID
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = now
	}
	c.summaryCache[summaryCacheKey(previewID, cp.SummaryRequestID)] = &cp
}

// ==============================
// 私有驱逐与字节估算辅助
// ==============================

func (c *continuationPreviewCache) evictExpiredLocked(now time.Time) {
	var expired []*list.Element
	for elem := c.lru.Back(); elem != nil; elem = elem.Prev() {
		entry := elem.Value.(*continuationPreviewEntry)
		if !now.Before(entry.ExpiresAt) {
			expired = append(expired, elem)
		}
	}
	for _, elem := range expired {
		c.removeElementLocked(elem)
	}
}

func (c *continuationPreviewCache) removeElementLocked(elem *list.Element) {
	entry := elem.Value.(*continuationPreviewEntry)
	c.lru.Remove(elem)
	delete(c.byID, entry.PreviewID)
	c.totalBytes -= entry.EstimatedBytes
	if c.totalBytes < 0 {
		c.totalBytes = 0
	}
	prefix := entry.PreviewID + "\x00"
	for k := range c.summaryCache {
		if strings.HasPrefix(k, prefix) {
			delete(c.summaryCache, k)
		}
	}
}

func summaryCacheKey(previewID, summaryRequestID string) string {
	return previewID + "\x00" + summaryRequestID
}

func estimatePreviewEntryBytes(entry *continuationPreviewEntry) int64 {
	var total int64 = 512 // 基础元数据结构开销
	if entry == nil || entry.Snapshot == nil {
		return total
	}
	snap := entry.Snapshot
	total += int64(len(snap.FullTranscriptBody))
	for _, rec := range snap.Records {
		if rec == nil {
			continue
		}
		total += int64(len(rec.MessageId) + len(rec.AuthorLabel) + len(rec.PurifiedText) + 64)
		for _, ts := range rec.ToolSummaries {
			total += int64(len(ts))
		}
		for _, om := range rec.OmittedAttachments {
			total += int64(len(om))
		}
	}
	for _, att := range snap.HistoryAttachments {
		if att == nil {
			continue
		}
		total += int64(len(att.AttachmentKey) + len(att.Name) + len(att.MimeType) + len(att.UnavailableReason) + 64)
	}
	return total
}
