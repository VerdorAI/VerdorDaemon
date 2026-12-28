package artifact

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 不可伪造真实内容 Diff 与 LRU 缓存（design/0071 §2.2）
// ==============================

const (
	defaultDiffCacheCapacity = 200 // 不可变版本对 Diff 结果的默认内存 LRU 缓存容量
	maxDiffExcerptRunes      = 240 // 块级差异摘录最大字符数
	maxLCSBlocks             = 512 // LCS DP 计算阈值，超大文档自动降级为顺序比对避免 O(N^2) 尖刺
)

// MarkdownBlock 表示从 document.md 切分出的单个顶级语义块。
type MarkdownBlock struct {
	Index        uint32 // 0-based 块序号
	SectionLabel string // 所属最近标题文本（无前置标题时为空）
	Kind         string // heading | code | list | blockquote | table | thematic_break | paragraph
	Text         string // 原始块文本
	Hash         string // 规范化空白后的 SHA-256 十六进制摘要（用于精确重锚与块对比）
	StartOffset  uint32 // 块在规范化换行文档中的字节起始偏移
}

// ComputeBlockTextHash 对文本块执行空白折叠后计算稳定 SHA-256 十六进制摘要，
// 同时用于 Markdown 块级 Diff 与评论线程跨版本重锚。
func ComputeBlockTextHash(text string) string {
	normalized := normalizeWhitespace(text)
	sum := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(sum[:])
}

// ParseMarkdownBlocks 将 Markdown 文档切分为确定性的顶级语义块列表。
func ParseMarkdownBlocks(content string) []MarkdownBlock {
	normalized := strings.ReplaceAll(content, "\r\n", "\n")
	lines := strings.Split(normalized, "\n")

	var (
		blocks         []MarkdownBlock
		currentSection string
		offset         uint32
		i              int
	)

	appendBlock := func(kind, text string, startOff uint32) {
		trimmed := strings.TrimSpace(text)
		if trimmed == "" {
			return
		}
		blocks = append(blocks, MarkdownBlock{
			Index:        uint32(len(blocks)),
			SectionLabel: currentSection,
			Kind:         kind,
			Text:         trimmed,
			Hash:         ComputeBlockTextHash(trimmed),
			StartOffset:  startOff,
		})
	}

	for i < len(lines) {
		line := lines[i]
		lineBytes := uint32(len(line) + 1)
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			offset += lineBytes
			i++
			continue
		}

		// 1. 围栏代码块（``` 或 ~~~）。
		if ch, n := detectFencePrefix(strings.TrimLeft(line, " \t")); n >= 3 {
			startOff := offset
			startIdx := i
			offset += lineBytes
			i++
			for i < len(lines) {
				cur := lines[i]
				offset += uint32(len(cur) + 1)
				curTrim := strings.TrimLeft(cur, " \t")
				i++
				if c2, n2 := detectFencePrefix(curTrim); c2 == ch && n2 >= n && strings.TrimSpace(curTrim[n2:]) == "" {
					break
				}
			}
			appendBlock("code", strings.Join(lines[startIdx:i], "\n"), startOff)
			continue
		}

		// 2. ATX 标题（# .. ######）。
		if headingText, ok := parseATXHeading(trimmed); ok {
			currentSection = headingText
			appendBlock("heading", line, offset)
			offset += lineBytes
			i++
			continue
		}

		// 3. 分割线（--- / *** / ___）。
		if isThematicBreak(trimmed) {
			appendBlock("thematic_break", line, offset)
			offset += lineBytes
			i++
			continue
		}

		// 4. 其余块（引用、列表、表格或普通段落）连续归并直到空行或新结构起点。
		startOff := offset
		startIdx := i
		kind := classifyLineBlockKind(trimmed)
		offset += lineBytes
		i++
		for i < len(lines) {
			next := lines[i]
			nextTrim := strings.TrimSpace(next)
			if nextTrim == "" {
				break
			}
			if _, n := detectFencePrefix(strings.TrimLeft(next, " \t")); n >= 3 {
				break
			}
			if _, ok := parseATXHeading(nextTrim); ok {
				break
			}
			if isThematicBreak(nextTrim) {
				break
			}
			nextKind := classifyLineBlockKind(nextTrim)
			if kind != nextKind && nextKind != "paragraph" {
				break
			}
			offset += uint32(len(next) + 1)
			i++
		}
		appendBlock(kind, strings.Join(lines[startIdx:i], "\n"), startOff)
	}

	return blocks
}

// ComputeDocumentDiff 基于两版 document.md 的真实内容执行顶级块级 Diff。
func ComputeDocumentDiff(fromContent, toContent string) []*corev1.ArtifactDiffEntry {
	if fromContent == toContent {
		return nil
	}
	fromBlocks := ParseMarkdownBlocks(fromContent)
	toBlocks := ParseMarkdownBlocks(toContent)

	if len(fromBlocks) == 0 && len(toBlocks) == 0 {
		return nil
	}

	// 计算公共锚点对 (fromIdx, toIdx)。
	anchors := computeBlockAnchors(fromBlocks, toBlocks)
	anchors = append(anchors, blockPair{from: len(fromBlocks), to: len(toBlocks)})

	var entries []*corev1.ArtifactDiffEntry
	prevFrom, prevTo := 0, 0
	for _, a := range anchors {
		delSlice := fromBlocks[prevFrom:a.from]
		addSlice := toBlocks[prevTo:a.to]

		paired := min(len(delSlice), len(addSlice))
		for k := 0; k < paired; k++ {
			fb := delSlice[k]
			tb := addSlice[k]
			label := tb.SectionLabel
			if label == "" {
				label = fb.SectionLabel
			}
			entries = append(entries, &corev1.ArtifactDiffEntry{
				Path:          "document.md",
				ChangeKind:    corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_MODIFIED,
				SectionLabel:  label,
				BlockIndex:    tb.Index,
				BeforeExcerpt: truncateDiffExcerpt(fb.Text),
				AfterExcerpt:  truncateDiffExcerpt(tb.Text),
			})
		}
		for k := paired; k < len(delSlice); k++ {
			fb := delSlice[k]
			entries = append(entries, &corev1.ArtifactDiffEntry{
				Path:          "document.md",
				ChangeKind:    corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_REMOVED,
				SectionLabel:  fb.SectionLabel,
				BlockIndex:    fb.Index,
				BeforeExcerpt: truncateDiffExcerpt(fb.Text),
			})
		}
		for k := paired; k < len(addSlice); k++ {
			tb := addSlice[k]
			entries = append(entries, &corev1.ArtifactDiffEntry{
				Path:         "document.md",
				ChangeKind:   corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_ADDED,
				SectionLabel: tb.SectionLabel,
				BlockIndex:   tb.Index,
				AfterExcerpt: truncateDiffExcerpt(tb.Text),
			})
		}

		prevFrom = a.from + 1
		prevTo = a.to + 1
	}

	// 若块级哈希未变化但原始空白/格式存在改动，确保反映真实内容变更。
	if len(entries) == 0 && fromContent != toContent {
		entries = append(entries, &corev1.ArtifactDiffEntry{
			Path:          "document.md",
			ChangeKind:    corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_MODIFIED,
			BeforeExcerpt: truncateDiffExcerpt(fromContent),
			AfterExcerpt:  truncateDiffExcerpt(toContent),
		})
	}
	return entries
}

// ComputeFileHashDiff 按路径与 SHA-256 计算两版本间的文件级增/删/改差异及排序去重后的变更路径。
func ComputeFileHashDiff(fromFiles, toFiles []contracts.ArtifactVersionFileRecord) ([]*corev1.ArtifactDiffEntry, []string) {
	fromMap := make(map[string]contracts.ArtifactVersionFileRecord, len(fromFiles))
	toMap := make(map[string]contracts.ArtifactVersionFileRecord, len(toFiles))
	pathSet := make(map[string]struct{}, len(fromFiles)+len(toFiles))

	for _, f := range fromFiles {
		fromMap[f.Path] = f
		pathSet[f.Path] = struct{}{}
	}
	for _, f := range toFiles {
		toMap[f.Path] = f
		pathSet[f.Path] = struct{}{}
	}

	paths := make([]string, 0, len(pathSet))
	for p := range pathSet {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	var (
		entries      []*corev1.ArtifactDiffEntry
		changedPaths []string
	)
	for _, p := range paths {
		ff, inFrom := fromMap[p]
		tf, inTo := toMap[p]
		switch {
		case !inFrom && inTo:
			changedPaths = append(changedPaths, p)
			entries = append(entries, &corev1.ArtifactDiffEntry{
				Path:       p,
				ChangeKind: corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_ADDED,
				ToSha256:   tf.BlobSHA256,
				ToBytes:    tf.SizeBytes,
			})
		case inFrom && !inTo:
			changedPaths = append(changedPaths, p)
			entries = append(entries, &corev1.ArtifactDiffEntry{
				Path:       p,
				ChangeKind: corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_REMOVED,
				FromSha256: ff.BlobSHA256,
				FromBytes:  ff.SizeBytes,
			})
		case ff.BlobSHA256 != tf.BlobSHA256:
			changedPaths = append(changedPaths, p)
			entries = append(entries, &corev1.ArtifactDiffEntry{
				Path:       p,
				ChangeKind: corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_MODIFIED,
				FromSha256: ff.BlobSHA256,
				ToSha256:   tf.BlobSHA256,
				FromBytes:  ff.SizeBytes,
				ToBytes:    tf.SizeBytes,
			})
		}
	}
	return entries, changedPaths
}

// ==============================
// 私有块对齐算法与 200 对 LRU 缓存
// ==============================

type blockPair struct {
	from int
	to   int
}

func computeBlockAnchors(fromBlocks, toBlocks []MarkdownBlock) []blockPair {
	n, m := len(fromBlocks), len(toBlocks)
	if n == 0 || m == 0 {
		return nil
	}
	if n > maxLCSBlocks || m > maxLCSBlocks {
		// 超大文档退化为线性贪心匹配，防止内存与时间复杂度飙升。
		var pairs []blockPair
		toIndex := make(map[string][]int, m)
		for j, b := range toBlocks {
			toIndex[b.Hash] = append(toIndex[b.Hash], j)
		}
		lastJ := -1
		for i, fb := range fromBlocks {
			for _, j := range toIndex[fb.Hash] {
				if j > lastJ {
					pairs = append(pairs, blockPair{from: i, to: j})
					lastJ = j
					break
				}
			}
		}
		return pairs
	}

	dp := make([][]int, n+1)
	for i := range dp {
		dp[i] = make([]int, m+1)
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if fromBlocks[i].Hash == toBlocks[j].Hash {
				dp[i][j] = dp[i+1][j+1] + 1
			} else if dp[i+1][j] >= dp[i][j+1] {
				dp[i][j] = dp[i+1][j]
			} else {
				dp[i][j] = dp[i][j+1]
			}
		}
	}

	var pairs []blockPair
	i, j := 0, 0
	for i < n && j < m {
		if fromBlocks[i].Hash == toBlocks[j].Hash {
			pairs = append(pairs, blockPair{from: i, to: j})
			i++
			j++
		} else if dp[i+1][j] >= dp[i][j+1] {
			i++
		} else {
			j++
		}
	}
	return pairs
}

func parseATXHeading(trimmed string) (string, bool) {
	level := 0
	for level < len(trimmed) && level < 6 && trimmed[level] == '#' {
		level++
	}
	if level == 0 || level >= len(trimmed) {
		return "", false
	}
	if trimmed[level] != ' ' && trimmed[level] != '\t' {
		return "", false
	}
	text := strings.TrimSpace(trimmed[level:])
	text = strings.TrimRight(text, "# \t")
	return strings.TrimSpace(text), true
}

func isThematicBreak(trimmed string) bool {
	if len(trimmed) < 3 {
		return false
	}
	var marker rune
	count := 0
	for _, r := range trimmed {
		if r == ' ' || r == '\t' {
			continue
		}
		if r != '-' && r != '*' && r != '_' {
			return false
		}
		if marker == 0 {
			marker = r
		} else if r != marker {
			return false
		}
		count++
	}
	return count >= 3
}

func classifyLineBlockKind(trimmed string) string {
	switch {
	case strings.HasPrefix(trimmed, ">"):
		return "blockquote"
	case strings.HasPrefix(trimmed, "|"):
		return "table"
	case strings.HasPrefix(trimmed, "- ") || strings.HasPrefix(trimmed, "* ") || strings.HasPrefix(trimmed, "+ "):
		return "list"
	case isOrderedListLine(trimmed):
		return "list"
	default:
		return "paragraph"
	}
}

func isOrderedListLine(trimmed string) bool {
	i := 0
	for i < len(trimmed) && trimmed[i] >= '0' && trimmed[i] <= '9' {
		i++
	}
	return i > 0 && i+1 < len(trimmed) && (trimmed[i] == '.' || trimmed[i] == ')') && trimmed[i+1] == ' '
}

func normalizeWhitespace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func truncateDiffExcerpt(s string) string {
	clean := strings.TrimSpace(strings.ReplaceAll(s, "\r\n", "\n"))
	if utf8.RuneCountInString(clean) <= maxDiffExcerptRunes {
		return clean
	}
	runes := []rune(clean)
	return string(runes[:maxDiffExcerptRunes-1]) + "…"
}

type diffCacheKey struct {
	artifactID  string
	fromVersion uint64
	toVersion   uint64
}

type diffCacheEntry struct {
	key diffCacheKey
	val *corev1.GetArtifactDiffResponse
}

type diffLRUCache struct {
	mu       sync.Mutex
	capacity int
	ll       *list.List
	items    map[diffCacheKey]*list.Element
}

func newDiffLRUCache(capacity int) *diffLRUCache {
	if capacity <= 0 {
		capacity = defaultDiffCacheCapacity
	}
	return &diffLRUCache{
		capacity: capacity,
		ll:       list.New(),
		items:    make(map[diffCacheKey]*list.Element, min(capacity, 32)),
	}
}

// Get 查询指定 (artifactID, fromVersion, toVersion) 的缓存 Diff 响应并返回深拷贝副本。
func (c *diffLRUCache) Get(key diffCacheKey) (*corev1.GetArtifactDiffResponse, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.items[key]
	if !ok {
		return nil, false
	}
	c.ll.MoveToFront(elem)
	cached := elem.Value.(*diffCacheEntry).val
	cloned, _ := proto.Clone(cached).(*corev1.GetArtifactDiffResponse)
	return cloned, true
}

// Put 将 Diff 响应深拷贝写入 LRU 缓存，超出容量上限时淘汰最久未使用的队尾条目。
func (c *diffLRUCache) Put(key diffCacheKey, val *corev1.GetArtifactDiffResponse) {
	if val == nil {
		return
	}
	cloned, _ := proto.Clone(val).(*corev1.GetArtifactDiffResponse)
	if cloned == nil {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.items[key]; ok {
		elem.Value.(*diffCacheEntry).val = cloned
		c.ll.MoveToFront(elem)
		return
	}
	elem := c.ll.PushFront(&diffCacheEntry{key: key, val: cloned})
	c.items[key] = elem
	for c.ll.Len() > c.capacity {
		oldest := c.ll.Back()
		if oldest == nil {
			break
		}
		c.ll.Remove(oldest)
		delete(c.items, oldest.Value.(*diffCacheEntry).key)
	}
}

// InvalidateArtifact 清除指定 artifactID 关联的全部历史版本对比缓存项。
func (c *diffLRUCache) InvalidateArtifact(artifactID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for key, elem := range c.items {
		if key.artifactID == artifactID {
			c.ll.Remove(elem)
			delete(c.items, key)
		}
	}
}

// Len 返回当前缓存中的 Diff 条目总数。
func (c *diffLRUCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}
