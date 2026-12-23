package artifact

import (
	"math"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 统一评论跨版本重锚算法（design/0071 §2.5）
// ==============================

// ReanchorCommentAnchor 在产物发布新版本后，按 block_text_hash -> quote_text -> offset 优先级
// 重锚评论锚点。若所有策略均无法匹配，绝不丢弃评论，返回保留原信息且 missing=true 的锚点副本。
func ReanchorCommentAnchor(
	anchor *corev1.CommentAnchor,
	newVersion uint64,
	fileContents map[string][]byte,
) (*corev1.CommentAnchor, bool) {
	if anchor == nil {
		return nil, false
	}
	cloned, _ := proto.Clone(anchor).(*corev1.CommentAnchor)
	if cloned == nil {
		return nil, false
	}

	targetPath := strings.TrimSpace(cloned.GetPath())
	if targetPath == "" {
		// 文件/产物级整体批注（未绑定特定文件或段落），只需平滑推进版本即可。
		if cloned.Version != newVersion || cloned.Missing {
			cloned.Version = newVersion
			cloned.Missing = false
			return cloned, true
		}
		return cloned, false
	}

	rawBytes, exists := fileContents[targetPath]
	if !exists {
		// 目标文件已被移除：保留评论并置 missing=true。
		changed := !cloned.Missing || cloned.Version != newVersion
		cloned.Version = newVersion
		cloned.Missing = true
		return cloned, changed
	}

	content := string(rawBytes)
	isMarkdown := strings.EqualFold(targetPath, "document.md") || strings.HasSuffix(strings.ToLower(targetPath), ".md")

	if isMarkdown {
		return reanchorMarkdownAnchor(cloned, newVersion, content)
	}
	return reanchorTextOffsetAnchor(cloned, newVersion, content)
}

func reanchorMarkdownAnchor(anchor *corev1.CommentAnchor, newVersion uint64, content string) (*corev1.CommentAnchor, bool) {
	blocks := ParseMarkdownBlocks(content)
	if len(blocks) == 0 {
		changed := !anchor.Missing || anchor.Version != newVersion
		anchor.Version = newVersion
		anchor.Missing = true
		return anchor, changed
	}

	origIdx := anchor.BlockIndex
	origHash := strings.ToLower(strings.TrimSpace(anchor.BlockTextHash))
	origQuote := strings.TrimSpace(anchor.QuoteText)

	// 1. 优先按 block_text_hash 精确匹配（多处命中时取最邻近原 block_index 的块）。
	if origHash != "" {
		if matched, ok := findNearestBlock(blocks, origIdx, func(b MarkdownBlock) bool {
			return b.Hash == origHash
		}); ok {
			changed := anchor.Version != newVersion || anchor.BlockIndex != matched.Index || anchor.Missing
			anchor.Version = newVersion
			anchor.BlockIndex = matched.Index
			anchor.Offset = matched.StartOffset
			anchor.Missing = false
			return anchor, changed
		}
	}

	// 2. 次优按 quote_text 子串匹配（兼容原始空白与折叠空白匹配）。
	if origQuote != "" {
		normQuote := normalizeWhitespace(origQuote)
		if matched, ok := findNearestBlock(blocks, origIdx, func(b MarkdownBlock) bool {
			return strings.Contains(b.Text, origQuote) ||
				(normQuote != "" && strings.Contains(normalizeWhitespace(b.Text), normQuote))
		}); ok {
			changed := anchor.Version != newVersion || anchor.BlockIndex != matched.Index || anchor.BlockTextHash != matched.Hash || anchor.Missing
			anchor.Version = newVersion
			anchor.BlockIndex = matched.Index
			anchor.BlockTextHash = matched.Hash
			anchor.Offset = matched.StartOffset
			anchor.Missing = false
			return anchor, changed
		}
	}

	// 3. 仅当未提供任何文本指纹（无 hash 且无 quote）时回退至 offset / block_index 位置锚定。
	if origHash == "" && origQuote == "" {
		if int(origIdx) < len(blocks) {
			matched := blocks[origIdx]
			changed := anchor.Version != newVersion || anchor.Missing
			anchor.Version = newVersion
			anchor.Offset = matched.StartOffset
			anchor.Missing = false
			return anchor, changed
		}
		if int(anchor.Offset) < len(content) {
			changed := anchor.Version != newVersion || anchor.Missing
			anchor.Version = newVersion
			anchor.Missing = false
			return anchor, changed
		}
	}

	// 全部策略未命中：绝不丢弃评论，置 missing=true 降级展示于文档级列表。
	changed := !anchor.Missing || anchor.Version != newVersion
	anchor.Version = newVersion
	anchor.Missing = true
	return anchor, changed
}

func reanchorTextOffsetAnchor(anchor *corev1.CommentAnchor, newVersion uint64, content string) (*corev1.CommentAnchor, bool) {
	origHash := strings.ToLower(strings.TrimSpace(anchor.BlockTextHash))
	origQuote := strings.TrimSpace(anchor.QuoteText)
	origTag := strings.ToLower(strings.TrimSpace(anchor.ElementTag))

	// 1. 尝试按整块哈希或引用片段匹配文本偏移。
	if origHash != "" && ComputeBlockTextHash(content) == origHash {
		changed := anchor.Version != newVersion || anchor.Missing
		anchor.Version = newVersion
		anchor.Missing = false
		return anchor, changed
	}

	// 2. 按 quote_text 在新文件内容中重新定位最接近原 offset 的偏移位置。
	if origQuote != "" {
		if pos, ok := findNearestSubstringOffset(content, origQuote, int(anchor.Offset)); ok {
			newOff := uint32(pos)
			changed := anchor.Version != newVersion || anchor.Offset != newOff || anchor.Missing
			anchor.Version = newVersion
			anchor.Offset = newOff
			anchor.Missing = false
			return anchor, changed
		}
	}

	// 3. 按 offset 与可选 element_tag 回退校验。
	if int(anchor.Offset) < len(content) {
		if origTag == "" {
			if origQuote == "" && origHash == "" {
				changed := anchor.Version != newVersion || anchor.Missing
				anchor.Version = newVersion
				anchor.Missing = false
				return anchor, changed
			}
		} else {
			// 检查原偏移附近窗口内是否仍存在对应 HTML 标签起始。
			start := max(0, int(anchor.Offset)-64)
			end := min(len(content), int(anchor.Offset)+64+len(origTag)+2)
			window := strings.ToLower(content[start:end])
			needle := "<" + origTag
			if relIdx := strings.Index(window, needle); relIdx >= 0 {
				newOff := uint32(start + relIdx)
				changed := anchor.Version != newVersion || anchor.Offset != newOff || anchor.Missing
				anchor.Version = newVersion
				anchor.Offset = newOff
				anchor.Missing = false
				return anchor, changed
			}
		}
	}

	changed := !anchor.Missing || anchor.Version != newVersion
	anchor.Version = newVersion
	anchor.Missing = true
	return anchor, changed
}

func findNearestBlock(blocks []MarkdownBlock, targetIdx uint32, pred func(MarkdownBlock) bool) (MarkdownBlock, bool) {
	var (
		best    MarkdownBlock
		found   bool
		bestDis = math.MaxInt
	)
	for _, b := range blocks {
		if !pred(b) {
			continue
		}
		dis := int(b.Index) - int(targetIdx)
		if dis < 0 {
			dis = -dis
		}
		if !found || dis < bestDis {
			best = b
			bestDis = dis
			found = true
		}
	}
	return best, found
}

func findNearestSubstringOffset(haystack, needle string, targetOff int) (int, bool) {
	if needle == "" || len(haystack) < len(needle) {
		return 0, false
	}
	var (
		bestPos = -1
		bestDis = math.MaxInt
		search  = 0
	)
	for search <= len(haystack)-len(needle) {
		idx := strings.Index(haystack[search:], needle)
		if idx < 0 {
			break
		}
		absPos := search + idx
		dis := absPos - targetOff
		if dis < 0 {
			dis = -dis
		}
		if bestPos < 0 || dis < bestDis {
			bestPos = absPos
			bestDis = dis
		}
		search = absPos + 1
	}
	if bestPos < 0 {
		return 0, false
	}
	return bestPos, true
}
