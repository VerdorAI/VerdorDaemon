package platformai

import "strings"

// ==============================
// 内部 JSON 容错提取辅助
// ==============================

// extractJSONObject 从轻量模型响应文本中剥离 UTF-8 BOM、空白与可选 Markdown 代码围栏，
// 提取顶层 JSON 对象文本；若不含有效对象或外部存在多余非空白尾随对象则返回 false。
func extractJSONObject(raw string) (string, bool) {
	s := strings.TrimPrefix(raw, "\uFEFF")
	s = strings.TrimSpace(s)
	if s == "" {
		return "", false
	}

	// 优先剥离完整的 Markdown 围栏代码块（例如 ```json\n{...}\n```）。
	if strings.HasPrefix(s, "```") {
		if nl := strings.IndexByte(s, '\n'); nl >= 0 {
			inner := strings.TrimSpace(s[nl+1:])
			if closeIdx := strings.LastIndex(inner, "```"); closeIdx >= 0 {
				after := strings.TrimSpace(inner[closeIdx+3:])
				if after == "" {
					s = strings.TrimSpace(inner[:closeIdx])
				}
			}
		}
	}

	// 若文本已以 '{' 开头，直接交由严格解码器校验（保留对尾随垃圾对象的拦截）。
	if strings.HasPrefix(s, "{") {
		return s, true
	}

	// 若模型在 JSON 前附加了简短说明，尝试提取首个被围栏或花括号包裹的对象。
	if fenceStart := strings.Index(s, "```"); fenceStart >= 0 {
		rest := s[fenceStart+3:]
		if nl := strings.IndexByte(rest, '\n'); nl >= 0 {
			rest = rest[nl+1:]
			if fenceEnd := strings.Index(rest, "```"); fenceEnd >= 0 {
				candidate := strings.TrimSpace(rest[:fenceEnd])
				if strings.HasPrefix(candidate, "{") && strings.HasSuffix(candidate, "}") {
					return candidate, true
				}
			}
		}
	}

	start := strings.IndexByte(s, '{')
	end := strings.LastIndexByte(s, '}')
	if start >= 0 && end > start {
		return strings.TrimSpace(s[start : end+1]), true
	}
	return "", false
}
