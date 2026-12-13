package mcpbridge

import (
	"bufio"
	"bytes"
	"iter"
)

// SSEDataFrames 从已限量读取的 MCP 响应中逐帧提取 data，保留无空行终止的尾帧。
// 调用方指定正的扫描行上限并自行校验 JSON 和请求 ID。每帧独立，可提前停止迭代。
// 非正上限不产出帧；遇到超长行时停止扫描，保留已读到的 data。
func SSEDataFrames(body []byte, maxLineBytes int) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		if maxLineBytes <= 0 {
			return
		}
		scanner := bufio.NewScanner(bytes.NewReader(body))
		scanner.Buffer(make([]byte, 0, min(64*1024, maxLineBytes)), maxLineBytes)
		var frame []byte
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(bytes.TrimSpace(line)) == 0 {
				if len(frame) > 0 && !yield(bytes.TrimSpace(frame)) {
					return
				}
				frame = nil
				continue
			}
			if part, ok := bytes.CutPrefix(line, []byte("data:")); ok {
				if len(frame) > 0 {
					frame = append(frame, '\n')
				}
				frame = append(frame, bytes.TrimSpace(part)...)
			}
		}
		if len(frame) > 0 {
			yield(bytes.TrimSpace(frame))
		}
	}
}
