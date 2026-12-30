package external_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// ==============================
// 模拟 Antigravity (`agy`) CLI 桩实现
// ==============================

func runMockAgyCLI(args []string) {
	for _, a := range args {
		if a == "--version" {
			fmt.Println("1.5.21-mock")
			return
		}
	}
	if len(args) > 0 && args[0] == "acp" {
		for _, a := range args[1:] {
			if a == "--help" || a == "-h" {
				if os.Getenv("VERDOR_MOCK_AGY_NO_ISOLATION") == "1" {
					fmt.Println("Usage: agy acp [flags]\n  --stdio Use stdio JSON-RPC transport")
					return
				}
				fmt.Println("Usage: agy acp [flags]\n  --stdio Use stdio JSON-RPC transport\n  --gemini-dir Path where Gemini files are stored\n  --include-default-customizations Include default customizations (default true)")
				return
			}
		}
		if os.Getenv("VERDOR_MOCK_ACP_PROMPT_IMAGE") == "" {
			_ = os.Setenv("VERDOR_MOCK_ACP_PROMPT_IMAGE", "1")
		}
		runMockACPAgent()
		return
	}
	for _, a := range args {
		if a == "--help" || a == "-h" {
			if os.Getenv("VERDOR_MOCK_AGY_NO_ISOLATION") == "1" {
				fmt.Println("Usage: agy [flags]\n  --input-format Input format")
				return
			}
			fmt.Println("Usage: agy [flags]\n  --disable-slash-commands Disable slash command and skill expansion in print mode")
			return
		}
	}

	// stream-json 模式入口
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT)

	enc := json.NewEncoder(os.Stdout)
	writeEvent := func(v any) {
		_ = enc.Encode(v)
	}

	// 在初始化系统通知中回显启动 CLI 参数，方便测试直接断言参数传递行为。
	convID := "conv-new-101"
	for i := 0; i < len(args)-1; i++ {
		if args[i] == "--conversation" {
			convID = args[i+1]
		}
	}
	argsJSON, _ := json.Marshal(args)
	writeEvent(map[string]any{
		"type":            "system",
		"subtype":         "init:" + string(argsJSON),
		"conversation_id": convID,
	})

	reader := bufio.NewReaderSize(os.Stdin, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			var frame map[string]any
			if jErr := json.Unmarshal(bytes.TrimSpace(line), &frame); jErr == nil {
				typ, _ := frame["type"].(string)
				if typ == "control_request" {
					continue
				}
				prompt := extractPromptFromUserFrame(frame)
				switch prompt {
				case "large_stream":
					writeEvent(map[string]any{
						"type": "content_block_delta",
						"delta": map[string]any{
							"type":     "thinking_delta",
							"thinking": "deep thought",
						},
					})
					// 发射超过 100 KiB 的单行 NDJSON 帧，验证不会发生 64 KiB Scanner 截断。
					bigText := strings.Repeat("Z", 100*1024)
					writeEvent(map[string]any{
						"type": "content_block_delta",
						"delta": map[string]any{
							"type": "text_delta",
							"text": bigText,
						},
					})
					writeEvent(map[string]any{
						"type":         "tool_use",
						"tool_call_id": "sj-tc-1",
						"tool_name":    "read_file",
						"input":        map[string]any{"path": "README.md"},
					})
					writeEvent(map[string]any{
						"type":         "tool_result",
						"tool_call_id": "sj-tc-1",
						"tool_name":    "read_file",
						"output":       "file contents ok",
						"is_error":     false,
					})
					writeEvent(map[string]any{
						"type":            "result",
						"subtype":         "success",
						"conversation_id": convID,
						"cost_usd":        0.0125,
						"usage": map[string]any{
							"input_tokens":  300,
							"output_tokens": 120,
						},
					})

				case "block_until_interrupt":
					writeEvent(map[string]any{
						"type": "text_delta",
						"text": "blocking...",
					})
					// 等待来自标准输入的控制中断帧或操作系统 SIGINT 信号。
					doneWait := make(chan struct{})
					go func() {
						defer close(doneWait)
						for {
							l, rErr := reader.ReadBytes('\n')
							if rErr != nil {
								return
							}
							if bytes.Contains(l, []byte(`"interrupt"`)) {
								return
							}
						}
					}()
					select {
					case <-sigCh:
					case <-doneWait:
					case <-time.After(10 * time.Second):
					}
					writeEvent(map[string]any{
						"type":            "result",
						"subtype":         "interrupted",
						"conversation_id": convID,
					})

				case "crash_nonzero":
					fmt.Fprintln(os.Stderr, "stream-json fatal stderr boom")
					os.Exit(17)
				}
			}
		}
		if err != nil {
			return
		}
	}
}

func extractPromptFromUserFrame(frame map[string]any) string {
	msg, ok := frame["message"].(map[string]any)
	if !ok {
		return ""
	}
	content, ok := msg["content"].([]any)
	if !ok {
		return ""
	}
	var out strings.Builder
	for _, item := range content {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if text, ok := m["text"].(string); ok {
			out.WriteString(text)
		}
	}
	return out.String()
}
