package external

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// ==============================
// 模拟 Pi JSONL RPC 子进程测试桩
// ==============================

type piMockTraceRecord struct {
	Args              []string          `json:"args,omitempty"`                // 实际传入模拟二进制的命令行参数列表
	PiCodingAgentDir  string            `json:"pi_coding_agent_dir,omitempty"` // 捕获到的 PI_CODING_AGENT_DIR 环境变量值
	GrandchildPID     int               `json:"grandchild_pid,omitempty"`      // grandchild 场景中派生的孙进程 PID
	ReceivedCommands  []json.RawMessage `json:"received_commands,omitempty"`   // 收到的 RPC 命令原始 JSON 帧序列
	ReceivedUIReplies []json.RawMessage `json:"received_ui_replies,omitempty"` // 收到的 extension_ui_response 响应帧序列
}

// TestPiHelperProcess 在子进程中充当真实的 Pi JSONL RPC 协议服务端以支撑端到端测试。
func TestPiHelperProcess(t *testing.T) {
	mode := os.Getenv("ZEPHYR_PI_HELPER_MODE")
	if mode == "" {
		return
	}
	tracePath := os.Getenv("ZEPHYR_PI_HELPER_TRACE")

	// 提取 `--` 之后传递的真实 CLI 参数。
	var cliArgs []string
	for i, arg := range os.Args {
		if arg == "--" {
			cliArgs = os.Args[i+1:]
			break
		}
	}

	// 直接处理 `--version` 版本探测请求。
	for _, a := range cliArgs {
		if a == "--version" {
			fmt.Fprintln(os.Stderr, "[pi-subagents] diagnostic warning on stderr")
			fmt.Fprintln(os.Stdout, "1.7.0-mock")
			os.Exit(0)
		}
	}

	trace := piMockTraceRecord{
		Args:             cliArgs,
		PiCodingAgentDir: os.Getenv("PI_CODING_AGENT_DIR"),
	}
	writeTrace := func() {
		if tracePath == "" {
			return
		}
		if b, err := json.Marshal(trace); err == nil {
			_ = os.WriteFile(tracePath, b, 0o600)
		}
	}
	writeTrace()

	emitJSON := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}

	// 模拟真实 Pi 扩展的行为，主动输出非 JSON 诊断日志行以及即发即弃型 TUI 请求。
	fmt.Fprintln(os.Stdout, "[pi-mock] non-json diagnostic line that must be skipped")
	emitJSON(map[string]any{
		"type":      "extension_ui_request",
		"id":        "tui-status-1",
		"method":    "setStatus",
		"statusKey": "goal",
	})
	emitJSON(map[string]any{
		"type":      "extension_ui_request",
		"id":        "tui-widget-1",
		"method":    "setWidget",
		"widgetKey": "goal",
	})

	if mode == "grandchild" {
		// 在相同进程组（不设 Setsid）中启动长驻孙进程，用于验证进程组清扫。
		gc := exec.Command("sleep", "60")
		if err := gc.Start(); err == nil {
			trace.GrandchildPID = gc.Process.Pid
			writeTrace()
		}
	}

	reader := bufio.NewReaderSize(os.Stdin, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := strings.TrimSpace(string(line))
			if trimmed != "" {
				var req map[string]any
				if jsonErr := json.Unmarshal([]byte(trimmed), &req); jsonErr == nil {
					reqType, _ := req["type"].(string)
					reqID, _ := req["id"].(string)
					if reqType == "extension_ui_response" {
						trace.ReceivedUIReplies = append(trace.ReceivedUIReplies, json.RawMessage(trimmed))
						writeTrace()
						// confirm 审批通过后再依次推送 select 对话框并最终结算回合。
						switch reqID {
						case "ui-confirm-1":
							emitJSON(map[string]any{
								"type":    "extension_ui_request",
								"id":      "ui-select-1",
								"method":  "select",
								"title":   "Choose action",
								"options": []string{"Allow once", "Deny"},
							})
						case "ui-select-1":
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "text_delta",
									"contentIndex": 0,
									"delta":        "post-approval-done",
								},
							})
							emitJSON(map[string]any{
								"type": "message_end",
								"message": map[string]any{
									"role":       "assistant",
									"stopReason": "stop",
									"usage": map[string]any{
										"input":      120,
										"output":     45,
										"cacheRead":  10,
										"cacheWrite": 5,
										"cost":       map[string]any{"total": 0.0125},
									},
								},
							})
							emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
							emitJSON(map[string]any{"type": "agent_settled", "aborted": false})
						}
						continue
					}

					trace.ReceivedCommands = append(trace.ReceivedCommands, json.RawMessage(trimmed))
					writeTrace()

					switch reqType {
					case "get_state":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "get_state",
							"success": true,
							"data": map[string]any{
								"sessionId":   "pi-mock-session-001",
								"sessionFile": "/tmp/mock-session.jsonl",
								"isStreaming": false,
							},
						})
					case "prompt":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "prompt",
							"success": true,
							"data":    map[string]any{"disposition": "started"},
						})
						switch mode {
						case "large":
							bigText := strings.Repeat("A", 300*1024)
							bigTool := strings.Repeat("B", 300*1024)
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "text_delta",
									"contentIndex": 0,
									"delta":        bigText,
								},
							})
							emitJSON(map[string]any{
								"type":       "tool_execution_start",
								"toolCallId": "tc-big",
								"toolName":   "bash",
								"args":       map[string]any{"command": "cat big.log"},
							})
							emitJSON(map[string]any{
								"type":       "tool_execution_end",
								"toolCallId": "tc-big",
								"toolName":   "bash",
								"result": map[string]any{
									"content": []map[string]any{{"type": "text", "text": bigTool}},
								},
								"isError":    false,
								"durationMs": 42,
							})
							emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
							emitJSON(map[string]any{"type": "agent_settled", "aborted": false})

						case "lifecycle":
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "thinking_delta",
									"contentIndex": 0,
									"delta":        "analyzing workspace",
								},
							})
							emitJSON(map[string]any{
								"type":       "extension_ui_request",
								"id":         "ui-notify-1",
								"method":     "notify",
								"notifyType": "warning",
								"message":    "extension heads-up",
							})
							emitJSON(map[string]any{
								"type":       "extension_ui_request",
								"id":         "ui-unknown-1",
								"method":     "customCanvasWidget",
								"statusText": "should-be-ignored",
							})
							emitJSON(map[string]any{
								"type":    "extension_ui_request",
								"id":      "ui-confirm-1",
								"method":  "confirm",
								"title":   "Run dangerous command?",
								"message": "rm -rf /tmp/demo",
							})

						case "abort":
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "text_delta",
									"contentIndex": 0,
									"delta":        "working...",
								},
							})

						case "crash":
							fmt.Fprintln(os.Stderr, "FATAL: simulated pi crash detail xyz-987")
							os.Exit(23)

						default:
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "text_delta",
									"contentIndex": 0,
									"delta":        "ok",
								},
							})
							emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
							emitJSON(map[string]any{"type": "agent_settled", "aborted": false})
						}

					case "steer":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "steer",
							"success": true,
							"data":    map[string]any{"disposition": "queued"},
						})

					case "follow_up":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "follow_up",
							"success": true,
							"data":    map[string]any{"disposition": "queued"},
						})

					case "abort":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "abort",
							"success": true,
						})
						emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
						emitJSON(map[string]any{"type": "agent_settled", "aborted": true})
					}
				}
			}
		}
		if err != nil {
			if mode == "grandchild" {
				// 模拟进程忽略 stdin EOF 短暂挂起，迫使 Close 必须清扫整棵进程组树。
				time.Sleep(10 * time.Second)
			}
			os.Exit(0)
		}
	}
}
