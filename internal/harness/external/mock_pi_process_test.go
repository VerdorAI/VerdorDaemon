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
	MCPEndpoint       string            `json:"mcp_endpoint,omitempty"`        // 捕获到的 VERDOR_MCP_ENDPOINT
	MCPToken          string            `json:"mcp_token,omitempty"`           // 捕获到的 VERDOR_MCP_TOKEN
	PermissionModeEnv string            `json:"permission_mode_env,omitempty"` // 捕获到的 VERDOR_PI_PERMISSION_MODE
	GrandchildPID     int               `json:"grandchild_pid,omitempty"`      // grandchild 场景中派生的孙进程 PID
	ReceivedCommands  []json.RawMessage `json:"received_commands,omitempty"`   // 收到的 RPC 命令原始 JSON 帧序列
	ReceivedUIReplies []json.RawMessage `json:"received_ui_replies,omitempty"` // 收到的 extension_ui_response 响应帧序列
}

// TestPiHelperProcess 在子进程中充当真实的 Pi JSONL RPC 协议服务端以支撑端到端测试。
func TestPiHelperProcess(t *testing.T) {
	mode := os.Getenv("VERDOR_PI_HELPER_MODE")
	if mode == "" {
		return
	}
	tracePath := os.Getenv("VERDOR_PI_HELPER_TRACE")

	// 提取 `--` 之后传递的真实 CLI 参数。
	var cliArgs []string
	for i, arg := range os.Args {
		if arg == "--" {
			cliArgs = os.Args[i+1:]
			break
		}
	}

	// 直接处理 `--version` 与 `--help` 探测请求。
	for _, a := range cliArgs {
		if a == "--version" {
			fmt.Fprintln(os.Stderr, "[pi-subagents] diagnostic warning on stderr")
			fmt.Fprintln(os.Stdout, "1.7.0-mock")
			os.Exit(0)
		}
		if a == "--help" {
			if os.Getenv("VERDOR_PI_MOCK_NO_ISOLATION") == "1" {
				fmt.Fprintln(os.Stdout, "Usage: pi [options]\n  --mode <mode>\n  --session-dir <dir>\n  --tools <tools>")
			} else {
				fmt.Fprintln(os.Stdout, `Usage: pi [options]
  --mode <mode>
  --session-dir <dir>
  --session <path>
  --agent-dir <dir>
  --no-extensions
  -e, --extension <path>
  --no-skills
  --skill <path>
  --no-prompt-templates
  --no-themes
  --no-approve
  --offline
  --append-system-prompt <text>
  --tools <tools>
  --exclude-tools <tools>
  --provider <provider>
  --model <model>
  --thinking <level>`)
			}
			os.Exit(0)
		}
	}

	trace := piMockTraceRecord{
		Args:              cliArgs,
		PiCodingAgentDir:  os.Getenv("PI_CODING_AGENT_DIR"),
		MCPEndpoint:       os.Getenv("VERDOR_MCP_ENDPOINT"),
		MCPToken:          os.Getenv("VERDOR_MCP_TOKEN"),
		PermissionModeEnv: os.Getenv("VERDOR_PI_PERMISSION_MODE"),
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

	hasBridgeExt := false
	for i, a := range cliArgs {
		if (a == "-e" || a == "--extension") && i+1 < len(cliArgs) && (strings.Contains(cliArgs[i+1], "verdor-bridge") || strings.Contains(cliArgs[i+1], "verdor_bridge")) {
			hasBridgeExt = true
			break
		}
	}

	curProvider := "anthropic"
	curModelID := "claude-sonnet-4-5"
	if mode == "strict_model" {
		for i := 0; i < len(cliArgs); i++ {
			switch cliArgs[i] {
			case "--provider":
				if i+1 < len(cliArgs) && strings.TrimSpace(cliArgs[i+1]) != "" {
					curProvider = strings.TrimSpace(cliArgs[i+1])
					i++
				}
			case "--model":
				if i+1 < len(cliArgs) && strings.TrimSpace(cliArgs[i+1]) != "" {
					curModelID = strings.TrimSpace(cliArgs[i+1])
					i++
				}
			}
		}
	}
	curContextWindow := 200000
	curThinking := "medium"
	curSteeringMode := "one-at-a-time"
	curFollowUpMode := "one-at-a-time"
	curAutoCompaction := mode != "compaction_off"
	curMode := strings.TrimSpace(os.Getenv("VERDOR_PI_PERMISSION_MODE"))
	if curMode == "" {
		curMode = "default"
	}
	curSessionFile := "/tmp/mock-session.jsonl"
	curSessionID := "pi-mock-session-001"
	var queuedSteering []string
	var queuedFollowUp []string
	if mode == "queue_populated" {
		queuedSteering = []string{"steer-pending-1"}
		queuedFollowUp = []string{"followup-pending-1"}
	}

	if hasBridgeExt && os.Getenv("VERDOR_PI_MOCK_NO_BRIDGE") != "1" {
		emitJSON(map[string]any{
			"type":       "extension_ui_request",
			"id":         "bridge-ready-1",
			"method":     "setStatus",
			"statusKey":  "verdor-bridge-ready",
			"statusText": fmt.Sprintf(`{"protocolVersion":1,"mcpRegistered":true,"hasToolCallHook":true,"hasSetActiveTools":true,"mode":%q}`, curMode),
		})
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

						case "bridge-approval-1":
							valStr, _ := req["value"].(string)
							var receipt struct {
								Decision     string          `json:"decision"`
								UpdatedInput json.RawMessage `json:"updatedInput"`
							}
							_ = json.Unmarshal([]byte(valStr), &receipt)
							if receipt.Decision == "deny" {
								emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
								emitJSON(map[string]any{"type": "agent_settled", "aborted": false})
								continue
							}
							toolArgs := map[string]any{"command": "rm -rf build"}
							if len(receipt.UpdatedInput) > 0 {
								_ = json.Unmarshal(receipt.UpdatedInput, &toolArgs)
							}
							emitJSON(map[string]any{
								"type":       "tool_execution_start",
								"toolCallId": "tc-bridge-1",
								"toolName":   "bash",
								"args":       toolArgs,
							})
							emitJSON(map[string]any{
								"type":       "tool_execution_end",
								"toolCallId": "tc-bridge-1",
								"toolName":   "bash",
								"result":     map[string]any{"content": []map[string]any{{"type": "text", "text": "executed"}}},
								"isError":    false,
								"durationMs": 5,
							})
							emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
							emitJSON(map[string]any{"type": "agent_settled", "aborted": false})

						case "ui-structured-select-1":
							valStr, _ := req["value"].(string)
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "text_delta",
									"contentIndex": 0,
									"delta":        "selected:" + valStr,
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
								"sessionId":   curSessionID,
								"sessionFile": curSessionFile,
								"isStreaming": false,
								"model": map[string]any{
									"provider":      curProvider,
									"id":            curModelID,
									"contextWindow": curContextWindow,
								},
								"thinkingLevel":         curThinking,
								"steeringMode":          curSteeringMode,
								"followUpMode":          curFollowUpMode,
								"autoCompactionEnabled": curAutoCompaction,
							},
						})

					case "get_available_models":
						models := []map[string]any{
							{
								"provider":      "anthropic",
								"id":            "claude-sonnet-4-5",
								"name":          "Claude Sonnet 4.5",
								"reasoning":     true,
								"contextWindow": 200000,
							},
							{
								"provider":      "openai",
								"id":            "gpt-5-nano",
								"name":          "GPT-5 Nano",
								"reasoning":     false,
								"contextWindow": 128000,
							},
						}
						if mode == "strict_model" {
							models = []map[string]any{
								{
									"provider":      "xlf-minimax",
									"id":            "minimax-m4",
									"name":          "MiniMax M4",
									"reasoning":     true,
									"contextWindow": 200000,
								},
								{
									"provider":      "anthropic",
									"id":            "claude-sonnet-4-5",
									"name":          "Claude Sonnet 4.5",
									"reasoning":     true,
									"contextWindow": 200000,
								},
								{
									"provider":      "openrouter",
									"id":            "anthropic/claude-3.5-sonnet",
									"name":          "Claude 3.5 Sonnet (OpenRouter)",
									"reasoning":     true,
									"contextWindow": 200000,
								},
							}
						}
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "get_available_models",
							"success": true,
							"data": map[string]any{
								"models": models,
							},
						})

					case "get_available_thinking_levels":
						lvls := []string{"off", "minimal", "low", "medium", "high", "xhigh", "max"}
						if curModelID == "gpt-5-nano" {
							lvls = []string{"off", "low", "medium"}
						}
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "get_available_thinking_levels",
							"success": true,
							"data":    map[string]any{"levels": lvls},
						})

					case "get_session_stats":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "get_session_stats",
							"success": true,
							"data": map[string]any{
								"contextUsage": map[string]any{
									"tokens":        1500,
									"contextWindow": curContextWindow,
									"percent":       0.75,
								},
							},
						})

					case "get_commands":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "get_commands",
							"success": true,
							"data": map[string]any{
								"commands": []map[string]any{
									{"name": "verdor-set-mode", "description": "internal", "source": "extension"},
									{"name": "skill:demo", "description": "Demo skill", "source": "skill"},
									{"name": "review", "description": "Code review prompt", "source": "prompt"},
									{"name": "lint", "description": "Run workspace linter", "source": "extension"},
								},
							},
						})

					case "set_model":
						if mode == "compaction_off" {
							curAutoCompaction = false // 模拟切换后需重新开启
						}
						reqProvider, _ := req["provider"].(string)
						reqModelID, _ := req["modelId"].(string)
						if mode == "strict_model" {
							allowed := map[string]int{
								"xlf-minimax/minimax-m4":                 200000,
								"anthropic/claude-sonnet-4-5":            200000,
								"openrouter/anthropic/claude-3.5-sonnet": 200000,
							}
							ctxWin, ok := allowed[reqProvider+"/"+reqModelID]
							if !ok {
								emitJSON(map[string]any{
									"id":      reqID,
									"type":    "response",
									"command": "set_model",
									"success": false,
									"error":   "Model not found: " + reqProvider + "/" + reqModelID,
								})
								break
							}
							curProvider = reqProvider
							curModelID = reqModelID
							curContextWindow = ctxWin
							emitJSON(map[string]any{
								"id":      reqID,
								"type":    "response",
								"command": "set_model",
								"success": true,
								"data": map[string]any{
									"provider":      curProvider,
									"id":            curModelID,
									"contextWindow": curContextWindow,
								},
							})
							break
						}
						if reqProvider != "" {
							curProvider = reqProvider
						}
						if reqModelID != "" {
							curModelID = reqModelID
						}
						if curModelID == "gpt-5-nano" {
							curContextWindow = 128000
						} else {
							curContextWindow = 200000
						}
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "set_model",
							"success": true,
							"data": map[string]any{
								"provider":      curProvider,
								"id":            curModelID,
								"contextWindow": curContextWindow,
							},
						})

					case "set_thinking_level":
						if lvl, _ := req["level"].(string); lvl != "" {
							curThinking = lvl
						}
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "set_thinking_level",
							"success": true,
						})
						emitJSON(map[string]any{
							"type":  "thinking_level_changed",
							"level": curThinking,
						})

					case "set_steering_mode":
						if m, _ := req["mode"].(string); m != "" {
							curSteeringMode = m
						}
						emitJSON(map[string]any{"id": reqID, "type": "response", "command": "set_steering_mode", "success": true})

					case "set_follow_up_mode":
						if m, _ := req["mode"].(string); m != "" {
							curFollowUpMode = m
						}
						emitJSON(map[string]any{"id": reqID, "type": "response", "command": "set_follow_up_mode", "success": true})

					case "set_auto_compaction":
						if en, ok := req["enabled"].(bool); ok {
							curAutoCompaction = en
						}
						emitJSON(map[string]any{"id": reqID, "type": "response", "command": "set_auto_compaction", "success": true})

					case "compact":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "compact",
							"success": true,
							"data": map[string]any{
								"estimatedTokensAfter": 900,
								"tokensAfter":          1234,
							},
						})

					case "clear_queue":
						prevSteer := append([]string(nil), queuedSteering...)
						prevFollow := append([]string(nil), queuedFollowUp...)
						queuedSteering = nil
						queuedFollowUp = nil
						emitJSON(map[string]any{
							"type":     "queue_update",
							"steering": []string{},
							"followUp": []string{},
						})
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "clear_queue",
							"success": true,
							"data": map[string]any{
								"steering": prevSteer,
								"followUp": prevFollow,
							},
						})

					case "get_fork_messages":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "get_fork_messages",
							"success": true,
							"data": map[string]any{
								"messages": []map[string]any{
									{"entryId": "entry-u1", "text": "first user msg"},
									{"entryId": "entry-u2", "text": "second user msg"},
								},
							},
						})

					case "get_tree":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "get_tree",
							"success": true,
							"data": map[string]any{
								"leafId": "entry-u2",
								"tree": []map[string]any{
									{
										"entry": map[string]any{"id": "entry-u1", "parentId": "", "timestamp": "2026-12-05T10:00:00Z", "type": "message"},
										"children": []map[string]any{
											{"entry": map[string]any{"id": "entry-u2", "parentId": "entry-u1", "timestamp": "2026-12-05T10:01:00Z", "type": "message"}},
										},
									},
								},
							},
						})

					case "fork":
						eid, _ := req["entryId"].(string)
						curSessionFile = "/tmp/forked-" + eid + ".jsonl"
						curSessionID = "pi-fork-" + eid
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "fork",
							"success": true,
							"data": map[string]any{
								"text":      "second user msg",
								"cancelled": false,
							},
						})

					case "clone":
						curSessionFile = "/tmp/cloned-session.jsonl"
						curSessionID = "pi-clone-1"
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "clone",
							"success": true,
							"data":    map[string]any{"cancelled": false},
						})

					case "switch_session":
						if sp, _ := req["sessionPath"].(string); sp != "" {
							curSessionFile = sp
						}
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "switch_session",
							"success": true,
						})

					case "get_messages":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "get_messages",
							"success": true,
							"data": map[string]any{
								"messages": []map[string]any{
									{"role": "user", "content": "first user msg", "timestamp": 1700000000000},
									{
										"role":      "assistant",
										"timestamp": 1700000001000,
										"content": []map[string]any{
											{"type": "thinking", "thinking": "reasoning"},
											{"type": "text", "text": "hello world"},
										},
									},
								},
							},
						})

					case "prompt":
						msgText, _ := req["message"].(string)
						if strings.HasPrefix(msgText, "/verdor-set-mode ") {
							curMode = strings.TrimSpace(strings.TrimPrefix(msgText, "/verdor-set-mode "))
							emitJSON(map[string]any{
								"type":       "extension_ui_request",
								"id":         "bridge-state-" + reqID,
								"method":     "setStatus",
								"statusKey":  "verdor-bridge-state",
								"statusText": fmt.Sprintf(`{"mode":%q,"activeToolCount":4}`, curMode),
							})
							emitJSON(map[string]any{
								"id":      reqID,
								"type":    "response",
								"command": "prompt",
								"success": true,
								"data":    map[string]any{"disposition": "handled"},
							})
							continue
						}
						if strings.HasPrefix(msgText, "/handled-cmd") {
							emitJSON(map[string]any{
								"id":      reqID,
								"type":    "response",
								"command": "prompt",
								"success": true,
								"data":    map[string]any{"disposition": "handled"},
							})
							continue
						}
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "prompt",
							"success": true,
							"data":    map[string]any{"disposition": "started"},
						})
						switch mode {
						case "bridge_approval":
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type":        "extension_ui_request",
								"id":          "bridge-approval-1",
								"method":      "input",
								"title":       `__VERDOR_APPROVAL_V1__:{"toolCallId":"tc-bridge-1","toolName":"bash","input":{"command":"rm -rf build"},"reason":"请求执行工具 bash","supportsRewrite":true}`,
								"placeholder": "JSON receipt",
							})
						case "structured_ui":
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type":    "extension_ui_request",
								"id":      "ui-structured-select-1",
								"method":  "select",
								"title":   "Pick target",
								"options": []string{"staging", "prod"},
							})
						case "compaction_events":
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{"type": "compaction_start", "reason": "threshold"})
							emitJSON(map[string]any{"type": "compaction_end", "aborted": true})
							emitJSON(map[string]any{
								"type":   "compaction_end",
								"result": map[string]any{"estimatedTokensAfter": 640},
							})
							emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
							emitJSON(map[string]any{"type": "agent_settled", "aborted": false})
						case "aborted_usage":
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type": "message_end",
								"message": map[string]any{
									"role":       "assistant",
									"stopReason": "aborted",
									"usage": map[string]any{
										"input":  300,
										"output": 50,
									},
								},
							})
							emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
							emitJSON(map[string]any{"type": "agent_settled", "aborted": true})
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
						if text, _ := req["message"].(string); text != "" {
							queuedSteering = append(queuedSteering, text)
						}
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "steer",
							"success": true,
							"data":    map[string]any{"disposition": "queued"},
						})

					case "follow_up":
						if text, _ := req["message"].(string); text != "" {
							queuedFollowUp = append(queuedFollowUp, text)
						}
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

					default:
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": reqType,
							"success": false,
							"error":   "unsupported mock command: " + reqType,
						})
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
