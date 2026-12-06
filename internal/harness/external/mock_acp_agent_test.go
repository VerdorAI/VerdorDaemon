package external_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	acp "github.com/coder/acp-go-sdk"
)

// ==============================
// 基于 acp-go-sdk 的真实模拟 ACP 代理
// ==============================

type mockACPAgent struct {
	conn *acp.AgentSideConnection // 面向客户端的 ACP 协议连接

	mu            sync.Mutex        // 保护会话测试记录字段的互斥锁
	mode          string            // 最近通过 SetSessionMode 设置的模式
	configValues  map[string]string // 通过 SetSessionConfigOption 设置的配置项快照
	lastSessionID string            // 最近分配或恢复的外部会话 ID
	mcpServers    []acp.McpServer   // 最近一次 NewSession/LoadSession/ResumeSession 收到的 McpServers
}

var _ acp.Agent = (*mockACPAgent)(nil)

func runMockACPAgent() {
	agent := &mockACPAgent{
		configValues: make(map[string]string),
	}
	conn := acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	conn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	agent.conn = conn
	<-conn.Done()
}

func (a *mockACPAgent) Initialize(_ context.Context, _ acp.InitializeRequest) (acp.InitializeResponse, error) {
	httpMCP := os.Getenv("VERDOR_MOCK_ACP_MCP_HTTP") == "1"
	var sysPromptCap *acp.SessionSystemPromptCapabilities
	if os.Getenv("VERDOR_MOCK_ACP_NO_SYSTEM_PROMPT") != "1" {
		sysPromptCap = &acp.SessionSystemPromptCapabilities{}
	}
	return acp.InitializeResponse{
		ProtocolVersion: acp.ProtocolVersionNumber,
		AgentInfo: &acp.Implementation{
			Name:    "Mock ACP Agent",
			Version: "0.9.9-test",
		},
		AgentCapabilities: acp.AgentCapabilities{
			LoadSession: true,
			McpCapabilities: acp.McpCapabilities{
				Http: httpMCP,
			},
			SessionCapabilities: acp.SessionCapabilities{
				Resume:                &acp.SessionResumeCapabilities{},
				Close:                 &acp.SessionCloseCapabilities{},
				AdditionalDirectories: &acp.SessionAdditionalDirectoriesCapabilities{},
				SystemPrompt:          sysPromptCap,
			},
		},
	}, nil
}

func (a *mockACPAgent) Authenticate(_ context.Context, _ acp.AuthenticateRequest) (acp.AuthenticateResponse, error) {
	return acp.AuthenticateResponse{}, nil
}

func (a *mockACPAgent) Logout(_ context.Context, _ acp.LogoutRequest) (acp.LogoutResponse, error) {
	return acp.LogoutResponse{}, nil
}

func (a *mockACPAgent) buildConfigOptions() []acp.SessionConfigOption {
	a.mu.Lock()
	model := a.configValues["model"]
	if model == "" {
		model = "gemini-4-neon"
	}
	thought := a.configValues["thought_level"]
	if thought == "" {
		thought = "high"
	}
	fastMode := a.configValues["fast_mode"] == "true"
	a.mu.Unlock()

	thoughtChoices := []acp.SessionConfigSelectOption{
		{Value: "low", Name: "Low"},
		{Value: "medium", Name: "Medium"},
		{Value: "high", Name: "High"},
	}
	if model != "gemini-4-carbon" {
		thoughtChoices = append(thoughtChoices, acp.SessionConfigSelectOption{Value: "xhigh", Name: "Extra"})
	} else if thought == "xhigh" {
		thought = "high"
	}

	return []acp.SessionConfigOption{
		{
			Select: &acp.SessionConfigOptionSelect{
				Id:           "model",
				Name:         "Model",
				Category:     acp.Ptr(acp.SessionConfigOptionCategoryModel),
				Type:         "select",
				CurrentValue: acp.SessionConfigValueId(model),
				Options: acp.SessionConfigSelectOptions{
					Ungrouped: (*acp.SessionConfigSelectOptionsUngrouped)(&[]acp.SessionConfigSelectOption{
						{Value: "gemini-4-neon", Name: "Gemini 4 Neon"},
						{Value: "gemini-4-carbon", Name: "Gemini 4 Carbon"},
					}),
				},
			},
		},
		{
			Select: &acp.SessionConfigOptionSelect{
				Id:           "thought_level",
				Name:         "Thinking Level",
				Category:     acp.Ptr(acp.SessionConfigOptionCategoryThoughtLevel),
				Type:         "select",
				CurrentValue: acp.SessionConfigValueId(thought),
				Options: acp.SessionConfigSelectOptions{
					Ungrouped: (*acp.SessionConfigSelectOptionsUngrouped)(&thoughtChoices),
				},
			},
		},
		{
			Boolean: &acp.SessionConfigOptionBoolean{
				Id:           "fast_mode",
				Name:         "Fast Mode",
				Category:     acp.Ptr(acp.SessionConfigOptionCategorySpeed),
				Type:         "boolean",
				CurrentValue: fastMode,
			},
		},
	}
}

func (a *mockACPAgent) NewSession(_ context.Context, req acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	id := acp.SessionId("mock-acp-sess-1")
	a.mu.Lock()
	a.lastSessionID = string(id)
	a.mcpServers = append([]acp.McpServer(nil), req.McpServers...)
	a.mu.Unlock()
	return acp.NewSessionResponse{
		SessionId:     id,
		ConfigOptions: a.buildConfigOptions(),
	}, nil
}

func (a *mockACPAgent) LoadSession(_ context.Context, req acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	a.mu.Lock()
	a.lastSessionID = string(req.SessionId)
	a.mcpServers = append([]acp.McpServer(nil), req.McpServers...)
	a.mu.Unlock()
	return acp.LoadSessionResponse{}, nil
}

func (a *mockACPAgent) ResumeSession(_ context.Context, req acp.ResumeSessionRequest) (acp.ResumeSessionResponse, error) {
	a.mu.Lock()
	a.lastSessionID = string(req.SessionId)
	a.mcpServers = append([]acp.McpServer(nil), req.McpServers...)
	a.mu.Unlock()
	return acp.ResumeSessionResponse{}, nil
}

func (a *mockACPAgent) CloseSession(_ context.Context, _ acp.CloseSessionRequest) (acp.CloseSessionResponse, error) {
	return acp.CloseSessionResponse{}, nil
}

func (a *mockACPAgent) DeleteSession(_ context.Context, _ acp.DeleteSessionRequest) (acp.DeleteSessionResponse, error) {
	return acp.DeleteSessionResponse{}, nil
}

func (a *mockACPAgent) ListSessions(_ context.Context, _ acp.ListSessionsRequest) (acp.ListSessionsResponse, error) {
	return acp.ListSessionsResponse{}, nil
}

func (a *mockACPAgent) Cancel(_ context.Context, _ acp.CancelNotification) error {
	return nil
}

func (a *mockACPAgent) SetSessionMode(_ context.Context, req acp.SetSessionModeRequest) (acp.SetSessionModeResponse, error) {
	a.mu.Lock()
	a.mode = string(req.ModeId)
	a.mu.Unlock()
	return acp.SetSessionModeResponse{}, nil
}

func (a *mockACPAgent) SetSessionConfigOption(_ context.Context, req acp.SetSessionConfigOptionRequest) (acp.SetSessionConfigOptionResponse, error) {
	a.mu.Lock()
	switch {
	case req.ValueId != nil:
		a.configValues[string(req.ValueId.ConfigId)] = string(req.ValueId.Value)
	case req.Boolean != nil:
		if req.Boolean.Value {
			a.configValues[string(req.Boolean.ConfigId)] = "true"
		} else {
			a.configValues[string(req.Boolean.ConfigId)] = "false"
		}
	}
	a.mu.Unlock()
	return acp.SetSessionConfigOptionResponse{
		ConfigOptions: a.buildConfigOptions(),
	}, nil
}

func (a *mockACPAgent) Prompt(ctx context.Context, req acp.PromptRequest) (acp.PromptResponse, error) {
	promptText := ""
	for _, blk := range req.Prompt {
		if blk.Text != nil {
			promptText += blk.Text.Text
		}
	}

	switch {
	case strings.HasPrefix(promptText, "stream_and_approve"):
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentThoughtText("analyzing request"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText("hello "),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText("verdor"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update: acp.StartToolCall(
				"tc-1",
				"run shell command",
				acp.WithStartKind(acp.ToolKindExecute),
				acp.WithStartRawInput(json.RawMessage(`{"cmd":"echo ok"}`)),
			),
		})

		permResp, err := a.conn.RequestPermission(ctx, acp.RequestPermissionRequest{
			SessionId: req.SessionId,
			ToolCall: acp.ToolCallUpdate{
				ToolCallId: "tc-1",
				Title:      acp.PatchSet("run shell command"),
				RawInput:   acp.PatchSet(json.RawMessage(`{"cmd":"echo ok"}`)),
			},
			Options: []acp.PermissionOption{
				{OptionId: "opt_allow_once", Name: "Allow once", Kind: acp.PermissionOptionKindAllowOnce},
				{OptionId: "opt_allow_always", Name: "Allow always", Kind: acp.PermissionOptionKindAllowAlways},
				{OptionId: "opt_reject_once", Name: "Reject", Kind: acp.PermissionOptionKindRejectOnce},
			},
		})
		if err != nil {
			return acp.PromptResponse{}, err
		}

		if permResp.Outcome.Selected != nil &&
			(permResp.Outcome.Selected.OptionId == "opt_allow_once" || permResp.Outcome.Selected.OptionId == "opt_allow_always") {
			_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
				SessionId: req.SessionId,
				Update: acp.UpdateToolCall(
					"tc-1",
					acp.WithUpdateStatus(acp.ToolCallStatusCompleted),
					acp.WithUpdateContent([]acp.ToolCallContent{
						acp.ToolContent(acp.TextBlock("allowed:" + string(permResp.Outcome.Selected.OptionId))),
					}),
				),
			})
		} else {
			reason := "cancelled"
			if permResp.Outcome.Selected != nil {
				reason = "rejected:" + string(permResp.Outcome.Selected.OptionId)
			}
			_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
				SessionId: req.SessionId,
				Update: acp.UpdateToolCall(
					"tc-1",
					acp.WithUpdateStatus(acp.ToolCallStatusFailed),
					acp.WithUpdateContent([]acp.ToolCallContent{
						acp.ToolContent(acp.TextBlock(reason)),
					}),
				),
			})
		}

		return acp.PromptResponse{
			StopReason: acp.StopReasonEndTurn,
			Usage: &acp.Usage{
				InputTokens:   120,
				OutputTokens:  45,
				ThoughtTokens: acp.Ptr(int64(88)),
				TotalTokens:   165,
			},
		}, nil

	case strings.HasPrefix(promptText, "fs_confinement:"):
		// 约定格式：fs_confinement:<workspaceRoot>|<outsideFile>|<symlinkEscape>
		parts := strings.Split(strings.TrimPrefix(promptText, "fs_confinement:"), "|")
		wsRoot, outsideFile, symlinkEscape := parts[0], parts[1], parts[2]

		insideFile := filepath.Join(wsRoot, "nested", "inside.txt")
		if _, err := a.conn.WriteTextFile(ctx, acp.WriteTextFileRequest{
			SessionId: req.SessionId,
			Path:      insideFile,
			Content:   "line1\nline2\nline3",
		}); err != nil {
			return acp.PromptResponse{}, fmt.Errorf("expected inside write to succeed: %w", err)
		}

		readResp, err := a.conn.ReadTextFile(ctx, acp.ReadTextFileRequest{
			SessionId: req.SessionId,
			Path:      insideFile,
			Line:      acp.Ptr(int64(2)),
			Limit:     acp.Ptr(int64(1)),
		})
		if err != nil {
			return acp.PromptResponse{}, fmt.Errorf("expected inside read to succeed: %w", err)
		}
		if readResp.Content != "line2" {
			return acp.PromptResponse{}, fmt.Errorf("unexpected sliced content: %q", readResp.Content)
		}

		// 必须拦截基于 .. 的工作区路径穿越读取。
		traversalPath := filepath.Join(wsRoot, "..", filepath.Base(outsideFile))
		if _, err := a.conn.ReadTextFile(ctx, acp.ReadTextFileRequest{
			SessionId: req.SessionId,
			Path:      traversalPath,
		}); err == nil {
			return acp.PromptResponse{}, errors.New("expected traversal read to be rejected")
		}

		// 必须拦截直接指向工作区外部的写入。
		if _, err := a.conn.WriteTextFile(ctx, acp.WriteTextFileRequest{
			SessionId: req.SessionId,
			Path:      outsideFile,
			Content:   "pwned",
		}); err == nil {
			return acp.PromptResponse{}, errors.New("expected outside write to be rejected")
		}

		// 必须拦截工作区内指向外部目标的符号链接逃逸读取。
		if _, err := a.conn.ReadTextFile(ctx, acp.ReadTextFileRequest{
			SessionId: req.SessionId,
			Path:      symlinkEscape,
		}); err == nil {
			return acp.PromptResponse{}, errors.New("expected symlink escape read to be rejected")
		}

		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText("FS_CONFINEMENT_OK"),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil

	case promptText == "block_until_cancel":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText("working..."),
		})
		<-ctx.Done()
		return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil

	case promptText == "spawn_grandchild":
		// 在同一进程组下启动孙进程，用于验证关闭会话时的 -pgid 进程树回收语义。
		sub := exec.Command("sleep", "60")
		_ = sub.Start()
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText(fmt.Sprintf("GRANDCHILD_PID=%d", sub.Process.Pid)),
		})
		<-ctx.Done()
		return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil

	case promptText == "crash_nonzero":
		fmt.Fprintln(os.Stderr, "fatal boom from mock acp agent")
		os.Exit(42)

	case promptText == "echo_args":
		rawArgs, _ := json.Marshal(os.Args)
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText(string(rawArgs)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil

	case promptText == "echo_mcp_servers":
		a.mu.Lock()
		srvs := append([]acp.McpServer(nil), a.mcpServers...)
		a.mu.Unlock()
		rawSrvs, _ := json.Marshal(srvs)
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText(string(rawSrvs)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil

	case promptText == "push_config_update":
		a.mu.Lock()
		a.configValues["thought_level"] = "medium"
		a.mu.Unlock()
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update: acp.SessionUpdate{
				ConfigOptionUpdate: &acp.SessionConfigOptionUpdate{
					SessionUpdate: "config_option_update",
					ConfigOptions: a.buildConfigOptions(),
				},
			},
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil

	case promptText == "realtime_usage_single":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update: acp.SessionUpdate{
				UsageUpdate: &acp.SessionUsageUpdate{
					SessionUpdate: "usage_update",
					Used:          277_698,
					Size:          1_048_576,
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText("single step done"),
		})
		return acp.PromptResponse{
			StopReason: acp.StopReasonEndTurn,
			Usage: &acp.Usage{
				InputTokens:      25_000,
				OutputTokens:     4_200,
				CachedReadTokens: acp.Ptr(int64(248_498)),
				ThoughtTokens:    acp.Ptr(int64(12_300)),
				TotalTokens:      277_698,
			},
		}, nil

	case promptText == "realtime_usage_multistep":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.StartReadToolCall("tc-usage-1", "read", "main.go"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update: acp.UpdateToolCall(
				"tc-usage-1",
				acp.WithUpdateStatus(acp.ToolCallStatusCompleted),
			),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update: acp.SessionUpdate{
				UsageUpdate: &acp.SessionUsageUpdate{
					SessionUpdate: "usage_update",
					Used:          277_698,
					Size:          1_048_576,
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText("multi step done"),
		})
		return acp.PromptResponse{
			StopReason: acp.StopReasonEndTurn,
			Usage: &acp.Usage{
				InputTokens:      50_000,
				OutputTokens:     10_000,
				CachedReadTokens: acp.Ptr(int64(2_000_000)),
				ThoughtTokens:    acp.Ptr(int64(42_281)),
				TotalTokens:      2_060_000,
			},
		}, nil
	}

	_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: req.SessionId,
		Update:    acp.UpdateAgentMessageText("echo:" + promptText),
	})
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}
