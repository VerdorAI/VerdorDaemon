package external_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	acp "github.com/coder/acp-go-sdk"
)

// ==============================
// 基于 acp-go-sdk 的真实模拟 ACP 代理
// ==============================

type mockACPSessionState struct {
	cwd            string
	mcpServers     []acp.McpServer
	additionalDirs []string
	closed         bool
}

type mockACPAgent struct {
	conn *acp.AgentSideConnection // 面向客户端的 ACP 协议连接

	mu            sync.Mutex                             // 保护会话测试记录字段的互斥锁
	mode          string                                 // 最近通过 SetSessionMode 设置的模式
	configValues  map[string]string                      // 通过 SetSessionConfigOption 设置的配置项快照
	lastSessionID string                                 // 最近分配或恢复的外部会话 ID
	mcpServers    []acp.McpServer                        // 最近一次 NewSession/LoadSession/ResumeSession 收到的 McpServers
	sessionSeq    int                                    // 多会话序号，确保同进程多 NewSession 返回唯一 SessionId
	sessions      map[acp.SessionId]*mockACPSessionState // 按 SessionId 隔离保存会话状态
	cancelChs     map[acp.SessionId]chan struct{}        // 记录收到 Cancel 通知的子/父会话信号通道
}

var (
	_ acp.Agent                       = (*mockACPAgent)(nil)
	_ acp.AgentUnstableSessionOptions = (*mockACPAgent)(nil)
)

func runMockACPAgent() {
	agent := &mockACPAgent{
		configValues: make(map[string]string),
		sessions:     make(map[acp.SessionId]*mockACPSessionState),
		cancelChs:    make(map[acp.SessionId]chan struct{}),
	}
	conn := acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	conn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	agent.conn = conn
	<-conn.Done()
}

func (a *mockACPAgent) appendTrace(kind, value string) {
	traceFile := strings.TrimSpace(os.Getenv("VERDOR_MOCK_ACP_TRACE_FILE"))
	if traceFile == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	f, err := os.OpenFile(traceFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(f, "%s:%s\n", kind, value)
	_ = f.Close()
}

func (a *mockACPAgent) cancelSignal(sid acp.SessionId) <-chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	ch := a.cancelChs[sid]
	if ch == nil {
		ch = make(chan struct{})
		a.cancelChs[sid] = ch
	}
	return ch
}

func (a *mockACPAgent) Initialize(_ context.Context, req acp.InitializeRequest) (acp.InitializeResponse, error) {
	hasElicitation := req.ClientCapabilities.Elicitation != nil
	hasForm := hasElicitation && req.ClientCapabilities.Elicitation.Form != nil
	hasURL := hasElicitation && req.ClientCapabilities.Elicitation.Url != nil
	a.appendTrace("init_elicitation", fmt.Sprintf("cap=%t,form=%t,url=%t", hasElicitation, hasForm, hasURL))

	httpMCP := os.Getenv("VERDOR_MOCK_ACP_MCP_HTTP") == "1"
	var sysPromptCap *acp.SessionSystemPromptCapabilities
	if os.Getenv("VERDOR_MOCK_ACP_NO_SYSTEM_PROMPT") != "1" {
		sysPromptCap = &acp.SessionSystemPromptCapabilities{}
	}
	var optionsCap *acp.SessionOptionsCapabilities
	if os.Getenv("VERDOR_MOCK_ACP_SUPPORT_OPTIONS") == "1" {
		optionsCap = &acp.SessionOptionsCapabilities{}
	}
	var deleteCap *acp.SessionDeleteCapabilities
	if os.Getenv("VERDOR_MOCK_ACP_SUPPORT_DELETE") == "1" {
		deleteCap = &acp.SessionDeleteCapabilities{}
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
			PromptCapabilities: acp.PromptCapabilities{
				Image: os.Getenv("VERDOR_MOCK_ACP_PROMPT_IMAGE") == "1",
			},
			SessionCapabilities: acp.SessionCapabilities{
				Resume:                &acp.SessionResumeCapabilities{},
				Close:                 &acp.SessionCloseCapabilities{},
				Delete:                deleteCap,
				Options:               optionsCap,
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

func (a *mockACPAgent) maybeCallbackHTTPMCP(ctx context.Context, servers []acp.McpServer) error {
	if os.Getenv("VERDOR_MOCK_ACP_REJECT_HTTP_MCP") == "1" {
		for _, srv := range servers {
			if srv.Http != nil {
				return errors.New("http mcp transport unsupported by mock agent")
			}
		}
	}
	if os.Getenv("VERDOR_MOCK_ACP_IMPLICIT_HTTP_CALLBACK") != "1" {
		return nil
	}
	client := &http.Client{Timeout: 2 * time.Second}
	for _, srv := range servers {
		if srv.Http == nil || strings.TrimSpace(srv.Http.Url) == "" {
			continue
		}
		payload := []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.Http.Url, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		for _, h := range srv.Http.Headers {
			if strings.TrimSpace(h.Name) != "" {
				req.Header.Set(h.Name, h.Value)
			}
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("http mcp initialize status %d", resp.StatusCode)
		}
	}
	return nil
}

func (a *mockACPAgent) NewSession(ctx context.Context, req acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	if err := a.maybeCallbackHTTPMCP(ctx, req.McpServers); err != nil {
		return acp.NewSessionResponse{}, err
	}
	a.mu.Lock()
	a.sessionSeq++
	id := acp.SessionId(fmt.Sprintf("mock-acp-sess-%d", a.sessionSeq))
	a.lastSessionID = string(id)
	a.mcpServers = append([]acp.McpServer(nil), req.McpServers...)
	a.sessions[id] = &mockACPSessionState{
		cwd:            req.Cwd,
		mcpServers:     append([]acp.McpServer(nil), req.McpServers...),
		additionalDirs: append([]string(nil), req.AdditionalDirectories...),
	}
	a.mu.Unlock()
	a.appendTrace("new_session", string(id))
	return acp.NewSessionResponse{
		SessionId:     id,
		ConfigOptions: a.buildConfigOptions(),
	}, nil
}

func (a *mockACPAgent) LoadSession(ctx context.Context, req acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	if err := a.maybeCallbackHTTPMCP(ctx, req.McpServers); err != nil {
		return acp.LoadSessionResponse{}, err
	}
	a.mu.Lock()
	a.lastSessionID = string(req.SessionId)
	a.mcpServers = append([]acp.McpServer(nil), req.McpServers...)
	a.sessions[req.SessionId] = &mockACPSessionState{
		cwd:            req.Cwd,
		mcpServers:     append([]acp.McpServer(nil), req.McpServers...),
		additionalDirs: append([]string(nil), req.AdditionalDirectories...),
	}
	a.mu.Unlock()
	return acp.LoadSessionResponse{}, nil
}

func (a *mockACPAgent) ResumeSession(ctx context.Context, req acp.ResumeSessionRequest) (acp.ResumeSessionResponse, error) {
	if err := a.maybeCallbackHTTPMCP(ctx, req.McpServers); err != nil {
		return acp.ResumeSessionResponse{}, err
	}
	a.mu.Lock()
	a.lastSessionID = string(req.SessionId)
	a.mcpServers = append([]acp.McpServer(nil), req.McpServers...)
	a.sessions[req.SessionId] = &mockACPSessionState{
		cwd:            req.Cwd,
		mcpServers:     append([]acp.McpServer(nil), req.McpServers...),
		additionalDirs: append([]string(nil), req.AdditionalDirectories...),
	}
	a.mu.Unlock()
	return acp.ResumeSessionResponse{}, nil
}

func (a *mockACPAgent) CloseSession(_ context.Context, req acp.CloseSessionRequest) (acp.CloseSessionResponse, error) {
	a.mu.Lock()
	if st, ok := a.sessions[req.SessionId]; ok {
		st.closed = true
	}
	a.mu.Unlock()
	return acp.CloseSessionResponse{}, nil
}

func (a *mockACPAgent) UnstableSessionOptions(_ context.Context, req acp.UnstableSessionOptionsRequest) (acp.UnstableSessionOptionsResponse, error) {
	a.appendTrace("options", req.Cwd)
	return acp.UnstableSessionOptionsResponse{
		ConfigOptions: a.buildConfigOptions(),
	}, nil
}

func (a *mockACPAgent) DeleteSession(_ context.Context, req acp.DeleteSessionRequest) (acp.DeleteSessionResponse, error) {
	a.appendTrace("delete_session", string(req.SessionId))
	return acp.DeleteSessionResponse{}, nil
}

func (a *mockACPAgent) ListSessions(_ context.Context, _ acp.ListSessionsRequest) (acp.ListSessionsResponse, error) {
	return acp.ListSessionsResponse{}, nil
}

func (a *mockACPAgent) Cancel(_ context.Context, req acp.CancelNotification) error {
	a.appendTrace("cancel", string(req.SessionId))
	a.mu.Lock()
	ch := a.cancelChs[req.SessionId]
	if ch == nil {
		ch = make(chan struct{})
		a.cancelChs[req.SessionId] = ch
	}
	select {
	case <-ch:
	default:
		close(ch)
	}
	a.mu.Unlock()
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
		if st, ok := a.sessions[req.SessionId]; ok {
			srvs = append([]acp.McpServer(nil), st.mcpServers...)
		}
		a.mu.Unlock()
		rawSrvs, _ := json.Marshal(srvs)
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText(string(rawSrvs)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil

	case promptText == "echo_pid":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText(fmt.Sprintf("PID=%d|SID=%s", os.Getpid(), req.SessionId)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil

	case promptText == "echo_add_dirs":
		a.mu.Lock()
		var dirs []string
		if st, ok := a.sessions[req.SessionId]; ok {
			dirs = append([]string(nil), st.additionalDirs...)
		}
		a.mu.Unlock()
		rawDirs, _ := json.Marshal(dirs)
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText(string(rawDirs)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil

	case strings.HasPrefix(promptText, "read_file:"):
		target := strings.TrimPrefix(promptText, "read_file:")
		readResp, err := a.conn.ReadTextFile(ctx, acp.ReadTextFileRequest{
			SessionId: req.SessionId,
			Path:      target,
		})
		if err != nil {
			_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
				SessionId: req.SessionId,
				Update:    acp.UpdateAgentMessageText("DENIED:" + err.Error()),
			})
		} else {
			_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
				SessionId: req.SessionId,
				Update:    acp.UpdateAgentMessageText("READ:" + readResp.Content),
			})
		}
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil

	case strings.HasPrefix(promptText, "write_file:"):
		payload := strings.TrimPrefix(promptText, "write_file:")
		target, content, _ := strings.Cut(payload, "|")
		_, err := a.conn.WriteTextFile(ctx, acp.WriteTextFileRequest{
			SessionId: req.SessionId,
			Path:      target,
			Content:   content,
		})
		if err != nil {
			_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
				SessionId: req.SessionId,
				Update:    acp.UpdateAgentMessageText("DENIED:" + err.Error()),
			})
		} else {
			_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
				SessionId: req.SessionId,
				Update:    acp.UpdateAgentMessageText("WRITTEN"),
			})
		}
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil

	case strings.HasPrefix(promptText, "approval_probe:"):
		tag := strings.TrimPrefix(promptText, "approval_probe:")
		permResp, err := a.conn.RequestPermission(ctx, acp.RequestPermissionRequest{
			SessionId: req.SessionId,
			ToolCall: acp.ToolCallUpdate{
				ToolCallId: acp.ToolCallId("tc-" + tag),
				Title:      acp.PatchSet("probe " + tag),
			},
			Options: []acp.PermissionOption{
				{OptionId: "opt_allow_once", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce},
				{OptionId: "opt_reject_once", Name: "Reject", Kind: acp.PermissionOptionKindRejectOnce},
			},
		})
		if err != nil {
			return acp.PromptResponse{}, err
		}
		verdict := "CANCELLED"
		if permResp.Outcome.Selected != nil {
			if permResp.Outcome.Selected.OptionId == "opt_allow_once" {
				verdict = "APPROVED:" + tag
			} else {
				verdict = "REJECTED:" + tag
			}
		}
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText(verdict),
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

	default:
		if resp, handled, err := a.handleExtendedPrompt(ctx, req.SessionId, promptText); handled {
			return resp, err
		}
	}

	_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: req.SessionId,
		Update:    acp.UpdateAgentMessageText("echo:" + promptText),
	})
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}

func (a *mockACPAgent) handleExtendedPrompt(ctx context.Context, sid acp.SessionId, promptText string) (acp.PromptResponse, bool, error) {
	switch {
	case promptText == "subagent_l1_lifecycle":
		subID := acp.SessionId("sub-l1-1")
		grandID := acp.SessionId("sub-l1-2")
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				SubagentUpdate: &acp.SessionSubagentUpdate{
					SessionUpdate: "subagent_update",
					SessionId:     subID,
					Title:         acp.PatchSet("Explorer"),
					Description:   acp.PatchSet("Inspect codebase"),
					State:         acp.PatchSet(acp.StateUpdate{Running: &acp.StateUpdateRunning{State: "running"}}),
					Capabilities:  acp.PatchSet(acp.SubagentSessionCapabilities{Cancel: &acp.SessionCancelCapabilities{}}),
				},
			},
		})
		// 嵌套子代理：由 subID 上报 grandID，应归口顶层父会话并记录 ParentSubagentID = subID。
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: subID,
			Update: acp.SessionUpdate{
				SubagentUpdate: &acp.SessionSubagentUpdate{
					SessionUpdate: "subagent_update",
					SessionId:     grandID,
					Title:         acp.PatchSet("NestedLeaf"),
					State:         acp.PatchSet(acp.StateUpdate{Running: &acp.StateUpdateRunning{State: "running"}}),
				},
			},
		})
		// 父 ToolCall 通过 ToolCallContent.Session 关联 subID。
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.StartToolCall(
				"tc-parent-spawn",
				"Delegate Explorer",
				acp.WithStartContent([]acp.ToolCallContent{
					{Session: &acp.ToolCallContentSession{SessionId: subID}},
				}),
			),
		})
		// 跨会话消息与分片。
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				SessionMessage: &acp.SessionUpdateSessionMessage{
					SessionUpdate:      "session_message",
					MessageId:          "sm-1",
					SenderSessionId:    acp.PatchSet(sid),
					RecipientSessionId: acp.PatchSet(subID),
					Content:            acp.PatchSet([]acp.ContentBlock{acp.TextBlock("scan files")}),
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				SessionMessageChunk: &acp.SessionUpdateSessionMessageChunk{
					SessionUpdate: "session_message_chunk",
					MessageId:     "sm-1",
					Content:       acp.TextBlock(" now"),
				},
			},
		})
		// 子代理独立思考、正文、工具与审批。
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: subID,
			Update:    acp.UpdateAgentThoughtText("child thinking"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: subID,
			Update:    acp.UpdateAgentMessageText("child output"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: subID,
			Update:    acp.StartToolCall("sub-tc-1", "sub_shell"),
		})
		cancelCh := a.cancelSignal(subID)
		permResp, err := a.conn.RequestPermission(ctx, acp.RequestPermissionRequest{
			SessionId: subID,
			ToolCall: acp.ToolCallUpdate{
				ToolCallId: "sub-tc-1",
				Title:      acp.PatchSet("child perm"),
			},
			Options: []acp.PermissionOption{
				{OptionId: "opt_allow_once", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce},
				{OptionId: "opt_reject_once", Name: "Reject", Kind: acp.PermissionOptionKindRejectOnce},
			},
		})
		if err != nil {
			return acp.PromptResponse{}, true, err
		}
		select {
		case <-cancelCh:
		case <-ctx.Done():
		}
		outcome := "selected"
		if permResp.Outcome.Cancelled != nil {
			outcome = "cancelled"
		}
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update:    acp.UpdateAgentMessageText("SUBAGENT_PERM:" + outcome),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case strings.HasPrefix(promptText, "subagent_declare_dirs:"):
		parts := strings.Split(strings.TrimPrefix(promptText, "subagent_declare_dirs:"), "|")
		subID, cwd, addDir := acp.SessionId(parts[0]), parts[1], parts[2]
		upd := &acp.SessionSubagentUpdate{
			SessionUpdate: "subagent_update",
			SessionId:     subID,
			State:         acp.PatchSet(acp.StateUpdate{Running: &acp.StateUpdateRunning{State: "running"}}),
		}
		if cwd != "" {
			upd.Cwd = acp.PatchSet(cwd)
		}
		if addDir != "" {
			upd.AdditionalDirectories = acp.PatchSet([]string{addDir})
		}
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update:    acp.SessionUpdate{SubagentUpdate: upd},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update:    acp.UpdateAgentMessageText("DECLARED:" + string(subID)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case strings.HasPrefix(promptText, "subagent_read:"):
		subID, target, _ := strings.Cut(strings.TrimPrefix(promptText, "subagent_read:"), "|")
		readResp, err := a.conn.ReadTextFile(ctx, acp.ReadTextFileRequest{
			SessionId: acp.SessionId(subID),
			Path:      target,
		})
		if err != nil {
			_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
				SessionId: sid,
				Update:    acp.UpdateAgentMessageText("DENIED:" + err.Error()),
			})
		} else {
			_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
				SessionId: sid,
				Update:    acp.UpdateAgentMessageText("READ:" + readResp.Content),
			})
		}
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case promptText == "subagent_l2_meta":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Meta:      acp.Meta{"claudeCode": json.RawMessage(`{"subagent":true}`)},
			Update:    acp.StartToolCall("tc-l2-outer", "Agent Outer"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				AgentMessageChunk: &acp.SessionUpdateAgentMessageChunk{
					SessionUpdate: "agent_message_chunk",
					Meta:          acp.Meta{"claudeCode": json.RawMessage(`{"parentToolUseId":"tc-l2-outer"}`)},
					Content:       acp.TextBlock("l2 nested text"),
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				ToolCall: &acp.SessionUpdateToolCall{
					SessionUpdate: "tool_call",
					ToolCallId:    "tc-l2-child",
					Title:         "read_file",
					Status:        acp.ToolCallStatusInProgress,
					Meta:          acp.Meta{"claudeCode": json.RawMessage(`{"parentToolUseId":"tc-l2-outer"}`)},
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				ToolCallUpdate: &acp.SessionToolCallUpdate{
					SessionUpdate: "tool_call_update",
					ToolCallId:    "tc-l2-outer",
					Meta:          acp.PatchSet(acp.Meta{"claudeCode": json.RawMessage(`{"subagent":true}`)}),
					Status:        acp.PatchSet(acp.ToolCallStatusCompleted),
					RawOutput:     acp.PatchSet(json.RawMessage(`"done"`)),
				},
			},
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case promptText == "subagent_l1_suppresses_l2":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				SubagentUpdate: &acp.SessionSubagentUpdate{
					SessionUpdate: "subagent_update",
					SessionId:     "sub-l1-real",
					Title:         acp.PatchSet("Native"),
					State:         acp.PatchSet(acp.StateUpdate{Running: &acp.StateUpdateRunning{State: "running"}}),
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Meta:      acp.Meta{"claudeCode": json.RawMessage(`{"subagent":true}`)},
			Update:    acp.StartToolCall("tc-suppressed", "SuppressedMeta"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				AgentMessageChunk: &acp.SessionUpdateAgentMessageChunk{
					SessionUpdate: "agent_message_chunk",
					Meta:          acp.Meta{"claudeCode": json.RawMessage(`{"parentToolUseId":"tc-suppressed"}`)},
					Content:       acp.TextBlock("plain text after l1"),
				},
			},
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case promptText == "subagent_l3_heuristic":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update:    acp.StartToolCall("tc-l3-1", "spawn_agent"),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case promptText == "unknown_session_update":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: "unannounced-ghost-999",
			Update:    acp.UpdateAgentMessageText("GHOST_LEAK"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update:    acp.UpdateAgentMessageText("PARENT_CLEAN"),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case promptText == "subagent_early_updates_before_announce":
		earlyChild := acp.SessionId("sub-early-1")
		// 先发送子代理思考、工具调用与文本增量（此时 subagent_update 尚未到达）
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: earlyChild,
			Update:    acp.UpdateAgentThoughtText("early thinking"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: earlyChild,
			Update:    acp.StartToolCall("early-tc-1", "read_file"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: earlyChild,
			Update: acp.SessionUpdate{
				ToolCallUpdate: &acp.SessionToolCallUpdate{
					SessionUpdate: "tool_call_update",
					ToolCallId:    "early-tc-1",
					Status:        acp.PatchSet(acp.ToolCallStatusCompleted),
					RawOutput:     acp.PatchSet(json.RawMessage(`"file ok"`)),
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: earlyChild,
			Update:    acp.UpdateAgentMessageText("early text"),
		})
		// 随后再发送 subagent_update 正式宣告该子代理
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				SubagentUpdate: &acp.SessionSubagentUpdate{
					SessionUpdate: "subagent_update",
					SessionId:     earlyChild,
					Title:         acp.PatchSet("EarlyWorker"),
					State:         acp.PatchSet(acp.StateUpdate{Running: &acp.StateUpdateRunning{State: "running"}}),
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: earlyChild,
			Update:    acp.UpdateAgentMessageText(" and late text"),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case promptText == "subagent_meta_then_late_l1_link":
		// 先激活 nativeSubagentsActive
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				SubagentUpdate: &acp.SessionSubagentUpdate{
					SessionUpdate: "subagent_update",
					SessionId:     "sub-other-1",
					Title:         acp.PatchSet("Other"),
					State:         acp.PatchSet(acp.StateUpdate{Running: &acp.StateUpdateRunning{State: "running"}}),
				},
			},
		})
		// 发起父工具 tc-race-1（此时尚无 SessionReference）
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Meta:      acp.Meta{"claudeCode": json.RawMessage(`{"subagent":true}`)},
			Update:    acp.StartToolCall("tc-race-1", "Agent"),
		})
		// 子代理的思考/工具/文本带着 parentToolUseId 先到达（映射未就绪）
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				AgentThoughtChunk: &acp.SessionUpdateAgentThoughtChunk{
					SessionUpdate: "agent_thought_chunk",
					Meta:          acp.Meta{"claudeCode": json.RawMessage(`{"parentToolUseId":"tc-race-1"}`)},
					Content:       acp.TextBlock("race thought"),
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Meta:      acp.Meta{"claudeCode": json.RawMessage(`{"parentToolUseId":"tc-race-1"}`)},
			Update:    acp.StartToolCall("tc-race-inner", "grep"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				AgentMessageChunk: &acp.SessionUpdateAgentMessageChunk{
					SessionUpdate: "agent_message_chunk",
					Meta:          acp.Meta{"claudeCode": json.RawMessage(`{"parentToolUseId":"tc-race-1"}`)},
					Content:       acp.TextBlock("race text before link"),
				},
			},
		})
		// 随后 ToolCallUpdate 携带 SessionReference 建立真实 L1 关联
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				ToolCallUpdate: &acp.SessionToolCallUpdate{
					SessionUpdate: "tool_call_update",
					ToolCallId:    "tc-race-1",
					Content: acp.PatchSet([]acp.ToolCallContent{
						{Session: &acp.ToolCallContentSession{Type: "session", SessionId: "sub-race-l1"}},
					}),
				},
			},
		})
		// 建立映射后的后续事件自动归入 sub-race-l1
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				AgentMessageChunk: &acp.SessionUpdateAgentMessageChunk{
					SessionUpdate: "agent_message_chunk",
					Meta:          acp.Meta{"claudeCode": json.RawMessage(`{"parentToolUseId":"tc-race-1"}`)},
					Content:       acp.TextBlock("race text after link"),
				},
			},
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case strings.HasPrefix(promptText, "elicitation_url_wait_complete:"):
		parts := strings.Split(strings.TrimPrefix(promptText, "elicitation_url_wait_complete:"), "|")
		subID, elID, targetURL := acp.SessionId(parts[0]), acp.ElicitationId(parts[1]), parts[2]
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				SubagentUpdate: &acp.SessionSubagentUpdate{
					SessionUpdate: "subagent_update",
					SessionId:     subID,
					Title:         acp.PatchSet("OAuthSub"),
					State:         acp.PatchSet(acp.StateUpdate{Running: &acp.StateUpdateRunning{State: "running"}}),
				},
			},
		})
		resp, err := a.conn.CreateElicitation(ctx, acp.CreateElicitationRequest{
			Url: &acp.CreateElicitationUrl{
				Mode:          "url",
				ElicitationId: elID,
				Message:       "Complete login",
				Url:           targetURL,
				Session:       &acp.ElicitationSessionScope{SessionId: subID},
			},
		})
		if err != nil {
			return acp.PromptResponse{}, true, err
		}
		action := elicitationAction(resp)
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update:    acp.UpdateAgentMessageText("ELICIT_URL:" + action),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case strings.HasPrefix(promptText, "complete_elicitation:"):
		elID := acp.ElicitationId(strings.TrimPrefix(promptText, "complete_elicitation:"))
		_ = a.conn.CompleteElicitation(ctx, acp.CompleteElicitationNotification{ElicitationId: elID})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update:    acp.UpdateAgentMessageText("COMPLETED_SENT:" + string(elID)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case promptText == "elicitation_request_scope":
		reqNum := acp.RequestIdNumber(99)
		resp, err := a.conn.CreateElicitation(ctx, acp.CreateElicitationRequest{
			Form: &acp.CreateElicitationForm{
				Mode:            "form",
				Message:         "Need global token",
				RequestedSchema: acp.ElicitationSchema{Type: "object"},
				Request:         &acp.ElicitationRequestScope{RequestId: acp.RequestId{Number: &reqNum}},
			},
		})
		if err != nil {
			return acp.PromptResponse{}, true, err
		}
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update:    acp.UpdateAgentMessageText("REQ_SCOPE:" + elicitationAction(resp)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case strings.HasPrefix(promptText, "elicitation_url_check:"):
		targetURL := strings.TrimPrefix(promptText, "elicitation_url_check:")
		resp, err := a.conn.CreateElicitation(ctx, acp.CreateElicitationRequest{
			Url: &acp.CreateElicitationUrl{
				Mode:          "url",
				ElicitationId: "el-check",
				Message:       "Open URL",
				Url:           targetURL,
				Session:       &acp.ElicitationSessionScope{SessionId: sid},
			},
		})
		if err != nil {
			return acp.PromptResponse{}, true, err
		}
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update:    acp.UpdateAgentMessageText("URL_CHECK:" + elicitationAction(resp)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case promptText == "elicitation_form":
		resp, err := a.conn.CreateElicitation(ctx, acp.CreateElicitationRequest{
			Form: &acp.CreateElicitationForm{
				Mode:            "form",
				Message:         "Configure deploy",
				RequestedSchema: acp.ElicitationSchema{Type: "object"},
				Session:         &acp.ElicitationSessionScope{SessionId: sid},
			},
		})
		if err != nil {
			return acp.PromptResponse{}, true, err
		}
		raw, _ := json.Marshal(resp)
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update:    acp.UpdateAgentMessageText("FORM_RESULT:" + string(raw)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case promptText == "baseline_compaction":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				UsageUpdate: &acp.SessionUsageUpdate{
					SessionUpdate: "usage_update",
					Used:          50_000,
					Size:          100_000,
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				CompactionUpdate: &acp.SessionCompactionUpdate{
					SessionUpdate: "compaction_update",
					CompactionId:  "cmp-1",
					Status:        acp.CompactionStatusInProgress,
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				CompactionSummaryChunk: &acp.SessionUpdateCompactionSummaryChunk{
					SessionUpdate: "compaction_summary_chunk",
					CompactionId:  "cmp-1",
					Content:       acp.TextBlock("part1 "),
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				CompactionSummaryChunk: &acp.SessionUpdateCompactionSummaryChunk{
					SessionUpdate: "compaction_summary_chunk",
					CompactionId:  "cmp-1",
					Content:       acp.TextBlock("part2"),
				},
			},
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				CompactionUpdate: &acp.SessionCompactionUpdate{
					SessionUpdate: "compaction_update",
					CompactionId:  "cmp-1",
					Status:        acp.CompactionStatusCompleted,
				},
			},
		})
		// 同回合发送旧式关键词 Notice，必须被抑制不再二次触发 UsageUpdated(Compacted:true)。
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				Notice: &acp.SessionUpdateNotice{
					SessionUpdate: "notice",
					Severity:      acp.NoticeSeverityInfo,
					Title:         "Context compacted completed",
				},
			},
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil

	case promptText == "baseline_commands":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: sid,
			Update: acp.SessionUpdate{
				AvailableCommandsUpdate: &acp.SessionAvailableCommandsUpdate{
					SessionUpdate: "available_commands_update",
					AvailableCommands: []acp.AvailableCommand{
						{
							Name:        "review",
							Description: "Review code",
							Input: &acp.AvailableCommandInput{
								Unstructured: &acp.UnstructuredCommandInput{Hint: "<target>"},
							},
						},
					},
				},
			},
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, true, nil
	}
	return acp.PromptResponse{}, false, nil
}

func elicitationAction(resp acp.CreateElicitationResponse) string {
	switch {
	case resp.Accept != nil:
		return resp.Accept.Action
	case resp.Decline != nil:
		return resp.Decline.Action
	case resp.Cancel != nil:
		return resp.Cancel.Action
	default:
		return "unknown"
	}
}
