package mcpbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type stubComputerBackend struct {
	mu           sync.Mutex
	verifyErr    error
	expectedAuth *contracts.MCPCallAuthContext
	outcome      contracts.ComputerToolCallOutcome
	execErr      error
	calls        []contracts.ComputerToolCallParams
}

func (b *stubComputerBackend) Status(_ context.Context, _ contracts.MCPCallAuthContext) contracts.ComputerStatusSummary {
	return contracts.ComputerStatusSummary{}
}

func (b *stubComputerBackend) VerifyTurnCaller(_ context.Context, auth contracts.MCPCallAuthContext) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.verifyErr != nil {
		return b.verifyErr
	}
	if b.expectedAuth != nil && *b.expectedAuth != auth {
		return contracts.ErrComputerCallerUnauthorized
	}
	return nil
}

func (b *stubComputerBackend) ExecuteOperation(_ context.Context, params contracts.ComputerToolCallParams) (contracts.ComputerToolCallOutcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, params)
	if b.execErr != nil {
		return b.outcome, b.execErr
	}
	return b.outcome, nil
}

func (b *stubComputerBackend) InvalidatePreparedForSession(string, string) {}
func (b *stubComputerBackend) RevokeTurn(context.Context, string, string, string) {
}
func (b *stubComputerBackend) RevokeSession(context.Context, string, string) {}
func (b *stubComputerBackend) RevokeAll(context.Context, string)             {}

type stubComputerCfg struct {
	contracts.ConfigManager
	enabled       bool
	imagesEnabled bool
}

func (c *stubComputerCfg) Settings(context.Context) (*contracts.SettingsConfig, error) {
	e := c.enabled
	img := c.imagesEnabled
	return &contracts.SettingsConfig{
		ComputerUse: &contracts.ComputerUseConfig{
			Enabled:       &e,
			ImagesEnabled: &img,
		},
	}, nil
}

func (c *stubComputerCfg) ConfigSummary(context.Context) (*corev1.GetConfigSummaryResponse, error) {
	e := c.enabled
	img := c.imagesEnabled
	return &corev1.GetConfigSummaryResponse{
		ComputerUseEnabled:       &e,
		ComputerUseImagesEnabled: &img,
	}, nil
}

func callMCPJSONRPC(t *testing.T, endpoint, token string, id int, method string, params any) map[string]any {
	t.Helper()
	bodyBytes, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		t.Fatalf("marshal jsonrpc: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP Do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return out
}

func TestComputerToolProvider_ScopeTokenIsolationAndServerC2(t *testing.T) {
	cfg := &stubComputerCfg{enabled: true, imagesEnabled: true}
	binding := contracts.ComputerTurnTokenBinding{
		SessionID:            "sess-1",
		TurnID:               "turn-1",
		LeaseID:              "lease-1",
		ConnectionGeneration: 2,
		ControlEpoch:         7,
		Caller:               "bamboo_top_level",
		HarnessKind:          "bamboo",
	}
	expectedAuth := contracts.MCPCallAuthContext{
		Scope:                contracts.MCPTokenScopeComputerTurn,
		SessionID:            binding.SessionID,
		TurnID:               binding.TurnID,
		LeaseID:              binding.LeaseID,
		ConnectionGeneration: binding.ConnectionGeneration,
		ControlEpoch:         binding.ControlEpoch,
		Caller:               binding.Caller,
	}
	backend := &stubComputerBackend{
		expectedAuth: &expectedAuth,
		outcome: contracts.ComputerToolCallOutcome{
			Delivery:   contracts.ComputerDeliveryDispatched,
			ResultJSON: `{"ok":true}`,
		},
	}

	prov, err := NewComputerToolProvider(ComputerToolProviderOptions{
		Backend:       backend,
		ConfigManager: cfg,
	})
	if err != nil {
		t.Fatalf("NewComputerToolProvider: %v", err)
	}

	router := NewRouter()
	// 同时注册普通静态工具与 YOLO 钩子，确认逐轮工具不经由 approvalHook 自动放行。
	approvalCalled := false
	router.SetApprovalHook(func(context.Context, contracts.MCPToolCallRequest, contracts.MCPToolDefinition) (bool, string, error) {
		approvalCalled = true
		return true, "", nil
	})
	if err := router.RegisterTool(contracts.MCPToolDefinition{
		Name:            "regular_workspace_ping",
		InputSchemaJSON: `{"type":"object"}`,
	}, func(context.Context, contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
		return contracts.MCPToolCallResult{Content: "pong"}, nil
	}); err != nil {
		t.Fatalf("RegisterTool: %v", err)
	}
	if err := router.RegisterProvider(ToolProviderEntry{
		Name:     "computer",
		Prefix:   ComputerToolPrefix,
		Provider: prov,
		Executor: prov,
	}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}

	srv, err := NewServer(ServerOptions{Router: router})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	// 1. 常规会话 Token 绝不可见也不得盲调 verdor_computer_* 工具，且发行/吊销逐轮 Token 绝不覆写常规 Token！
	sessSpec, err := srv.IssueSession("sess-1")
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}
	turnCred, err := srv.IssueComputerTurnToken(binding)
	if err != nil {
		t.Fatalf("IssueComputerTurnToken: %v", err)
	}
	if turnCred.Token == sessSpec.Token {
		t.Fatal("computer turn token must be distinct from session token")
	}

	listSess := callMCPJSONRPC(t, srv.EndpointURL(), sessSpec.Token, 1, "tools/list", map[string]any{})
	toolsSess := listSess["result"].(map[string]any)["tools"].([]any)
	if len(toolsSess) != 1 || toolsSess[0].(map[string]any)["name"] != "regular_workspace_ping" {
		t.Fatalf("session token should only see regular tool, got %+v", toolsSess)
	}
	blindCall := callMCPJSONRPC(t, srv.EndpointURL(), sessSpec.Token, 2, "tools/call", map[string]any{
		"name":      "verdor_computer_status",
		"arguments": map[string]any{},
	})
	if blindCall["error"] == nil {
		t.Fatalf("expected error calling verdor_computer_status with regular session token, got %+v", blindCall)
	}

	// 2. 逐轮 Token 可见并可执行 7 个 verdor_computer_* 工具，且不暴露 regular_workspace_ping，且不触发 approvalHook。
	listTurn := callMCPJSONRPC(t, srv.EndpointURL(), turnCred.Token, 3, "tools/list", map[string]any{})
	toolsTurn := listTurn["result"].(map[string]any)["tools"].([]any)
	if len(toolsTurn) != 7 {
		t.Fatalf("expected 7 computer tools for turn token, got %d: %+v", len(toolsTurn), toolsTurn)
	}
	for _, rawTool := range toolsTurn {
		name := rawTool.(map[string]any)["name"].(string)
		if !strings.HasPrefix(name, ComputerToolPrefix) {
			t.Fatalf("unexpected non-computer tool %q in turn token list", name)
		}
	}
	turnCallOK := callMCPJSONRPC(t, srv.EndpointURL(), turnCred.Token, 4, "tools/call", map[string]any{
		"name":      "verdor_computer_status",
		"arguments": map[string]any{},
	})
	if turnCallOK["error"] != nil {
		t.Fatalf("unexpected error on authorized verdor_computer_status: %+v", turnCallOK)
	}
	if approvalCalled {
		t.Fatal("Router.approvalHook must NOT run for RequiresApproval=false computer tools")
	}

	// 3. 吊销逐轮 Token 后仅逐轮 Token 失效（返回 401），常规会话 Token 依然有效！
	srv.RevokeComputerTurnToken("sess-1", "turn-1")
	req, _ := http.NewRequest(http.MethodPost, srv.EndpointURL(), strings.NewReader(`{"jsonrpc":"2.0","id":5,"method":"tools/list","params":{}}`))
	req.Header.Set("Authorization", "Bearer "+turnCred.Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do revoked turn token: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 after RevokeComputerTurnToken, got %d", resp.StatusCode)
	}

	stillAlive := callMCPJSONRPC(t, srv.EndpointURL(), sessSpec.Token, 6, "tools/call", map[string]any{
		"name":      "regular_workspace_ping",
		"arguments": map[string]any{},
	})
	if stillAlive["error"] != nil {
		t.Fatalf("regular session token was unexpectedly affected by computer turn revocation: %+v", stillAlive)
	}
}

func TestComputerToolProvider_StrictSchemaAndImageGates(t *testing.T) {
	cfg := &stubComputerCfg{enabled: true, imagesEnabled: false}
	auth := contracts.MCPCallAuthContext{
		Scope:                contracts.MCPTokenScopeComputerTurn,
		SessionID:            "sess-schema",
		TurnID:               "turn-schema",
		LeaseID:              "lease-schema",
		ConnectionGeneration: 1,
		ControlEpoch:         1,
		Caller:               "bamboo_top_level",
	}
	backend := &stubComputerBackend{
		expectedAuth: &auth,
		outcome: contracts.ComputerToolCallOutcome{
			Delivery:      contracts.ComputerDeliveryDispatched,
			ResultJSON:    `{"snapshot":"snap-1"}`,
			ImagePNG:      bytes.Repeat([]byte{0x89}, 16),
			ImageMimeType: "image/png",
		},
	}
	prov, err := NewComputerToolProvider(ComputerToolProviderOptions{
		Backend:       backend,
		ConfigManager: cfg,
	})
	if err != nil {
		t.Fatalf("NewComputerToolProvider: %v", err)
	}
	ctx := contracts.WithMCPCallAuth(context.Background(), auth)

	// 1. status / list_windows / release 拒绝任何非空字段。
	for _, tool := range []string{"verdor_computer_status", "verdor_computer_list_windows", "verdor_computer_release"} {
		for _, badArgs := range []string{`{"session_id":"s"}`, `{"pid":123}`, `{"window_id":"w1"}`, `{"force":true}`, `null`, `[]`} {
			res, callErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
				SessionID:     auth.SessionID,
				ToolName:      tool,
				ArgumentsJSON: badArgs,
				Auth:          &auth,
			})
			if !errors.Is(callErr, contracts.ErrInvalidArgument) || !res.IsError {
				t.Fatalf("%s with %s expected ErrInvalidArgument, got res=%+v err=%v", tool, badArgs, res, callErr)
			}
		}
	}

	// 1b. select_window 与 open_app 严格校验必填字段与未知字段。
	for _, badSel := range []string{`{}`, `{"window_title":"only title"}`, `{"target_id":"w1","extra":1}`} {
		if _, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     auth.SessionID,
			ToolName:      "verdor_computer_select_window",
			ArgumentsJSON: badSel,
			Auth:          &auth,
		}); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("select_window with %s expected ErrInvalidArgument, got %v", badSel, err)
		}
	}
	for _, badOpen := range []string{`{}`, `{"app_name":"Notes","cmd":"rm -rf /"}`} {
		if _, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     auth.SessionID,
			ToolName:      "verdor_computer_open_app",
			ArgumentsJSON: badOpen,
			Auth:          &auth,
		}); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("open_app with %s expected ErrInvalidArgument, got %v", badOpen, err)
		}
	}
	if res, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     auth.SessionID,
		ToolName:      "verdor_computer_select_window",
		ArgumentsJSON: `{"app_name":"Notes","window_title":"Draft"}`,
		Auth:          &auth,
	}); err != nil || res.IsError {
		t.Fatalf("expected valid select_window to succeed, got res=%+v err=%v", res, err)
	}
	if res, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     auth.SessionID,
		ToolName:      "verdor_computer_open_app",
		ArgumentsJSON: `{"app_id":"com.apple.Notes"}`,
		Auth:          &auth,
	}); err != nil || res.IsError {
		t.Fatalf("expected valid open_app to succeed, got res=%+v err=%v", res, err)
	}

	// 2. observe 未知字段被拒。
	if _, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     auth.SessionID,
		ToolName:      "verdor_computer_observe",
		ArgumentsJSON: `{"image":true,"pid":1}`,
		Auth:          &auth,
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for observe unknown field, got %v", err)
	}

	// 3. act 严格白名单校验。
	badActCases := []string{
		`{"snapshot":"s1","ref":"r1","action":"click"}`,
		`{"snapshot":"s1","ref":"r1","action":"press","value":"x"}`,
		`{"snapshot":"s1","ref":"r1","action":"set_value"}`,
		`{"snapshot":"s1","ref":"r1","action":"press","x":10,"y":20}`,
		`{"snapshot":"s1","ref":"r1","action":"press","actions":[]}`,
		`{"snapshot":"","ref":"r1","action":"press"}`,
	}
	for _, badArgs := range badActCases {
		if _, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     auth.SessionID,
			ToolName:      "verdor_computer_act",
			ArgumentsJSON: badArgs,
			Auth:          &auth,
		}); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("act with %s expected ErrInvalidArgument, got %v", badArgs, err)
		}
	}

	// 4. images_enabled=false 时，observe{image:true} 不向下游请求图，且仅返回文本+原因。
	resNoImg, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     auth.SessionID,
		ToolName:      "verdor_computer_observe",
		ArgumentsJSON: `{"image":true}`,
		Auth:          &auth,
	})
	if err != nil {
		t.Fatalf("observe with images disabled unexpected error: %v", err)
	}
	if backend.calls[len(backend.calls)-1].IncludeImage {
		t.Fatal("expected IncludeImage=false when computer_use_images_enabled=false")
	}
	for _, blk := range resNoImg.Contents {
		if blk.Type == "image" {
			t.Fatal("did not expect image content block when computer_use_images_enabled=false")
		}
	}
	if !strings.Contains(resNoImg.Content, "computer_use_images_enabled is disabled") {
		t.Fatalf("expected explanation in content, got %q", resNoImg.Content)
	}

	// 5. images_enabled=true 且 <= 1 MiB 时嵌入 image 块；> 1 MiB 时拒绝嵌入图像并解释原因。
	cfg.imagesEnabled = true
	resOKImg, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     auth.SessionID,
		ToolName:      "verdor_computer_observe",
		ArgumentsJSON: `{"image":true}`,
		Auth:          &auth,
	})
	if err != nil {
		t.Fatalf("observe with small approved image failed: %v", err)
	}
	foundImage := false
	for _, blk := range resOKImg.Contents {
		if blk.Type == "image" && blk.MimeType == "image/png" && blk.Data != "" {
			foundImage = true
		}
	}
	if !foundImage {
		t.Fatalf("expected embedded image block, got %+v", resOKImg.Contents)
	}

	// 超过 1 MiB + 1 byte。
	backend.outcome.ImagePNG = make([]byte, maxComputerRawImageBytes+1)
	resTooBig, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     auth.SessionID,
		ToolName:      "verdor_computer_observe",
		ArgumentsJSON: `{"image":true}`,
		Auth:          &auth,
	})
	if err != nil {
		t.Fatalf("observe oversize image unexpected error: %v", err)
	}
	for _, blk := range resTooBig.Contents {
		if blk.Type == "image" {
			t.Fatal("oversize image > 1 MiB must NOT be embedded")
		}
	}
	if !strings.Contains(resTooBig.Content, "exceeds") {
		t.Fatalf("expected size limit reason in text, got %q", resTooBig.Content)
	}
}

func TestComputerToolProvider_ExternalTopLevelSessionScopeAccess(t *testing.T) {
	cfg := &stubComputerCfg{enabled: true, imagesEnabled: true}
	backend := &stubComputerBackend{
		verifyErr: contracts.ErrComputerCallerUnauthorized,
		outcome: contracts.ComputerToolCallOutcome{
			Delivery:   contracts.ComputerDeliveryNotDispatched,
			ResultJSON: `{"ok":true}`,
		},
	}
	prov, err := NewComputerToolProvider(ComputerToolProviderOptions{
		Backend:       backend,
		ConfigManager: cfg,
		AllowSessionScopeAccess: func(_ context.Context, sessionID string) bool {
			return sessionID == "sess-acp-top"
		},
	})
	if err != nil {
		t.Fatalf("NewComputerToolProvider: %v", err)
	}

	// 1. 允许的外部顶层会话：tools/list 可发现 7 个工具，CallTool 仍受 VerifyTurnCaller 校验约束。
	extAuth := contracts.MCPCallAuthContext{
		Scope:     contracts.MCPTokenScopeSession,
		SessionID: "sess-acp-top",
	}
	extCtx := contracts.WithMCPCallAuth(context.Background(), extAuth)
	defs, err := prov.ListTools(extCtx, "sess-acp-top")
	if err != nil || len(defs) != 7 {
		t.Fatalf("expected 7 computer tools visible to external top-level session, got len=%d err=%v", len(defs), err)
	}
	if _, callErr := prov.CallTool(extCtx, contracts.MCPToolCallRequest{
		SessionID:     "sess-acp-top",
		ToolName:      "verdor_computer_status",
		ArgumentsJSON: "{}",
		Auth:          &extAuth,
	}); !errors.Is(callErr, contracts.ErrComputerCallerUnauthorized) {
		t.Fatalf("expected fail-closed ErrComputerCallerUnauthorized outside authorized turn, got %v", callErr)
	}

	// 2. 进入活跃受控轮次后（VerifyTurnCaller 返回 nil），CallTool 放行。
	backend.verifyErr = nil
	res, callErr := prov.CallTool(extCtx, contracts.MCPToolCallRequest{
		SessionID:     "sess-acp-top",
		ToolName:      "verdor_computer_status",
		ArgumentsJSON: "{}",
		Auth:          &extAuth,
	})
	if callErr != nil || res.IsError {
		t.Fatalf("expected authorized external session call to succeed, got res=%+v err=%v", res, callErr)
	}

	// 3. 未放行的会话（如 Bamboo 常规会话或子会话）不可见也不可调。
	deniedAuth := contracts.MCPCallAuthContext{
		Scope:     contracts.MCPTokenScopeSession,
		SessionID: "sess-sub-or-bamboo",
	}
	deniedCtx := contracts.WithMCPCallAuth(context.Background(), deniedAuth)
	if defsDenied, _ := prov.ListTools(deniedCtx, "sess-sub-or-bamboo"); len(defsDenied) != 0 {
		t.Fatalf("expected 0 computer tools for non-allowed session, got %d", len(defsDenied))
	}
	if _, deniedErr := prov.CallTool(deniedCtx, contracts.MCPToolCallRequest{
		SessionID:     "sess-sub-or-bamboo",
		ToolName:      "verdor_computer_status",
		ArgumentsJSON: "{}",
		Auth:          &deniedAuth,
	}); !errors.Is(deniedErr, contracts.ErrComputerCallerUnauthorized) {
		t.Fatalf("expected ErrComputerCallerUnauthorized for non-allowed session, got %v", deniedErr)
	}
}

func TestComputerToolProvider_UniversalWindowActionsSchemaValidation(t *testing.T) {
	cfg := &stubComputerCfg{enabled: true, imagesEnabled: true}
	auth := contracts.MCPCallAuthContext{
		Scope:     contracts.MCPTokenScopeSession,
		SessionID: "sess-universal",
	}
	backend := &stubComputerBackend{
		outcome: contracts.ComputerToolCallOutcome{
			Delivery:   contracts.ComputerDeliveryDispatched,
			ResultJSON: `{"ok":true,"delivery":"dispatched"}`,
		},
	}
	prov, err := NewComputerToolProvider(ComputerToolProviderOptions{
		Backend:       backend,
		ConfigManager: cfg,
		AllowSessionScopeAccess: func(_ context.Context, sid string) bool {
			return sid == "sess-universal"
		},
	})
	if err != nil {
		t.Fatalf("NewComputerToolProvider: %v", err)
	}
	ctx := contracts.WithMCPCallAuth(context.Background(), auth)

	// 合法通用单窗视觉与键盘动作均应放行
	goodCases := []string{
		`{"snapshot":"s1","action":"click","ratio_x":0.5,"ratio_y":0.25}`,
		`{"snapshot":"s1","action":"click","ratio_x":0.8,"ratio_y":0.1,"button":"right","clicks":2}`,
		`{"snapshot":"s1","action":"scroll","ratio_x":0.5,"ratio_y":0.5,"delta_y":-240}`,
		`{"snapshot":"s1","action":"type","value":"ray"}`,
		`{"snapshot":"s1","action":"type","value":"ray","ratio_x":0.3,"ratio_y":0.06}`,
		`{"snapshot":"s1","action":"key","key":"enter"}`,
		`{"snapshot":"s1","action":"key","key":"cmd+f"}`,
	}
	for _, raw := range goodCases {
		res, callErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     auth.SessionID,
			ToolName:      "verdor_computer_act",
			ArgumentsJSON: raw,
			Auth:          &auth,
		})
		if callErr != nil || res.IsError {
			t.Fatalf("expected valid universal act %s to succeed, got res=%+v err=%v", raw, res, callErr)
		}
	}

	// 越界坐标、危险热键、缺参、混传字段均必须被拒
	badCases := []string{
		`{"snapshot":"s1","action":"click","ratio_x":1.2,"ratio_y":0.5}`,
		`{"snapshot":"s1","action":"click","ratio_x":-0.1,"ratio_y":0.5}`,
		`{"snapshot":"s1","action":"click","ratio_x":0.5,"ratio_y":0.5,"clicks":3}`,
		`{"snapshot":"s1","action":"click","ratio_x":0.5,"ratio_y":0.5,"ref":"r1"}`,
		`{"snapshot":"s1","action":"scroll","ratio_x":0.5,"ratio_y":0.5,"delta_x":0,"delta_y":0}`,
		`{"snapshot":"s1","action":"type","value":""}`,
		`{"snapshot":"s1","action":"type","value":"ray","ratio_x":0.3}`,
		`{"snapshot":"s1","action":"key","key":"cmd+q"}`,
		`{"snapshot":"s1","action":"key","key":"cmd+tab"}`,
		`{"snapshot":"s1","action":"key","key":"cmd+opt+esc"}`,
	}
	for _, raw := range badCases {
		if _, callErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     auth.SessionID,
			ToolName:      "verdor_computer_act",
			ArgumentsJSON: raw,
			Auth:          &auth,
		}); !errors.Is(callErr, contracts.ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for bad universal act %s, got %v", raw, callErr)
		}
	}
}
