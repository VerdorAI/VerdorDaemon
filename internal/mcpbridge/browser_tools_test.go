package mcpbridge

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type stubBrowserBackend struct {
	mu          sync.Mutex
	status      contracts.BrowserControlStatusSummary
	lastReq     contracts.BrowserCommandRequest
	resp        contracts.BrowserCommandResponse
	err         error
	executeHits int
}

func (b *stubBrowserBackend) ExecuteCommand(_ context.Context, req contracts.BrowserCommandRequest) (contracts.BrowserCommandResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lastReq = req
	b.executeHits++
	return b.resp, b.err
}

func (b *stubBrowserBackend) Status(_ context.Context, _ string) contracts.BrowserControlStatusSummary {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.status
}

func (b *stubBrowserBackend) UpdateTabControl(_ context.Context, _, _, _ string) (contracts.BrowserTabBinding, error) {
	return contracts.BrowserTabBinding{}, nil
}

func (b *stubBrowserBackend) StandbySession(_ context.Context, _, _ string) {}
func (b *stubBrowserBackend) ReleaseSession(_ context.Context, _ string)    {}
func (b *stubBrowserBackend) RevokeAll(_ context.Context, _ string)      {}

type stubBrowserCfg struct {
	contracts.ConfigManager
	enabled bool
	fullCDP bool
	domains []string
}

func (c *stubBrowserCfg) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	e := c.enabled
	f := c.fullCDP
	var domPtr *[]string
	if c.domains != nil {
		cp := append([]string(nil), c.domains...)
		domPtr = &cp
	}
	return &contracts.SettingsConfig{
		Browser: &contracts.BrowserConfig{
			BrowserUseEnabled:       &e,
			EnableFullCDPAccess:     &f,
			BrowserUseAllowedDomain: domPtr,
		},
	}, nil
}

func TestBrowserToolProvider_ToggleVisibilityAndSchemeGuard(t *testing.T) {
	backend := &stubBrowserBackend{
		status: contracts.BrowserControlStatusSummary{DesktopClientAvailable: true, BrowserUseEnabled: true},
		resp:   contracts.BrowserCommandResponse{OK: true, ResultJSON: `{"title":"ok"}`},
	}
	cfg := &stubBrowserCfg{enabled: false, fullCDP: false}
	p, err := NewBrowserToolProvider(BrowserToolProviderOptions{
		Backend:       backend,
		ConfigManager: cfg,
	})
	if err != nil {
		t.Fatalf("NewBrowserToolProvider: %v", err)
	}

	// 总开关关闭时：工具列表为空且调用被硬拒绝。
	defs, err := p.ListTools(context.Background(), "s1")
	if err != nil || len(defs) != 0 {
		t.Fatalf("expected 0 tools when disabled, got %d err=%v", len(defs), err)
	}
	if _, err := p.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID: "s1", ToolName: "verdor_browser_list_tabs",
	}); !errors.Is(err, contracts.ErrBrowserUseDisabled) {
		t.Fatalf("expected ErrBrowserUseDisabled, got %v", err)
	}

	// 开启总开关（默认关闭 L3）：暴露 20 个基础工具，不含 cdp_command。
	cfg.enabled = true
	defs, err = p.ListTools(context.Background(), "s1")
	if err != nil || len(defs) != 20 {
		t.Fatalf("expected 20 base tools, got %d err=%v", len(defs), err)
	}
	for _, d := range defs {
		if d.Name == "verdor_browser_cdp_command" {
			t.Fatalf("cdp_command must not be exposed when enable_full_cdp_access=false")
		}
		if d.Name == "verdor_browser_open" && !strings.Contains(d.InputSchemaJSON, `"control"`) {
			t.Fatalf("verdor_browser_open schema must expose control parameter: %s", d.InputSchemaJSON)
		}
		if d.Name == "verdor_browser_close_tab" && !strings.Contains(d.InputSchemaJSON, `"keep_open"`) {
			t.Fatalf("verdor_browser_close_tab schema must expose keep_open parameter: %s", d.InputSchemaJSON)
		}
	}

	// 危险协议硬拒绝。
	for _, badURL := range []string{"file:///etc/passwd", "javascript:alert(1)", "chrome://settings", "data:text/html,hi"} {
		res, err := p.CallTool(context.Background(), contracts.MCPToolCallRequest{
			SessionID:     "s1",
			ToolName:      "verdor_browser_navigate",
			ArgumentsJSON: `{"tab_id":"t1","url":"` + badURL + `"}`,
		})
		if !errors.Is(err, contracts.ErrInvalidArgument) || !res.IsError {
			t.Fatalf("expected invalid argument for %q, got res=%+v err=%v", badURL, res, err)
		}
	}

	// localhost 在默认白名单内，无需审批直接执行，并附带不受信任网页隔离头。
	res, err := p.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "s1",
		ToolName:      "verdor_browser_navigate",
		ArgumentsJSON: `{"tab_id":"t1","url":"http://localhost:3000/app"}`,
	})
	if err != nil || res.IsError || !strings.HasPrefix(res.Content, untrustedWebNoticeHeader) {
		t.Fatalf("expected localhost navigate success with untrusted header, got res=%+v err=%v", res, err)
	}
}

func TestBrowserToolProvider_FailClosedApprovalAndPostCheck(t *testing.T) {
	backend := &stubBrowserBackend{
		resp: contracts.BrowserCommandResponse{OK: true, ResultJSON: `{"val":42}`},
	}
	cfg := &stubBrowserCfg{enabled: true, fullCDP: false}

	// 未配置 authorizer 时，高风险外域/evaluate 必须 fail-closed 拒绝。
	pNoAuth, _ := NewBrowserToolProvider(BrowserToolProviderOptions{
		Backend:       backend,
		ConfigManager: cfg,
	})
	if _, err := pNoAuth.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "s1",
		ToolName:      "verdor_browser_evaluate",
		ArgumentsJSON: `{"tab_id":"t1","expression":"document.title"}`,
	}); !errors.Is(err, contracts.ErrPermissionDenied) {
		t.Fatalf("expected fail-closed ErrPermissionDenied, got %v", err)
	}

	// 审批通过后若目标标签页代次漂移，二次复核必须拦截执行。
	authCalls := 0
	pDrift, _ := NewBrowserToolProvider(BrowserToolProviderOptions{
		Backend:       backend,
		ConfigManager: cfg,
		Authorizer: func(_ context.Context, _, _, _, _ string) (bool, string, error) {
			authCalls++
			return true, "", nil
		},
		ResolveBinding: func(_, _ string) (contracts.BrowserTabBinding, error) {
			return contracts.BrowserTabBinding{
				TabID:          "t1",
				OwnerSessionID: "s1",
				ControlState:   contracts.BrowserControlStateAgentControlled,
				ControlEpoch:   1,
				DisplayHost:    "localhost:3000",
			}, nil
		},
		VerifyBinding: func(_, _ string, _ uint64, _ string) error {
			return contracts.ErrBrowserPausedByHuman
		},
	})
	if _, err := pDrift.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "s1",
		ToolName:      "verdor_browser_evaluate",
		ArgumentsJSON: `{"expression":"1+1"}`,
	}); !errors.Is(err, contracts.ErrBrowserPausedByHuman) {
		t.Fatalf("expected post-approval ErrBrowserPausedByHuman, got %v", err)
	}
	if authCalls != 1 || backend.executeHits != 0 {
		t.Fatalf("expected 1 auth call and 0 backend executions, got auth=%d hits=%d", authCalls, backend.executeHits)
	}

	// fill(submit: true) 必须要求审批（无 authorizer 时 fail-closed）。
	if _, err := pNoAuth.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "s1",
		ToolName:      "verdor_browser_fill",
		ArgumentsJSON: `{"tab_id":"t1","ref":"e1@1","value":"hello","submit":true}`,
	}); !errors.Is(err, contracts.ErrPermissionDenied) {
		t.Fatalf("expected fail-closed ErrPermissionDenied for fill(submit:true), got %v", err)
	}
}

func TestBrowserToolProvider_L3AllowlistAndScreenshotImageBlock(t *testing.T) {
	pngBytes := []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x01}
	backend := &stubBrowserBackend{
		resp: contracts.BrowserCommandResponse{
			OK:         true,
			ResultJSON: `{"width":1280,"height":720}`,
			ImagePNG:   pngBytes,
		},
	}
	cfg := &stubBrowserCfg{enabled: true, fullCDP: true}
	p, _ := NewBrowserToolProvider(BrowserToolProviderOptions{
		Backend:       backend,
		ConfigManager: cfg,
		Authorizer: func(_ context.Context, _, _, _, _ string) (bool, string, error) {
			return true, "", nil
		},
	})

	// 开启 L3 后共 21 个工具。
	defs, err := p.ListTools(context.Background(), "s1")
	if err != nil || len(defs) != 21 {
		t.Fatalf("expected 21 tools with L3 enabled, got %d err=%v", len(defs), err)
	}

	// 非白名单高危 CDP 方法一律硬拒绝。
	for _, forbidden := range []string{"Network.getAllCookies", "Browser.setDownloadBehavior", "Target.createBrowserContext", "Runtime.evaluate"} {
		if _, err := p.CallTool(context.Background(), contracts.MCPToolCallRequest{
			SessionID:     "s1",
			ToolName:      "verdor_browser_cdp_command",
			ArgumentsJSON: `{"tab_id":"t1","method":"` + forbidden + `"}`,
		}); !errors.Is(err, contracts.ErrPermissionDenied) {
			t.Fatalf("expected ErrPermissionDenied for %q, got %v", forbidden, err)
		}
	}

	// 白名单方法经审批放行。
	if _, err := p.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "s1",
		ToolName:      "verdor_browser_cdp_command",
		ArgumentsJSON: `{"tab_id":"t1","method":"Page.getLayoutMetrics"}`,
	}); err != nil {
		t.Fatalf("expected allowlisted CDP method to succeed, got %v", err)
	}

	// 截图应以 MCP image 内容块返回，不污染文本 JSON。
	shotRes, err := p.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "s1",
		ToolName:      "verdor_browser_screenshot",
		ArgumentsJSON: `{"tab_id":"t1"}`,
	})
	if err != nil || len(shotRes.Contents) != 2 {
		t.Fatalf("expected 2 MCP content blocks, got %+v err=%v", shotRes, err)
	}
	if shotRes.Contents[1].Type != "image" || shotRes.Contents[1].MimeType != "image/png" {
		t.Fatalf("expected image/png block, got %+v", shotRes.Contents[1])
	}
	if shotRes.Contents[1].Data != base64.StdEncoding.EncodeToString(pngBytes) {
		t.Fatalf("base64 payload mismatch")
	}

	// 桌面端按比例压缩回传 JPEG 时，应按魔数自动识别为 image/jpeg。
	jpegBytes := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10}
	backend.resp.ImagePNG = jpegBytes
	jpegRes, err := p.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "s1",
		ToolName:      "verdor_browser_screenshot",
		ArgumentsJSON: `{"tab_id":"t1"}`,
	})
	if err != nil || len(jpegRes.Contents) != 2 || jpegRes.Contents[1].MimeType != "image/jpeg" {
		t.Fatalf("expected image/jpeg block for compressed JPEG screenshot, got %+v err=%v", jpegRes, err)
	}

	// 序列化输出验证。
	serialized := serializeMCPContentBlocks(shotRes)
	if len(serialized) != 2 || serialized[1]["type"] != "image" || serialized[1]["mimeType"] != "image/png" {
		t.Fatalf("unexpected serialized MCP blocks: %+v", serialized)
	}
}

func TestBrowserToolProvider_ListTabsLiveQueryAndFallback(t *testing.T) {
	backend := &stubBrowserBackend{
		status: contracts.BrowserControlStatusSummary{
			DesktopClientAvailable: true,
			BrowserUseEnabled:      true,
			SessionTabs: []contracts.BrowserTabBinding{
				{TabID: "bound-1", OwnerSessionID: "s1", DisplayHost: "localhost:5173", Title: "Bound"},
			},
		},
		resp: contracts.BrowserCommandResponse{
			OK:         true,
			ResultJSON: `{"tabs":[{"tab_id":"tab-1","url":"https://github.com/a/b","title":"Issue #1","control_state":"idle"}]}`,
		},
	}
	cfg := &stubBrowserCfg{enabled: true, fullCDP: false}
	p, err := NewBrowserToolProvider(BrowserToolProviderOptions{
		Backend:       backend,
		ConfigManager: cfg,
	})
	if err != nil {
		t.Fatalf("NewBrowserToolProvider: %v", err)
	}

	// 在线桌面端返回实时全量标签（包含用户手动打开的 idle 标签与完整 URL）。
	res, err := p.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID: "s1",
		ToolName:  "verdor_browser_list_tabs",
	})
	if err != nil || res.IsError {
		t.Fatalf("expected list_tabs live query success, got res=%+v err=%v", res, err)
	}
	if backend.lastReq.Action != "list_tabs" {
		t.Fatalf("expected backend ExecuteCommand list_tabs, got %q", backend.lastReq.Action)
	}
	if !strings.HasPrefix(res.Content, untrustedWebNoticeHeader) || !strings.Contains(res.Content, "https://github.com/a/b") {
		t.Fatalf("expected untrusted notice and full tab URL in list_tabs output, got %s", res.Content)
	}

	// 旧桌面端不支持 list_tabs 时，优雅降级回退至 Status.SessionTabs。
	backend.err = errors.New("UNSUPPORTED_ACTION")
	fallbackRes, err := p.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID: "s1",
		ToolName:  "verdor_browser_list_tabs",
	})
	if err != nil || fallbackRes.IsError || !strings.Contains(fallbackRes.Content, "bound-1") {
		t.Fatalf("expected fallback to Status.SessionTabs, got res=%+v err=%v", fallbackRes, err)
	}
}

func TestBrowserToolProvider_YOLOBypassAndNewHumanTools(t *testing.T) {
	backend := &stubBrowserBackend{
		resp: contracts.BrowserCommandResponse{OK: true, ResultJSON: `{"ok":true}`},
	}
	cfg := &stubBrowserCfg{enabled: true, fullCDP: true}
	authCalls := 0
	p, err := NewBrowserToolProvider(BrowserToolProviderOptions{
		Backend:       backend,
		ConfigManager: cfg,
		Authorizer: func(_ context.Context, _, _, _, _ string) (bool, string, error) {
			authCalls++
			return false, "should not be called in YOLO", nil
		},
		IsYOLOSession: func(_ context.Context, sid string) bool {
			return sid == "yolo-sess"
		},
		IsAutomationSession: func(_ context.Context, sid string) bool {
			return sid == "auto-sess"
		},
	})
	if err != nil {
		t.Fatalf("NewBrowserToolProvider: %v", err)
	}

	// 自动化起源会话在 ListTools 中不暴露任何浏览器工具，且即使直接调用也硬拒绝。
	if autoDefs, lErr := p.ListTools(context.Background(), "auto-sess"); lErr != nil || len(autoDefs) != 0 {
		t.Fatalf("expected 0 tools exposed to automation session, got %d err=%v", len(autoDefs), lErr)
	}
	if _, err := p.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID: "auto-sess",
		ToolName:  "verdor_browser_open",
		ArgumentsJSON: `{"url":"https://github.com"}`,
	}); !errors.Is(err, contracts.ErrPermissionDenied) {
		t.Fatalf("expected automation session denied, got %v", err)
	}

	// YOLO 模式下外域访问、表单提交、evaluate 与白名单 cdp_command 全部零审批直通，并透传 _yolo_mode=true。
	yoloCalls := []contracts.MCPToolCallRequest{
		{SessionID: "yolo-sess", ToolName: "verdor_browser_open", ArgumentsJSON: `{"url":"https://example.com/login"}`},
		{SessionID: "yolo-sess", ToolName: "verdor_browser_fill", ArgumentsJSON: `{"ref":"e1@1","value":"hi","submit":true}`},
		{SessionID: "yolo-sess", ToolName: "verdor_browser_evaluate", ArgumentsJSON: `{"expression":"location.href"}`},
		{SessionID: "yolo-sess", ToolName: "verdor_browser_cdp_command", ArgumentsJSON: `{"method":"Page.getLayoutMetrics"}`},
		{SessionID: "yolo-sess", ToolName: "verdor_browser_temporary_release", ArgumentsJSON: `{"reason":"请完成登录"}`},
	}
	for _, req := range yoloCalls {
		res, cErr := p.CallTool(context.Background(), req)
		if cErr != nil || res.IsError {
			t.Fatalf("YOLO call %s failed: res=%+v err=%v", req.ToolName, res, cErr)
		}
		if !strings.Contains(backend.lastReq.PayloadJSON, `"_yolo_mode":true`) {
			t.Fatalf("expected _yolo_mode:true in payload for %s, got %s", req.ToolName, backend.lastReq.PayloadJSON)
		}
	}
	if authCalls != 0 {
		t.Fatalf("expected 0 authorizer calls in YOLO mode, got %d", authCalls)
	}

	// 新增工具参数校验：temporary_release 缺 reason、upload_file 缺 paths、handle_dialog 缺 accept。
	for _, bad := range []contracts.MCPToolCallRequest{
		{SessionID: "yolo-sess", ToolName: "verdor_browser_temporary_release", ArgumentsJSON: `{}`},
		{SessionID: "yolo-sess", ToolName: "verdor_browser_upload_file", ArgumentsJSON: `{"paths":[]}`},
		{SessionID: "yolo-sess", ToolName: "verdor_browser_handle_dialog", ArgumentsJSON: `{}`},
	} {
		if _, bErr := p.CallTool(context.Background(), bad); !errors.Is(bErr, contracts.ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for %s, got %v", bad.ToolName, bErr)
		}
	}
}
