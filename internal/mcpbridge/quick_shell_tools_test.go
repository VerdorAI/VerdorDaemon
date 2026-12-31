package mcpbridge

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
)

type stubQuickShellRunner struct {
	pages   map[string]*contracts.QuickShellTranscriptPage
	owners  map[string]string
	evicted map[string]bool
}

func (s *stubQuickShellRunner) RunQuickShell(_ context.Context, _ contracts.QuickShellSpec) (*corev1.BackgroundTaskSummary, error) {
	return nil, contracts.ErrUnsupported
}

func (s *stubQuickShellRunner) GetQuickShellExcerpt(_ context.Context, _, _ string, _, _ int) (*contracts.QuickShellExcerpt, error) {
	return nil, contracts.ErrUnsupported
}

func (s *stubQuickShellRunner) GetQuickShellSummary(_ context.Context, taskID string) (*corev1.BackgroundTaskSummary, error) {
	sid, ok := s.owners[taskID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	return &corev1.BackgroundTaskSummary{TaskId: taskID, SessionId: sid}, nil
}

func (s *stubQuickShellRunner) SetQuickShellExitHook(_ contracts.QuickShellExitHook) {}

func (s *stubQuickShellRunner) ReadQuickShellTranscript(_ context.Context, q contracts.QuickShellTranscriptQuery) (*contracts.QuickShellTranscriptPage, error) {
	owner, ok := s.owners[q.TaskID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	if q.EnforceSID && owner != q.SessionID {
		return nil, contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPermissionDenied,
			"cross-session quick shell transcript access denied",
			nil,
		)
	}
	if s.evicted[q.TaskID] {
		return nil, contracts.NewCodedError(
			contracts.ErrNotFound,
			contracts.ReasonQuickShellTranscriptEvicted,
			"quick shell transcript was evicted from disk",
			nil,
		)
	}
	p := *s.pages[q.TaskID]
	return &p, nil
}

type captureNativeObserver struct {
	mu     sync.Mutex
	events []contracts.NativeToolEvent
}

func (o *captureNativeObserver) OnNativeToolEvent(ev contracts.NativeToolEvent) {
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.mu.Unlock()
}

func TestQuickShellToolProviderNilSafeStaticEnumeration(t *testing.T) {
	t.Parallel()

	prov := NewQuickShellToolProvider(nil)
	defs := prov.AllBuiltinToolDefinitions()
	if len(defs) != 1 || defs[0].Name != ToolNameReadShellOutput || defs[0].RequiresApproval {
		t.Fatalf("unexpected static defs from nil-runner provider: %+v", defs)
	}
	if err := nativetool.ValidateBuiltinRegistration(defs[0].Name); err != nil {
		t.Fatalf("ValidateBuiltinRegistration failed: %v", err)
	}

	res, err := prov.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "sess_1",
		ToolName:      ToolNameReadShellOutput,
		ArgumentsJSON: `{"task_id":"bg_1"}`,
	})
	if err != nil || !res.IsError || !strings.Contains(res.Content, "unavailable") {
		t.Fatalf("expected graceful error result when runner is nil, got res=%+v err=%v", res, err)
	}
}

func TestQuickShellToolProviderSessionIsolationAndNativeProjectionRedaction(t *testing.T) {
	t.Parallel()

	runner := &stubQuickShellRunner{
		owners: map[string]string{
			"bg_ok":      "sess_alpha",
			"bg_evicted": "sess_alpha",
		},
		evicted: map[string]bool{
			"bg_evicted": true,
		},
		pages: map[string]*contracts.QuickShellTranscriptPage{
			"bg_ok": {
				TaskID:                "bg_ok",
				CommandSummary:        "curl -H 'Authorization: Bearer sk-ant-secret9999999999' https://example.com",
				Content:               "1: FAIL TestAuth\n2: expected 200 got 401",
				StartLine:             1,
				EndLine:               2,
				TotalLines:            42,
				TotalBytes:            2048,
				Truncated:             true,
				TranscriptDisplayPath: "task-logs/sess_alpha/bg_ok.txt",
			},
		},
	}

	router := NewRouter()
	obs := &captureNativeObserver{}
	router.SetNativeToolObserver(obs)
	prov := NewQuickShellToolProvider(runner)
	if err := router.RegisterProvider(ToolProviderEntry{
		Name:     "quick_shell",
		Provider: prov,
		Executor: prov,
	}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}

	// 1. 同会话读取成功，并校验 NativeToolMeta 中的 CommandSummary 与 GrepQuery 均经过敏感凭据脱敏。
	res, err := router.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "sess_alpha",
		ToolName:      ToolNameReadShellOutput,
		ArgumentsJSON: `{"task_id":"bg_ok","start_line":1,"line_count":10,"grep":"Bearer sk-ant-grepsecret123456789"}`,
	})
	if err != nil || res.IsError {
		t.Fatalf("same-session call failed: res=%+v err=%v", res, err)
	}
	var payload readShellOutputPayload
	if err := json.Unmarshal([]byte(res.Content), &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload.TaskID != "bg_ok" || payload.TotalLines != 42 || !payload.Truncated {
		t.Fatalf("unexpected payload: %+v", payload)
	}
	detail := res.NativeProjection.GetQuickShellRead()
	if detail == nil || res.NativeProjection.GetNativeDomain() != corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_QUICK_SHELL {
		t.Fatalf("missing QuickShellReadToolDetail projection: %+v", res.NativeProjection)
	}
	if strings.Contains(detail.GetCommandSummary(), "sk-ant-secret") || strings.Contains(detail.GetGrepQuery(), "sk-ant-grepsecret") {
		t.Fatalf("secret leaked in QuickShellReadToolDetail: cmd=%q grep=%q", detail.GetCommandSummary(), detail.GetGrepQuery())
	}
	if detail.GetReturnedBytes() != uint32(len(payload.Content)) {
		t.Fatalf("returned_bytes=%d want=%d", detail.GetReturnedBytes(), len(payload.Content))
	}

	// 2. 跨会话读取（模型即使知道 task_id）必须严格被 32B 会话鉴权身份拒绝，阶段标记 DENIED。
	deniedRes, err := router.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "sess_beta",
		ToolName:      ToolNameReadShellOutput,
		ArgumentsJSON: `{"task_id":"bg_ok"}`,
	})
	if err != nil || !deniedRes.IsError {
		t.Fatalf("expected cross-session call denied, got res=%+v err=%v", deniedRes, err)
	}
	if deniedRes.NativeProjection.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED {
		t.Fatalf("expected DENIED phase on cross-session access, got %v", deniedRes.NativeProjection.GetPhase())
	}

	// 3. 已被磁盘 LRU 淘汰的溯源文件诚实返回错误文本。
	evictedRes, err := router.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "sess_alpha",
		ToolName:      ToolNameReadShellOutput,
		ArgumentsJSON: `{"task_id":"bg_evicted"}`,
	})
	if err != nil || !evictedRes.IsError || !strings.Contains(evictedRes.Content, "evicted") {
		t.Fatalf("expected evicted error result, got res=%+v err=%v", evictedRes, err)
	}

	// 4. 校验未传 sessionID 或空 task_id 被拒绝。
	if _, err := router.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "",
		ToolName:      ToolNameReadShellOutput,
		ArgumentsJSON: `{"task_id":"bg_ok"}`,
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for empty session_id, got %v", err)
	}
}
