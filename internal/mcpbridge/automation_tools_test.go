package mcpbridge

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/automation"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func openTestAutomationProvider(
	t *testing.T,
	canMutate func(context.Context, string) (bool, string),
	authorizer func(context.Context, string, string, string, string) (bool, string, error),
) (*AutomationToolProvider, *automation.Service) {
	t.Helper()
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	svc, err := automation.NewService(automation.ServiceOptions{
		Repo:        store,
		SecretStore: automation.NewSecretStore(dir),
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	prov, err := NewAutomationToolProvider(AutomationToolProviderOptions{
		Service:      svc,
		CanMutate:    canMutate,
		ResolveScope: func(_ context.Context, _ string) (string, string, bool) { return "proj_1", "/tmp/ws", true },
		Authorizer:   authorizer,
	})
	if err != nil {
		t.Fatalf("NewAutomationToolProvider: %v", err)
	}
	return prov, svc
}

func TestAutomationToolProviderAntiLoopAndApprovalGates(t *testing.T) {
	ctx := context.Background()
	var approved bool
	var lastSummary string

	prov, _ := openTestAutomationProvider(
		t,
		func(_ context.Context, sid string) (bool, string) {
			if sid == "sess_user" {
				return true, ""
			}
			return false, "automation write or run tools are forbidden inside automation-originated sessions"
		},
		func(_ context.Context, _, _, summary, _ string) (bool, string, error) {
			lastSummary = summary
			if !approved {
				return false, "user denied", nil
			}
			return true, "", nil
		},
	)

	// 1. 自动化起源会话看不到且无法调用写/运行工具。
	autoTools, err := prov.ListTools(ctx, "sess_auto_origin")
	if err != nil {
		t.Fatalf("ListTools auto: %v", err)
	}
	if len(autoTools) != 3 {
		t.Fatalf("expected only 3 read tools for automation session, got %d", len(autoTools))
	}
	if _, ok, _ := prov.ResolveTool(ctx, "sess_auto_origin", ToolNameRunAutomation); ok {
		t.Fatal("automation session must not resolve run_automation")
	}
	resDeniedAuto, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_auto_origin",
		ToolName:      ToolNameCreateAutomation,
		ArgumentsJSON: `{"title":"自触发","trigger_kind":"manual","instruction_text":"loop"}`,
	})
	if err != nil || !resDeniedAuto.IsError {
		t.Fatalf("expected hard block for automation session, got isError=%v err=%v", resDeniedAuto.IsError, err)
	}

	// 2. 顶层用户会话可见全部 7 工具，但拒绝审批时绝不落库。
	userTools, err := prov.ListTools(ctx, "sess_user")
	if err != nil || len(userTools) != 7 {
		t.Fatalf("expected 7 tools for top-level user session, got %d err=%v", len(userTools), err)
	}
	approved = false
	resRejected, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_user",
		ToolName:      ToolNameCreateAutomation,
		ArgumentsJSON: `{"title":"Webhook巡检","trigger_kind":"webhook","instruction_text":"检查变更"}`,
	})
	if err != nil || !resRejected.IsError || !strings.Contains(lastSummary, "载荷指纹") {
		t.Fatalf("expected approval denial with digest summary, got isError=%v summary=%q err=%v", resRejected.IsError, lastSummary, err)
	}

	// 3. 审批放行后创建 Webhook 计划，严禁向模型返回明文 webhookSecret。
	approved = true
	resCreated, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_user",
		ToolName:      ToolNameCreateAutomation,
		ArgumentsJSON: `{"title":"Webhook巡检","trigger_kind":"webhook","instruction_text":"检查变更"}`,
	})
	if err != nil || resCreated.IsError {
		t.Fatalf("expected creation success, got isError=%v err=%v content=%v", resCreated.IsError, err, resCreated.Content)
	}
	if resCreated.Content == "" || strings.Contains(resCreated.Content, "vwh_") || strings.Contains(resCreated.Content, "webhookSecret") {
		t.Fatalf("webhook plaintext secret must never leak to LLM MCP response: %s", resCreated.Content)
	}
}

func TestAutomationToolProviderCreatePropagatesCreatorSessionID(t *testing.T) {
	ctx := context.Background()
	const creatorSID = "sess_creator_42"

	prov, svc := openTestAutomationProvider(
		t,
		func(_ context.Context, _ string) (bool, string) { return true, "" },
		func(_ context.Context, _, _, _, _ string) (bool, string, error) { return true, "", nil },
	)

	res, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     creatorSID,
		ToolName:      ToolNameCreateAutomation,
		ArgumentsJSON: `{"title":"Chat Created Schedule","trigger_kind":"manual","session_mode":"new_session","instruction_text":"summarize repo"}`,
	})
	if err != nil || res.IsError {
		t.Fatalf("create_automation failed: isError=%v err=%v content=%s", res.IsError, err, res.Content)
	}

	linked, err := svc.Repository().ListSessionLinkedAutomationSchedules(ctx, creatorSID)
	if err != nil {
		t.Fatalf("ListSessionLinkedAutomationSchedules: %v", err)
	}
	if len(linked) != 1 {
		t.Fatalf("expected 1 schedule linked by created_by_session_id=%q, got %d", creatorSID, len(linked))
	}
	if linked[0].CreatedBySessionID != creatorSID {
		t.Fatalf("expected CreatedBySessionID=%q, got %q", creatorSID, linked[0].CreatedBySessionID)
	}
}
