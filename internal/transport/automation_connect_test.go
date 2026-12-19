package transport

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/automation"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestConnectHTTP1AutomationServiceRoundTrip(t *testing.T) {
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	svc, err := automation.NewService(automation.ServiceOptions{
		Repo:        store,
		SecretStore: automation.NewSecretStore(dir),
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	h := NewConnectHTTP1Handler(Services{
		Automation: daemon.NewAutomationServer(svc),
	})

	// 1. PreviewAutomationSchedule via Connect HTTP/1.1 JSON
	req := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.AutomationService/PreviewAutomationSchedule",
		bytes.NewBufferString(`{"timeRule":{"kind":"AUTOMATION_TIME_RULE_KIND_CRON","cronExpr":"0 9 * * 1-5","timezone":"Asia/Shanghai"},"count":3}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PreviewAutomationSchedule HTTP %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"valid":true`) || !strings.Contains(rec.Body.String(), `"+08:00"`) {
		t.Fatalf("unexpected preview body: %s", rec.Body.String())
	}

	// 2. CreateAutomation + ListAutomations
	reqCreate := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.AutomationService/CreateAutomation",
		bytes.NewBufferString(`{"input":{"title":"周报","enabled":true,"triggerKind":"AUTOMATION_TRIGGER_KIND_MANUAL","sessionMode":"AUTOMATION_SESSION_MODE_NEW_SESSION","instructionText":"汇总本周进展"}}`))
	reqCreate.Header.Set("Content-Type", "application/json")
	recCreate := httptest.NewRecorder()
	h.ServeHTTP(recCreate, reqCreate)
	if recCreate.Code != http.StatusOK || !strings.Contains(recCreate.Body.String(), `"scheduleId"`) {
		t.Fatalf("CreateAutomation HTTP %d: %s", recCreate.Code, recCreate.Body.String())
	}

	reqList := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.AutomationService/ListAutomations", bytes.NewBufferString(`{}`))
	reqList.Header.Set("Content-Type", "application/json")
	recList := httptest.NewRecorder()
	h.ServeHTTP(recList, reqList)
	if recList.Code != http.StatusOK || !strings.Contains(recList.Body.String(), `"周报"`) {
		t.Fatalf("ListAutomations HTTP %d: %s", recList.Code, recList.Body.String())
	}
}
