package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

const mockCodexScript = `#!/usr/bin/env python3
import json, os, sys

args = sys.argv[1:]
if "--version" in args:
    print("codex-cli 0.174.0")
    sys.exit(0)
if "--help" in args:
    print("""Usage: codex app-server [OPTIONS]
  --listen <URI>  stdio://
  -c, --config <key=value>
""")
    sys.exit(0)

if os.environ.get("MOCK_CODEX_LOG"):
    with open(os.environ["MOCK_CODEX_LOG"], "a") as lf:
        lf.write(json.dumps({"args": args, "codex_home": os.environ.get("CODEX_HOME", ""), "mcp_tok": os.environ.get("VERDOR_MCP_TOKEN", "")}) + "\n")

thread_seq = 0
turn_seq = 0
threads = {}

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    req_id = msg.get("id")
    params = msg.get("params") or {}

    if method == "initialize":
        send({"id": req_id, "result": {"userAgent": "codex/0.174.0", "codexHome": os.environ.get("CODEX_HOME", ""), "platformFamily": "unix", "platformOs": "macos"}})
    elif method == "initialized":
        continue
    elif method == "model/list":
        send({"id": req_id, "result": {"data": [
            {"id": "gpt-5.4", "model": "gpt-5.4", "displayName": "GPT-5.4", "description": "Default", "isDefault": True, "defaultReasoningEffort": "high", "supportedReasoningEfforts": [{"reasoningEffort": "low"}, {"reasoningEffort": "medium"}, {"reasoningEffort": "high"}, {"reasoningEffort": "xhigh"}], "inputModalities": ["text", "image"]}
        ]}})
    elif method == "account/read":
        if os.environ.get("MOCK_CODEX_UNAUTH") == "1":
            send({"id": req_id, "result": {"account": None, "requiresOpenaiAuth": True}})
        else:
            send({"id": req_id, "result": {"account": {"type": "chatgpt", "email": "dev@example.com"}, "requiresOpenaiAuth": True}})
    elif method == "thread/start":
        thread_seq += 1
        tid = f"thr-{thread_seq}"
        if not isinstance(params.get("sandbox"), str) and params.get("sandbox") is not None:
            send({"id": req_id, "error": {"code": -32602, "message": "sandbox must be string SandboxMode"}})
            continue
        threads[tid] = []
        send({"id": req_id, "result": {"thread": {"id": tid, "model": params.get("model") or "gpt-5.4", "reasoningEffort": "high"}}})
    elif method == "thread/resume":
        tid = params.get("threadId", "")
        send({"id": req_id, "result": {"thread": {"id": tid, "model": "gpt-5.4"}}})
    elif method == "thread/fork":
        if params.get("lastTurnId") is None and "lastTurnId" in params:
            send({"id": req_id, "error": {"code": -32602, "message": "lastTurnId must not be explicit null"}})
            continue
        thread_seq += 1
        tid = f"thr-fork-{thread_seq}"
        threads[tid] = []
        send({"id": req_id, "result": {"thread": {"id": tid, "model": "gpt-5.4"}}})
    elif method == "thread/turns/list":
        tid = params.get("threadId", "")
        send({"id": req_id, "result": {"turns": [{"id": t, "items": [{"type": "userMessage", "id": "u1", "text": "hi"}]} for t in threads.get(tid, [])]}})
    elif method == "thread/compact/start":
        tid = params.get("threadId", "")
        send({"id": req_id, "result": {}})
        send({"method": "thread/compacted", "params": {"threadId": tid, "turnId": "t-c"}})
    elif method == "thread/delete":
        tid = params.get("threadId", "")
        threads.pop(tid, None)
        send({"id": req_id, "result": {}})
    elif method == "turn/start":
        tid = params.get("threadId", "")
        turn_seq += 1
        turn_id = f"codex-turn-{turn_seq}"
        threads.setdefault(tid, []).append(turn_id)
        send({"id": req_id, "result": {"turn": {"id": turn_id, "status": "inProgress"}}})
        send({"method": "turn/started", "params": {"threadId": tid, "turn": {"id": turn_id}}})
        text_in = " ".join(x.get("text", "") for x in (params.get("input") or []) if x.get("type") == "text")

        if "PERM_TEST" in text_in:
            send({"id": 9001, "method": "item/permissions/requestApproval", "params": {
                "threadId": tid, "turnId": turn_id, "itemId": "it-perm", "cwd": os.getcwd(), "startedAtMs": 1,
                "permissions": {"network": {"enabled": True}}, "reason": "need net"
            }})
            resp_raw = sys.stdin.readline().strip()
            resp_obj = json.loads(resp_raw)
            res = resp_obj.get("result") or {}
            if "permissions" not in res:
                send({"method": "turn/completed", "params": {"threadId": tid, "turn": {"id": turn_id, "status": "failed", "error": {"message": "missing permissions field"}}}})
                continue
            send({"method": "item/agentMessage/delta", "params": {"threadId": tid, "turnId": turn_id, "itemId": "am-1", "delta": "PERM_OK"}})
        elif "ASK_CODEX" in text_in:
            send({"id": 9002, "method": "item/tool/requestUserInput", "params": {
                "threadId": tid, "turnId": turn_id, "itemId": "it-ask", "isBlocking": True,
                "questions": [{"id": "q1", "header": "Mode", "question": "Pick mode?", "isOther": False, "isSecret": False, "options": [{"label": "Fast", "description": "Quick"}]}]
            }})
            resp_raw = sys.stdin.readline().strip()
            resp_obj = json.loads(resp_raw)
            ans = ((((resp_obj.get("result") or {}).get("answers") or {}).get("q1") or {}).get("answers") or [])
            send({"method": "item/agentMessage/delta", "params": {"threadId": tid, "turnId": turn_id, "itemId": "am-ask", "delta": "PICKED=" + ",".join(ans)}})
        else:
            send({"method": "item/reasoning/summaryTextDelta", "params": {"threadId": tid, "turnId": turn_id, "itemId": "rs-1", "delta": "thinking..."}})
            send({"method": "item/agentMessage/delta", "params": {"threadId": tid, "turnId": turn_id, "itemId": "am-1", "delta": "reply: " + text_in}})
            send({"method": "thread/tokenUsage/updated", "params": {
                "threadId": tid, "turnId": turn_id,
                "tokenUsage": {
                    "last": {"inputTokens": 120, "outputTokens": 30, "cachedInputTokens": 10, "reasoningOutputTokens": 5, "totalTokens": 165},
                    "total": {"inputTokens": 120, "outputTokens": 30, "cachedInputTokens": 10, "reasoningOutputTokens": 5, "totalTokens": 165},
                    "modelContextWindow": 400000
                }
            }})
        send({"method": "turn/completed", "params": {"threadId": tid, "turn": {"id": turn_id, "status": "completed"}}})
    elif method == "turn/steer":
        tid = params.get("threadId", "")
        exp = params.get("expectedTurnId", "")
        send({"id": req_id, "result": {"turnId": exp}})
        send({"method": "item/agentMessage/delta", "params": {"threadId": tid, "turnId": exp, "itemId": "am-steer", "delta": "STEERED"}})
`

func writeMockCodexBinary(t *testing.T) string {
	t.Helper()
	binDir := t.TempDir()
	binPath := filepath.Join(binDir, "codex")
	if err := os.WriteFile(binPath, []byte(mockCodexScript), 0o755); err != nil {
		t.Fatalf("write mock codex: %v", err)
	}
	return binPath
}

func TestCodexDriver_FullLifecycleSteerPermissionsRollbackAndPurge(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	workDir := t.TempDir()
	logFile := filepath.Join(t.TempDir(), "codex-calls.log")
	mockBin := writeMockCodexBinary(t)

	t.Setenv("MOCK_CODEX_LOG", logFile)
	if err := os.MkdirAll(filepath.Join(homeDir, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir .codex: %v", err)
	}
	if err := os.WriteFile(filepath.Join(homeDir, ".codex", "auth.json"), []byte(`{"auth_mode":"chatgpt"}`), 0o600); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}

	drv := NewCodexDriver()
	defer func() { _ = drv.ClosePool(context.Background()) }()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:       true,
		BinaryPath:    mockBin,
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}
	deps, _ := newPiTestDeps(t)
	deps.Config = &piTestConfigManager{
		paths: contracts.Paths{HomeDir: homeDir, StateDir: stateDir, DaemonDir: stateDir},
	}

	probe := drv.Probe(context.Background(), cfg)
	if !probe.GetAvailable() || probe.GetVersion() != "0.174.0" || !probe.GetCapabilities().GetSupportsSteer() {
		t.Fatalf("unexpected codex probe: %+v", probe)
	}

	wRes, err := drv.Warmup(context.Background(), cfg, nil, deps)
	if err != nil || !wRes.Ready || len(wRes.ConfigOptions) < 3 {
		t.Fatalf("Warmup failed: res=%+v err=%v", wRes, err)
	}

	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:           "cx-sess-1",
		EffectiveCWD:        workDir,
		SandboxAllowedPaths: []string{workDir},
		MCPBridge:           &contracts.MCPBridgeSpec{ServerName: "verdor", EndpointURL: "http://127.0.0.1:18080/mcp", Token: "cx-tok"},
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open codex failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// Turn 1: 正常推流 + TokenUsage 分离水位
	rbStrat := sess.(contracts.RollbackCapableSession).RollbackStrategy()
	anc1, err := rbStrat.BeforeTurn(context.Background(), 0, "t1")
	if err != nil || anc1 == nil {
		t.Fatalf("BeforeTurn 0: %v", err)
	}
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{TurnID: "t1", Prompt: "hello"}); err != nil {
		t.Fatalf("StartTurn 1: %v", err)
	}
	var sawUsage, settled1 bool
	dl1 := time.After(5 * time.Second)
	for !settled1 {
		select {
		case ev := <-sess.Events():
			if ev.Kind == contracts.CanonicalEventUsageUpdated && ev.ContextWindow != nil && ev.ContextWindow.MaxTokens == 400000 {
				sawUsage = true
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnID == "t1" {
				settled1 = true
			}
		case <-dl1:
			t.Fatal("timed out waiting t1")
		}
	}
	if !sawUsage {
		t.Fatal("expected ContextWindow.MaxTokens == 400000")
	}

	// Turn 2: item/permissions/requestApproval 拒绝必须返回 {"permissions":{}}
	anc2, err := rbStrat.BeforeTurn(context.Background(), 1, "t2")
	if err != nil || anc2 == nil || anc2.ExternalEntryID == "" {
		t.Fatalf("BeforeTurn 1 expected lastTurnId, got %+v err=%v", anc2, err)
	}
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{TurnID: "t2", Prompt: "PERM_TEST"}); err != nil {
		t.Fatalf("StartTurn 2: %v", err)
	}
	var sawPermOK, settled2 bool
	dl2 := time.After(5 * time.Second)
	for !settled2 {
		select {
		case ev := <-sess.Events():
			if ev.Kind == contracts.CanonicalEventApprovalRequested && ev.ToolName == "permissions" {
				if rErr := sess.ResolveApproval(context.Background(), ev.ApprovalID, contracts.ApprovalDecision{
					Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
				}); rErr != nil {
					t.Fatalf("ResolveApproval permissions deny: %v", rErr)
				}
			}
			if ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "PERM_OK" {
				sawPermOK = true
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnID == "t2" {
				if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
					t.Fatalf("expected completed after permissions deny response, got %v err=%s", ev.TurnStatus, ev.ErrorMessage)
				}
				settled2 = true
			}
		case <-dl2:
			t.Fatal("timed out waiting t2")
		}
	}
	if !sawPermOK {
		t.Fatal("expected PERM_OK")
	}

	// Turn 3: item/tool/requestUserInput
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{TurnID: "t3", Prompt: "ASK_CODEX"}); err != nil {
		t.Fatalf("StartTurn 3: %v", err)
	}
	var sawPicked, settled3 bool
	dl3 := time.After(5 * time.Second)
	for !settled3 {
		select {
		case ev := <-sess.Events():
			if ev.Kind == contracts.CanonicalEventApprovalRequested && ev.ToolName == "AskUserQuestion" {
				if rErr := sess.ResolveApproval(context.Background(), ev.ApprovalID, contracts.ApprovalDecision{
					Kind:             corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
					UpdatedInputJSON: `{"answers":{"Pick mode?":"Fast"}}`,
				}); rErr != nil {
					t.Fatalf("ResolveApproval AskUserQuestion: %v", rErr)
				}
			}
			if ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "PICKED=Fast" {
				sawPicked = true
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnID == "t3" {
				settled3 = true
			}
		case <-dl3:
			t.Fatal("timed out waiting t3")
		}
	}
	if !sawPicked {
		t.Fatal("expected PICKED=Fast")
	}

	// Rollback Turn 2 (thread/fork(lastTurnId)) + Redo + Rollback Turn 1 (thread/start)
	origThread := sess.ExternalSessionID()
	rb2, err := rbStrat.Rollback(context.Background(), false, *anc2, nil)
	if err != nil || rb2.UpdatedExternalSessionID == "" || rb2.UpdatedExternalSessionID == origThread {
		t.Fatalf("Rollback turn 2 failed: res=%+v err=%v", rb2, err)
	}
	redo2, err := rbStrat.Redo(context.Background(), rb2.RedoToken, nil)
	if err != nil || redo2.UpdatedExternalSessionID != origThread {
		t.Fatalf("Redo turn 2 failed: res=%+v err=%v", redo2, err)
	}
	rb1, err := rbStrat.Rollback(context.Background(), true, *anc1, nil)
	if err != nil || rb1.UpdatedExternalSessionID == "" || rb1.UpdatedExternalSessionID == origThread {
		t.Fatalf("Rollback turn 1 (thread/start) failed: res=%+v err=%v", rb1, err)
	}

	// PurgeExternalSession
	profJSON, _ := json.Marshal(map[string]string{"effective_cwd": workDir, "isolation_mode": "verdor_managed"})
	if err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		OriginSessionID:   "cx-sess-1",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
		ExternalSessionID: origThread,
		LaunchProfileJSON: string(profJSON),
	}); err != nil {
		t.Fatalf("PurgeExternalSession failed: %v", err)
	}
	_ = strings.TrimSpace("")
}
