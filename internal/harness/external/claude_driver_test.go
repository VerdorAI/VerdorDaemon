package external

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

const mockClaudeScript = `#!/usr/bin/env python3
import json, os, sys

args = sys.argv[1:]
if "--version" in args:
    print("2.1.332 (Claude Code)")
    sys.exit(0)
if "--help" in args:
    print("""Usage: claude [options]
  -p, --print
  --input-format <fmt>
  --output-format <fmt>
  --verbose
  --permission-prompt-tool <tool>
  --permission-mode <mode>
  --include-partial-messages
  --replay-user-messages
  --forward-subagent-text
  --setting-sources <sources>
  --settings <file>
  --mcp-config <configs...>
  --strict-mcp-config
  --disable-slash-commands
  --no-chrome
  --no-session-persistence
  --fork-session
  --append-system-prompt <prompt>
  --append-system-prompt-file <file>
  --add-dir <dirs...>
""")
    sys.exit(0)

ext_sid = "mock-claude-sid-1"
for i, a in enumerate(args):
    if a in ("--session-id", "--resume") and i + 1 < len(args):
        ext_sid = args[i + 1]

if os.environ.get("MOCK_CLAUDE_LOG"):
    with open(os.environ["MOCK_CLAUDE_LOG"], "a") as lf:
        lf.write(json.dumps({
            "args": args,
            "token": os.environ.get("VERDOR_MCP_TOKEN", ""),
            "cwd": os.getcwd(),
        }) + "\n")

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def escape_cwd(p):
    return "".join(c if c.isalnum() else "-" for c in p)

def append_jsonl(record):
    if "--no-session-persistence" in args:
        return
    home = os.environ.get("HOME", "")
    if not home:
        return
    pdir = os.path.join(home, ".claude", "projects", escape_cwd(os.getcwd()))
    os.makedirs(pdir, exist_ok=True)
    record["sessionId"] = ext_sid
    with open(os.path.join(pdir, ext_sid + ".jsonl"), "a") as jf:
        jf.write(json.dumps(record) + "\n")

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    if msg.get("type") == "control_request":
        req_id = msg.get("request_id")
        req = msg.get("request") or {}
        sub = req.get("subtype")
        if sub == "initialize":
            token_src = "none" if os.environ.get("MOCK_CLAUDE_UNAUTH") == "1" else "ANTHROPIC_AUTH_TOKEN"
            emit({
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": req_id,
                    "response": {
                        "models": [
                            {"value": "claude-sonnet-4-5", "displayName": "Sonnet 4.5", "supportsEffort": True, "supportedEffortLevels": ["low", "medium", "high"]},
                            {"value": "claude-opus-4-5", "displayName": "Opus 4.5", "supportsEffort": True, "supportedEffortLevels": ["medium", "high", "max"]},
                        ],
                        "commands": [
                            {"name": "compact", "description": "Compact conversation", "argumentHint": ""},
                        ],
                        "account": {"tokenSource": token_src, "apiProvider": "firstParty"},
                        "claude_code_version": "2.1.332",
                        "current_permission_mode": "default",
                    }
                }
            })
        elif sub in ("set_model", "set_permission_mode", "set_max_thinking_tokens"):
            emit({"type": "control_response", "response": {"subtype": "success", "request_id": req_id, "response": req}})
        elif sub == "interrupt":
            emit({"type": "control_response", "response": {"subtype": "success", "request_id": req_id, "response": {}}})
            emit({"type": "result", "subtype": "interrupted", "session_id": ext_sid, "is_error": False})
    elif msg.get("type") == "user":
        content = (msg.get("message") or {}).get("content") or []
        prompt_text = ""
        for b in content:
            if b.get("type") == "text":
                prompt_text = b.get("text", "")
        u_uuid = "user-uuid-" + prompt_text[:8]
        emit({"type": "user", "uuid": u_uuid, "isReplay": True, "session_id": ext_sid, "message": {"role": "user", "content": content}})
        append_jsonl({"type": "user", "uuid": u_uuid, "message": {"role": "user", "content": prompt_text}})

        if "WAIT_BOUNDARY" in prompt_text:
            emit({"type":"stream_event", "event":{"type":"content_block_delta", "delta":{"type":"text_delta", "text":"waiting"}}})
        elif "ASK_TEST" in prompt_text:
            emit({
                "type": "control_request",
                "request_id": "ctrl-ask-1",
                "request": {
                    "subtype": "can_use_tool",
                    "tool_name": "AskUserQuestion",
                    "tool_use_id": "tu-ask-1",
                    "input": {"questions": [{"header": "DB", "question": "Which DB?", "options": [{"label": "SQLite"}, {"label": "Postgres"}]}]},
                },
            })
            resp_line = sys.stdin.readline().strip()
            resp_obj = json.loads(resp_line)
            updated = (((resp_obj.get("response") or {}).get("response") or {}).get("updatedInput") or {})
            emit({"type": "stream_event", "session_id": ext_sid, "event": {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "ANS=" + json.dumps(updated.get("answers", {}))}}})
            emit({"type": "assistant", "uuid": "asst-uuid-ask", "session_id": ext_sid, "message": {"id": "msg-ask", "role": "assistant", "content": [{"type": "text", "text": "ANS=" + json.dumps(updated.get("answers", {}))}]}})
            append_jsonl({"type": "assistant", "uuid": "asst-uuid-ask", "message": {"role": "assistant", "content": "done"}})
            emit({"type": "result", "subtype": "success", "session_id": ext_sid, "total_cost_usd": 0.01, "usage": {"input_tokens": 10, "output_tokens": 5}, "modelUsage": {"claude-sonnet-4-5": {"contextWindow": 200000}}})
        else:
            emit({"type": "stream_event", "session_id": ext_sid, "parent_tool_use_id": "tu-sub-1", "event": {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "subagent chunk"}}})
            emit({"type": "stream_event", "session_id": ext_sid, "event": {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "hello " + prompt_text}}})
            a_uuid = "asst-uuid-" + prompt_text[:8]
            emit({"type": "assistant", "uuid": a_uuid, "session_id": ext_sid, "message": {"id": "msg-1", "role": "assistant", "content": [{"type": "text", "text": "hello " + prompt_text}]}})
            append_jsonl({"type": "assistant", "uuid": a_uuid, "message": {"role": "assistant", "content": "hello " + prompt_text}})
            emit({"type": "result", "subtype": "success", "session_id": ext_sid, "total_cost_usd": 0.02, "usage": {"input_tokens": 20, "output_tokens": 10}, "modelUsage": {"claude-sonnet-4-5": {"contextWindow": 200000}}})
`

func writeMockClaudeBinary(t *testing.T) string {
	t.Helper()
	binDir := t.TempDir()
	binPath := filepath.Join(binDir, "claude")
	if err := os.WriteFile(binPath, []byte(mockClaudeScript), 0o755); err != nil {
		t.Fatalf("write mock claude: %v", err)
	}
	return binPath
}

func TestClaudeBoundaryAgentProcess(t *testing.T) {
	home, state, ws := t.TempDir(), t.TempDir(), t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("MOCK_CLAUDE_LOG", filepath.Join(state, "calls.log"))
	deps, _ := newPiTestDeps(t)
	deps.Config = &piTestConfigManager{paths: contracts.Paths{HomeDir: home, StateDir: state, DaemonDir: state}}
	sess, err := NewClaudeCodeDriver().Open(t.Context(), contracts.OpenSessionOptions{
		SessionID: "boundary", WorkspaceRoot: ws, EffectiveCWD: ws, HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID: "claude-code", IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}, &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: writeMockClaudeBinary(t), IsolationMode: contracts.HarnessIsolationModeVerdorManaged}, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close(context.Background())
	stop := sess.(boundaryTestSession)
	for _, input := range []contracts.TurnInput{{TurnID: "A", Prompt: "WAIT_BOUNDARY"}, {TurnID: "B", Prompt: "next"}} {
		if _, err := sess.StartTurn(t.Context(), input); err != nil {
			t.Fatal(err)
		}
		want := corev1.TurnStatus_TURN_STATUS_COMPLETED
		deadline := time.After(5 * time.Second)
	wait:
		for {
			select {
			case ev, ok := <-sess.Events():
				if !ok {
					t.Fatal("agent disconnected")
				}
				if ev.TextDelta == "waiting" {
					if err := stop.StopAtBoundary(t.Context(), "A"); err != nil {
						t.Fatal(err)
					}
					want = corev1.TurnStatus_TURN_STATUS_ABORTED
				}
				if ev.Kind == contracts.CanonicalEventTurnSettled {
					if ev.TurnID != input.TurnID || ev.TurnStatus != want {
						t.Fatalf("settlement: %+v", ev)
					}
					break wait
				}
			case <-deadline:
				t.Fatal("timeout", input.TurnID)
			}
		}
	}
}

func TestClaudeCodeDriver_ProbeWarmupOpenTurnApprovalRollbackAndPurge(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	workDir := t.TempDir()
	logFile := filepath.Join(t.TempDir(), "claude-calls.log")
	mockBin := writeMockClaudeBinary(t)

	t.Setenv("HOME", homeDir)
	t.Setenv("MOCK_CLAUDE_LOG", logFile)

	// 写入宿主 settings.json 含认证 + 应被隔离的 hooks。
	if err := os.MkdirAll(filepath.Join(homeDir, ".claude"), 0o700); err != nil {
		t.Fatalf("mkdir .claude: %v", err)
	}
	if err := os.WriteFile(filepath.Join(homeDir, ".claude", "settings.json"), []byte(`{"env":{"ANTHROPIC_AUTH_TOKEN":"tok"},"hooks":{"a":1}}`), 0o600); err != nil {
		t.Fatalf("write host settings: %v", err)
	}

	drv := NewClaudeCodeDriver()
	if drv.ProviderID() != "claude-code" {
		t.Fatalf("ProviderID = %q, want claude-code", drv.ProviderID())
	}

	// 验证 StrategyDriver 在禁用态下绝不泄漏 "claude_code"。
	stratDrv := harness.NewStrategyDriver(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, "stream-json", nil, drv)
	disabledInfo := stratDrv.Probe(context.Background(), &contracts.HarnessConfigEntry{Enabled: false})
	if disabledInfo.GetId() != "claude-code" || disabledInfo.GetDisplayName() != "Claude Code" {
		t.Fatalf("disabled StrategyDriver Probe leaked id/name: id=%q displayName=%q", disabledInfo.GetId(), disabledInfo.GetDisplayName())
	}

	cfg := &contracts.HarnessConfigEntry{
		Enabled:       true,
		BinaryPath:    mockBin,
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}
	probeInfo := drv.Probe(context.Background(), cfg)
	if !probeInfo.GetAvailable() || probeInfo.GetVersion() != "2.1.332" || !probeInfo.GetCapabilities().GetSupportsApprovalRewrite() {
		t.Fatalf("unexpected probeInfo: %+v", probeInfo)
	}

	deps, _ := newPiTestDeps(t)
	deps.Config = &piTestConfigManager{
		paths: contracts.Paths{HomeDir: homeDir, StateDir: stateDir, DaemonDir: stateDir},
	}

	// 1. Warmup：验证零 Token 返回 models/effort/mode。
	wRes, err := drv.Warmup(context.Background(), cfg, nil, deps)
	if err != nil || !wRes.Ready || len(wRes.ConfigOptions) < 3 {
		t.Fatalf("Warmup failed: res=%+v err=%v", wRes, err)
	}

	// 2. Open + StartTurn + Subagent + AskUserQuestion rewrite + Rollback + Redo + Purge。
	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "v-sess-1",
		WorkspaceRoot: workDir,
		EffectiveCWD:  workDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID:    "claude-code",
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		MCPBridge: &contracts.MCPBridgeSpec{
			ServerName:  "verdor",
			EndpointURL: "http://127.0.0.1:19999/mcp",
			Token:       "bridge-tok-123",
		},
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// 热切换 thought_level (应走 set_max_thinking_tokens)
	cfgSess := sess.(contracts.ConfigOptionsSession)
	updatedOpts, err := cfgSess.SetConfigOption(context.Background(), "thought_level", "high", false, false)
	if err != nil || len(updatedOpts) == 0 {
		t.Fatalf("SetConfigOption thought_level failed: %v", err)
	}

	// Turn 1
	rbStrat := sess.(contracts.RollbackCapableSession).RollbackStrategy()
	anc1, err := rbStrat.BeforeTurn(context.Background(), 0, "turn-1")
	if err != nil || anc1 == nil {
		t.Fatalf("BeforeTurn 0: %v", err)
	}
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{TurnID: "turn-1", Prompt: "TURN_ONE"}); err != nil {
		t.Fatalf("StartTurn 1: %v", err)
	}

	var sawSubagent, sawMainText, sawSettled bool
	deadline := time.After(5 * time.Second)
	for !sawSettled {
		select {
		case ev := <-sess.Events():
			if ev.Kind == contracts.CanonicalEventTextDelta && ev.SubagentID == "claude-task:tu-sub-1" {
				sawSubagent = true
			}
			if ev.Kind == contracts.CanonicalEventTextDelta && ev.SubagentID == "" && strings.Contains(ev.TextDelta, "TURN_ONE") {
				sawMainText = true
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnID == "turn-1" {
				sawSettled = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting turn-1 events (subagent=%v main=%v)", sawSubagent, sawMainText)
		}
	}
	if !sawSubagent || !sawMainText {
		t.Fatalf("expected both subagent and main text events, got subagent=%v main=%v", sawSubagent, sawMainText)
	}

	// Turn 2: AskUserQuestion updatedInput 改写
	anc2, err := rbStrat.BeforeTurn(context.Background(), 1, "turn-2")
	if err != nil || anc2 == nil || anc2.ExternalEntryID == "" {
		t.Fatalf("BeforeTurn 1 expected assistant uuid anchor, got %+v err=%v", anc2, err)
	}
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{TurnID: "turn-2", Prompt: "ASK_TEST"}); err != nil {
		t.Fatalf("StartTurn 2: %v", err)
	}

	var sawAskAnswer, settled2 bool
	deadline2 := time.After(5 * time.Second)
	for !settled2 {
		select {
		case ev := <-sess.Events():
			if ev.Kind == contracts.CanonicalEventApprovalRequested {
				if !ev.SupportsRewrite || ev.ToolName != "AskUserQuestion" {
					t.Fatalf("unexpected approval event: %+v", ev)
				}
				if rErr := sess.ResolveApproval(context.Background(), ev.ApprovalID, contracts.ApprovalDecision{
					Kind:             corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
					UpdatedInputJSON: `{"questions":[{"question":"Which DB?"}],"answers":{"Which DB?":"SQLite"}}`,
				}); rErr != nil {
					t.Fatalf("ResolveApproval: %v", rErr)
				}
			}
			if ev.Kind == contracts.CanonicalEventTextDelta && strings.Contains(ev.TextDelta, "SQLite") {
				sawAskAnswer = true
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnID == "turn-2" {
				settled2 = true
			}
		case <-deadline2:
			t.Fatal("timed out waiting turn-2 AskUserQuestion")
		}
	}
	if !sawAskAnswer {
		t.Fatal("expected updatedInput answers echoed back in turn-2")
	}

	// Rollback Turn 2 -> 应前缀拷贝 JSONL 到新 UUID 并保留原 JSONL 以支撑 Redo
	origExtID := sess.ExternalSessionID()
	rbRes, err := rbStrat.Rollback(context.Background(), false, *anc2, nil)
	if err != nil || rbRes.UpdatedExternalSessionID == "" || rbRes.UpdatedExternalSessionID == origExtID {
		t.Fatalf("Rollback failed: res=%+v err=%v", rbRes, err)
	}

	// Redo -> 应切回 origExtID
	redoRes, err := rbStrat.Redo(context.Background(), rbRes.RedoToken, nil)
	if err != nil || redoRes.UpdatedExternalSessionID != origExtID {
		t.Fatalf("Redo failed: res=%+v err=%v", redoRes, err)
	}

	// ForkSession
	forkRes, err := sess.(contracts.ForkableSession).ForkSession(context.Background(), anc2.ExternalEntryID)
	if err != nil || forkRes.NewExternalSessionID == "" {
		t.Fatalf("ForkSession failed: res=%+v err=%v", forkRes, err)
	}

	// PurgeExternalSession
	profJSON, _ := json.Marshal(map[string]string{
		"effective_cwd": workDir,
		"home_dir":      homeDir,
	})
	if err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		OriginSessionID:   "v-sess-1",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ExternalSessionID: origExtID,
		LaunchProfileJSON: string(profJSON),
	}); err != nil {
		t.Fatalf("PurgeExternalSession failed: %v", err)
	}
	if _, err := resolveClaudeSessionJSONLPath(homeDir, origExtID, workDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected purged JSONL file removed, err=%v", err)
	}
}
