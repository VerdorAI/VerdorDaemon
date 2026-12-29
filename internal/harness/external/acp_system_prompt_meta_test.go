package external

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
)

func TestPrepareACPSystemPromptThreeTiersAndMCPGating(t *testing.T) {
	t.Parallel()

	// 1. 工具通道门控：无 MCP 时剥离 SkillsSummary，有 MCP 时拼接。
	cfg := ACPLaunchConfig{
		BaseSystemPrompt: "Base instruction",
		SkillsSummary:    "# Verdor Skills\n- verdor-github-help — GitHub",
	}
	if got := resolveEffectiveACPSystemPrompt(cfg, false); got != "Base instruction" {
		t.Fatalf("without MCP must not inject SkillsSummary, got %q", got)
	}
	if got := resolveEffectiveACPSystemPrompt(cfg, true); !strings.Contains(got, "verdor-github-help") {
		t.Fatalf("with MCP must include SkillsSummary, got %q", got)
	}

	// 2. Tier A：标准 sessionCapabilities.systemPrompt 优先于 Antigravity _meta。
	var tierAResp acp.InitializeResponse
	if err := json.Unmarshal([]byte(`{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"systemPrompt":{}},"_meta":{"antigravity":{"systemPrompt":{"append":true}}}}}`), &tierAResp); err != nil {
		t.Fatalf("unmarshal Tier A resp: %v", err)
	}
	sp, meta, fb := prepareACPSystemPromptForAgent("hello sys", corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, tierAResp, false)
	if sp == nil || len(meta) != 0 || fb != "" {
		t.Fatalf("expected Tier A, got sp=%v meta=%v fb=%q", sp, meta, fb)
	}

	// 3. Tier B：Antigravity _meta.antigravity.systemPrompt.append 必须为纯 string。
	var tierBResp acp.InitializeResponse
	if err := json.Unmarshal([]byte(`{"protocolVersion":1,"agentCapabilities":{"_meta":{"antigravity":{"systemPrompt":{"append":true}}}}}`), &tierBResp); err != nil {
		t.Fatalf("unmarshal Tier B resp: %v", err)
	}
	sp, meta, fb = prepareACPSystemPromptForAgent("hello agy", corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, tierBResp, false)
	if sp != nil || fb != "" || len(meta) == 0 {
		t.Fatalf("expected Tier B meta, got sp=%v meta=%v fb=%q", sp, meta, fb)
	}
	rawMeta, _ := json.Marshal(meta)
	var decoded struct {
		Antigravity struct {
			SystemPrompt struct {
				Append any `json:"append"`
			} `json:"systemPrompt"`
		} `json:"antigravity"`
	}
	if err := json.Unmarshal(rawMeta, &decoded); err != nil {
		t.Fatalf("decode meta: %v", err)
	}
	appendStr, ok := decoded.Antigravity.SystemPrompt.Append.(string)
	if !ok || appendStr != "hello agy" {
		t.Fatalf("Tier B append must be plain string 'hello agy', got %T (%v)", decoded.Antigravity.SystemPrompt.Append, decoded.Antigravity.SystemPrompt.Append)
	}

	// 4. disable_agy_meta_system_prompt=true 一键回退至 Tier C。
	sp, meta, fb = prepareACPSystemPromptForAgent("hello agy", corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, tierBResp, true)
	if sp != nil || len(meta) != 0 || fb != "hello agy" {
		t.Fatalf("expected Tier C fallback when disabled, got sp=%v meta=%v fb=%q", sp, meta, fb)
	}

	// 5. 非 Antigravity 代理绝不走 Tier B _meta。
	sp, meta, fb = prepareACPSystemPromptForAgent("hello acp", corev1.HarnessKind_HARNESS_KIND_ACP, tierBResp, false)
	if sp != nil || len(meta) != 0 || fb != "hello acp" {
		t.Fatalf("non-Antigravity agent must fall back to Tier C, got sp=%v meta=%v fb=%q", sp, meta, fb)
	}
}

func TestACPRollbackFiveRPCsPropagateSysPromptMetaAndRestoreFallback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	reqR, reqW := io.Pipe()
	respR, respW := io.Pipe()
	defer reqR.Close()
	defer reqW.Close()
	defer respR.Close()
	defer respW.Close()

	type capturedRPC struct {
		Method string
		Meta   map[string]any
	}
	var (
		mu       sync.Mutex
		captured []capturedRPC
		nextID   int
	)

	go func() {
		dec := json.NewDecoder(reqR)
		for {
			var frame struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params struct {
					Meta map[string]any `json:"_meta"`
				} `json:"params"`
			}
			if err := dec.Decode(&frame); err != nil {
				return
			}
			mu.Lock()
			captured = append(captured, capturedRPC{Method: frame.Method, Meta: frame.Params.Meta})
			nextID++
			sid := fmt.Sprintf("ext-%d", nextID)
			mu.Unlock()

			switch frame.Method {
			case "session/new", "session/fork":
				_, _ = fmt.Fprintf(respW, `{"jsonrpc":"2.0","id":%s,"result":{"sessionId":%q}}`+"\n", string(frame.ID), sid)
			case "session/resume":
				// 让 resume 故意失败一次以触发第 5 处 LoadSession 回退，覆盖全部 5 处 RPC！
				mu.Lock()
				resumeCalls := 0
				for _, c := range captured {
					if c.Method == "session/resume" {
						resumeCalls++
					}
				}
				mu.Unlock()
				if resumeCalls == 2 {
					_, _ = fmt.Fprintf(respW, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"resume unsupported"}}`+"\n", string(frame.ID))
				} else {
					_, _ = fmt.Fprintf(respW, `{"jsonrpc":"2.0","id":%s,"result":{}}`+"\n", string(frame.ID))
				}
			case "session/load", "session/close":
				_, _ = fmt.Fprintf(respW, `{"jsonrpc":"2.0","id":%s,"result":{}}`+"\n", string(frame.ID))
			}
		}
	}()

	meta := buildAgySystemPromptMeta("SENTINEL_META_PROMPT")
	sess := &acpSession{
		sessionID:         "sess_rb",
		kind:              corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		effectiveCWD:      t.TempDir(),
		externalSessionID: "ext-init",
		caps:              defaultACPCapabilities(true),
		supportsFork:      true,
		supportsResume:    true,
		supportsLoad:      true,
		supportsClose:     true,
		sysPromptMeta:     meta,
		events:            make(chan contracts.CanonicalEvent, 16),
		planTracker:       plan.NewTracker(),
		claudeTasks:       plan.NewClaudeTaskTracker(),
		toolCalls:         make(map[string]*trackedToolCall),
		pendingApprovals:  make(map[string]*pendingApproval),
		closedCh:          make(chan struct{}),
		eventsClosed:      make(chan struct{}),
	}
	sess.conn = acp.NewClientSideConnection(&acpClientHandler{sess: sess}, reqW, respR)
	strat := sess.RollbackStrategy().(*acpRollbackStrategy)

	// 1. BeforeTurn(turnIndex=1) -> runForkAsync (RPC #1: UnstableForkSession)
	anc, err := strat.BeforeTurn(ctx, 1, "turn-2")
	if err != nil || anc == nil || anc.PreTurnExternalID == "" {
		t.Fatalf("BeforeTurn failed: anc=%+v err=%v", anc, err)
	}
	// 2. Rollback(isFirstTurn=true) -> (RPC #2: NewSession)
	if _, err := strat.Rollback(ctx, true, *anc, nil); err != nil {
		t.Fatalf("Rollback(first) failed: %v", err)
	}
	// 3. Rollback(isFirstTurn=false) -> (RPC #3: ResumeSession + RPC #4: UnstableForkSession)
	if _, err := strat.Rollback(ctx, false, *anc, nil); err != nil {
		t.Fatalf("Rollback(non-first) failed: %v", err)
	}
	// 4. Redo -> resume fails on 2nd call -> fallback (RPC #5: LoadSession)
	if _, err := strat.Redo(ctx, contracts.RollbackRedoToken{PreviousExternalSessionID: "ext-init"}, nil); err != nil {
		t.Fatalf("Redo failed: %v", err)
	}

	mu.Lock()
	seen := map[string]int{}
	for _, c := range captured {
		if c.Method == "session/close" {
			continue
		}
		seen[c.Method]++
		agy, _ := c.Meta["antigravity"].(map[string]any)
		spMap, _ := agy["systemPrompt"].(map[string]any)
		if got, _ := spMap["append"].(string); got != "SENTINEL_META_PROMPT" {
			mu.Unlock()
			t.Fatalf("RPC %s missing or malformed _meta.antigravity.systemPrompt.append: %#v", c.Method, c.Meta)
		}
	}
	mu.Unlock()
	if seen["session/fork"] < 2 || seen["session/new"] < 1 || seen["session/resume"] < 2 || seen["session/load"] < 1 {
		t.Fatalf("expected all 5 rollback RPC paths covered, got counts: %v", seen)
	}

	// 额外验证 Tier C 首轮 /undo 恢复母本（fallbackSystemPrompt -> pendingSystemPrompt）。
	sess.sysPromptMeta = nil
	sess.fallbackSystemPrompt = "TIER_C_MOTHER"
	sess.pendingSystemPrompt = ""
	if _, err := strat.Rollback(ctx, true, *anc, nil); err != nil {
		t.Fatalf("Tier C first-turn rollback failed: %v", err)
	}
	if sess.pendingSystemPrompt != "TIER_C_MOTHER" {
		t.Fatalf("Tier C first-turn rollback must restore fallbackSystemPrompt, got %q", sess.pendingSystemPrompt)
	}
}

func TestACPTierCResumedNoReinjectAndPostCompactReminder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	reqR, reqW := io.Pipe()
	respR, respW := io.Pipe()
	defer reqR.Close()
	defer reqW.Close()
	defer respR.Close()
	defer respW.Close()

	var prompts [][]acp.ContentBlock
	var mu sync.Mutex
	doneReading := make(chan struct{})
	go func() {
		defer close(doneReading)
		dec := json.NewDecoder(reqR)
		for {
			var frame struct {
				ID     json.RawMessage   `json:"id"`
				Method string            `json:"method"`
				Params acp.PromptRequest `json:"params"`
			}
			if err := dec.Decode(&frame); err != nil {
				return
			}
			if frame.Method == "session/prompt" {
				mu.Lock()
				prompts = append(prompts, frame.Params.Prompt)
				mu.Unlock()
				_, _ = fmt.Fprintf(respW, `{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}`+"\n", string(frame.ID))
			}
		}
	}()

	sess := &acpSession{
		sessionID:            "sess_tierc",
		kind:                 corev1.HarnessKind_HARNESS_KIND_ACP,
		externalSessionID:    "ext-tierc",
		caps:                 defaultACPCapabilities(true),
		fallbackSystemPrompt: "BASE_SYS",
		pendingSystemPrompt:  "", // 模拟 resumed == true 已清空
		compactSkillReminder: "[Verdor Skills Reminder] Key active skills: verdor-github-help.",
		events:               make(chan contracts.CanonicalEvent, 16),
		planTracker:          plan.NewTracker(),
		claudeTasks:          plan.NewClaudeTaskTracker(),
		toolCalls:            make(map[string]*trackedToolCall),
		pendingApprovals:     make(map[string]*pendingApproval),
		closedCh:             make(chan struct{}),
		eventsClosed:         make(chan struct{}),
	}
	sess.conn = acp.NewClientSideConnection(&acpClientHandler{sess: sess}, reqW, respR)

	// 恢复后首轮不应重注 <system_instructions>。
	if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: "t1", Prompt: "hello"}); err != nil {
		t.Fatalf("StartTurn t1: %v", err)
	}
	<-sess.events // TurnSettled

	// 触发压缩后重锚：仅下一轮前置注入一次 compactSkillReminder，随后自动复位。
	sess.MarkCompactedReminder()
	if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: "t2", Prompt: "after compact"}); err != nil {
		t.Fatalf("StartTurn t2: %v", err)
	}
	<-sess.events

	if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: "t3", Prompt: "normal turn"}); err != nil {
		t.Fatalf("StartTurn t3: %v", err)
	}
	<-sess.events

	mu.Lock()
	defer mu.Unlock()
	if len(prompts) != 3 {
		t.Fatalf("want 3 prompts, got %d", len(prompts))
	}
	if len(prompts[0]) != 1 || extractACPContentText(prompts[0][0]) != "hello" {
		t.Fatalf("resumed turn must not re-inject system_instructions, got %+v", prompts[0])
	}
	if len(prompts[1]) != 2 || !strings.Contains(extractACPContentText(prompts[1][0]), "verdor-github-help") {
		t.Fatalf("post-compact turn must prepend compactSkillReminder, got %+v", prompts[1])
	}
	if len(prompts[2]) != 1 || extractACPContentText(prompts[2][0]) != "normal turn" {
		t.Fatalf("post-compact reminder must reset after single injection, got %+v", prompts[2])
	}
}

func TestAntigravityStreamSessionInstructionNoSkillsAndRestoreSkip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	checkTurnText := func(t *testing.T, restoring bool, extID string) string {
		t.Helper()
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		defer r.Close()
		defer w.Close()

		sess := &antigravityStreamSession{
			sessionID:           "sess-sj",
			externalSessionID:   extID,
			pendingSystemPrompt: composeEffectiveSystemPrompt("Global Rule A", "Repos Summary B"),
			summaryInjected:     restoring && extID != "",
			stdinW:              w,
			events:              make(chan contracts.CanonicalEvent, 8),
			toolStartTimes:      make(map[string]time.Time),
			closedCh:            make(chan struct{}),
			eventsClosed:        make(chan struct{}),
		}
		if sess.ExposesMCPTools() {
			t.Fatalf("stream-json must report ExposesMCPTools=false")
		}
		if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: "t1", Prompt: "user msg"}); err != nil {
			t.Fatalf("StartTurn: %v", err)
		}
		_ = w.Close()
		raw, _ := io.ReadAll(r)
		var decoded struct {
			Message struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		}
		if err := json.Unmarshal(raw, &decoded); err != nil || len(decoded.Message.Content) == 0 {
			t.Fatalf("failed to decode stream-json user frame: err=%v raw=%s", err, string(raw))
		}
		return decoded.Message.Content[0].Text
	}

	fresh := checkTurnText(t, false, "")
	if !strings.Contains(fresh, "<system_instructions>") || !strings.Contains(fresh, "Global Rule A") || !strings.Contains(fresh, "Repos Summary B") {
		t.Fatalf("fresh stream-json turn must inject Instruction + RegisteredReposSummary, got: %s", fresh)
	}
	restored := checkTurnText(t, true, "conv-existing-1")
	if strings.Contains(restored, "<system_instructions>") || strings.Contains(restored, "Global Rule A") {
		t.Fatalf("restored stream-json turn must not re-inject system_instructions, got: %s", restored)
	}
}

func TestShouldDisableAgyMetaSystemPromptWiring(t *testing.T) {
	t.Parallel()

	// 默认关闭（不禁用 Tier B _meta 注入）。
	if shouldDisableAgyMetaSystemPrompt(contracts.OpenSessionOptions{}, nil) {
		t.Fatal("default shouldDisableAgyMetaSystemPrompt must be false")
	}
	// settings.json 引擎级配置开启回退。
	cfgTrue := &contracts.HarnessConfigEntry{Options: map[string]string{"disable_agy_meta_system_prompt": "true"}}
	if !shouldDisableAgyMetaSystemPrompt(contracts.OpenSessionOptions{}, cfgTrue) {
		t.Fatal("settings.json disable_agy_meta_system_prompt=true must return true")
	}
	// 会话级 opts.HarnessOptions=false 覆盖 settings.json=true。
	optsFalse := contracts.OpenSessionOptions{HarnessOptions: map[string]string{"disable_agy_meta_system_prompt": "false"}}
	if shouldDisableAgyMetaSystemPrompt(optsFalse, cfgTrue) {
		t.Fatal("opts.HarnessOptions=false must override settings.json=true")
	}
	// 会话级 opts.HarnessOptions=1 覆盖 settings.json=false。
	cfgFalse := &contracts.HarnessConfigEntry{Options: map[string]string{"disable_agy_meta_system_prompt": "false"}}
	optsOne := contracts.OpenSessionOptions{HarnessOptions: map[string]string{"disable_agy_meta_system_prompt": "1"}}
	if !shouldDisableAgyMetaSystemPrompt(optsOne, cfgFalse) {
		t.Fatal("opts.HarnessOptions=1 must override settings.json=false")
	}
}
