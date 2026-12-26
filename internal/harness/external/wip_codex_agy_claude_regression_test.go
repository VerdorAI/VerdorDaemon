package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func TestCodexMuxConn_ChildThreadInboundRoutingUsageIsolationAndCascadeDetach(t *testing.T) {
	conn := &codexMuxConn{
		threads:      make(map[string]*codexSession),
		childThreads: make(map[string]*codexSession),
	}
	sess := &codexSession{
		conn:              conn,
		emitter:           harness.NewEventEmitter(64),
		threadID:          "thr-parent-1",
		toolNames:         make(map[string]string),
		toolStartTimes:    make(map[string]time.Time),
		collabSubagentIDs: make(map[string]string),
		pendingApprovals:  make(map[string]codexPendingServerReq),
	}
	conn.attachThread("thr-parent-1", sess)
	if got := conn.activeThreadCount(); got != 1 {
		t.Fatalf("activeThreadCount() = %d, want 1", got)
	}

	// 1. 父线程启动协作子代理，子线程自动注册至 conn.childThreads 且不计入 activeThreadCount。
	conn.dispatchInboundFrame([]byte(`{"method":"item/started","params":{"threadId":"thr-parent-1","item":{"id":"collab-9","type":"collabAgentToolCall","tool":"spawn_agent","prompt":"Audit","receiverThreadIds":["thr-child-9"]}}}`))
	if got := conn.activeThreadCount(); got != 1 {
		t.Fatalf("activeThreadCount() after child registration = %d, want 1", got)
	}

	// 2. 子线程增量事件与反向 ServerRequest 审批帧经真实 dispatchInboundFrame 路由并携带 SubagentID。
	conn.dispatchInboundFrame([]byte(`{"method":"item/agentMessage/delta","params":{"threadId":"thr-child-9","itemId":"msg-c9","delta":"child output"}}`))
	conn.dispatchInboundFrame([]byte(`{"id":77,"method":"item/commandExecution/requestApproval","params":{"threadId":"thr-child-9","turnId":"t-1","itemId":"cmd-c9","command":"go test","reason":"need test"}}`))

	// 3. 父线程与子线程交错上报 tokenUsage：子线程用量不得覆盖父会话 s.lastTotalUsage。
	conn.dispatchInboundFrame([]byte(`{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-parent-1","turnId":"t-1","tokenUsage":{"last":{"inputTokens":60,"outputTokens":40,"totalTokens":100},"total":{"inputTokens":60,"outputTokens":40,"totalTokens":100}}}}`))
	conn.dispatchInboundFrame([]byte(`{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-child-9","turnId":"t-c9","tokenUsage":{"last":{"inputTokens":4000,"outputTokens":1000,"totalTokens":5000},"total":{"inputTokens":4000,"outputTokens":1000,"totalTokens":5000}}}}`))
	conn.dispatchInboundFrame([]byte(`{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-parent-1","turnId":"t-1","tokenUsage":{"last":{"inputTokens":90,"outputTokens":60,"totalTokens":150},"total":{"inputTokens":90,"outputTokens":60,"totalTokens":150}}}}`))

	events := drainSessionEvents(sess.emitter.Events())
	const wantSubID = "codex-thread:thr-child-9"
	var (
		sawChildDelta    bool
		sawChildApproval bool
		usageDeltas      []uint64
	)
	for _, ev := range events {
		switch ev.Kind {
		case contracts.CanonicalEventTextDelta:
			if ev.SubagentID == wantSubID && ev.TextDelta == "child output" {
				sawChildDelta = true
			}
		case contracts.CanonicalEventApprovalRequested:
			if ev.SubagentID == wantSubID && ev.ToolCallID == "cmd-c9" {
				sawChildApproval = true
			}
		case contracts.CanonicalEventUsageUpdated:
			if ev.Usage != nil {
				usageDeltas = append(usageDeltas, ev.Usage.InputTokens+ev.Usage.OutputTokens)
			}
		}
	}
	if !sawChildDelta || !sawChildApproval {
		t.Fatalf("missing child routed events: delta=%v approval=%v events=%+v", sawChildDelta, sawChildApproval, events)
	}
	if len(usageDeltas) != 2 || usageDeltas[0] != 100 || usageDeltas[1] != 50 {
		t.Fatalf("parent usage deltas corrupted by child thread: got %v, want [100 50]", usageDeltas)
	}

	// 4. 关闭父会话级联清理 threads 与 childThreads。
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("sess.Close: %v", err)
	}
	conn.mu.RLock()
	remParent := len(conn.threads)
	remChild := len(conn.childThreads)
	conn.mu.RUnlock()
	if remParent != 0 || remChild != 0 {
		t.Fatalf("expected cascade cleanup on Close, got threads=%d childThreads=%d", remParent, remChild)
	}
}

func TestAntigravityTranscript_PreambleSystemMessageTaskSenderCompactTruncatedAndQueueReset(t *testing.T) {
	wsDir := t.TempDir()
	brainRoot := filepath.Join(wsDir, "brain")
	parentConvID := "5009c392-ff9e-4859-a8d4-1c4cf58b6963"
	childConvID := "99c2b266-d1cb-4a48-a899-04ca196ed7e8"
	parentCompact := filepath.Join(brainRoot, parentConvID, ".system_generated", "logs", "transcript.jsonl")
	childFull := filepath.Join(brainRoot, childConvID, ".system_generated", "logs", "transcript_full.jsonl")

	// 1. 验证带前导语字面量 <SYSTEM_MESSAGE> 的真实系统消息解析，且完整保留 /task-30 后缀。
	taskWakeText := "The following is a <SYSTEM_MESSAGE> not actually sent by the user. It is provided by the system as important information to pay attention to.\n\n" +
		"<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-26T10:07:59Z sender=" + parentConvID + "/task-30 priority=MESSAGE_PRIORITY_HIGH content=Task finished\n</SYSTEM_MESSAGE>"
	sender, body, ok := extractAgySystemMessagePayload(taskWakeText)
	if !ok || sender != parentConvID+"/task-30" || body != "Task finished" {
		t.Fatalf("unexpected task wakeup parse: ok=%v sender=%q body=%q", ok, sender, body)
	}
	if isSafeAgyConversationID(sender) {
		t.Fatalf("task sender %q with '/' must not pass isSafeAgyConversationID", sender)
	}

	fullPrompt := "你正在对整个仓库执行深度安全审计，请重点检查第一行\n第二行以及后续长段落细节内容。"
	truncatedArg := "\"你正在对整个仓库执行深度安全审计，请重点检查第一行\\n第二行\n<truncated 304 bytes>"
	truncatedArgJSON, _ := json.Marshal(truncatedArg)
	nowRFC := time.Now().UTC().Format(time.RFC3339)

	// 2. 父紧凑版 transcript：先模拟上一轮中断遗留未消费 tool_call，再写带 <truncated N bytes> 的 invoke_subagent。
	parentGeneric, _ := json.Marshal("Created At: " + nowRFC + "\nCompleted At: " + nowRFC + "\n{\"conversationId\":\"" + childConvID + "\"}")
	writeTranscriptLines(t, parentCompact,
		`{"step_index":0,"source":"MODEL","type":"PLANNER_RESPONSE","status":"CANCELED","created_at":"`+nowRFC+`","tool_calls":[{"name":"invoke_subagent","args":{"Role":"\"StaleRole\"","Prompt":"\"StalePrompt\""}}]}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"`+nowRFC+`","tool_calls":[{"name":"invoke_subagent","args":{"Role":"\"Security Auditor\"","Prompt":`+string(truncatedArgJSON)+`}}]}`,
		`{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"`+nowRFC+`","content":`+string(parentGeneric)+`}`,
	)

	// 3. 子 transcript：含中断残留 tool_call、带前导语的 /task-30 内部回执（必须过滤）与真实父会话跟进消息（必须透出）。
	followUpContent, _ := json.Marshal("The following is a <SYSTEM_MESSAGE> not actually sent by the user.\n\n<SYSTEM_MESSAGE>\n[Message] timestamp=" + nowRFC + " sender=" + parentConvID + " priority=MESSAGE_PRIORITY_HIGH content=请补充单测验证\n</SYSTEM_MESSAGE>")
	taskContentJSON, _ := json.Marshal(taskWakeText)
	writeTranscriptLines(t, childFull,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"CANCELED","created_at":"`+nowRFC+`","tool_calls":[{"name":"read_file","args":{"Path":"/stale1"}},{"name":"read_file","args":{"Path":"/stale2"}}]}`,
		`{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"`+nowRFC+`","content":"stale1-out"}`,
		`{"step_index":3,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"`+nowRFC+`","content":`+string(taskContentJSON)+`}`,
		`{"step_index":4,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"`+nowRFC+`","content":`+string(followUpContent)+`}`,
		`{"step_index":5,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"`+nowRFC+`","tool_calls":[{"name":"run_command","args":{"CommandLine":"go test"}}]}`,
		`{"step_index":6,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"`+nowRFC+`","content":"PASS"}`,
	)

	var (
		mu      sync.Mutex
		emitted []contracts.CanonicalEvent
	)
	bridge := newAgySubagentTranscriptBridge([]string{brainRoot}, func() string { return parentConvID }, func(ev contracts.CanonicalEvent) {
		mu.Lock()
		emitted = append(emitted, ev)
		mu.Unlock()
	}, 15*time.Millisecond)

	bridge.RegisterEntries([]agySubagentEntry{
		{
			SubagentID:       "agy-sub:stale",
			ParentToolCallID: "tc-stale",
			Kind:             agySubagentToolInvoke,
			Title:            "StaleRole",
			Description:      "StalePrompt",
		},
		{
			SubagentID:       "agy-sub:auditor",
			ParentToolCallID: "tc-auditor",
			Kind:             agySubagentToolInvoke,
			Title:            "Security Auditor",
			Description:      fullPrompt,
		},
	}, time.Now().UnixMilli())

	// 内部后台任务回执绝不能被误绑为子代理会话。
	bridge.ObserveParentNotificationText(taskWakeText)
	bridge.DrainAll()

	// 4. 并发调用 Close() 验证所有协程均安全等待轮询协程退出，零竞态。
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			bridge.Close()
		}()
	}
	wg.Wait()

	mu.Lock()
	got := append([]contracts.CanonicalEvent(nil), emitted...)
	mu.Unlock()

	var sawFollowUp, sawRunCmdCompleted bool
	for _, ev := range got {
		if ev.SubagentID == "agy-sub:stale" || ev.RecipientSubagentID == "agy-sub:stale" {
			t.Fatalf("stale interrupted parent pending call must not steal child binding: %+v", ev)
		}
		if ev.Kind == contracts.CanonicalEventSubagentMessage && strings.Contains(ev.TextDelta, "Task finished") {
			t.Fatalf("internal /task-30 SYSTEM_MESSAGE leaked as SubagentMessage: %+v", ev)
		}
		if ev.Kind == contracts.CanonicalEventSubagentMessage && ev.RecipientSubagentID == "agy-sub:auditor" && ev.TextDelta == "请补充单测验证" {
			sawFollowUp = true
		}
		if ev.Kind == contracts.CanonicalEventToolCallCompleted && ev.SubagentID == "agy-sub:auditor" && ev.Output == "PASS" {
			if ev.ToolName != "run_command" {
				t.Fatalf("expected step 6 GENERIC matched to run_command after queue reset, got %q", ev.ToolName)
			}
			sawRunCmdCompleted = true
		}
	}
	if !sawFollowUp || !sawRunCmdCompleted {
		t.Fatalf("expected followUp=%v and run_command completed=%v, events=%+v", sawFollowUp, sawRunCmdCompleted, got)
	}
}

func TestAntigravityAssistantTextDoesNotTriggerScheduleSuicide(t *testing.T) {
	wsDir := t.TempDir()

	// 1. ACP AgentMessageChunk 不得误触一次性定时器自杀。
	acpSess := &acpSession{
		kind:                  corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		providerID:            "antigravity",
		sessionID:             "sess-no-suicide-acp",
		workspaceRoot:         wsDir,
		effectiveCWD:          wsDir,
		allowedPaths:          []string{wsDir},
		allowedLogRoots:       []string{wsDir},
		externalSessionID:     "conv-acp-1",
		events:                make(chan contracts.CanonicalEvent, 64),
		toolCalls:             make(map[string]*trackedToolCall),
		managedTerminals:      make(map[string]struct{}),
		terminalSessionOwners: make(map[string]string),
		closedCh:              make(chan struct{}),
		eventsClosed:          make(chan struct{}),
	}
	acpSess.initBGTracker(3*time.Second, nil)
	defer acpSess.closeBGTracker()

	acpSess.agyAdapter.OnToolStart("tc-s1", "schedule", `{"DurationSeconds":120,"Prompt":"Check deploy"}`, "")
	acpSess.agyAdapter.OnToolEnd("tc-s1", "schedule", "TaskId: timer-acp-99", false)

	handler := &acpClientHandler{sess: acpSess}
	_ = handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "conv-acp-1",
		Update:    acp.UpdateAgentMessageText("Timer timer-acp-99 fired! Wait for <SYSTEM_MESSAGE> [Message]Check deploy"),
	})
	if snap, ok := acpSess.bgTracker.GetTask("timer-acp-99"); !ok || snap.GetStatus() != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("ACP assistant output killed schedule timer-acp-99: %+v", snap)
	}

	// 2. stream-json assistant/text_delta 不得误触一次性定时器自杀。
	sjSess := &antigravityStreamSession{
		sessionID:       "sess-no-suicide-sj",
		workspaceRoot:   wsDir,
		effectiveCWD:    wsDir,
		allowedLogRoots: []string{wsDir},
		events:          make(chan contracts.CanonicalEvent, 64),
		toolCallNames:   make(map[string]string),
		closedCh:        make(chan struct{}),
		eventsClosed:    make(chan struct{}),
	}
	sjSess.initBGTracker(3*time.Second, nil)
	defer sjSess.closeBGTracker()

	sjSess.agyAdapter.OnToolStart("tc-s2", "schedule", `{"DurationSeconds":120,"Prompt":"Check deploy"}`, "")
	sjSess.agyAdapter.OnToolEnd("tc-s2", "schedule", "TaskId: timer-sj-99", false)

	sjSess.handleNDJSONLine([]byte(`{"type":"text_delta","text":"Timer timer-sj-99 fired! [Message] Check deploy"}`))
	sjSess.handleNDJSONLine([]byte(`{"type":"assistant","text":"Timer timer-sj-99 fired!","message":{"content":[{"type":"text","text":"<SYSTEM_MESSAGE>\n[Message] timer-sj-99\n</SYSTEM_MESSAGE>"}]}}`))
	if snap, ok := sjSess.bgTracker.GetTask("timer-sj-99"); !ok || snap.GetStatus() != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("stream-json assistant output killed schedule timer-sj-99: %+v", snap)
	}
}

func TestClaudeAllowedLogRoots_ExcludesCredentialParentDirs(t *testing.T) {
	baseDir, err := os.MkdirTemp(".", "claude-log-roots-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer func() { _ = os.RemoveAll(baseDir) }()
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		t.Fatalf("Abs: %v", err)
	}

	wsDir := filepath.Join(absBase, "ws")
	homeDir := filepath.Join(absBase, "home")
	isoDir := filepath.Join(absBase, "acct-iso")
	cfgDir := filepath.Join(absBase, "claude-cfg")
	profDir := filepath.Join(absBase, "claude-clean")

	credFile := filepath.Join(homeDir, ".claude", ".credentials.json")
	isoCredFile := filepath.Join(isoDir, ".credentials.json")
	taskLogFile := filepath.Join(homeDir, ".claude", "tasks", "bg-1.output")
	for _, f := range []string{credFile, isoCredFile, taskLogFile} {
		if err := os.MkdirAll(filepath.Dir(f), 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", f, err)
		}
		if err := os.WriteFile(f, []byte("payload\n"), 0o600); err != nil {
			t.Fatalf("write %s: %v", f, err)
		}
	}

	roots := buildClaudeAllowedLogRoots(claudeLaunchConfig{
		WorkspaceRoot: wsDir,
		EffectiveCWD:  wsDir,
		HomeDir:       homeDir,
		Account:       &contracts.ResolvedHarnessAccount{IsolatedDir: isoDir},
		IsoProfile:    &ClaudeIsolationProfile{ProfileDir: profDir, ClaudeConfigDir: cfgDir},
	})

	for _, forbidden := range []string{
		homeDir,
		filepath.Join(homeDir, ".claude"),
		isoDir,
		filepath.Join(isoDir, ".claude"),
		cfgDir,
		profDir,
	} {
		for _, r := range roots {
			if r == forbidden {
				t.Fatalf("credential parent directory %q must not be in Claude AllowedLogRoots: %v", forbidden, roots)
			}
		}
	}

	tailer := bgtrack.NewSafeFileTailer(roots)
	if _, _, _, err := tailer.ReadDelta(credFile, 0, 128); err == nil {
		t.Fatalf("expected ~/.claude/.credentials.json to be blocked, roots=%v", roots)
	}
	if _, _, _, err := tailer.ReadDelta(isoCredFile, 0, 128); err == nil {
		t.Fatalf("expected isolated .credentials.json to be blocked, roots=%v", roots)
	}
	if data, _, exists, err := tailer.ReadDelta(taskLogFile, 0, 128); err != nil || !exists || string(data) != "payload\n" {
		t.Fatalf("expected ~/.claude/tasks/bg-1.output readable, got data=%q exists=%v err=%v", string(data), exists, err)
	}
}
