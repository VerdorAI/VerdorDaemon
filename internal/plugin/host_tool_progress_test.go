package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type spyToolProgressPublisher struct {
	mu          sync.Mutex
	subscribers bool
	frames      []*corev1.PluginToolProgressCallback
	sessions    []string
	turns       []string
}

func (s *spyToolProgressPublisher) HasPluginToolProgressSubscribers(sessionID, _ string) bool {
	if strings.TrimSpace(sessionID) == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subscribers
}

func (s *spyToolProgressPublisher) PublishPluginToolProgress(sessionID, turnID string, _ int64, cb *corev1.PluginToolProgressCallback) uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.subscribers || strings.TrimSpace(sessionID) == "" || cb == nil {
		return 0
	}
	s.sessions = append(s.sessions, sessionID)
	s.turns = append(s.turns, turnID)
	s.frames = append(s.frames, cb)
	return 1
}

func TestHostToolProgressAuthThrottleSanitizeAndShortCircuit(t *testing.T) {
	ctx := context.Background()
	pub := &spyToolProgressPublisher{subscribers: true}
	now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

	hub := NewHostCallbackHub(nil, nil,
		WithCallbackToolProgressPublisher(pub),
		WithCallbackToolCallSlotResolver(func(sessionID, execID string) string {
			if sessionID == "sess-1" && execID == "nt_exec_1" {
				return "tc_real_42"
			}
			return ""
		}),
	)
	hub.nowFn = func() time.Time { return now }
	defer func() { _ = hub.Close() }()

	authWithTools := &PluginSessionAuth{
		PluginID: "plug-a", WorkspaceRoot: "/ws/a",
		Manifest: &Manifest{SchemaVersion: 1, ID: "plug-a", Abilities: AbilitiesConfig{Provides: []string{pluginsdk.AbilityAITools}}},
		Scope:    InvocationScope{GrantRevision: 1},
	}
	authNoTools := &PluginSessionAuth{
		PluginID: "plug-no-tools", WorkspaceRoot: "/ws/a",
		Manifest: &Manifest{SchemaVersion: 1, ID: "plug-no-tools", Abilities: AbilitiesConfig{Provides: []string{pluginsdk.AbilityUISDUI}}},
	}

	// 1. 未声明 provides: ai.tools@v1 拒绝；未知 execution_id 返回 FailedPrecondition 且携带 NOT_FOUND Detail。
	if _, err := hub.ReportToolProgressForAuth(ctx, authNoTools, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_exec_1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied without ai.tools@v1, got %v", err)
	}
	if _, err := hub.ReportToolProgressForAuth(ctx, authWithTools, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_unknown"}); status.Code(err) != codes.FailedPrecondition ||
		pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND {
		t.Fatalf("expected FailedPrecondition with NOT_FOUND detail for unknown execID, got %v detail=%+v", err, pluginsdk.ExtractPluginError(err))
	}

	hub.RegisterActiveToolExec(ActiveToolExecRegistration{
		ExecutionID: "nt_exec_1", PluginID: "plug-a", PluginDisplayName: "PlugA",
		WorkspaceRoot: "/ws/a", ToolName: "scan", CanonicalName: "plugin__plug-a__scan",
		SessionID: "sess-1", TurnID: "turn-7", DefaultIcon: "activity",
	})

	// 2. 跨插件与跨工作区伪造必须 Fail-Closed。
	if _, err := hub.ReportToolProgressForAuth(ctx, &PluginSessionAuth{PluginID: "plug-b", WorkspaceRoot: "/ws/a", Manifest: authWithTools.Manifest}, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_exec_1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for cross-plugin report, got %v", err)
	}
	if _, err := hub.ReportToolProgressForAuth(ctx, &PluginSessionAuth{PluginID: "plug-a", WorkspaceRoot: "/ws/b", Manifest: authWithTools.Manifest}, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_exec_1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for cross-workspace report, got %v", err)
	}

	// 3. 首帧免节流、回填 tool_call_id、脱敏路径/URL/图标、透传 spinning 并严守 <= 8 KiB 与数组配额。
	pct := int32(150)
	spinTrue := true
	resp1, err := hub.ReportToolProgressForAuth(ctx, authWithTools, &pluginv1.ReportToolProgressRequest{
		ExecutionId: "nt_exec_1",
		Headline:    "读取 /Users/u/.verdor/daemon/p/deadbeef1234/main.go",
		DetailText:  "访问 https://secret:pw@api.github.com/repos/a/b#frag",
		Icon:        "not-in-allowlist",
		Tone:        "done",
		Spinning:    &spinTrue,
		Percent:     &pct,
		CurrentStep: 120,
		TotalSteps:  150,
		Badges:      []*pluginv1.PluginTimelineBadge{{Label: "b1", Tone: "done"}, {Label: "b2"}, {Label: "b3"}, {Label: "b4"}, {Label: "b5-drop"}},
		Steps: []*pluginv1.PluginTimelineProgressStep{
			{Id: "s1", Label: "step1", Status: "done", Detail: strings.Repeat("x", 200)},
			{Id: "s2", Label: "step2", Status: "running"}, {Id: "s3", Label: "step3", Status: "pending"},
			{Id: "s4", Label: "step4", Status: "failed"}, {Id: "s5", Label: "step5", Status: "pending"},
			{Id: "s6", Label: "step6", Status: "pending"}, {Id: "s7", Label: "step7-drop", Status: "pending"},
		},
	})
	if err != nil || !resp1.GetAccepted() || resp1.GetDeliveredSubscribers() != 1 || len(pub.frames) != 1 {
		t.Fatalf("first progress frame failed: resp=%+v err=%v frames=%d", resp1, err, len(pub.frames))
	}
	f1 := pub.frames[0]
	if f1.GetToolCallId() != "tc_real_42" || f1.GetSeq() != 1 || f1.GetIcon() != "puzzle" || f1.GetPercent() != 100 ||
		f1.Spinning == nil || !*f1.Spinning || f1.GetTtlMs() != defaultPluginToolProgressTTLMs ||
		strings.Contains(f1.GetHeadline(), ".verdor") || strings.Contains(f1.GetDetailText(), "secret:pw") ||
		len(f1.GetBadges()) != 4 || len(f1.GetSteps()) != 6 || proto.Size(f1) > maxPluginToolProgressBytes {
		t.Fatalf("unexpected sanitized frame: %+v bytes=%d", f1, proto.Size(f1))
	}

	// 4. 200ms 节流保护：+50ms 非致命返回 Throttled=true；+210ms 放行 Seq=2 且支持 WAITING_HUMAN、spinning=false 与 nil percent。
	now = now.Add(50 * time.Millisecond)
	if r, err := hub.ReportToolProgressForAuth(ctx, authWithTools, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_exec_1", Headline: "fast"}); err != nil || r.GetAccepted() || !r.GetThrottled() || r.GetRetryAfterMs() == 0 {
		t.Fatalf("expected throttled response at +50ms, got resp=%+v err=%v", r, err)
	}
	now = now.Add(160 * time.Millisecond)
	spinFalse := false
	if r, err := hub.ReportToolProgressForAuth(ctx, authWithTools, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_exec_1", Headline: "等待人工确认", WaitingHuman: true, Tone: "amber", Spinning: &spinFalse}); err != nil || !r.GetAccepted() || len(pub.frames) != 2 {
		t.Fatalf("second frame at +210ms failed: resp=%+v err=%v", r, err)
	}
	if f2 := pub.frames[1]; f2.GetSeq() != 2 || f2.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_HUMAN || f2.Percent != nil || f2.GetIcon() != "activity" || f2.GetTone() != "amber" || f2.Spinning == nil || *f2.Spinning {
		t.Fatalf("unexpected second frame: %+v", f2)
	}

	// 5. 无订阅者短路与空 sessionID 短路均先完成 200ms 节流记账并返回 Accepted=true, DeliveredSubscribers=0。
	now = now.Add(250 * time.Millisecond)
	pub.mu.Lock()
	pub.subscribers = false
	pub.mu.Unlock()
	if r, err := hub.ReportToolProgressForAuth(ctx, authWithTools, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_exec_1", Headline: "nosub"}); err != nil || !r.GetAccepted() || r.GetDeliveredSubscribers() != 0 || len(pub.frames) != 2 {
		t.Fatalf("expected no-subscriber short-circuit, got resp=%+v err=%v", r, err)
	}
	now = now.Add(50 * time.Millisecond)
	if r, err := hub.ReportToolProgressForAuth(ctx, authWithTools, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_exec_1", Headline: "nosub-burst"}); err != nil || r.GetAccepted() || !r.GetThrottled() {
		t.Fatalf("expected throttle after no-subscriber short-circuit, got resp=%+v err=%v", r, err)
	}
	hub.RegisterActiveToolExec(ActiveToolExecRegistration{ExecutionID: "nt_no_sess", PluginID: "plug-a", WorkspaceRoot: "/ws/a"})
	if r, err := hub.ReportToolProgressForAuth(ctx, authWithTools, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_no_sess", Headline: "empty"}); err != nil || !r.GetAccepted() || r.GetDeliveredSubscribers() != 0 {
		t.Fatalf("expected empty-session short-circuit, got resp=%+v err=%v", r, err)
	}
	now = now.Add(50 * time.Millisecond)
	if r, err := hub.ReportToolProgressForAuth(ctx, authWithTools, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_no_sess", Headline: "empty-burst"}); err != nil || r.GetAccepted() || !r.GetThrottled() {
		t.Fatalf("expected throttle after empty-session short-circuit, got resp=%+v err=%v", r, err)
	}

	// 6. 注销返回 hasReported=true，滞后上报 Fail-Closed 且 Detail 为 NOT_FOUND。
	if !hub.UnregisterActiveToolExec("nt_exec_1") {
		t.Fatal("expected UnregisterActiveToolExec to report hasLiveProgress=true")
	}
	if _, err := hub.ReportToolProgressForAuth(ctx, authWithTools, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_exec_1", Headline: "late"}); status.Code(err) != codes.FailedPrecondition ||
		pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND {
		t.Fatalf("expected FailedPrecondition+NOT_FOUND after unregister, got %v detail=%+v", err, pluginsdk.ExtractPluginError(err))
	}
}

func TestWasmHostReportToolProgressBridge(t *testing.T) {
	ctx := context.Background()
	pub := &spyToolProgressPublisher{subscribers: true}
	hub := NewHostCallbackHub(nil, nil, WithCallbackToolProgressPublisher(pub))
	defer func() { _ = hub.Close() }()
	rt := NewWasmRuntime(hub)
	defer func() { _ = rt.Close() }()

	progBytes, err := proto.Marshal(&pluginv1.ReportToolProgressRequest{
		ExecutionId: "nt_wasm_1", Headline: "WASM 步骤 1", Icon: "sparkles",
	})
	if err != nil {
		t.Fatal(err)
	}
	wasmPath := filepath.Join(t.TempDir(), "progress_bridge.wasm")
	if err := os.WriteFile(wasmPath, buildToolProgressBridgeWasm(progBytes), 0o600); err != nil {
		t.Fatal(err)
	}
	auth := &PluginSessionAuth{
		PluginID: "wasm-prog",
		Manifest: &Manifest{SchemaVersion: 1, ID: "wasm-prog", Abilities: AbilitiesConfig{Provides: []string{pluginsdk.AbilityAITools}}},
	}
	hub.RegisterActiveToolExec(ActiveToolExecRegistration{
		ExecutionID: "nt_wasm_1", PluginID: "wasm-prog", PluginDisplayName: "WasmProg",
		ToolName: "run", SessionID: "sess-wasm", TurnID: "turn-w",
	})
	defer hub.UnregisterActiveToolExec("nt_wasm_1")

	var resp pluginv1.ReportToolProgressResponse
	if err := rt.Invoke(ctx, auth, wasmPath, wasmFnCallTool, &pluginv1.CallToolRequest{ToolName: "run"}, &resp); err != nil {
		t.Fatalf("WASM host_report_tool_progress invoke failed: %v", err)
	}
	if !resp.GetAccepted() || resp.GetDeliveredSubscribers() != 1 || len(pub.frames) != 1 || pub.frames[0].GetHeadline() != "WASM 步骤 1" {
		t.Fatalf("unexpected WASM progress result: resp=%+v frames=%+v", &resp, pub.frames)
	}

	// 注销后 WASM 再次上报必须收到结构化 NOT_FOUND（绝不误映射为 APPROVAL_REQUIRED）。
	hub.UnregisterActiveToolExec("nt_wasm_1")
	var lateResp pluginv1.ReportToolProgressResponse
	if err := rt.Invoke(ctx, auth, wasmPath, wasmFnCallTool, &pluginv1.CallToolRequest{ToolName: "run"}, &lateResp); err != nil {
		t.Fatalf("WASM late progress invoke failed: %v", err)
	}
	if lateResp.GetAccepted() || lateResp.GetError().GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND {
		t.Fatalf("expected WASM NOT_FOUND error for inactive execution_id, got %+v", &lateResp)
	}
}

func TestBrokerTimelineCardActionValidationAndSDKFallback(t *testing.T) {
	ctx := context.Background()
	m := &Manifest{
		SchemaVersion: 1, ID: "plug-act", DisplayName: "PlugAct",
		Abilities:   AbilitiesConfig{Provides: []string{pluginsdk.AbilityAITools, pluginsdk.AbilityUIRightSide, pluginsdk.AbilityUIWindow, pluginsdk.AbilityUISDUI}},
		Permissions: []string{"ui:navigate"},
		RightSide: &RightSideConfig{
			Register: true,
			Views: []ManifestRegisteredView{
				{ViewID: "main", Slot: "compact"}, {ViewID: "pr-*", Slot: "sheet"}, {ViewID: "item-{cat}/{id}", Slot: "sheet"},
			},
		},
		Windows: []PluginWindowBlueprint{{WindowKey: "inspector", Preset: pluginsdk.WindowPresetPanel}},
	}
	authAllowed := &PluginSessionAuth{
		PluginID: "plug-act", Manifest: m, GrantedPermissions: []string{"ui:navigate"},
		Scope: InvocationScope{AllowedMountIDs: []string{"m-auth-1"}},
	}
	authNoNav := &PluginSessionAuth{PluginID: "plug-act", Manifest: m}

	// OPEN_VIEW 精确、通配与 {param} 模板匹配校验，以及超长 target_id 拒绝与指数回溯 DoS 防护。
	if !matchManifestRegisteredView(m.RightSide, "main") ||
		!matchManifestRegisteredView(m.RightSide, "pr-owner/repo#251") ||
		!matchManifestRegisteredView(m.RightSide, "item-ci/99") ||
		matchManifestRegisteredView(m.RightSide, "pr-") ||
		matchManifestRegisteredView(m.RightSide, "unknown-view") ||
		!matchManifestRegisteredView(&RightSideConfig{Register: true}, "main") ||
		matchManifestRegisteredView(&RightSideConfig{Register: true}, "other") {
		t.Fatal("unexpected matchManifestRegisteredView result")
	}
	if _, ok := validateTimelineCardAction(ctx, m, authAllowed, &pluginv1.PluginTimelineAction{
		Id: "v-long", Label: "超长", Kind: "open_view", TargetId: "pr-" + strings.Repeat("x", 126),
	}); ok {
		t.Fatal("expected open_view target_id > 128 runes rejected")
	}
	if matchPluginRegisteredViewPattern("*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*a*b", strings.Repeat("a", 64)) {
		t.Fatal("expected non-matching adversarial wildcard pattern to return false")
	}

	// NAVIGATE_TARGET 权限边界与权威 mountId 回填；OPEN_WINDOW 蓝图存在校验。
	if act, ok := validateTimelineCardAction(ctx, m, authAllowed, &pluginv1.PluginTimelineAction{
		Id: "nav1", Label: "打开文件", Kind: "navigate_target",
		PayloadJson: `{"module":"files","relative_path":"src/main.go","line":12}`,
	}); !ok {
		t.Fatal("expected valid navigate_target action")
	} else {
		var parsed map[string]any
		_ = json.Unmarshal([]byte(act.GetPayloadJson()), &parsed)
		if parsed["mountId"] != "m-auth-1" || parsed["relativePath"] != "src/main.go" {
			t.Fatalf("expected canonical mountId backfill, got %s", act.GetPayloadJson())
		}
	}
	if _, ok := validateTimelineCardAction(ctx, m, authNoNav, &pluginv1.PluginTimelineAction{
		Id: "nav2", Label: "越权", Kind: "navigate_target", PayloadJson: `{"module":"files","mountId":"m-auth-1","relativePath":"src/main.go"}`,
	}); ok {
		t.Fatal("expected navigate_target rejected without ui:navigate permission")
	}
	if _, ok := validateTimelineCardAction(ctx, m, authAllowed, &pluginv1.PluginTimelineAction{
		Id: "nav3", Label: "逃逸", Kind: "navigate_target", PayloadJson: `{"module":"files","mountId":"m-auth-1","relativePath":"../secret"}`,
	}); ok {
		t.Fatal("expected path traversal navigate_target rejected")
	}
	if _, ok := validateTimelineCardAction(ctx, m, authAllowed, &pluginv1.PluginTimelineAction{Id: "w1", Label: "开窗", Kind: "open_window", TargetId: "inspector"}); !ok {
		t.Fatal("expected registered open_window allowed")
	}
	if _, ok := validateTimelineCardAction(ctx, m, authAllowed, &pluginv1.PluginTimelineAction{Id: "w2", Label: "非法窗", Kind: "open_window", TargetId: "ghost"}); ok {
		t.Fatal("expected unregistered open_window rejected")
	}

	// SDK HostClient.ReportToolProgress 对 nil / 空 execution_id / codes.Unimplemented 均 non-fatal。
	var nilClient *pluginsdk.HostClient
	if r, err := nilClient.ReportToolProgress(ctx, &pluginv1.ReportToolProgressRequest{ExecutionId: "x"}); err != nil || r.GetAccepted() {
		t.Fatalf("nil HostClient must be non-fatal: r=%+v err=%v", r, err)
	}
	unimplClient := pluginsdk.NewHostClient(&unimplHostCallbackStub{}, "")
	if r, err := unimplClient.ReportToolProgress(ctx, &pluginv1.ReportToolProgressRequest{ExecutionId: "nt_1"}); err != nil || r.GetAccepted() {
		t.Fatalf("Unimplemented must be non-fatal: r=%+v err=%v", r, err)
	}
	if r, err := unimplClient.ReportToolProgress(ctx, &pluginv1.ReportToolProgressRequest{ExecutionId: ""}); err != nil || r.GetAccepted() {
		t.Fatalf("empty execution_id must be non-fatal: r=%+v err=%v", r, err)
	}
}

func TestManifestToolMaxTimeoutSecValidation(t *testing.T) {
	baseManifest := func(maxTimeout int) *Manifest {
		return &Manifest{
			SchemaVersion: 1,
			ID:            "demo-wait",
			DisplayName:   "Demo Wait",
			Version:       "0.1.0",
			Runtime:       RuntimeConfig{Kind: "builtin"},
			Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityAITools}},
			Tools: []ToolConfig{
				{
					Name:          "wait_job",
					Description:   "Wait for job",
					MaxTimeoutSec: maxTimeout,
				},
			},
		}
	}
	if err := ValidateManifest(baseManifest(0), true); err != nil {
		t.Fatalf("maxTimeoutSec=0 should be valid: %v", err)
	}
	if err := ValidateManifest(baseManifest(1800), true); err != nil {
		t.Fatalf("maxTimeoutSec=1800 should be valid: %v", err)
	}
	if err := ValidateManifest(baseManifest(-1), true); err == nil {
		t.Fatalf("maxTimeoutSec=-1 should fail validation")
	}
	if err := ValidateManifest(baseManifest(1801), true); err == nil {
		t.Fatalf("maxTimeoutSec=1801 should fail validation")
	}
}

type unimplHostCallbackStub struct{ pluginv1.HostCallbackServiceClient }

func (*unimplHostCallbackStub) ReportToolProgress(context.Context, *pluginv1.ReportToolProgressRequest, ...grpc.CallOption) (*pluginv1.ReportToolProgressResponse, error) {
	return nil, status.Error(codes.Unimplemented, "old host")
}

func buildToolProgressBridgeWasm(reqBytes []byte) []byte {
	const reqOffset = 256
	var mod bytes.Buffer
	mod.Write([]byte{0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00})
	writeWasmSection(&mod, 1, []byte{0x03, 0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7e, 0x60, 0x01, 0x7f, 0x01, 0x7f, 0x60, 0x02, 0x7f, 0x7f, 0x00})
	var imp bytes.Buffer
	imp.WriteByte(0x01)
	writeWasmStr(&imp, "verdor")
	writeWasmStr(&imp, "host_report_tool_progress")
	imp.Write([]byte{0x00, 0x00})
	writeWasmSection(&mod, 2, imp.Bytes())
	writeWasmSection(&mod, 3, []byte{0x03, 0x01, 0x02, 0x00})
	writeWasmSection(&mod, 5, []byte{0x01, 0x00, 0x01})
	var glob bytes.Buffer
	glob.Write([]byte{0x01, 0x7f, 0x01, 0x41})
	writeSignedLEB128(&glob, 2048)
	glob.WriteByte(0x0b)
	writeWasmSection(&mod, 6, glob.Bytes())
	var exp bytes.Buffer
	exp.WriteByte(0x04)
	writeWasmStr(&exp, "memory")
	exp.Write([]byte{0x02, 0x00})
	writeWasmStr(&exp, "verdor_alloc")
	exp.Write([]byte{0x00, 0x01})
	writeWasmStr(&exp, "verdor_free")
	exp.Write([]byte{0x00, 0x02})
	writeWasmStr(&exp, wasmFnCallTool)
	exp.Write([]byte{0x00, 0x03})
	writeWasmSection(&mod, 7, exp.Bytes())
	var fnCall bytes.Buffer
	fnCall.WriteByte(0x00)
	fnCall.WriteByte(0x41)
	writeSignedLEB128(&fnCall, reqOffset)
	fnCall.WriteByte(0x41)
	writeSignedLEB128(&fnCall, int64(len(reqBytes)))
	fnCall.Write([]byte{0x10, 0x00, 0x0b})
	var code bytes.Buffer
	code.WriteByte(0x03)
	writeWasmBytes(&code, []byte{0x01, 0x01, 0x7f, 0x23, 0x00, 0x22, 0x01, 0x20, 0x00, 0x6a, 0x24, 0x00, 0x20, 0x01, 0x0b})
	writeWasmBytes(&code, []byte{0x00, 0x0b})
	writeWasmBytes(&code, fnCall.Bytes())
	writeWasmSection(&mod, 10, code.Bytes())
	var data bytes.Buffer
	data.Write([]byte{0x01, 0x00, 0x41})
	writeSignedLEB128(&data, reqOffset)
	data.WriteByte(0x0b)
	writeWasmBytes(&data, reqBytes)
	writeWasmSection(&mod, 11, data.Bytes())
	return mod.Bytes()
}
