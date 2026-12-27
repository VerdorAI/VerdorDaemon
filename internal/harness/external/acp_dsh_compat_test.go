package external

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestDSHModelTupleAndEmptyEffortContract(t *testing.T) {
	p, m, ok := contracts.SplitCompositeModelOptionValue(`["deepseek-official","deepseek-v4-flash"]`)
	if !ok || p != "deepseek-official" || m != "deepseek-v4-flash" {
		t.Fatalf("SplitCompositeModelOptionValue tuple = (%q, %q, %v)", p, m, ok)
	}
	if contracts.NormalizeProviderID("dsh") != "deepseek-harness" || contracts.NormalizeProviderID("deepseek-dsh") != "deepseek-harness" {
		t.Fatalf("NormalizeProviderID dsh aliases mismatch")
	}

	modelChoices := acp.SessionConfigSelectOptions{
		Grouped: &acp.SessionConfigSelectOptionsGrouped{
			{
				Group: "deepseek-official",
				Name:  "DeepSeek Official",
				Options: []acp.SessionConfigSelectOption{
					{Value: `["deepseek-official","deepseek-flash"]`, Name: "DeepSeek-V4.1-Flash"},
					{Value: `["deepseek-official","deepseek-v4-pro"]`, Name: "DeepSeek-V4-Pro"},
				},
			},
			{
				Group: "deepseek-account",
				Name:  "DeepSeek Account",
				Options: []acp.SessionConfigSelectOption{
					{Value: `["deepseek-account","deepseek-flash"]`, Name: "DeepSeek-V4.1-Flash"},
				},
			},
		},
	}
	opts := []acp.SessionConfigOption{
		{
			Select: &acp.SessionConfigOptionSelect{
				Id:           acp.SessionConfigId("model"),
				Name:         "Model",
				CurrentValue: acp.SessionConfigValueId(`["deepseek-official","deepseek-flash"]`),
				Options:      modelChoices,
			},
		},
	}

	// 同名多路由时必须按 ModelProvider 精确命中目标路由，绝不选错计费通道（P0-3）。
	got, _ := resolveACPModelConfigValue(opts, acp.SessionConfigId("model"), "deepseek-account", "deepseek-flash")
	if got != `["deepseek-account","deepseek-flash"]` {
		t.Fatalf("resolveACPModelConfigValue(account, flash) = %q, want deepseek-account tuple", got)
	}
	// 无 provider 且裸模型名唯一命中时解析为对应 JSON 元组。
	got, _ = resolveACPModelConfigValue(opts, acp.SessionConfigId("model"), "", "deepseek-v4-pro")
	if got != `["deepseek-official","deepseek-v4-pro"]` {
		t.Fatalf("resolveACPModelConfigValue(unique pro) = %q, want deepseek-official tuple", got)
	}

	// 显式空值 reasoning_effort: ""（Provider default）在 contracts 与 warmup 中全链路保留（P0-2）。
	effortChoices := []*corev1.SessionConfigChoice{
		{Value: "", Label: "Provider default"},
		{Value: "high", Label: "High"},
	}
	if canonical, matched := contracts.EffortChoiceMatches(effortChoices, ""); !matched || canonical != "" {
		t.Fatalf("EffortChoiceMatches explicit empty = (%q, %v), want (\"\", true)", canonical, matched)
	}
	if _, matched := contracts.EffortChoiceMatches([]*corev1.SessionConfigChoice{{Value: "high", Label: "High"}}, ""); matched {
		t.Fatalf("EffortChoiceMatches without explicit empty choice must reject empty string")
	}
	updated := contracts.EnsureEffortOption([]*corev1.SessionConfigOption{
		{Id: "reasoning_effort", Category: "thought_level", Kind: "select", CurrentValue: "high", Choices: effortChoices},
	}, "reasoning_effort", "")
	if updated[0].GetCurrentValue() != "" {
		t.Fatalf("EnsureEffortOption reset to empty got %q, want \"\"", updated[0].GetCurrentValue())
	}

	clonedChoices := cloneLeafEffortChoices(effortChoices)
	if len(clonedChoices) != 2 || clonedChoices[0].GetValue() != "" || clonedChoices[0].GetLabel() != "Provider default" {
		t.Fatalf("cloneLeafEffortChoices dropped explicit empty choice: %+v", clonedChoices)
	}
}

func TestWarmupPerModelEfforts_RestoresInitialModel(t *testing.T) {
	initial := []*corev1.SessionConfigOption{
		{
			Id:           "model",
			Category:     "model",
			Kind:         "select",
			CurrentValue: `["deepseek-official","deepseek-flash"]`,
			Choices: []*corev1.SessionConfigChoice{
				{Value: `["deepseek-official","deepseek-flash"]`, Label: "Flash"},
				{Value: `["deepseek-official","deepseek-v4-pro"]`, Label: "Pro"},
			},
		},
		{
			Id:           "reasoning_effort",
			Category:     "thought_level",
			Kind:         "select",
			CurrentValue: "",
			Choices: []*corev1.SessionConfigChoice{
				{Value: "", Label: "Provider default"},
				{Value: "high", Label: "High"},
			},
		},
	}

	var calls []string
	out := probeACPPerModelEffortsViaSetter(context.Background(), initial, func(_ context.Context, _ string, modelValue string) ([]*corev1.SessionConfigOption, error) {
		calls = append(calls, modelValue)
		return initial, nil
	})
	if len(calls) != 2 || calls[0] != `["deepseek-official","deepseek-v4-pro"]` || calls[1] != `["deepseek-official","deepseek-flash"]` {
		t.Fatalf("probeACPPerModelEffortsViaSetter call order = %v, want probe pro then restore flash", calls)
	}
	if len(out[0].Choices[0].EffortChoices) != 2 || out[0].Choices[0].EffortChoices[0].GetValue() != "" {
		t.Fatalf("probed model effort choices lost explicit empty option: %+v", out[0].Choices[0].EffortChoices)
	}
}

func TestDSHPromptImageGateAndDisplayFallback(t *testing.T) {
	imgBytes := []byte{0x89, 0x50, 0x4e, 0x47}
	// 非视觉连接 + 本地图片路径 -> 自动降级 ResourceLinkBlock（不发 ImageBlock）。
	blocks, err := buildACPPromptBlocksWithCapabilities(contracts.TurnInput{
		Prompt: "look at this",
		Attachments: []contracts.TurnAttachment{
			{Kind: corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE, Name: "shot.png", MimeType: "image/png", Data: imgBytes, LocalPath: "/tmp/shot.png"},
		},
	}, false)
	if err != nil {
		t.Fatalf("buildACPPromptBlocksWithCapabilities local fallback err = %v", err)
	}
	if hasACPImageBlocks(blocks) || len(blocks) != 2 || blocks[1].ResourceLink == nil {
		t.Fatalf("expected ResourceLink fallback, got %+v", blocks)
	}

	// 非视觉连接 + 纯内存图片无本地路径 -> 前置返回 ErrUnsupported。
	_, err = buildACPPromptBlocksWithCapabilities(contracts.TurnInput{
		Prompt: "inline only",
		Attachments: []contracts.TurnAttachment{
			{Kind: corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE, MimeType: "image/png", Data: imgBytes},
		},
	}, false)
	if !errors.Is(err, contracts.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for inline-only image without capability, got %v", err)
	}

	// 验证 StartTurn 构块失败前移锁前：返回 ErrUnsupported 后不泄漏 s.activeTurn 或 s.pendingSystemPrompt（P0-4）。
	sess := &acpSession{
		promptImageKnown:    true,
		supportsPromptImage: false,
		pendingSystemPrompt: "keep-me",
		events:              make(chan contracts.CanonicalEvent, 4),
		closedCh:            make(chan struct{}),
		eventsClosed:        make(chan struct{}),
	}
	_, startErr := sess.StartTurn(context.Background(), contracts.TurnInput{
		Prompt: "inline only",
		Attachments: []contracts.TurnAttachment{
			{Kind: corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE, MimeType: "image/png", Data: imgBytes},
		},
	})
	if !errors.Is(startErr, contracts.ErrUnsupported) {
		t.Fatalf("StartTurn inline image without capability = %v, want ErrUnsupported", startErr)
	}
	if sess.activeTurn != nil || sess.pendingSystemPrompt != "keep-me" {
		t.Fatalf("StartTurn leaked state after pre-lock block error: activeTurn=%v pendingSystemPrompt=%q", sess.activeTurn, sess.pendingSystemPrompt)
	}

	// 助手图片块：extractACPDisplayContentText 给出可读回退，但纯文本 extractACPContentText 保持空串零污染。
	imgBlock := acp.ImageBlock("AAAA", "image/png")
	if txt := extractACPContentText(imgBlock); txt != "" {
		t.Fatalf("extractACPContentText(image) = %q, want empty", txt)
	}
	if disp := extractACPDisplayContentText(imgBlock); !strings.Contains(disp, "image/png") {
		t.Fatalf("extractACPDisplayContentText(image) = %q, want image/png placeholder", disp)
	}
	if !isGenericACPCommandTool("pwsh", acp.ToolKindOther) || !isGenericACPCommandTool("bash_persistent", acp.ToolKindOther) {
		t.Fatalf("isGenericACPCommandTool should recognize pwsh and bash_persistent")
	}
}

func TestHandleACPRequestPermission_BackfillsTrackedInputJSON(t *testing.T) {
	sess := &acpSession{
		events:           make(chan contracts.CanonicalEvent, 8),
		toolCalls:        map[string]*trackedToolCall{contracts.ToolCallSlotKey("", "call-1"): {Name: "bash", InputJSON: `{"command":"echo hi"}`}},
		pendingApprovals: make(map[string]*pendingApproval),
		closedCh:         make(chan struct{}),
		eventsClosed:     make(chan struct{}),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan acp.RequestPermissionResponse, 1)
	go func() {
		resp, _ := handleACPRequestPermission(ctx, sess, nil, acp.RequestPermissionRequest{
			SessionId: "s1",
			ToolCall:  acp.ToolCallUpdate{ToolCallId: "call-1"},
			Options: []acp.PermissionOption{
				{OptionId: "allow-once", Name: "Allow once", Kind: acp.PermissionOptionKindAllowOnce},
				{OptionId: "reject-once", Name: "Reject", Kind: acp.PermissionOptionKindRejectOnce},
			},
		})
		done <- resp
	}()

	ev := <-sess.events
	if ev.Kind != contracts.CanonicalEventApprovalRequested {
		t.Fatalf("unexpected event kind %v", ev.Kind)
	}
	if ev.ToolName != "bash" || ev.InputJSON != `{"command":"echo hi"}` {
		t.Fatalf("backfilled permission event = (name=%q input=%q), want bash + tracked JSON", ev.ToolName, ev.InputJSON)
	}
	if err := sess.ResolveApproval(ctx, ev.ApprovalID, contracts.ApprovalDecision{Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS}); err != nil {
		t.Fatalf("ResolveApproval err = %v", err)
	}
	resp := <-done
	if resp.Outcome.Selected == nil || resp.Outcome.Selected.OptionId != "allow-once" {
		t.Fatalf("expected ALLOW_ALWAYS downgraded to allow-once, got %+v", resp.Outcome)
	}
}

func TestDirectNPMInstallerVersionCacheAndPackumentFallback(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell script fingerprint test")
	}
	tmpDir := t.TempDir()

	// 1. 验证短命令指纹守卫：系统分布式 shell 假 dsh 必被拒绝，官方 dsh 必通过（P0-1）。
	fakeLegacyDSH := filepath.Join(tmpDir, "fake-dsh")
	if err := os.WriteFile(fakeLegacyDSH, []byte("#!/bin/sh\necho 'Usage: dsh [OPTION...] --profile host'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	realDSH := filepath.Join(tmpDir, "real-dsh")
	if err := os.WriteFile(realDSH, []byte("#!/bin/sh\necho 'dsh: boot a DeepSeek Harness profile'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	dshProfile, _ := LookupCuratedACPProfile("deepseek-harness")
	if verifyBinaryFingerprint(context.Background(), fakeLegacyDSH, dshProfile.FingerprintKeywords) {
		t.Fatalf("legacy distributed shell dsh unexpectedly passed fingerprint verification")
	}
	if !verifyBinaryFingerprint(context.Background(), realDSH, dshProfile.FingerprintKeywords) {
		t.Fatalf("official DeepSeek Harness dsh failed fingerprint verification")
	}

	// 2. 验证直连 npm 源：/latest 返回 404 时自动回退 abbreviated packument dist-tags.latest，并写入离线缓存（P1-5）。
	var (
		hitPackument bool
		failNPM      bool
	)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/registry.json" {
			_ = json.NewEncoder(w).Encode(acpRegistryDocument{
				Version: "1",
				Agents: []acpRegistryAgent{
					{ID: "gemini", Version: "1.2.3"},
				},
			})
			return
		}
		if failNPM {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if strings.HasSuffix(r.URL.EscapedPath(), "/latest") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		hitPackument = true
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"dist-tags":{"latest":"0.3.0-rc.5"}}`))
	}))
	defer srv.Close()

	inst := NewACPManagedInstaller(ACPManagedInstallerOptions{
		DaemonDir:            tmpDir,
		RegistryURL:          srv.URL + "/registry.json",
		DirectNPMRegistryURL: srv.URL + "/npm",
		HTTPClient:           srv.Client(),
	})
	resp, err := inst.CheckHarnessCatalogUpdates(context.Background(), true)
	if err != nil {
		t.Fatalf("CheckHarnessCatalogUpdates err = %v", err)
	}
	if !hitPackument {
		t.Fatalf("expected 404 -> abbreviated packument fallback")
	}
	var foundDSH, foundGemini string
	for _, e := range resp.GetEntries() {
		switch e.GetProviderId() {
		case "deepseek-harness":
			foundDSH = e.GetLatestVersion()
		case "gemini":
			foundGemini = e.GetLatestVersion()
		}
	}
	if foundDSH != "0.3.0-rc.5" || foundGemini != "1.2.3" {
		t.Fatalf("CheckHarnessCatalogUpdates versions = (dsh=%q, gemini=%q), want (0.3.0-rc.5, 1.2.3)", foundDSH, foundGemini)
	}
	// 验证 Probe 离线读取同一缓存回填 LatestRegistryVersion 且 Capabilities.SupportsStreaming == false。
	drv := NewACPProfileDriver(dshProfile, tmpDir)
	info := drv.Probe(context.Background(), nil)
	if info.GetLatestRegistryVersion() != "0.3.0-rc.5" || info.GetCapabilities().GetSupportsStreaming() {
		t.Fatalf("Probe offline cache / non-streaming mismatch: latest=%q streaming=%v", info.GetLatestRegistryVersion(), info.GetCapabilities().GetSupportsStreaming())
	}

	// 3. 验证单条 npm 源异常不阻断其余 24 款官方 Registry 检查，且明文 http:// 源被安全守卫拒绝。
	failNPM = true
	respFail, err := inst.CheckHarnessCatalogUpdates(context.Background(), true)
	if err != nil {
		t.Fatalf("CheckHarnessCatalogUpdates must isolate direct npm failure, got err = %v", err)
	}
	if len(respFail.GetEntries()) != 25 {
		t.Fatalf("entries len = %d, want 25", len(respFail.GetEntries()))
	}
	badInst := NewACPManagedInstaller(ACPManagedInstallerOptions{
		DaemonDir:            t.TempDir(),
		RegistryURL:          srv.URL + "/registry.json",
		DirectNPMRegistryURL: "http://evil-npm.example.com",
		HTTPClient:           srv.Client(),
	})
	if _, err := badInst.fetchDirectNPMLatestVersion(context.Background(), dshProfile, true); err == nil {
		t.Fatalf("expected non-HTTPS direct npm registry URL to be rejected")
	}
}
