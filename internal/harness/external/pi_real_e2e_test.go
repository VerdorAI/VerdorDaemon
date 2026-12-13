package external

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

func resolveRealPiBinaryForE2E() string {
	if resolved, err := exec.LookPath("pi"); err == nil {
		return resolved
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidate := filepath.Join(home, ".local", "bin", "pi")
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	return ""
}

func TestPiRealE2ESmoke(t *testing.T) {
	binPath := resolveRealPiBinaryForE2E()
	if binPath == "" {
		t.Skip("local pi binary not installed; skipping real Pi E2E smoke test")
	}

	homeDir, _ := os.UserHomeDir()
	userSessionsDir := filepath.Join(homeDir, ".pi", "agent", "sessions")
	defer func() {
		entries, err := os.ReadDir(userSessionsDir)
		if err != nil {
			return
		}
		for _, ent := range entries {
			name := ent.Name()
			if strings.Contains(name, "TestPiRealE2ESmoke") || strings.Contains(name, "verdor-warmup-pi-") {
				t.Fatalf("real user ~/.pi/agent/sessions leaked test directory %q", name)
			}
		}
	}()

	drv := NewPiDriver()
	cfg := &contracts.HarnessConfigEntry{
		Enabled:       true,
		BinaryPath:    binPath,
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}

	t.Run("Probe reports full Pi 1.7.0 capabilities", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		info := drv.Probe(ctx, cfg)
		if !info.GetAvailable() {
			t.Fatalf("expected real pi Available=true, reason=%q", info.GetUnavailableReason())
		}
		caps := info.GetCapabilities()
		if !caps.GetSupportsSteer() || !caps.GetSupportsFollowUp() ||
			!caps.GetSupportsApprovalRewrite() || !caps.GetSupportsSkillIsolation() ||
			!caps.GetSupportsMcpOverride() || !caps.GetSupportsSessionFork() ||
			!caps.GetSupportsQueueControl() || !caps.GetSupportsStructuredUiPrompt() {
			t.Fatalf("expected full Pi capabilities, got %+v", caps)
		}
		t.Logf("probed pi version=%q", info.GetVersion())
	})

	t.Run("Warmup verdor_managed completes under 5s with 3 ConfigOptions", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		start := time.Now()
		res, err := drv.Warmup(ctx, cfg, map[string]string{
			"isolation_mode": string(contracts.HarnessIsolationModeVerdorManaged),
		}, deps)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("Warmup failed: %v", err)
		}
		if elapsed >= 5*time.Second {
			t.Fatalf("expected verdor_managed Warmup < 5s, took %s", elapsed)
		}
		if !res.Ready && !res.AuthRequired {
			t.Fatalf("expected Warmup Ready or AuthRequired diagnostic, got err=%q", res.ErrorMessage)
		}

		byID := make(map[string]*corev1.SessionConfigOption, len(res.ConfigOptions))
		for _, opt := range res.ConfigOptions {
			byID[opt.GetId()] = opt
		}
		for _, required := range []string{"model", "thought_level", "mode"} {
			if _, ok := byID[required]; !ok {
				t.Fatalf("expected ConfigOption %q in Warmup result, got keys %v", required, byID)
			}
		}
		if gotModes := len(byID["mode"].GetChoices()); gotModes != 4 {
			t.Fatalf("expected 4 permission modes, got %d", gotModes)
		}
		if byID["auto_compaction"] != nil || byID["steering_mode"] != nil || byID["follow_up_mode"] != nil {
			t.Fatal("queue settings leaked into model options")
		}
		// Pi 的档位集合随当前模型而变；以真实可选值和选中值的一致性为准。
		thinking := byID["thought_level"]
		seen := make(map[string]bool)
		for _, choice := range thinking.GetChoices() {
			value := choice.GetValue()
			if !utility.ContainsTrimmedFold(piAllThinkingLevels, value) || seen[value] || choice.GetLabel() == "" {
				t.Fatalf("invalid or duplicate Pi thinking choice: %+v", choice)
			}
			seen[value] = true
		}
		if len(seen) == 0 || !seen[thinking.GetCurrentValue()] {
			t.Fatalf("current Pi thinking level not in advertised choices: %+v", thinking)
		}
		t.Logf("verdor_managed warmup finished in %s with %d options (%d thinking levels)",
			elapsed, len(res.ConfigOptions), len(byID["thought_level"].GetChoices()))
	})

	t.Run("Open with bridge extension, skill projection, zero-restart mode switch, queue and fork APIs", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		effCWD := t.TempDir()
		skillDir := filepath.Join(effCWD, ".agents", "skills", "demo")
		if err := os.MkdirAll(skillDir, 0o755); err != nil {
			t.Fatalf("mkdir skill dir: %v", err)
		}
		skillDoc := "---\nname: demo\ndescription: E2E demo skill\n---\nDemo body.\n"
		if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(skillDoc), 0o644); err != nil {
			t.Fatalf("write SKILL.md: %v", err)
		}

		mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() { _ = r.Body.Close() }()
			body, _ := io.ReadAll(r.Body)
			var req struct {
				JSONRPC string `json:"jsonrpc"`
				ID      any    `json:"id"`
				Method  string `json:"method"`
			}
			_ = json.Unmarshal(body, &req)
			w.Header().Set("Content-Type", "application/json")
			switch req.Method {
			case "initialize":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"protocolVersion": "2024-11-05",
						"capabilities":    map[string]any{"tools": map[string]any{}},
						"serverInfo":      map[string]any{"name": "verdor-core", "version": "1.0.0"},
					},
				})
			case "tools/list":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result":  map[string]any{"tools": []any{}},
				})
			default:
				if req.ID == nil {
					w.WriteHeader(http.StatusAccepted)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result":  map[string]any{},
				})
			}
		}))
		defer mcpSrv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		sess, err := drv.Open(
			ctx,
			contracts.OpenSessionOptions{
				SessionID:     "sess-real-e2e-bridge",
				WorkspaceRoot: effCWD,
				EffectiveCWD:  effCWD,
				IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
				HarnessOptions: map[string]string{
					"mode": "plan",
				},
				MCPBridge: &contracts.MCPBridgeSpec{
					EndpointURL: mcpSrv.URL + "/mcp",
					Token:       "e2e-mem-token-never-persisted",
					SessionID:   "sess-real-e2e-bridge",
				},
			},
			cfg,
			deps,
		)
		if err != nil {
			t.Fatalf("real pi Open failed: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		piSess := sess.(*piSession)
		caps := sess.Capabilities()
		if !caps.GetSupportsApprovalRewrite() || !caps.GetSupportsMcpOverride() {
			t.Fatalf("expected verdor-bridge-ready to confirm rewrite & mcp capabilities on real pi 1.7.0, got %+v", caps)
		}
		cfgSess := sess.(contracts.ConfigOptionsSession)
		initOpts := cfgSess.ConfigOptions()
		foundInitPlan := false
		for _, o := range initOpts {
			if o.GetId() == "mode" && o.GetCurrentValue() == "plan" {
				foundInitPlan = true
			}
		}
		if !foundInitPlan {
			t.Fatalf("expected initial Open(mode=plan) to preserve mode='plan' via verdor_bridge, got %+v", initOpts)
		}

		extBefore := sess.ExternalSessionID()
		if extBefore == "" {
			t.Fatalf("expected non-empty ExternalSessionID")
		}

		// 验证 /verdor-set-mode 已从对外命令列表过滤，且工作区投影 Skill /skill:demo 可发现。
		slashSess := sess.(contracts.SlashCommandsSession)
		cmds, err := slashSess.ListSlashCommands(ctx)
		if err != nil {
			t.Fatalf("ListSlashCommands failed: %v", err)
		}
		var sawDemoSkill bool
		for _, c := range cmds {
			cleanName := strings.TrimPrefix(c.GetName(), "/")
			if strings.EqualFold(cleanName, "verdor-set-mode") {
				t.Fatalf("internal /verdor-set-mode must be filtered from ListSlashCommands, got %+v", c)
			}
			if cleanName == "skill:demo" {
				sawDemoSkill = true
				if c.GetSource() != "skill" {
					t.Fatalf("expected skill:demo source='skill', got %q", c.GetSource())
				}
			}
		}
		if !sawDemoSkill {
			t.Fatalf("expected ListSlashCommands to include skill:demo, got %+v", cmds)
		}

		// 验证零重启权限热切换（plan -> accept-edits -> yolo）不重启进程也不改 ExternalSessionID。
		updatedOpts, err := cfgSess.SetConfigOption(ctx, "mode", "accept-edits", false, false)
		if err != nil {
			t.Fatalf("zero-restart SetConfigOption(mode=accept-edits) failed: %v", err)
		}
		if sess.ExternalSessionID() != extBefore {
			t.Fatalf("expected ExternalSessionID unchanged across zero-restart mode switch")
		}
		assertOptionValue := func(opts []*corev1.SessionConfigOption, id, want string) {
			t.Helper()
			for _, o := range opts {
				if o.GetId() == id {
					if o.GetCurrentValue() != want {
						t.Fatalf("option %q = %q, want %q", id, o.GetCurrentValue(), want)
					}
					return
				}
			}
			t.Fatalf("option %q not found", id)
		}
		assertOptionValue(updatedOpts, "mode", "accept-edits")

		updatedOpts, err = cfgSess.SetConfigOption(ctx, "mode", "yolo", false, false)
		if err != nil {
			t.Fatalf("zero-restart SetConfigOption(mode=yolo) failed: %v", err)
		}
		assertOptionValue(updatedOpts, "mode", "yolo")

		// 验证 QueueControlSession 与 ForkableSession（即使当前尚未发送轮次，RPC 通道须可用）。
		qSess := sess.(contracts.QueueControlSession)
		if _, _, err := qSess.ClearQueue(ctx); err != nil {
			t.Fatalf("ClearQueue failed: %v", err)
		}
		forkSess := sess.(contracts.ForkableSession)
		if _, err := forkSess.ListForkPoints(ctx); err != nil {
			t.Fatalf("ListForkPoints failed: %v", err)
		}
		isoSessionDir := filepath.Join(deps.Config.Paths().DaemonDir, "harnesses", "pi", "sessions")
		if st, err := os.Stat(isoSessionDir); err != nil || !st.IsDir() {
			t.Fatalf("expected isolated session dir %q to exist: err=%v", isoSessionDir, err)
		}
		_ = piSess
	})

	t.Run("disable_bridge_extension falls back to mcp.json without plaintext token", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		const secretTok = "fallback-e2e-secret-token"
		sess, err := drv.Open(
			ctx,
			contracts.OpenSessionOptions{
				SessionID:     "sess-real-e2e-fallback",
				WorkspaceRoot: t.TempDir(),
				IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
				HarnessOptions: map[string]string{
					"disable_bridge_extension": "true",
				},
				MCPBridge: &contracts.MCPBridgeSpec{
					EndpointURL: "http://127.0.0.1:45556/mcp",
					Token:       secretTok,
					SessionID:   "sess-real-e2e-fallback",
				},
			},
			cfg,
			deps,
		)
		if err != nil {
			t.Fatalf("fallback Open failed: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if sess.Capabilities().GetSupportsApprovalRewrite() {
			t.Fatalf("expected fallback mode without bridge extension to report SupportsApprovalRewrite=false")
		}
		mcpPath := filepath.Join(deps.Config.Paths().StateDir, "harness-profiles", "pi-clean", "mcp.json")
		raw, err := os.ReadFile(mcpPath)
		if err != nil {
			t.Fatalf("expected mcp.json at %q: %v", mcpPath, err)
		}
		text := string(raw)
		if strings.Contains(text, secretTok) {
			t.Fatalf("mcp.json must NEVER persist plaintext token: %s", text)
		}
		if !strings.Contains(text, "${"+contracts.EnvMCPBridgeToken+"}") {
			t.Fatalf("expected placeholder %s in mcp.json: %s", contracts.EnvMCPBridgeToken, text)
		}
	})
}
