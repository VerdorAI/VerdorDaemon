package external

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestPiConfigOptionsAllSixAndSevenThinkingLevels(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "basic", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-cfg-1",
		WorkspaceRoot: t.TempDir(),
	}, &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: wrapper,
	}, deps)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	cfgSess, ok := sess.(contracts.ConfigOptionsSession)
	if !ok {
		t.Fatalf("expected Pi session to implement ConfigOptionsSession")
	}

	opts := cfgSess.ConfigOptions()
	byID := indexConfigOptionsByID(opts)
	for _, id := range []string{"model", "thought_level", "mode", "steering_mode", "follow_up_mode", "auto_compaction"} {
		if _, exists := byID[id]; !exists {
			t.Fatalf("expected config option %q in %v", id, opts)
		}
	}

	tl := byID["thought_level"]
	if len(tl.GetChoices()) != 7 {
		t.Fatalf("expected all 7 thinking levels preserved without folding, got %d (%v)", len(tl.GetChoices()), tl.GetChoices())
	}
	for i, want := range piAllThinkingLevels {
		if tl.GetChoices()[i].GetValue() != want {
			t.Fatalf("thinking choice[%d] = %q, want %q", i, tl.GetChoices()[i].GetValue(), want)
		}
	}

	modeOpt := byID["mode"]
	if len(modeOpt.GetChoices()) != 4 {
		t.Fatalf("expected 4 mode tiers when bridge ready, got %d", len(modeOpt.GetChoices()))
	}

	// 切换到非推理/3档模型后应自动刷新 availableThinkingLevels 并拒绝不支持的思考档位。
	updated, err := cfgSess.SetConfigOption(context.Background(), "model", "openai/gpt-5-nano", false, false)
	if err != nil {
		t.Fatalf("SetConfigOption(model) failed: %v", err)
	}
	uByID := indexConfigOptionsByID(updated)
	if uByID["model"].GetCurrentValue() != "openai/gpt-5-nano" {
		t.Fatalf("expected current model openai/gpt-5-nano, got %q", uByID["model"].GetCurrentValue())
	}
	if len(uByID["thought_level"].GetChoices()) != 3 {
		t.Fatalf("expected thinking levels refreshed to 3 after model switch, got %d", len(uByID["thought_level"].GetChoices()))
	}
	if _, err := cfgSess.SetConfigOption(context.Background(), "thought_level", "xhigh", false, false); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for unsupported thinking level xhigh, got %v", err)
	}

	// 验证零重启切换权限模式与其余三项二级控制。
	updated, err = cfgSess.SetConfigOption(context.Background(), "mode", "plan", false, false)
	if err != nil {
		t.Fatalf("SetConfigOption(mode=plan) failed: %v", err)
	}
	if indexConfigOptionsByID(updated)["mode"].GetCurrentValue() != "plan" {
		t.Fatalf("expected mode updated to plan")
	}

	updated, err = cfgSess.SetConfigOption(context.Background(), "steering_mode", "all", false, false)
	if err != nil {
		t.Fatalf("SetConfigOption(steering_mode=all) failed: %v", err)
	}
	if indexConfigOptionsByID(updated)["steering_mode"].GetCurrentValue() != "all" {
		t.Fatalf("expected steering_mode=all")
	}

	updated, err = cfgSess.SetConfigOption(context.Background(), "follow_up_mode", "all", false, false)
	if err != nil {
		t.Fatalf("SetConfigOption(follow_up_mode=all) failed: %v", err)
	}
	if indexConfigOptionsByID(updated)["follow_up_mode"].GetCurrentValue() != "all" {
		t.Fatalf("expected follow_up_mode=all")
	}

	updated, err = cfgSess.SetConfigOption(context.Background(), "auto_compaction", "", false, true)
	if err != nil {
		t.Fatalf("SetConfigOption(auto_compaction=false) failed: %v", err)
	}
	if indexConfigOptionsByID(updated)["auto_compaction"].GetCurrentBool() {
		t.Fatalf("expected auto_compaction=false")
	}
}

func TestPiConfigOptionsFallbackModeRequiresRestartAndWarmup(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "basic", traceFile)

	t.Run("without bridge mode exposes 2 tiers and requires restart", func(t *testing.T) {
		t.Setenv("VERDOR_PI_MOCK_NO_BRIDGE", "1")
		drv := NewPiDriver()
		sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
			SessionID:     "sess-cfg-nobridge",
			WorkspaceRoot: t.TempDir(),
		}, &contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: wrapper,
		}, deps)
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		cfgSess := sess.(contracts.ConfigOptionsSession)
		modeOpt := indexConfigOptionsByID(cfgSess.ConfigOptions())["mode"]
		if len(modeOpt.GetChoices()) != 2 {
			t.Fatalf("expected 2 fallback mode tiers (plan/yolo) without bridge, got %d", len(modeOpt.GetChoices()))
		}
		if _, err := cfgSess.SetConfigOption(context.Background(), "mode", "plan", false, false); !errors.Is(err, contracts.ErrModeSwitchRequiresRestart) {
			t.Fatalf("expected ErrModeSwitchRequiresRestart without bridge, got %v", err)
		}
	})

	t.Run("warmup returns hydrated 6 config options", func(t *testing.T) {
		drv := NewPiDriver()
		res, err := drv.Warmup(context.Background(), &contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: wrapper,
		}, map[string]string{}, deps)
		if err != nil {
			t.Fatalf("Warmup failed: %v", err)
		}
		if !res.Ready {
			t.Fatalf("expected Warmup Ready=true, got err=%q", res.ErrorMessage)
		}
		byID := indexConfigOptionsByID(res.ConfigOptions)
		if len(byID["thought_level"].GetChoices()) != 7 {
			t.Fatalf("expected warmup to preserve 7 thinking levels, got %d", len(byID["thought_level"].GetChoices()))
		}
		if len(byID["mode"].GetChoices()) != 4 {
			t.Fatalf("expected warmup to detect bridge and expose 4 modes, got %d", len(byID["mode"].GetChoices()))
		}
	})
}

func TestPiCompositeModelSplitAndFormat(t *testing.T) {
	cases := []struct {
		name        string
		inProvider  string
		inModelID   string
		wantProv    string
		wantModel   string
		wantDisplay string
	}{
		{
			name:        "composite model without provider",
			inProvider:  "",
			inModelID:   "xlf-minimax/minimax-m4",
			wantProv:    "xlf-minimax",
			wantModel:   "minimax-m4",
			wantDisplay: "xlf-minimax/minimax-m4",
		},
		{
			name:        "duplicate provider prefix matching provider",
			inProvider:  "xlf-minimax",
			inModelID:   "xlf-minimax/minimax-m4",
			wantProv:    "xlf-minimax",
			wantModel:   "minimax-m4",
			wantDisplay: "xlf-minimax/minimax-m4",
		},
		{
			name:        "repeated case-insensitive duplicate provider prefix",
			inProvider:  "XLF-MiniMax",
			inModelID:   "xlf-minimax/xlf-minimax/minimax-m4",
			wantProv:    "XLF-MiniMax",
			wantModel:   "minimax-m4",
			wantDisplay: "XLF-MiniMax/minimax-m4",
		},
		{
			name:        "openrouter keeps vendor slash inside model id",
			inProvider:  "openrouter",
			inModelID:   "anthropic/claude-3.5-sonnet",
			wantProv:    "openrouter",
			wantModel:   "anthropic/claude-3.5-sonnet",
			wantDisplay: "openrouter/anthropic/claude-3.5-sonnet",
		},
		{
			name:        "openrouter strips only outer duplicate provider prefix",
			inProvider:  "openrouter",
			inModelID:   "openrouter/anthropic/claude-3.5-sonnet",
			wantProv:    "openrouter",
			wantModel:   "anthropic/claude-3.5-sonnet",
			wantDisplay: "openrouter/anthropic/claude-3.5-sonnet",
		},
		{
			name:        "roundtrip composite openrouter choice value",
			inProvider:  "",
			inModelID:   "openrouter/anthropic/claude-3.5-sonnet",
			wantProv:    "openrouter",
			wantModel:   "anthropic/claude-3.5-sonnet",
			wantDisplay: "openrouter/anthropic/claude-3.5-sonnet",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotProv, gotModel := splitPiCompositeModel(tc.inProvider, tc.inModelID)
			if gotProv != tc.wantProv || gotModel != tc.wantModel {
				t.Fatalf("splitPiCompositeModel(%q, %q) = (%q, %q), want (%q, %q)",
					tc.inProvider, tc.inModelID, gotProv, gotModel, tc.wantProv, tc.wantModel)
			}
			gotFmt := formatPiCompositeModel(tc.inProvider, tc.inModelID)
			if gotFmt != tc.wantDisplay {
				t.Fatalf("formatPiCompositeModel(%q, %q) = %q, want %q",
					tc.inProvider, tc.inModelID, gotFmt, tc.wantDisplay)
			}
		})
	}
}

func TestPiStartupCompositeModelSkipsRedundantSetModelAndAllowsSwitch(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "strict_model", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(
		context.Background(),
		contracts.OpenSessionOptions{
			SessionID:     "sess-strict-model-1",
			WorkspaceRoot: t.TempDir(),
			ModelProvider: "xlf-minimax",
			ModelID:       "xlf-minimax/minimax-m4",
		},
		&contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: wrapper,
		},
		deps,
	)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// 1. CLI 参数中的 --provider / --model 必须已被剥离为单一形式，且 get_available_models 水合完成。
	trace := readPiTrace(t, traceFile)
	argsJoined := strings.Join(trace.Args, " ")
	if !strings.Contains(argsJoined, "--provider xlf-minimax --model minimax-m4") {
		t.Fatalf("expected stripped --provider xlf-minimax --model minimax-m4 in args, got %v", trace.Args)
	}
	if strings.Contains(argsJoined, "--model xlf-minimax/minimax-m4") {
		t.Fatalf("did not expect unstripped composite model in args, got %v", trace.Args)
	}

	// 2. 首轮 StartTurn 携带同源复合模型 ID 时应识别为当前模型且零次下发 set_model。
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID:        "turn-strict-1",
		Prompt:        "first prompt",
		ModelProvider: "xlf-minimax",
		ModelID:       "xlf-minimax/minimax-m4",
	}); err != nil {
		t.Fatalf("Turn 1 StartTurn failed unexpectedly: %v", err)
	}
	settled1 := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnID == "turn-strict-1"
	})
	if settled1.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected turn 1 COMPLETED, got %v (%s)", settled1.TurnStatus, settled1.ErrorMessage)
	}

	// 3. 即使上游错误回填了默认 provider ("openai") 与 Pi 复合模型，也应识别并跳过无效 set_model。
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID:        "turn-strict-2",
		Prompt:        "second prompt",
		ModelProvider: "openai",
		ModelID:       "xlf-minimax/minimax-m4",
	}); err != nil {
		t.Fatalf("Turn 2 StartTurn with mismatched provider failed: %v", err)
	}
	settled2 := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnID == "turn-strict-2"
	})
	if settled2.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected turn 2 COMPLETED, got %v (%s)", settled2.TurnStatus, settled2.ErrorMessage)
	}

	countSetModel := func() int {
		tr := readPiTrace(t, traceFile)
		n := 0
		for _, raw := range tr.ReceivedCommands {
			var cmd map[string]any
			_ = json.Unmarshal(raw, &cmd)
			if cmd["type"] == "set_model" {
				n++
			}
		}
		return n
	}
	if n := countSetModel(); n != 0 {
		t.Fatalf("expected 0 set_model commands during matching startup turns, got %d", n)
	}

	// 4. 显式切换到 OpenRouter 复合模型（模型名自身含斜杠）应发出规范的单层 provider + modelId。
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID:        "turn-strict-3",
		Prompt:        "switch to openrouter",
		ModelProvider: "openrouter",
		ModelID:       "openrouter/anthropic/claude-3.5-sonnet",
	}); err != nil {
		t.Fatalf("Turn 3 StartTurn failed: %v", err)
	}
	settled3 := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnID == "turn-strict-3"
	})
	if settled3.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected turn 3 COMPLETED, got %v (%s)", settled3.TurnStatus, settled3.ErrorMessage)
	}

	// 5. SetConfigOption("model", ...) 传入双前缀时也应剥离为 ("xlf-minimax", "minimax-m4") 并成功切回。
	cfgSess := sess.(contracts.ConfigOptionsSession)
	updated, err := cfgSess.SetConfigOption(context.Background(), "model", "xlf-minimax/xlf-minimax/minimax-m4", false, false)
	if err != nil {
		t.Fatalf("SetConfigOption(model) failed: %v", err)
	}
	if got := indexConfigOptionsByID(updated)["model"].GetCurrentValue(); got != "xlf-minimax/minimax-m4" {
		t.Fatalf("expected current model xlf-minimax/minimax-m4, got %q", got)
	}
}

func indexConfigOptionsByID(opts []*corev1.SessionConfigOption) map[string]*corev1.SessionConfigOption {
	m := make(map[string]*corev1.SessionConfigOption, len(opts))
	for _, o := range opts {
		if o != nil {
			m[o.GetId()] = o
		}
	}
	return m
}
