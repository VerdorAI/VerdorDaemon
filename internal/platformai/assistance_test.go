package platformai

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

func assistanceConfig(t *testing.T) *config.Manager {
	t.Helper()
	m := newTestConfigManager(t)
	ctx := context.Background()
	if err := m.SetProviderAuth(ctx, "google", contracts.ModelProviderAuthConfig{Type: "api_key", Key: "test-secret"}); err != nil {
		t.Fatal(err)
	}
	_, err := m.UpsertModelProvider(ctx, "google", contracts.ModelProviderConfig{API: config.APIGoogleGenerativeAI, BaseURL: "https://example.invalid", Models: []contracts.ModelEntryConfig{{ID: "A"}, {ID: "B"}, {ID: "vendor/C"}}})
	if err != nil {
		t.Fatal(err)
	}
	pid, mid := "google", "A"
	if _, err = m.UpdateSettings(ctx, contracts.SettingsPatch{DefaultProvider: &pid, DefaultModel: &mid}); err != nil {
		t.Fatal(err)
	}
	return m
}

func setCapabilities(t *testing.T, m *config.Manager, enabled bool, model string, features map[string]bool) {
	t.Helper()
	_, err := m.UpdateSettings(context.Background(), contracts.SettingsPatch{BambooCapabilities: &contracts.BambooCapabilitiesConfig{Enabled: enabled, ProviderID: "google", ModelID: model, Features: features}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestAssistanceExplicitAuthorization(t *testing.T) {
	ctx := context.Background()
	m := assistanceConfig(t)
	r := NewRunner(m).WithClientBuilder(func(ResolvedModelTarget) (bamboo.BambooClient, error) { t.Fatal("unexpected client"); return nil, nil })
	for _, f := range []FeatureKey{FeatureAutoTitle, FeatureAutoTag, FeatureCommitAssist, FeatureProjectRename, FeatureProjectDescription, FeatureSessionRecap, FeatureNextActionSuggestions, FeatureContextSummary} {
		checkDisabled := func() {
			if r.IsFeatureEnabled(ctx, f) {
				t.Fatalf("unexpected grant: %s", f)
			}
			if _, err := r.prepare(ctx, f); !errors.Is(err, contracts.ErrCapabilityDisabled) {
				t.Fatal(err)
			}
		}
		setCapabilities(t, m, true, "vendor/C", nil)
		checkDisabled()
		setCapabilities(t, m, false, "vendor/C", map[string]bool{string(f): true})
		checkDisabled()
		setCapabilities(t, m, true, "", nil)
		checkDisabled()
		setCapabilities(t, m, true, "not-listed", nil)
		checkDisabled()
		setCapabilities(t, m, true, "vendor/C", map[string]bool{string(f): false})
		checkDisabled()
	}
}

type recordingClient struct {
	mockBambooClient
	chatModels []string
}

func (c *recordingClient) Chat(ctx context.Context, messages []bamboo.BambooMessage, system string, cfg *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	if cfg != nil {
		c.chatModels = append(c.chatModels, cfg.Model)
	}
	if len(messages) == 0 && system == "" {
		ch := make(chan bamboo.StreamEvent)
		close(ch)
		return ch, nil
	}
	return c.mockBambooClient.Chat(ctx, messages, system, cfg)
}

func TestAssistanceIsolatedComplete(t *testing.T) {
	ctx := context.Background()
	m := assistanceConfig(t)
	setCapabilities(t, m, true, "vendor/C", map[string]bool{"project_rename": true, "project_description": true, "session_recap": true})
	c := &recordingClient{}
	var limits []int64
	c.completeFn = func(ctx context.Context, _ []bamboo.BambooMessage, _ string, cfg *bamboo.RequestConfig) (*bamboo.Response, error) {
		if cfg.Model != "vendor/C" || cfg.ToolChoice != "" || len(cfg.Tools) != 0 {
			t.Fatalf("bad request: model=%q toolChoice=%q tools=%d", cfg.Model, cfg.ToolChoice, len(cfg.Tools))
		}
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 21*time.Second {
			t.Fatal("unbounded request")
		}
		limits = append(limits, cfg.MaxTokens)
		text := "项目"
		if cfg.MaxTokens == 512 {
			text = `{"done":["完成"],"next":[],"blockers":[]}`
		}
		return &bamboo.Response{Content: []bamboo.ContentBlock{bamboo.NewTextBlock(text)}}, nil
	}
	r := NewRunner(m).WithClientBuilder(func(target ResolvedModelTarget) (bamboo.BambooClient, error) {
		if target.ProviderID != "google" || target.ModelID != "vendor/C" {
			t.Fatal("wrong target")
		}
		return c, nil
	})
	chat, err := ResolveModelTarget(ctx, m, "google", "B")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.Chat(ctx, nil, "", &bamboo.RequestConfig{Model: chat.ModelID})
	rename, err := r.PrepareProjectRename(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rename.GenerateProjectDescription(ctx, "项目", nil, "README"); !errors.Is(err, contracts.ErrCapabilityDisabled) {
		t.Fatal("cross-feature grant")
	}
	if _, err = rename.SuggestProjectName(ctx, "name", nil, ""); err != nil {
		t.Fatal(err)
	}
	desc, err := r.PrepareProjectDescription(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = desc.GenerateProjectDescription(ctx, "name", nil, "README"); err != nil {
		t.Fatal(err)
	}
	recap, err := r.PrepareSessionRecap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = recap.GenerateSessionRecap(ctx, nil, []VisibleTurn{{User: "问", Assistant: "答"}}); err != nil {
		t.Fatal(err)
	}
	if len(c.chatModels) != 4 || c.chatModels[0] != "B" || c.chatModels[1] != "vendor/C" || c.chatModels[2] != "vendor/C" || c.chatModels[3] != "vendor/C" || len(limits) != 3 || limits[0] != 64 || limits[1] != 192 || limits[2] != 512 {
		t.Fatal(c.chatModels, limits)
	}
}

func TestAssistanceRevocation(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"queued", "node", "before-send", "revoked-restored", "model", "credentials", "provider", "error"} {
		t.Run(mode, func(t *testing.T) {
			m := assistanceConfig(t)
			enable := func(m *config.Manager) {
				setCapabilities(t, m, true, "vendor/C", map[string]bool{"project_rename": true})
			}
			enable(m)
			revoke := func() { setCapabilities(t, m, true, "vendor/C", map[string]bool{"project_rename": false}) }
			calls := 0
			r := NewRunner(m).WithClientBuilder(func(ResolvedModelTarget) (bamboo.BambooClient, error) {
				if mode == "before-send" {
					revoke()
				}
				return &mockBambooClient{completeFn: func(context.Context, []bamboo.BambooMessage, string, *bamboo.RequestConfig) (*bamboo.Response, error) {
					calls++
					switch mode {
					case "revoked-restored":
						revoke()
						enable(m)
					case "model":
						setCapabilities(t, m, true, "B", nil)
					case "credentials":
						if _, err := m.DeleteProviderAuth(ctx, "google"); err != nil {
							t.Fatal(err)
						}
					case "provider":
						if _, err := m.DeleteModelProvider(ctx, "google", true); err != nil {
							t.Fatal(err)
						}
					case "error":
						return nil, errors.New("test-secret private-input")
					}
					return &bamboo.Response{Content: []bamboo.ContentBlock{bamboo.NewTextBlock("late")}}, nil
				}}, nil
			})
			a, err := r.PrepareProjectRename(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "queued" {
				revoke()
			}
			if mode == "node" {
				other := assistanceConfig(t)
				enable(other)
				r.cfgMgr = other
			}
			text, err := a.SuggestProjectName(ctx, "private-input", nil, "")
			if err == nil || text != "" || strings.Contains(err.Error(), "test-secret") || strings.Contains(err.Error(), "private-input") {
				t.Fatal("result not discarded or leaked error")
			}
			if mode != "error" && a.Valid(ctx) {
				t.Fatal("stale grant")
			}
			want := 1
			if mode == "queued" || mode == "node" || mode == "before-send" {
				want = 0
			}
			if calls != want {
				t.Fatal(calls)
			}
		})
	}
}

func TestAssistanceValidation(t *testing.T) {
	for _, bad := range []string{"", "../x", "a\nb", "a\u2028b", "```", strings.Repeat("长", 49)} {
		if _, err := projectText(bad, 48, nil); err == nil {
			t.Fatal(bad)
		}
	}
	for _, bad := range []string{`{}`, `{"done":[],"next":[],"blockers":[],"extra":[]}`, `{"done":[],"next":[],"blockers":[],"done":[]}`, `{"done":["1","2","3","4"],"next":[],"blockers":[]}`, `{"done":[],"next":[],"blockers":[]} {}`} {
		if _, err := parseRecap(bad); err == nil {
			t.Fatal(bad)
		}
	}
	// 验证 Markdown 代码围栏、两栏输出、缺省空键、null 数组容错及旧 blockers 归零归一化。
	if got, err := parseRecap("```json\n{\"done\":[\"完成A\"],\"next\":null}\n```"); err != nil || len(got.Done) != 1 || got.Done[0] != "完成A" || got.Next == nil || got.Blockers == nil || len(got.Blockers) != 0 {
		t.Fatalf("expected fenced recap parsed cleanly, got %+v err=%v", got, err)
	}
	if got, err := parseRecap(`{"done":["当前进展"],"next":["继续排查"],"blockers":["旧阻塞条目"]}`); err != nil || len(got.Done) != 1 || len(got.Next) != 1 || len(got.Blockers) != 0 {
		t.Fatalf("expected blockers normalized away, got %+v err=%v", got, err)
	}
}
