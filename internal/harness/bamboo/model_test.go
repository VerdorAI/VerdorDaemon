package bamboo

import (
	"context"
	"errors"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

func TestBambooPreparedTurnPinsTargetAcrossSwitch(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	if _, err := mgr.UpsertModelProvider(ctx, "local", contracts.ModelProviderConfig{
		DisplayName: "Local", BaseURL: "https://example.invalid/v1", API: config.APIOpenAICompletions, AuthOptional: true,
		Models: []contracts.ModelEntryConfig{{ID: "first", Name: "First"}, {ID: "second", Name: "Second"}},
	}); err != nil {
		t.Fatal(err)
	}
	var got string
	stop := errors.New("offline")
	drv := NewDriver(mgr).WithClientBuilder(func(target platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		got = target.ModelID
		return nil, stop
	})
	deps := harness.DriverDeps{Config: mgr}
	for _, opts := range []contracts.OpenSessionOptions{{}, {ModelProvider: "local"}, {ModelProvider: "local", ModelID: "missing"}} {
		if _, err := drv.Open(ctx, opts, nil, deps); err == nil {
			t.Fatalf("unexpected fallback for %q/%q", opts.ModelProvider, opts.ModelID)
		}
	}
	provider, model := "local", "second"
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{DefaultProvider: &provider, DefaultModel: &model}); err != nil {
		t.Fatal(err)
	}
	open := func(bound string) *BambooSession {
		t.Helper()
		sess, err := drv.Open(ctx, contracts.OpenSessionOptions{Restoring: true, ModelProvider: "local", ModelID: bound}, nil, deps)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sess.Close(ctx) })
		return sess.(*BambooSession)
	}
	stale := open("removed")
	if _, err := stale.StartTurn(ctx, contracts.TurnInput{}); err == nil || got != "" {
		t.Fatal("restored deleted binding used default")
	}
	s := open("first")
	prepared, err := s.PrepareTurn(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetConfigOption(ctx, "model", "local::second", false, false); err != nil {
		t.Fatal(err)
	}
	if _, err := prepared.Start(ctx, contracts.TurnInput{}); !errors.Is(err, stop) || got != "first" {
		t.Fatalf("prepared turn: %s, %v", got, err)
	}
	if _, err := s.StartTurn(ctx, contracts.TurnInput{ModelID: "local::first"}); !errors.Is(err, stop) || got != "first" {
		t.Fatalf("override: %s, %v", got, err)
	}
	if _, err := s.SetConfigOption(ctx, "model", "local::missing", false, false); err == nil {
		t.Fatal("switched to missing model")
	}
	if _, err := s.StartTurn(ctx, contracts.TurnInput{}); !errors.Is(err, stop) || got != "second" {
		t.Fatalf("next turn: %s, %v", got, err)
	}
}
