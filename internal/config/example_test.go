package config_test

import (
	"context"
	"fmt"
	"os"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/config"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

func ExampleManager() {
	home, err := os.MkdirTemp("", "zephyr-config-example-*")
	if err != nil {
		fmt.Println("mkdir temp failed:", err)
		return
	}
	defer func() { _ = os.RemoveAll(home) }()

	mgr, err := config.NewManager(
		config.WithHomeDir(home),
		config.WithMachineID("example-machine-01"),
		config.WithHostname("example-host"),
	)
	if err != nil {
		fmt.Println("new manager failed:", err)
		return
	}

	ctx := context.Background()
	if _, err := mgr.UpsertModelProvider(ctx, "gateway", contracts.ModelProviderConfig{
		BaseURL: "https://models.example.com/v1",
		API:     "openai-completions",
		Models: []contracts.ModelEntryConfig{
			{ID: "gpt-4o", Name: "GPT-4o"},
		},
	}); err != nil {
		fmt.Println("upsert provider failed:", err)
		return
	}

	if err := mgr.SetProviderAuth(ctx, "gateway", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-example-secret",
	}); err != nil {
		fmt.Println("set provider auth failed:", err)
		return
	}

	provider := "gateway"
	model := "gpt-4o"
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{
		DefaultProvider: &provider,
		DefaultModel:    &model,
	}); err != nil {
		fmt.Println("update settings failed:", err)
		return
	}

	auth, err := mgr.ResolveModelAuth(ctx, "gateway")
	if err != nil {
		fmt.Println("resolve auth failed:", err)
		return
	}
	summary, err := mgr.ConfigSummary(ctx)
	if err != nil {
		fmt.Println("summary failed:", err)
		return
	}

	fmt.Println(
		summary.GetDefaultProvider(),
		summary.GetDefaultModel(),
		summary.GetProviders()[0].GetAuthConfigured(),
		auth.Type,
	)
	// Output: gateway gpt-4o true api_key
}
