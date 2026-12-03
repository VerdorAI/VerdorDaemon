package plugin_test

import (
	"context"
	"fmt"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/plugin"
	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
)

func ExampleValidateManifest() {
	m := &plugin.Manifest{
		SchemaVersion: 1,
		ID:            "linear-sync",
		Runtime:       plugin.RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     plugin.AbilitiesConfig{Provides: []string{pluginsdk.AbilityUIRightSide}},
		RightSide: &plugin.RightSideConfig{
			Register: true,
			Sheet: &plugin.RightSideSheetConfig{
				Enabled:           true,
				Policy:            "sheet-on-select",
				DefaultWidthRatio: 1.2,
			},
		},
	}

	err := plugin.ValidateManifest(m, false)
	qualified := plugin.QualifiedToolName(m.ID, "list_issues")
	id, tool, ok := plugin.ParseQualifiedToolName(qualified)
	fmt.Printf("err=%v ratio=%.2f parsed=(%s,%s,%v)\n", err, m.RightSide.Sheet.DefaultWidthRatio, id, tool, ok)

	// Output:
	// err=<nil> ratio=0.80 parsed=(linear-sync,list_issues,true)
}

func ExampleGrantManager_Evaluate() {
	ctx := context.Background()
	gm := plugin.NewGrantManager(nil)
	m := &plugin.Manifest{
		SchemaVersion: 1,
		ID:            "repo-helper",
		Runtime:       plugin.RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Permissions:   []string{"workspace:read", "network:api.github.com"},
	}

	before := gm.Evaluate(ctx, "workspace", "/ws/demo", m, "hash-v1", nil)
	_ = gm.Upsert(ctx, &contracts.PluginGrantRecord{
		WorkspaceRoot:      "/ws/demo",
		PluginID:           m.ID,
		ManifestHash:       "hash-v1",
		GrantedPermissions: []string{"workspace:read"},
		Trusted:            true,
		Enabled:            true,
	})
	approved := gm.Evaluate(ctx, "workspace", "/ws/demo", m, "hash-v1", nil)
	tampered := gm.Evaluate(ctx, "workspace", "/ws/demo", m, "hash-v2", nil)

	fmt.Printf("before=%v approved=%v perms=%v mismatch=%v\n",
		before.Trusted, approved.Trusted, approved.GrantedPermissions, tampered.HashMismatch)

	// Output:
	// before=false approved=true perms=[workspace:read] mismatch=true
}

func ExampleSanitizeAnsiFrame() {
	raw := "\x1b[?1049h\x1b[2J\x1b]0;evil-title\x07SAFE_ROW"
	fmt.Println(plugin.SanitizeAnsiFrame(raw))

	// Output:
	// SAFE_ROW
}
