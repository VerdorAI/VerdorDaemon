package contracts_test

import (
	"errors"
	"fmt"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

func ExampleSessionRecord_ToSummary() {
	rec := &contracts.SessionRecord{
		SessionID:     "sess-demo",
		Title:         "示例会话",
		WorkspaceRoot: "/workspace/demo",
		EffectiveCWD:  "/workspace/demo",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Instruction: contracts.InstructionSnapshot{
			Source:   corev1.InstructionSource_INSTRUCTION_SOURCE_ZEPHYR,
			Path:     "/home/user/.zephyr/daemon/AGENTS.md",
			Content:  "secret-instruction-body",
			SHA256:   "sha256-demo",
			ByteSize: 23,
		},
		LatestSeq:  3,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}

	summary := rec.ToSummary()
	var nilRec *contracts.SessionRecord
	fmt.Println(summary.GetSessionId(), summary.GetInstructionMeta().GetByteSize(), nilRec.ToSummary() == nil)
	// Output: sess-demo 23 true
}

func ExamplePluginsConfig_IsEnabled() {
	disabled := false
	var nilCfg *contracts.PluginsConfig
	defaultCfg := &contracts.PluginsConfig{}
	disabledCfg := &contracts.PluginsConfig{Enabled: &disabled}

	fmt.Println(nilCfg.IsEnabled(), defaultCfg.IsEnabled(), disabledCfg.IsEnabled())
	// Output: true true false
}

func ExampleErrNotFound() {
	wrapped := fmt.Errorf("%w: session %q", contracts.ErrNotFound, "sess-missing")
	fmt.Println(errors.Is(wrapped, contracts.ErrNotFound))
	// Output: true
}
