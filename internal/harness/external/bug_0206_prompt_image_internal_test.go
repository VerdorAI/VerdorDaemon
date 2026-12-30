package external

import (
	"errors"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestBug0206_NativeCapabilitiesAndOpenCodeImageErrorMatching(t *testing.T) {
	if got := piCapabilitiesForRuntime(true, true, true).GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED {
		t.Fatalf("pi prompt image capability = %v, want SUPPORTED", got)
	}
	if got := claudeCapabilities(true, true).GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED {
		t.Fatalf("claude prompt image capability = %v, want SUPPORTED", got)
	}
	if got := codexCapabilities(true, true).GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED {
		t.Fatalf("codex prompt image capability = %v, want SUPPORTED", got)
	}
	if got := antigravityCapabilities(antigravityProtocolACP).GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED {
		t.Fatalf("antigravity acp prompt image capability = %v, want SUPPORTED", got)
	}
	// P0-1：antigravityStreamSession 原生支持 Base64 图像块（antigravity_session.go:208-224），不得误标 UNSUPPORTED。
	if got := antigravityCapabilities(antigravityProtocolStreamJSON).GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED {
		t.Fatalf("antigravity stream-json prompt image capability = %v, want SUPPORTED", got)
	}
	if got := defaultACPCapabilities(true).GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSPECIFIED {
		t.Fatalf("defaultACPCapabilities prompt image capability = %v, want UNSPECIFIED", got)
	}

	// P1-1：Antigravity 走 buildACPObservedCapabilities 时必须保留跨渠道续接、原生切模与图像支持，
	// 即使旧版 agy 握手未显式填 PromptCapabilities.Image 也不得翻转成 UNSUPPORTED。
	agyObserved := buildACPObservedCapabilities(
		corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		acp.InitializeResponse{
			AgentCapabilities: acp.AgentCapabilities{
				LoadSession: true,
			},
		},
		false,
		false,
	)
	if agyObserved.GetPromptImageCapability() != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED {
		t.Fatalf("antigravity observed prompt image = %v, want SUPPORTED", agyObserved.GetPromptImageCapability())
	}
	if !agyObserved.GetSupportsCrossProviderContinuation() || !agyObserved.GetSupportsNativeModelSwitch() {
		t.Fatalf("antigravity observed caps lost continuation/model switch flags: %+v", agyObserved)
	}

	matchSamples := []string{
		`ERROR: Cannot read "paste.png" (this model does not support image input)`,
		`rpc error -32602: No endpoints found that support image input`,
		`invalid params: image_url is not supported by this model`,
		`provider error: selected model does not support vision`,
		`image input is not supported`,
	}
	for _, msg := range matchSamples {
		if !isACPImageUnsupportedError(errors.New(msg)) {
			t.Fatalf("expected isACPImageUnsupportedError(%q) == true", msg)
		}
	}

	if isACPImageUnsupportedError(errors.New("context deadline exceeded")) {
		t.Fatalf("expected unrelated error to return false")
	}
}
