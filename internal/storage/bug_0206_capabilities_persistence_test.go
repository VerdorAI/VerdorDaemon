package storage

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestBug0206_CapabilitiesJSONPromptImageRoundTripAndLegacyCompat(t *testing.T) {
	// 1. 旧版 SQLite 存量 JSON（缺失 prompt_image_capability 字段）须反序列化为 UNSPECIFIED。
	legacyJSON := `{"supports_streaming":true,"supports_session_resume":true}`
	legacyCaps, err := unmarshalCapabilities(legacyJSON)
	if err != nil {
		t.Fatalf("unmarshalCapabilities(legacy) err = %v", err)
	}
	if got := legacyCaps.GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSPECIFIED {
		t.Fatalf("legacy capabilities prompt_image_capability = %v, want UNSPECIFIED", got)
	}

	// 2. SUPPORTED / UNSUPPORTED 完整往返保真，休眠或重启后不丢能力位。
	for _, want := range []corev1.PromptImageCapability{
		corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED,
		corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSUPPORTED,
	} {
		raw, mErr := marshalCapabilities(&corev1.HarnessCapabilities{
			SupportsStreaming:     true,
			PromptImageCapability: want,
		})
		if mErr != nil {
			t.Fatalf("marshalCapabilities(%v) err = %v", want, mErr)
		}
		roundTrip, uErr := unmarshalCapabilities(raw)
		if uErr != nil {
			t.Fatalf("unmarshalCapabilities(%v) err = %v", want, uErr)
		}
		if got := roundTrip.GetPromptImageCapability(); got != want {
			t.Fatalf("roundTrip prompt_image_capability = %v, want %v (json=%s)", got, want, raw)
		}
	}
}
