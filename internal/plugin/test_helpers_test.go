package plugin

import (
	"os"
	"sync"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

type spyNoticePublisher struct {
	mu         sync.Mutex
	states     []*corev1.PluginStateChangedNotice
	effects    []*corev1.PluginUiEffectNotice
	patches    []*corev1.PluginViewPatchedNotice
	windowCmds []*corev1.PluginWindowCommandNotice
}

func (s *spyNoticePublisher) PublishPluginStateChanged(n *corev1.PluginStateChangedNotice) {
	s.mu.Lock()
	s.states = append(s.states, n)
	s.mu.Unlock()
}

func (s *spyNoticePublisher) PublishPluginUiEffect(n *corev1.PluginUiEffectNotice) {
	s.mu.Lock()
	s.effects = append(s.effects, n)
	s.mu.Unlock()
}

func (s *spyNoticePublisher) PublishPluginViewPatched(n *corev1.PluginViewPatchedNotice) {
	s.mu.Lock()
	s.patches = append(s.patches, n)
	s.mu.Unlock()
}

func (s *spyNoticePublisher) PublishPluginWindowCommand(n *corev1.PluginWindowCommandNotice) {
	s.mu.Lock()
	s.windowCmds = append(s.windowCmds, n)
	s.mu.Unlock()
}

func copyTestFile(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	if err := os.WriteFile(dst, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
}

func testBuiltinDefaultEnabled() *BuiltinManifestConfig {
	v := true
	return &BuiltinManifestConfig{
		Stage:          BuiltinStageStable,
		DefaultEnabled: &v,
	}
}

func testBuiltinDefaultDisabled(stage string) *BuiltinManifestConfig {
	v := false
	return &BuiltinManifestConfig{
		Stage:          stage,
		DefaultEnabled: &v,
	}
}
