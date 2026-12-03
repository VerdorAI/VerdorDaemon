package config

import "testing"

func newTestManager(t *testing.T, opts ...Option) *Manager {
	t.Helper()
	home := t.TempDir()
	base := []Option{
		WithHomeDir(home),
		WithMachineID("test-machine-alpha"),
		WithHostname("zephyr-test-host"),
	}
	base = append(base, opts...)
	mgr, err := NewManager(base...)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	return mgr
}
