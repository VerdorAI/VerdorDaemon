package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestExportDiagnosticLogs_FilterRedactTruncateAndSymlinkGuard(t *testing.T) {
	t.Parallel()

	home := t.TempDir()
	mgr, err := NewManager(WithHomeDir(home), WithMachineID("diag-export-test"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	logsDir := mgr.Paths().LogsDir
	if err := os.MkdirAll(logsDir, 0o700); err != nil {
		t.Fatalf("mkdir logs: %v", err)
	}

	now := time.Now().UTC()
	oldTs := now.Add(-48 * time.Hour).Format(time.RFC3339Nano)
	recentTs := now.Add(-15 * time.Minute).Format(time.RFC3339Nano)
	logBody := strings.Join([]string{
		"time=" + oldTs + ` level=INFO msg="old-entry-should-be-filtered"`,
		"time=" + recentTs + ` level=ERROR msg="recent failure" token=vhubn_supersecret99999 path=` + filepath.Join(home, ".verdor", "daemon") + ` email=dev@example.com`,
		"    at stackFrame(/Users/alice/project/main.go:42)",
	}, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(logsDir, "daemon.log"), []byte(logBody), 0o600); err != nil {
		t.Fatalf("write daemon.log: %v", err)
	}

	// daemon.log.1 造符号链接，必须拒绝读取并记入 warnings。
	outside := filepath.Join(home, "outside-secret.txt")
	if err := os.WriteFile(outside, []byte("DO_NOT_READ_OUTSIDE"), 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(logsDir, "daemon.log.1")); err != nil {
		t.Fatalf("symlink daemon.log.1: %v", err)
	}

	handler := NewConfigServiceHandler(mgr, nil).
		WithRuntimeMetadata(RuntimeLogMetadata{
			DaemonID:      "dmn_test_1",
			DaemonVersion: "0.2.3-test",
			DaemonEpoch:   "epoch_test_1",
		}).
		WithPluginLogsProvider(func(limit int) []DiagnosticPluginLog {
			return []DiagnosticPluginLog{
				{
					PluginID:    "demo-plugin",
					Level:       "warn",
					Message:     "plugin failed with Bearer sk-ant-SECRET999",
					Fields:      map[string]string{"owner": "bob@company.com"},
					TimestampMs: now.Add(-5 * time.Minute).UnixMilli(),
				},
			}
		})

	resp, err := handler.ExportDiagnosticLogs(context.Background(), &corev1.ExportDiagnosticLogsRequest{
		SinceUnixMs:        now.Add(-24 * time.Hour).UnixMilli(),
		IncludePluginLogs:  true,
		IncludeDiagnostics: true,
		MaskHomeDir:        true,
	})
	if err != nil {
		t.Fatalf("ExportDiagnosticLogs: %v", err)
	}
	if resp.GetDaemonId() != "dmn_test_1" || resp.GetDaemonVersion() != "0.2.3-test" || resp.GetDaemonEpoch() != "epoch_test_1" {
		t.Fatalf("unexpected runtime metadata: %+v", resp)
	}
	if resp.GetTotalRedactionCount() == 0 {
		t.Fatal("expected positive total_redaction_count")
	}

	var daemonFile, pluginFile *corev1.DiagnosticLogFile
	for _, f := range resp.GetFiles() {
		switch f.GetName() {
		case "daemon.log":
			daemonFile = f
		case "plugins.log":
			pluginFile = f
		case "daemon.1.log":
			t.Fatalf("symlinked daemon.log.1 must not be exported")
		}
	}
	if daemonFile == nil {
		t.Fatalf("expected daemon.log in export files, got %+v", resp.GetFiles())
	}
	if strings.Contains(daemonFile.GetContent(), "old-entry-should-be-filtered") {
		t.Fatalf("expected old entry filtered out, got:\n%s", daemonFile.GetContent())
	}
	if !strings.Contains(daemonFile.GetContent(), "at stackFrame(~/project/main.go:42)") {
		t.Fatalf("expected multiline stack frame preserved and home-masked, got:\n%s", daemonFile.GetContent())
	}
	for _, secret := range []string{"vhubn_supersecret99999", "dev@example.com", home, "DO_NOT_READ_OUTSIDE"} {
		if strings.Contains(daemonFile.GetContent(), secret) {
			t.Fatalf("daemon.log leaked %q:\n%s", secret, daemonFile.GetContent())
		}
	}

	if pluginFile == nil {
		t.Fatal("expected plugins.log in export files")
	}
	if strings.Contains(pluginFile.GetContent(), "sk-ant-SECRET999") || strings.Contains(pluginFile.GetContent(), "bob@company.com") {
		t.Fatalf("plugins.log leaked secret:\n%s", pluginFile.GetContent())
	}
	if !strings.Contains(pluginFile.GetContent(), "b***@company.com") {
		t.Fatalf("expected masked email in plugins.log:\n%s", pluginFile.GetContent())
	}

	if resp.GetDiagnostics() == nil || strings.Contains(resp.GetDiagnostics().GetDaemonDir(), home) {
		t.Fatalf("expected diagnostics with masked home dir, got %+v", resp.GetDiagnostics())
	}

	hasSymlinkWarn := false
	for _, w := range resp.GetWarnings() {
		if strings.Contains(w, "skipped_non_regular_log_file:daemon.1.log") {
			hasSymlinkWarn = true
		}
	}
	if !hasSymlinkWarn {
		t.Fatalf("expected symlink skip warning, got %v", resp.GetWarnings())
	}
}

func TestExportDiagnosticLogs_TailTruncationOnLineBoundary(t *testing.T) {
	t.Parallel()

	home := t.TempDir()
	mgr, err := NewManager(WithHomeDir(home), WithMachineID("diag-trunc-test"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	logsDir := mgr.Paths().LogsDir
	if err := os.MkdirAll(logsDir, 0o700); err != nil {
		t.Fatalf("mkdir logs: %v", err)
	}

	var b strings.Builder
	for i := 0; i < 60; i++ {
		b.WriteString("line-entry-payload-0123456789-abcdefghijklmnopqrstuvwxyz\n")
	}
	b.WriteString("FINAL_NEWEST_MARKER\n")
	if err := os.WriteFile(filepath.Join(logsDir, "daemon.log"), []byte(b.String()), 0o600); err != nil {
		t.Fatalf("write daemon.log: %v", err)
	}

	handler := NewConfigServiceHandler(mgr, nil)
	resp, err := handler.ExportDiagnosticLogs(context.Background(), &corev1.ExportDiagnosticLogsRequest{
		MaxTotalBytes: 256,
	})
	if err != nil {
		t.Fatalf("ExportDiagnosticLogs: %v", err)
	}
	if len(resp.GetFiles()) != 1 {
		t.Fatalf("expected 1 file, got %d", len(resp.GetFiles()))
	}
	f := resp.GetFiles()[0]
	if !f.GetTruncated() {
		t.Fatal("expected Truncated=true when exceeding budget")
	}
	if !strings.HasPrefix(f.GetContent(), DiagnosticLogTruncatedBanner) {
		t.Fatalf("expected truncation banner prefix, got %q", f.GetContent())
	}
	if !strings.Contains(f.GetContent(), "FINAL_NEWEST_MARKER") {
		t.Fatalf("expected newest tail line preserved, got %q", f.GetContent())
	}
}
