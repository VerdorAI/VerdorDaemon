package external

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestNewACPSDKLogger_FiltersInfoAndTruncatesOversizedRawAttr(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	logger := newACPSDKLogger("acp_mux", "antigravity", "antigravity-acp")

	// 常规 INFO（如正常关流 "connection closed"）必须被静默过滤，避免刷屏。
	logger.Info("connection closed", "cause", "peer connection closed")
	if buf.Len() != 0 {
		t.Fatalf("expected INFO log to be filtered out, got %q", buf.String())
	}

	// ERROR（如 agy 自动更新 ANSI 进度条污染 stdout JSON-RPC）必须保留并安全截断超长 raw 字段。
	hugeSpinner := strings.Repeat("\x1b[32m⠋ Downloading update...\x1b[0m", 400)
	logger.Error("failed to parse incoming message", "err", "invalid character", "raw", hugeSpinner)

	logged := buf.String()
	if !strings.Contains(logged, "failed to parse incoming message") {
		t.Fatalf("expected ERROR log to be forwarded, got %q", logged)
	}
	if !strings.Contains(logged, "acp_component=acp_mux") || !strings.Contains(logged, "provider_id=antigravity") {
		t.Fatalf("expected component/provider attrs in log, got %q", logged)
	}
	if !strings.Contains(logged, "...(truncated, total=") {
		t.Fatalf("expected oversized raw attr to be truncated, got len=%d", len(logged))
	}
	if len(logged) > 2048 {
		t.Fatalf("expected truncated log line to stay compact (<2048 bytes), got %d bytes", len(logged))
	}
}

func TestTruncateUTF8Bytes_PreservesValidUTF8Boundary(t *testing.T) {
	input := strings.Repeat("幽篁进度条", 200)
	out := truncateUTF8Bytes(input, 20)
	if !utf8.ValidString(out) {
		t.Fatalf("truncated output must remain valid UTF-8, got %q", out)
	}
	if !strings.Contains(out, "...(truncated, total=") {
		t.Fatalf("expected truncation marker, got %q", out)
	}
}

func TestACPSession_IsUnusableWhenSharedConnIsDead(t *testing.T) {
	mc := &acpMuxConnection{exited: true}
	sess := &acpSession{
		pooled:     true,
		sharedConn: mc,
	}
	if !sess.IsUnusable() {
		t.Fatalf("expected pooled acpSession to report IsUnusable()=true when sharedConn is dead")
	}

	mcAlive := &acpMuxConnection{}
	sessAlive := &acpSession{
		pooled:     true,
		sharedConn: mcAlive,
	}
	if sessAlive.IsUnusable() {
		t.Fatalf("expected healthy pooled acpSession to report IsUnusable()=false")
	}
}
