package bamboo

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

type stubBambooHistoryStore struct {
	contracts.Store
}

func TestBug0202BambooSupportsSessionResumeTracksHistoryStore(t *testing.T) {
	ctx := context.Background()
	mgr := newSessionTestManager(t)

	// 1. 未注入 historyStore（如非 app.Run 纯内存嵌入）：必须声明 SupportsSessionResume=false，
	// 防止空闲 TTL 自动休眠销毁 MemoryStore 后唤醒失忆。
	memDrv := NewDriver(mgr)
	if memDrv.Capabilities().GetSupportsSessionResume() {
		t.Fatal("expected Driver.Capabilities().SupportsSessionResume == false when historyStore is nil")
	}
	if info := memDrv.Probe(ctx, nil); info.GetCapabilities().GetSupportsSessionResume() {
		t.Fatal("expected Probe().Capabilities.SupportsSessionResume == false when historyStore is nil")
	}
	memSess, err := memDrv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-bamboo-mem-only",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "openai",
		ModelID:       "gpt-4.1",
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatalf("Open memDrv: %v", err)
	}
	defer func() { _ = memSess.Close(ctx) }()
	if memSess.Capabilities().GetSupportsSessionResume() {
		t.Fatal("expected BambooSession.Capabilities().SupportsSessionResume == false when historyStore is nil")
	}

	// 2. 注入 historyStore 后：Driver / Probe / BambooSession 全部声明 SupportsSessionResume=true。
	persistedDrv := NewDriver(mgr).WithHistoryStore(&stubBambooHistoryStore{})
	if !persistedDrv.Capabilities().GetSupportsSessionResume() {
		t.Fatal("expected Driver.Capabilities().SupportsSessionResume == true when historyStore is set")
	}
	if info := persistedDrv.Probe(ctx, nil); !info.GetCapabilities().GetSupportsSessionResume() {
		t.Fatal("expected Probe().Capabilities.SupportsSessionResume == true when historyStore is set")
	}
	persistedSess, err := persistedDrv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-bamboo-persisted",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "openai",
		ModelID:       "gpt-4.1",
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatalf("Open persistedDrv: %v", err)
	}
	defer func() { _ = persistedSess.Close(ctx) }()
	if !persistedSess.Capabilities().GetSupportsSessionResume() {
		t.Fatal("expected BambooSession.Capabilities().SupportsSessionResume == true when historyStore is set")
	}
}
