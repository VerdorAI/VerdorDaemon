package market

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type spyMarketSourceManager struct {
	mu          sync.Mutex
	sources     []contracts.MarketSourceConfig
	upsertCalls int
	removeCalls int
}

func (m *spyMarketSourceManager) ListMarketSources(_ context.Context) ([]contracts.MarketSourceConfig, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]contracts.MarketSourceConfig(nil), m.sources...), nil
}

func (m *spyMarketSourceManager) UpsertMarketSource(_ context.Context, src contracts.MarketSourceConfig) (*contracts.MarketSourceConfig, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.upsertCalls++
	for i := range m.sources {
		if m.sources[i].ID == src.ID {
			m.sources[i] = src
			cp := src
			return &cp, nil
		}
	}
	m.sources = append(m.sources, src)
	cp := src
	return &cp, nil
}

func (m *spyMarketSourceManager) RemoveMarketSource(_ context.Context, id string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.removeCalls++
	for i := range m.sources {
		if m.sources[i].ID == id {
			m.sources = append(m.sources[:i], m.sources[i+1:]...)
			return true, nil
		}
	}
	return false, nil
}

type fakeOverrideStore struct {
	mu      sync.Mutex
	records map[string]*contracts.ExternalDiscoveryOverride
}

func newFakeOverrideStore() *fakeOverrideStore {
	return &fakeOverrideStore{records: make(map[string]*contracts.ExternalDiscoveryOverride)}
}

func (s *fakeOverrideStore) UpsertExternalDiscoveryOverride(_ context.Context, rec *contracts.ExternalDiscoveryOverride) (*contracts.ExternalDiscoveryOverride, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	key := cp.WorkspaceRoot + "\x00" + cp.OriginKey
	if prev, ok := s.records[key]; ok {
		cp.DecisionRev = prev.DecisionRev + 1
	} else {
		cp.DecisionRev = 1
	}
	stored := cp
	s.records[key] = &stored
	out := stored
	return &out, nil
}

func (s *fakeOverrideStore) GetExternalDiscoveryOverride(_ context.Context, workspaceRoot, originKey string) (*contracts.ExternalDiscoveryOverride, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[workspaceRoot+"\x00"+originKey]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	return &cp, nil
}

func (s *fakeOverrideStore) ListExternalDiscoveryOverrides(_ context.Context, workspaceRoot string) ([]*contracts.ExternalDiscoveryOverride, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*contracts.ExternalDiscoveryOverride, 0, len(s.records))
	for _, rec := range s.records {
		if workspaceRoot != "" && rec.WorkspaceRoot != "" && rec.WorkspaceRoot != workspaceRoot {
			continue
		}
		cp := *rec
		out = append(out, &cp)
	}
	return out, nil
}

func (s *fakeOverrideStore) DeleteExternalDiscoveryOverride(_ context.Context, workspaceRoot, originKey string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.records, workspaceRoot+"\x00"+originKey)
	return nil
}

func setupLocalAgentMarketsFixture(t *testing.T) string {
	t.Helper()
	home := filepath.Join(t.TempDir(), "home")

	claudeMktDir := filepath.Join(home, ".claude", "plugins", "marketplaces", "team-claude")
	mustWriteFile(t, filepath.Join(claudeMktDir, ".claude-plugin", "marketplace.json"), `{"name":"team-claude","plugins":[]}`)

	codexPlugDir := filepath.Join(home, ".codex", "plugins", "cache", "openai-curated", "helper", "0.1.0")
	mustWriteFile(t, filepath.Join(codexPlugDir, ".codex-plugin", "plugin.json"), `{"name":"helper","version":"0.1.0"}`)
	return home
}

func findSourceProto(list []*corev1.MarketSourceInfo, id string) *corev1.MarketSourceInfo {
	for _, s := range list {
		if s.GetId() == id {
			return s
		}
	}
	return nil
}

func TestMarketSourcesOrthogonalControlsAndNoResurrectionM3(t *testing.T) {
	ctx := context.Background()
	home := setupLocalAgentMarketsFixture(t)
	spyMgr := &spyMarketSourceManager{}
	overrides := newFakeOverrideStore()

	resolved := contracts.ResolveMarketplaceSettings(nil)
	svc := NewService(ServiceConfig{
		Sources:       spyMgr,
		HomeDir:       home,
		PluginsDir:    filepath.Join(t.TempDir(), "plugins"),
		PluginDataDir: filepath.Join(t.TempDir(), "data"),
		StateDir:      filepath.Join(t.TempDir(), "state"),
	})
	svc.SetMarketplaceSettingsProvider(func(context.Context) contracts.ResolvedMarketplaceSettings {
		return resolved
	})
	svc.SetExternalOverrideStore(overrides)

	// 1. 默认全开：包含 official + Claude 本地源 + Codex 本地源。
	resp, err := svc.ListSources(ctx, &corev1.ListMarketSourcesRequest{})
	if err != nil {
		t.Fatalf("ListSources default: %v", err)
	}
	if findSourceProto(resp.GetSources(), DefaultOfficialSourceID) == nil ||
		findSourceProto(resp.GetSources(), "local-claude-team-claude") == nil ||
		findSourceProto(resp.GetSources(), "local-codex-openai-curated") == nil {
		t.Fatalf("expected official + claude + codex sources, got %+v", resp.GetSources())
	}

	// 2. BuiltinMarketEnabled=false 时绝不注入 official 源。
	resolved.BuiltinMarketEnabled = false
	resp, err = svc.ListSources(ctx, &corev1.ListMarketSourcesRequest{})
	if err != nil {
		t.Fatalf("ListSources builtin disabled: %v", err)
	}
	if findSourceProto(resp.GetSources(), DefaultOfficialSourceID) != nil {
		t.Fatalf("official source must not be injected when BuiltinMarketEnabled=false")
	}

	// 3. LocalMarketProviders 分生态正交过滤。
	resolved.LocalMarketClaudeCode = false
	resolved.LocalMarketCodex = true
	resp, err = svc.ListSources(ctx, &corev1.ListMarketSourcesRequest{})
	if err != nil {
		t.Fatalf("ListSources codex only: %v", err)
	}
	if findSourceProto(resp.GetSources(), "local-claude-team-claude") != nil {
		t.Fatalf("claude local market must be excluded when LocalMarketClaudeCode=false")
	}
	if findSourceProto(resp.GetSources(), "local-codex-openai-curated") == nil {
		t.Fatalf("codex local market must remain when LocalMarketCodex=true")
	}

	// 4. AutoLocalMarkets=false 跳过全部本机扫描。
	resolved.LocalMarketClaudeCode = true
	resolved.AutoLocalMarkets = false
	resp, err = svc.ListSources(ctx, &corev1.ListMarketSourcesRequest{})
	if err != nil {
		t.Fatalf("ListSources auto local disabled: %v", err)
	}
	if len(resp.GetSources()) != 0 {
		t.Fatalf("expected 0 sources with builtin=false & auto_local=false, got %+v", resp.GetSources())
	}

	// 5. PluginsEnabled=false 返回空切片（即便 BuiltinMarketEnabled=true & AutoLocalMarkets=true）。
	resolved.BuiltinMarketEnabled = true
	resolved.AutoLocalMarkets = true
	resolved.PluginsEnabled = false
	resp, err = svc.ListSources(ctx, &corev1.ListMarketSourcesRequest{})
	if err != nil {
		t.Fatalf("ListSources plugins disabled: %v", err)
	}
	if len(resp.GetSources()) != 0 {
		t.Fatalf("expected empty sources when PluginsEnabled=false, got %+v", resp.GetSources())
	}

	// 6. M3 零污染与不复活：通过 UpsertSource 停用 Claude 本地源、通过 RemoveSource 停用 Codex 本地源，
	//    均写入 overrideStore，绝不写入 settings.json.market_sources[]，且重扫不复活。
	resolved.PluginsEnabled = true
	if _, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      "local-claude-team-claude",
		Enabled: false,
	}); err != nil {
		t.Fatalf("UpsertSource disable local claude: %v", err)
	}
	if _, err := svc.RemoveSource(ctx, &corev1.RemoveMarketSourceRequest{
		Id: "local-codex-openai-curated",
	}); err != nil {
		t.Fatalf("RemoveSource disable local codex: %v", err)
	}

	spyMgr.mu.Lock()
	upserts := spyMgr.upsertCalls
	savedCount := len(spyMgr.sources)
	spyMgr.mu.Unlock()
	if upserts != 0 || savedCount != 0 {
		t.Fatalf("auto-discovered local sources must NEVER pollute settings.json (upserts=%d saved=%d)", upserts, savedCount)
	}

	// 重扫 ListSources：两条本机源均保持 Enabled=false，不复活；CountEnabledSources 仅计入 official。
	after, err := svc.ListSources(ctx, &corev1.ListMarketSourcesRequest{})
	if err != nil {
		t.Fatalf("ListSources after overrides: %v", err)
	}
	claudeSrc := findSourceProto(after.GetSources(), "local-claude-team-claude")
	codexSrc := findSourceProto(after.GetSources(), "local-codex-openai-curated")
	if claudeSrc == nil || claudeSrc.GetEnabled() {
		t.Fatalf("expected claude local source disabled without resurrection, got %+v", claudeSrc)
	}
	if codexSrc == nil || codexSrc.GetEnabled() {
		t.Fatalf("expected codex local source disabled without resurrection, got %+v", codexSrc)
	}
	if cnt := svc.CountEnabledSources(ctx); cnt != 1 {
		t.Fatalf("expected 1 enabled source (official only), got %d", cnt)
	}

	// 重新启用 Claude 本地源：更新 overrideStore 且仍不污染 settings.json。
	if _, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      "local-claude-team-claude",
		Enabled: true,
	}); err != nil {
		t.Fatalf("UpsertSource re-enable local claude: %v", err)
	}
	reEnabled, err := svc.ListSources(ctx, &corev1.ListMarketSourcesRequest{})
	if err != nil {
		t.Fatalf("ListSources after re-enable: %v", err)
	}
	if c := findSourceProto(reEnabled.GetSources(), "local-claude-team-claude"); c == nil || !c.GetEnabled() {
		t.Fatalf("expected claude local source re-enabled, got %+v", c)
	}
	spyMgr.mu.Lock()
	upsertsAfter := spyMgr.upsertCalls
	spyMgr.mu.Unlock()
	if upsertsAfter != 0 {
		t.Fatalf("re-enabling auto-discovered local source must not write settings.json, got %d upserts", upsertsAfter)
	}
}
