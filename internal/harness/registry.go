package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// Compile-time check that Registry implements contracts.HarnessProvider.
var _ contracts.HarnessProvider = (*Registry)(nil)

type cachedProbe struct {
	configFingerprint string
	info              *corev1.HarnessInfo
}

// Registry manages registered Harness drivers, caches probe results, merges
// daemon settings.json harness configuration, and opens concrete HarnessSession
// instances without ever silently falling back to a different HarnessKind.
type Registry struct {
	deps DriverDeps

	mu         sync.RWMutex
	drivers    map[corev1.HarnessKind]Driver
	probeCache map[corev1.HarnessKind]cachedProbe
}

// NewRegistry constructs a Registry with shared DriverDeps and optional initial drivers.
func NewRegistry(deps DriverDeps, drivers ...Driver) *Registry {
	r := &Registry{
		deps:       deps,
		drivers:    make(map[corev1.HarnessKind]Driver, len(drivers)),
		probeCache: make(map[corev1.HarnessKind]cachedProbe, len(drivers)),
	}
	for _, d := range drivers {
		r.Register(d)
	}
	return r
}

// Register adds or replaces a harness driver by its HarnessKind and invalidates
// any cached probe entry for that kind.
func (r *Registry) Register(d Driver) {
	if d == nil {
		return
	}
	kind := d.Kind()
	if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return
	}
	r.mu.Lock()
	r.drivers[kind] = d
	delete(r.probeCache, kind)
	r.mu.Unlock()
}

// ListHarnesses probes all registered drivers (using cached probe results unless
// forceProbe is true or the harness's settings.json configuration changed) and
// returns deterministic HarnessInfo entries ordered by HarnessKind.
func (r *Registry) ListHarnesses(ctx context.Context, forceProbe bool) ([]*corev1.HarnessInfo, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return nil, err
	}

	r.mu.RLock()
	kinds := make([]corev1.HarnessKind, 0, len(r.drivers))
	drivers := make([]Driver, 0, len(r.drivers))
	for k := range r.drivers {
		kinds = append(kinds, k)
	}
	sort.Slice(kinds, func(i, j int) bool { return kinds[i] < kinds[j] })
	for _, k := range kinds {
		drivers = append(drivers, r.drivers[k])
	}
	r.mu.RUnlock()

	results := make([]*corev1.HarnessInfo, len(drivers))
	var wg sync.WaitGroup
	for i, d := range drivers {
		wg.Add(1)
		go func(idx int, drv Driver) {
			defer wg.Done()
			cfgEntry := lookupHarnessConfig(settingsMap, drv.Kind())
			results[idx] = r.probeDriver(ctx, drv, cfgEntry, forceProbe)
		}(i, d)
	}
	wg.Wait()

	return results, nil
}

// OpenSession opens a HarnessSession for the exact opts.HarnessKind requested.
// If the harness is unregistered, disabled, or unavailable, OpenSession returns
// an error wrapping contracts.ErrPreconditionFailed and NEVER silently downgrades
// or switches to another harness.
func (r *Registry) OpenSession(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if opts.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return nil, fmt.Errorf("%w: harness kind must be specified", contracts.ErrPreconditionFailed)
	}

	r.mu.RLock()
	drv, ok := r.drivers[opts.HarnessKind]
	r.mu.RUnlock()
	if !ok || drv == nil {
		return nil, fmt.Errorf("%w: harness %s is not registered", contracts.ErrPreconditionFailed, harnessDisplayKey(opts.HarnessKind))
	}

	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return nil, err
	}
	cfgEntry := lookupHarnessConfig(settingsMap, opts.HarnessKind)
	if cfgEntry != nil && !cfgEntry.Enabled {
		return nil, fmt.Errorf("%w: harness %s is disabled in daemon settings", contracts.ErrPreconditionFailed, harnessDisplayKey(opts.HarnessKind))
	}

	// Probe before opening to reject missing binaries / unready harnesses cleanly
	// without silent fallback. If a cached result says unavailable, force a fresh
	// probe so a newly installed binary is picked up immediately.
	info := r.probeDriver(ctx, drv, cfgEntry, false)
	if info == nil || !info.Available {
		info = r.probeDriver(ctx, drv, cfgEntry, true)
	}
	if info == nil || !info.Available {
		reason := "driver reported unavailable"
		if info != nil && strings.TrimSpace(info.UnavailableReason) != "" {
			reason = strings.TrimSpace(info.UnavailableReason)
		}
		return nil, fmt.Errorf("%w: harness %s is unavailable: %s", contracts.ErrPreconditionFailed, harnessDisplayKey(opts.HarnessKind), reason)
	}

	sess, err := drv.Open(ctx, opts, cloneHarnessConfig(cfgEntry), r.deps)
	if err != nil {
		return nil, fmt.Errorf("open harness %s: %w", harnessDisplayKey(opts.HarnessKind), err)
	}
	return sess, nil
}

func (r *Registry) probeDriver(ctx context.Context, drv Driver, cfgEntry *contracts.HarnessConfigEntry, forceProbe bool) *corev1.HarnessInfo {
	kind := drv.Kind()
	fp := fingerprintHarnessConfig(cfgEntry)

	if !forceProbe {
		r.mu.RLock()
		cached, ok := r.probeCache[kind]
		r.mu.RUnlock()
		if ok && cached.configFingerprint == fp && cached.info != nil {
			return cloneHarnessInfo(cached.info)
		}
	}

	info := drv.Probe(ctx, cloneHarnessConfig(cfgEntry))
	if info == nil {
		info = &corev1.HarnessInfo{
			Kind:              kind,
			Id:                harnessDisplayKey(kind),
			DisplayName:       harnessDisplayKey(kind),
			Available:         false,
			UnavailableReason: "driver returned empty probe result",
		}
	}
	if info.Kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		info.Kind = kind
	}
	if info.Id == "" {
		info.Id = harnessDisplayKey(kind)
	}
	if info.Capabilities == nil {
		info.Capabilities = &corev1.HarnessCapabilities{}
	}

	// Enforce explicit config disablement at the registry level so no driver can
	// accidentally report available when disabled in settings.json.
	if cfgEntry != nil && !cfgEntry.Enabled {
		info.Available = false
		if strings.TrimSpace(info.UnavailableReason) == "" {
			info.UnavailableReason = "disabled in daemon settings"
		}
	}
	if !info.Available && strings.TrimSpace(info.UnavailableReason) == "" {
		info.UnavailableReason = "harness binary or runtime is unavailable"
	}

	r.mu.Lock()
	r.probeCache[kind] = cachedProbe{
		configFingerprint: fp,
		info:              cloneHarnessInfo(info),
	}
	r.mu.Unlock()

	return cloneHarnessInfo(info)
}

func (r *Registry) loadHarnessConfigs(ctx context.Context) (map[string]contracts.HarnessConfigEntry, error) {
	if r.deps.Config == nil {
		return nil, nil
	}
	settings, err := r.deps.Config.Settings(ctx)
	if err != nil {
		return nil, fmt.Errorf("harness registry: load settings: %w", err)
	}
	if settings == nil || len(settings.Harnesses) == 0 {
		return nil, nil
	}
	return settings.Harnesses, nil
}

// HarnessKindKey returns the canonical snake_case key used in settings.json for kind.
func HarnessKindKey(kind corev1.HarnessKind) (string, bool) {
	switch kind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		return "bamboo", true
	case corev1.HarnessKind_HARNESS_KIND_ACP:
		return "acp", true
	case corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
		return "antigravity", true
	case corev1.HarnessKind_HARNESS_KIND_PI:
		return "pi", true
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		return "claude_code", true
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		return "codex", true
	default:
		return "", false
	}
}

func harnessDisplayKey(kind corev1.HarnessKind) string {
	if key, ok := HarnessKindKey(kind); ok {
		return key
	}
	return kind.String()
}

func lookupHarnessConfig(m map[string]contracts.HarnessConfigEntry, kind corev1.HarnessKind) *contracts.HarnessConfigEntry {
	if len(m) == 0 {
		return nil
	}
	key, ok := HarnessKindKey(kind)
	if !ok {
		return nil
	}
	if entry, exists := m[key]; exists {
		return cloneHarnessConfig(&entry)
	}
	for rawKey, entry := range m {
		if strings.EqualFold(strings.TrimSpace(rawKey), key) {
			return cloneHarnessConfig(&entry)
		}
	}
	return nil
}

func cloneHarnessConfig(entry *contracts.HarnessConfigEntry) *contracts.HarnessConfigEntry {
	if entry == nil {
		return nil
	}
	cp := *entry
	if len(entry.Options) > 0 {
		cp.Options = make(map[string]string, len(entry.Options))
		for k, v := range entry.Options {
			cp.Options[k] = v
		}
	}
	return &cp
}

func cloneHarnessInfo(info *corev1.HarnessInfo) *corev1.HarnessInfo {
	if info == nil {
		return nil
	}
	return proto.Clone(info).(*corev1.HarnessInfo)
}

func fingerprintHarnessConfig(entry *contracts.HarnessConfigEntry) string {
	if entry == nil {
		return "<nil>"
	}
	b, err := json.Marshal(entry)
	if err != nil {
		return fmt.Sprintf("%v|%s|%s|%v", entry.Enabled, entry.BinaryPath, entry.DefaultPermissionMode, entry.InjectZephyrAPI)
	}
	return string(b)
}
