package plugin

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// TrustEvaluation summarizes the resolved trust and permission state of a plugin.
type TrustEvaluation struct {
	Trusted            bool
	Enabled            bool
	HashMismatch       bool
	GrantedPermissions []string
	Reason             string
}

// GrantManager evaluates and persists plugin trust grants backed by SQLiteStore
// (with an in-memory fallback for isolated unit tests).
type GrantManager struct {
	store contracts.Store

	mu  sync.RWMutex
	mem map[string]*contracts.PluginGrantRecord // key: workspaceRoot + "\x00" + pluginID
}

// NewGrantManager constructs a GrantManager backed by store (may be nil for tests).
func NewGrantManager(store contracts.Store) *GrantManager {
	return &GrantManager{
		store: store,
		mem:   make(map[string]*contracts.PluginGrantRecord),
	}
}

func grantKey(workspaceRoot, pluginID string) string {
	return strings.TrimSpace(workspaceRoot) + "\x00" + strings.TrimSpace(pluginID)
}

// Get fetches an existing grant record or returns contracts.ErrNotFound.
func (g *GrantManager) Get(ctx context.Context, workspaceRoot, pluginID string) (*contracts.PluginGrantRecord, error) {
	if g.store != nil {
		return g.store.GetPluginGrant(ctx, workspaceRoot, pluginID)
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	rec, ok := g.mem[grantKey(workspaceRoot, pluginID)]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	cp.GrantedPermissions = append([]string(nil), rec.GrantedPermissions...)
	return &cp, nil
}

// Upsert saves or updates a hash-pinned trust grant record.
func (g *GrantManager) Upsert(ctx context.Context, rec *contracts.PluginGrantRecord) error {
	if rec == nil {
		return contracts.ErrInvalidArgument
	}
	now := time.Now().UnixMilli()
	cp := *rec
	cp.WorkspaceRoot = strings.TrimSpace(cp.WorkspaceRoot)
	cp.PluginID = strings.TrimSpace(cp.PluginID)
	cp.ManifestHash = strings.TrimSpace(cp.ManifestHash)
	cp.GrantedPermissions = append([]string(nil), rec.GrantedPermissions...)
	if cp.UpdatedUnixMs <= 0 {
		cp.UpdatedUnixMs = now
	}
	if cp.Trusted && cp.TrustedUnixMs <= 0 {
		cp.TrustedUnixMs = cp.UpdatedUnixMs
	}

	if g.store != nil {
		return g.store.UpsertPluginGrant(ctx, &cp)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.mem[grantKey(cp.WorkspaceRoot, cp.PluginID)] = &cp
	return nil
}

// Evaluate determines whether a discovered plugin is trusted, enabled, and which
// permissions are currently granted under spec/0005 Default-Deny & hash-pinning rules:
//   - Built-in plugins (`verdor-*` registered internally): trusted & enabled by default unless explicitly disabled.
//   - Global plugins (`~/.verdor/daemon/plugins/`): trusted & enabled by default with declared permissions,
//     unless explicitly revoked or disabled in plugin_grants / settings.json.
//   - Workspace plugins (`<workspace>/.verdor/plugins/`): STRICTLY UNTRUSTED by default.
//     Must have an explicit grant matching (workspaceRoot, pluginID, currentHash).
//     If manifest or entrypoint changed by even 1 byte, trust is automatically revoked.
func (g *GrantManager) Evaluate(
	ctx context.Context,
	source string,
	workspaceRoot string,
	manifest *Manifest,
	currentHash string,
	globallyDisabled []string,
) TrustEvaluation {
	if manifest == nil {
		return TrustEvaluation{Trusted: false, Enabled: false, Reason: "missing manifest"}
	}

	if slices.Contains(globallyDisabled, manifest.ID) {
		return TrustEvaluation{
			Trusted: source != "workspace",
			Enabled: false,
			Reason:  "disabled by settings.json",
		}
	}

	grantScope := ""
	if source == "workspace" {
		grantScope = strings.TrimSpace(workspaceRoot)
	}

	grant, err := g.Get(ctx, grantScope, manifest.ID)
	hasGrant := err == nil && grant != nil
	if err != nil && !errors.Is(err, contracts.ErrNotFound) {
		return TrustEvaluation{Trusted: false, Enabled: false, Reason: err.Error()}
	}

	if source == "workspace" {
		if !hasGrant {
			return TrustEvaluation{
				Trusted: false,
				Enabled: false,
				Reason:  "workspace plugin requires explicit hash-pinned approval before execution",
			}
		}
		if !grant.Trusted {
			return TrustEvaluation{
				Trusted: false,
				Enabled: false,
				Reason:  "workspace plugin trust is not granted",
			}
		}
		if grant.ManifestHash == "" || grant.ManifestHash != currentHash {
			// Auto-revoke stale hash trust so modified workspace plugins are never executed.
			revoked := *grant
			revoked.Trusted = false
			revoked.Enabled = false
			revoked.UpdatedUnixMs = time.Now().UnixMilli()
			_ = g.Upsert(ctx, &revoked)
			return TrustEvaluation{
				Trusted:      false,
				Enabled:      false,
				HashMismatch: true,
				Reason:       "workspace plugin hash changed; trust automatically revoked",
			}
		}
		granted := filterDeclaredPermissions(manifest.Permissions, grant.GrantedPermissions)
		return TrustEvaluation{
			Trusted:            true,
			Enabled:            grant.Enabled,
			GrantedPermissions: granted,
		}
	}

	// Global or built-in plugin.
	if hasGrant {
		if !grant.Trusted {
			return TrustEvaluation{
				Trusted: false,
				Enabled: false,
				Reason:  "plugin trust revoked by user",
			}
		}
		granted := filterDeclaredPermissions(manifest.Permissions, grant.GrantedPermissions)
		if len(grant.GrantedPermissions) == 0 && len(manifest.Permissions) > 0 && grant.ManifestHash == "" {
			granted = append([]string(nil), manifest.Permissions...)
		}
		return TrustEvaluation{
			Trusted:            true,
			Enabled:            grant.Enabled,
			GrantedPermissions: granted,
		}
	}

	return TrustEvaluation{
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: append([]string(nil), manifest.Permissions...),
	}
}

func filterDeclaredPermissions(declared, granted []string) []string {
	if len(declared) == 0 || len(granted) == 0 {
		return nil
	}
	out := make([]string, 0, len(granted))
	for _, perm := range granted {
		if slices.Contains(declared, perm) && !slices.Contains(out, perm) {
			out = append(out, perm)
		}
	}
	return out
}
