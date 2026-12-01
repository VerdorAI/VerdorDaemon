package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

var _ contracts.ConfigManager = (*Manager)(nil)

// Manager owns ~/.zephyr/daemon/ configuration files, host identity, TLS certs
// and global instruction resolution.
type Manager struct {
	paths              contracts.Paths
	hostname           string
	machineFingerprint string
	extraTLSSANs       []string
	now                func() time.Time

	configMu sync.Mutex // In-process guard paired with cross-process .config.lock flock
}

// NewManager resolves paths, initializes the private ~/.zephyr/daemon/ layout
// (0700 dirs, never creating AGENTS.md or desktop/), and returns a Manager.
func NewManager(opts ...Option) (*Manager, error) {
	cfg := applyOptions(opts)
	paths, hostname, fp, err := resolvePathsWithMeta(cfg)
	if err != nil {
		return nil, err
	}
	if err := EnsureLayout(paths); err != nil {
		return nil, err
	}
	return &Manager{
		paths:              paths,
		hostname:           hostname,
		machineFingerprint: fp,
		extraTLSSANs:       append([]string(nil), cfg.extraTLSSANs...),
		now:                cfg.now,
	}, nil
}

// Paths returns the resolved immutable Paths layout.
func (m *Manager) Paths() contracts.Paths {
	return m.paths
}

// Identity loads or creates daemon/hosts/<hosthash>/identity.json.
func (m *Manager) Identity(_ context.Context) (*contracts.HostIdentity, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	return LoadOrCreateIdentity(m.paths, m.hostname, m.machineFingerprint, m.now())
}

// DirectTLSConfig loads or generates the self-signed P-256 TLS 1.3 bundle.
func (m *Manager) DirectTLSConfig(_ context.Context) (*contracts.DirectTLSBundle, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	return EnsureDirectTLS(m.paths, m.hostname, m.extraTLSSANs, m.now())
}

// ResolveInstruction resolves the user-level global instruction snapshot.
func (m *Manager) ResolveInstruction(_ context.Context) (*contracts.InstructionSnapshot, error) {
	return ResolveGlobalInstruction(m.paths)
}

// Settings reads and validates ~/.zephyr/daemon/settings.json.
func (m *Manager) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	return m.readSettingsUnlocked()
}

// Models reads and validates ~/.zephyr/daemon/models.json, preserving unknown provider fields in Extra.
func (m *Manager) Models(_ context.Context) (*contracts.ModelsConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, _, err := m.readModelsUnlocked()
	return cfg, err
}

// Auth reads and validates ~/.zephyr/daemon/auth.json (enforcing 0600 permissions and snake_case).
func (m *Manager) Auth(_ context.Context) (*contracts.AuthConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, _, err := m.readAuthUnlocked()
	return cfg, err
}

// ResolveModelAuth resolves credentials for providerID following design/0002 precedence:
//  1. auth.json models_provider[providerID]
//  2. models.json providers[providerID].api_key
//
// It never falls back to relay or direct credentials, rejects !command expressions,
// expands ${ENV_VAR} strictly (failing on missing/empty vars), and rejects expired OAuth tokens.
func (m *Manager) ResolveModelAuth(_ context.Context, providerID string) (*contracts.ModelProviderAuthConfig, error) {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	authCfg, _, err := m.readAuthUnlocked()
	if err != nil {
		return nil, err
	}

	if rec, ok := authCfg.ModelsProvider[providerID]; ok {
		resolved, rerr := m.resolveProviderAuthRecord(providerID, rec)
		if rerr != nil {
			return nil, rerr
		}
		return resolved, nil
	}

	modelsCfg, _, err := m.readModelsUnlocked()
	if err != nil {
		return nil, err
	}
	if prov, ok := modelsCfg.Providers[providerID]; ok && strings.TrimSpace(prov.APIKey) != "" {
		resolvedKey, rerr := resolveCredentialValue(prov.APIKey)
		if rerr != nil {
			return nil, fmt.Errorf("%w: provider %q models.json api_key: %v", contracts.ErrConfigInvalid, providerID, rerr)
		}
		return &contracts.ModelProviderAuthConfig{
			Type: "api_key",
			Key:  resolvedKey,
		}, nil
	}

	return nil, fmt.Errorf("%w: no model credentials configured for provider %q", contracts.ErrPreconditionFailed, providerID)
}

// ConfigSummary returns a strictly redacted configuration summary containing zero
// plaintext secrets, tokens, or global instruction body text.
func (m *Manager) ConfigSummary(_ context.Context) (*corev1.GetConfigSummaryResponse, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	return m.buildConfigSummaryUnlocked()
}

func (m *Manager) buildConfigSummaryUnlocked() (*corev1.GetConfigSummaryResponse, error) {
	settingsCfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}
	modelsCfg, _, err := m.readModelsUnlocked()
	if err != nil {
		return nil, err
	}
	authCfg, _, err := m.readAuthUnlocked()
	if err != nil {
		return nil, err
	}

	socketPath := m.paths.DefaultSocketPath
	if strings.TrimSpace(settingsCfg.SocketPath) != "" {
		socketPath = filepath.Clean(settingsCfg.SocketPath)
	}

	resp := &corev1.GetConfigSummaryResponse{
		DefaultProvider:      settingsCfg.DefaultProvider,
		DefaultModel:         settingsCfg.DefaultModel,
		DefaultThinkingLevel: settingsCfg.DefaultThinkingLevel,
		SocketPath:           socketPath,
	}

	if settingsCfg.Direct != nil {
		resp.DirectEnabled = settingsCfg.Direct.Enabled
		resp.DirectListenAddr = settingsCfg.Direct.ListenAddr
	}
	if certFP, fpErr := ReadDirectCertSHA256(m.paths); fpErr == nil {
		resp.DirectCertSha256 = certFP
	}
	if authCfg.Direct != nil && strings.TrimSpace(authCfg.Direct.BearerToken) != "" {
		resp.DirectAuthConfigured = true
	}

	if settingsCfg.Hub != nil {
		resp.HubEndpoint = settingsCfg.Hub.Endpoint
	}
	if authCfg.Relay != nil && strings.TrimSpace(authCfg.Relay.NodeCredential) != "" {
		resp.HubAuthConfigured = true
	}

	// Build sorted provider summaries (redacted).
	providerIDs := make([]string, 0, len(modelsCfg.Providers))
	for pid := range modelsCfg.Providers {
		providerIDs = append(providerIDs, pid)
	}
	sort.Strings(providerIDs)

	for _, pid := range providerIDs {
		prov := modelsCfg.Providers[pid]
		resp.Providers = append(resp.Providers, buildProviderSummary(pid, prov, authCfg))
	}

	// Build sorted harness summaries.
	harnessKinds := make([]corev1.HarnessKind, 0, len(settingsCfg.Harnesses))
	harnessByKind := make(map[corev1.HarnessKind]contracts.HarnessConfigEntry, len(settingsCfg.Harnesses))
	for rawName, entry := range settingsCfg.Harnesses {
		kind, ok := ParseHarnessKind(rawName)
		if !ok {
			continue
		}
		harnessKinds = append(harnessKinds, kind)
		harnessByKind[kind] = entry
	}
	sort.Slice(harnessKinds, func(i, j int) bool { return harnessKinds[i] < harnessKinds[j] })
	for _, k := range harnessKinds {
		entry := harnessByKind[k]
		resp.Harnesses = append(resp.Harnesses, harnessEntryToProto(k, entry))
	}

	if snap, snapErr := ResolveGlobalInstruction(m.paths); snapErr == nil && snap != nil {
		resp.GlobalInstruction = snap.Meta()
	}

	return resp, nil
}

// UpdateSettings applies selective non-nil field updates to settings.json atomically.
func (m *Manager) UpdateSettings(_ context.Context, patch contracts.SettingsPatch) (*contracts.SettingsConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}

	if patch.DefaultProvider != nil {
		cfg.DefaultProvider = strings.TrimSpace(*patch.DefaultProvider)
	}
	if patch.DefaultModel != nil {
		cfg.DefaultModel = strings.TrimSpace(*patch.DefaultModel)
	}
	if patch.DefaultThinkingLevel != nil {
		cfg.DefaultThinkingLevel = strings.TrimSpace(*patch.DefaultThinkingLevel)
	}
	if patch.SocketPath != nil {
		sp := strings.TrimSpace(*patch.SocketPath)
		if sp != "" {
			if err := ValidateSocketPath(sp); err != nil {
				return nil, err
			}
			sp = filepath.Clean(sp)
		}
		cfg.SocketPath = sp
	}
	if patch.DirectListenAddr != nil || patch.DirectEnabled != nil {
		if cfg.Direct == nil {
			cfg.Direct = &contracts.DirectConfig{}
		}
		if patch.DirectListenAddr != nil {
			cfg.Direct.ListenAddr = strings.TrimSpace(*patch.DirectListenAddr)
		}
		if patch.DirectEnabled != nil {
			cfg.Direct.Enabled = *patch.DirectEnabled
		}
	}
	if patch.HubEndpoint != nil {
		if cfg.Hub == nil {
			cfg.Hub = &contracts.HubConfig{}
		}
		cfg.Hub.Endpoint = strings.TrimSpace(*patch.HubEndpoint)
	}

	if err := validateSettingsStruct(cfg); err != nil {
		return nil, err
	}
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// UpsertModelProvider creates or updates a single model provider in models.json,
// preserving other providers and unknown Extra fields.
func (m *Manager) UpsertModelProvider(_ context.Context, providerID string, cfg contracts.ModelProviderConfig) (*contracts.ModelProviderConfig, error) {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := validateModelProviderStruct(providerID, cfg); err != nil {
		return nil, err
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	modelsCfg, rawTop, err := m.readModelsUnlocked()
	if err != nil {
		return nil, err
	}
	if modelsCfg.Providers == nil {
		modelsCfg.Providers = make(map[string]contracts.ModelProviderConfig)
	}

	// Preserve existing Extra fields if caller didn't supply replacements.
	if existing, ok := modelsCfg.Providers[providerID]; ok && len(existing.Extra) > 0 {
		merged := make(map[string]any, len(existing.Extra)+len(cfg.Extra))
		for k, v := range existing.Extra {
			merged[k] = v
		}
		for k, v := range cfg.Extra {
			merged[k] = v
		}
		cfg.Extra = merged
	}
	modelsCfg.Providers[providerID] = cfg

	if err := m.writeModelsUnlocked(modelsCfg, rawTop); err != nil {
		return nil, err
	}
	out := modelsCfg.Providers[providerID]
	return &out, nil
}

// SetProviderAuth updates only auth.models_provider[providerID] inside auth.json,
// preserving relay, direct, other providers, and any unknown top-level partitions.
func (m *Manager) SetProviderAuth(_ context.Context, providerID string, auth contracts.ModelProviderAuthConfig) error {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := validateProviderAuthRecord(providerID, auth); err != nil {
		return err
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return err
	}
	defer unlock()

	authCfg, rawTop, err := m.readAuthUnlocked()
	if err != nil {
		return err
	}
	if authCfg.ModelsProvider == nil {
		authCfg.ModelsProvider = make(map[string]contracts.ModelProviderAuthConfig)
	}
	authCfg.ModelsProvider[providerID] = auth
	return m.writeAuthUnlocked(authCfg, rawTop)
}

// DeleteProviderAuth removes only auth.models_provider[providerID] from auth.json,
// leaving relay, direct, and all other providers intact.
func (m *Manager) DeleteProviderAuth(_ context.Context, providerID string) (bool, error) {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return false, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return false, err
	}
	defer unlock()

	authCfg, rawTop, err := m.readAuthUnlocked()
	if err != nil {
		return false, err
	}
	if _, exists := authCfg.ModelsProvider[providerID]; !exists {
		return false, nil
	}
	delete(authCfg.ModelsProvider, providerID)
	if err := m.writeAuthUnlocked(authCfg, rawTop); err != nil {
		return false, err
	}
	return true, nil
}

// UpdateHarnessConfig updates one harness entry in settings.json atomically.
func (m *Manager) UpdateHarnessConfig(_ context.Context, kind corev1.HarnessKind, patch contracts.HarnessConfigPatch) (*contracts.HarnessConfigEntry, error) {
	key, ok := HarnessKindKey(kind)
	if !ok {
		return nil, fmt.Errorf("%w: unsupported harness kind %v", contracts.ErrInvalidArgument, kind)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}
	if cfg.Harnesses == nil {
		cfg.Harnesses = make(map[string]contracts.HarnessConfigEntry)
	}

	entry := cfg.Harnesses[key]
	if patch.Enabled != nil {
		entry.Enabled = *patch.Enabled
	}
	if patch.BinaryPath != nil {
		entry.BinaryPath = strings.TrimSpace(*patch.BinaryPath)
	}
	if patch.DefaultPermissionMode != nil {
		entry.DefaultPermissionMode = strings.TrimSpace(*patch.DefaultPermissionMode)
	}
	if patch.InjectZephyrAPI != nil {
		entry.InjectZephyrAPI = *patch.InjectZephyrAPI
	}
	if patch.Options != nil {
		copied := make(map[string]string, len(patch.Options))
		for k, v := range patch.Options {
			copied[k] = v
		}
		entry.Options = copied
	}

	cfg.Harnesses[key] = entry
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return nil, err
	}
	return &entry, nil
}

// ListMcpServers returns all configured MCP server entries from settings.json.
func (m *Manager) ListMcpServers(_ context.Context) ([]contracts.McpServerConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}
	out := make([]contracts.McpServerConfig, len(cfg.McpServers))
	copy(out, cfg.McpServers)
	return out, nil
}

// Diagnostics runs health and configuration checks without exposing any secret
// values or instruction body content.
func (m *Manager) Diagnostics(ctx context.Context, store contracts.Store) (*corev1.GetDiagnosticsResponse, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	resp := &corev1.GetDiagnosticsResponse{
		DaemonDir:    m.paths.DaemonDir,
		SocketPath:   m.paths.DefaultSocketPath,
		DatabasePath: m.paths.DatabaseFile,
	}

	// 1. Settings check.
	settingsCfg, settingsErr := m.readSettingsUnlocked()
	if settingsErr != nil {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "settings",
			Status:  "error",
			Message: settingsErr.Error(),
		})
	} else {
		if strings.TrimSpace(settingsCfg.SocketPath) != "" {
			resp.SocketPath = filepath.Clean(settingsCfg.SocketPath)
		}
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "settings",
			Status:  "ok",
			Message: "settings.json valid",
		})
	}

	// 2. Socket path budget check.
	if sockErr := ValidateSocketPath(resp.SocketPath); sockErr != nil {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "socket_path",
			Status:  "error",
			Message: sockErr.Error(),
		})
	} else {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "socket_path",
			Status:  "ok",
			Message: fmt.Sprintf("socket path within %d-byte limit (%d bytes)", MaxSocketPathBytes, len(resp.SocketPath)),
		})
	}

	// 3. Models check.
	modelsCfg, _, modelsErr := m.readModelsUnlocked()
	if modelsErr != nil {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "models",
			Status:  "error",
			Message: modelsErr.Error(),
		})
	} else {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "models",
			Status:  "ok",
			Message: fmt.Sprintf("%d model provider(s) configured", len(modelsCfg.Providers)),
		})
	}

	// 4. Auth check (strictly redacted).
	authCfg, _, authErr := m.readAuthUnlocked()
	if authErr != nil {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "auth",
			Status:  "error",
			Message: authErr.Error(),
		})
	} else {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "auth",
			Status:  "ok",
			Message: fmt.Sprintf("auth.json valid (%d model provider auth entries)", len(authCfg.ModelsProvider)),
		})
	}

	// 5. Default model selection consistency check.
	if settingsErr == nil && modelsErr == nil && (settingsCfg.DefaultProvider != "" || settingsCfg.DefaultModel != "") {
		if err := validateDefaultModelReference(settingsCfg, modelsCfg); err != nil {
			resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
				Name:    "default_model",
				Status:  "warn",
				Message: err.Error(),
			})
		} else {
			resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
				Name:    "default_model",
				Status:  "ok",
				Message: fmt.Sprintf("default model %s/%s resolved", settingsCfg.DefaultProvider, settingsCfg.DefaultModel),
			})
		}
	}

	// 6. Global instruction check (never include body content).
	snap, instErr := ResolveGlobalInstruction(m.paths)
	if instErr != nil {
		resp.InstructionSource = corev1.InstructionSource_INSTRUCTION_SOURCE_UNSPECIFIED
		resp.InstructionError = instErr.Error()
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "global_instruction",
			Status:  "error",
			Message: instErr.Error(),
		})
	} else {
		resp.InstructionSource = snap.Source
		resp.InstructionPath = snap.Path
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "global_instruction",
			Status:  "ok",
			Message: fmt.Sprintf("source=%s byte_size=%d", snap.Source.String(), snap.ByteSize),
		})
	}

	// 7. SQLite store integrity check.
	if store != nil {
		if dbErr := store.IntegrityCheck(ctx); dbErr != nil {
			resp.DatabaseOk = false
			resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
				Name:    "database",
				Status:  "error",
				Message: dbErr.Error(),
			})
		} else {
			resp.DatabaseOk = true
			resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
				Name:    "database",
				Status:  "ok",
				Message: "sqlite integrity_check ok",
			})
		}
	} else {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "database",
			Status:  "warn",
			Message: "store not attached",
		})
	}

	return resp, nil
}

// lockConfig acquires both an in-process mutex and a cross-process flock on daemon/.config.lock.
func (m *Manager) lockConfig() (func(), error) {
	m.configMu.Lock()
	lockPath := filepath.Join(m.paths.DaemonDir, ".config.lock")
	if err := ensurePrivateDir(m.paths.DaemonDir); err != nil {
		m.configMu.Unlock()
		return nil, err
	}
	if err := ValidateManagedFileNoSymlink(lockPath); err != nil {
		m.configMu.Unlock()
		return nil, err
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, sensitiveFilePerm)
	if err != nil {
		m.configMu.Unlock()
		return nil, fmt.Errorf("open config lock %s: %w", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		m.configMu.Unlock()
		return nil, fmt.Errorf("acquire config flock %s: %w", lockPath, err)
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
		m.configMu.Unlock()
	}, nil
}

// --- Settings I/O ---

func (m *Manager) readSettingsUnlocked() (*contracts.SettingsConfig, error) {
	if err := ValidateManagedFileNoSymlink(m.paths.SettingsFile); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(m.paths.SettingsFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &contracts.SettingsConfig{}, nil
		}
		return nil, fmt.Errorf("read settings.json: %w", err)
	}

	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("%w: parse settings.json: %v", contracts.ErrConfigInvalid, err)
	}
	if err := validateSettingsRawJSON(raw); err != nil {
		return nil, err
	}

	var cfg contracts.SettingsConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("%w: decode settings.json: %v", contracts.ErrConfigInvalid, err)
	}
	if err := validateSettingsStruct(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (m *Manager) writeSettingsUnlocked(cfg *contracts.SettingsConfig) error {
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal settings.json: %w", err)
	}
	raw = append(raw, '\n')
	return WriteFileAtomically(m.paths.SettingsFile, raw, sensitiveFilePerm)
}

func validateSettingsStruct(cfg *contracts.SettingsConfig) error {
	if cfg == nil {
		return nil
	}
	if cfg.DefaultModel != "" && cfg.DefaultProvider == "" {
		return fmt.Errorf("%w: default_model requires default_provider", contracts.ErrConfigInvalid)
	}
	if strings.TrimSpace(cfg.SocketPath) != "" {
		if err := ValidateSocketPath(cfg.SocketPath); err != nil {
			return err
		}
	}
	return nil
}

// --- Models I/O ---

var knownProviderKeys = map[string]struct{}{
	"base_url":        {},
	"api":             {},
	"api_key":         {},
	"auth_header":     {},
	"headers":         {},
	"models":          {},
	"model_overrides": {},
}

func (m *Manager) readModelsUnlocked() (*contracts.ModelsConfig, map[string]json.RawMessage, error) {
	if err := ValidateManagedFileNoSymlink(m.paths.ModelsFile); err != nil {
		return nil, nil, err
	}
	data, err := os.ReadFile(m.paths.ModelsFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &contracts.ModelsConfig{
				Providers: make(map[string]contracts.ModelProviderConfig),
			}, make(map[string]json.RawMessage), nil
		}
		return nil, nil, fmt.Errorf("read models.json: %w", err)
	}

	var rawAny map[string]any
	if err := json.Unmarshal(data, &rawAny); err != nil {
		return nil, nil, fmt.Errorf("%w: parse models.json: %v", contracts.ErrConfigInvalid, err)
	}
	if err := validateModelsRawJSON(rawAny); err != nil {
		return nil, nil, err
	}

	var rawTop map[string]json.RawMessage
	if err := json.Unmarshal(data, &rawTop); err != nil {
		return nil, nil, fmt.Errorf("%w: parse models.json envelope: %v", contracts.ErrConfigInvalid, err)
	}

	out := &contracts.ModelsConfig{
		Providers: make(map[string]contracts.ModelProviderConfig),
	}

	if provRaw, ok := rawTop["providers"]; ok && len(provRaw) > 0 && string(provRaw) != "null" {
		var rawProviders map[string]json.RawMessage
		if err := json.Unmarshal(provRaw, &rawProviders); err != nil {
			return nil, nil, fmt.Errorf("%w: providers must be an object: %v", contracts.ErrConfigInvalid, err)
		}
		for pid, pBytes := range rawProviders {
			var pCfg contracts.ModelProviderConfig
			if err := json.Unmarshal(pBytes, &pCfg); err != nil {
				return nil, nil, fmt.Errorf("%w: decode provider %q: %v", contracts.ErrConfigInvalid, pid, err)
			}
			// Preserve any unknown provider-level fields in Extra.
			var pMap map[string]any
			if err := json.Unmarshal(pBytes, &pMap); err == nil {
				for k, v := range pMap {
					if _, known := knownProviderKeys[k]; !known {
						if pCfg.Extra == nil {
							pCfg.Extra = make(map[string]any)
						}
						pCfg.Extra[k] = v
					}
				}
			}
			if err := validateModelProviderStruct(pid, pCfg); err != nil {
				return nil, nil, err
			}
			out.Providers[pid] = pCfg
		}
	}

	return out, rawTop, nil
}

func (m *Manager) writeModelsUnlocked(cfg *contracts.ModelsConfig, rawTop map[string]json.RawMessage) error {
	envelope := make(map[string]any, len(rawTop)+1)
	for k, v := range rawTop {
		if k == "providers" {
			continue
		}
		var decoded any
		if err := json.Unmarshal(v, &decoded); err == nil {
			envelope[k] = decoded
		}
	}

	providersMap := make(map[string]any, len(cfg.Providers))
	for pid, prov := range cfg.Providers {
		serialized, err := marshalModelProviderWithExtra(prov)
		if err != nil {
			return fmt.Errorf("marshal provider %q: %w", pid, err)
		}
		providersMap[pid] = serialized
	}
	envelope["providers"] = providersMap

	raw, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal models.json: %w", err)
	}
	raw = append(raw, '\n')
	return WriteFileAtomically(m.paths.ModelsFile, raw, sensitiveFilePerm)
}

func marshalModelProviderWithExtra(prov contracts.ModelProviderConfig) (map[string]any, error) {
	knownBytes, err := json.Marshal(prov)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any)
	// Write Extra first so explicit known fields take precedence.
	for k, v := range prov.Extra {
		out[k] = v
	}
	var knownMap map[string]any
	if err := json.Unmarshal(knownBytes, &knownMap); err != nil {
		return nil, err
	}
	for k, v := range knownMap {
		out[k] = v
	}
	return out, nil
}

func validateModelProviderStruct(providerID string, cfg contracts.ModelProviderConfig) error {
	if strings.TrimSpace(providerID) == "" {
		return fmt.Errorf("%w: provider_id cannot be empty", contracts.ErrConfigInvalid)
	}
	if strings.HasPrefix(strings.TrimSpace(cfg.APIKey), "!") {
		return fmt.Errorf("%w: provider %q api_key must not use !command execution", contracts.ErrConfigInvalid, providerID)
	}
	if len(cfg.Extra) > 0 {
		if err := validateNoForbiddenCamelCase(cfg.Extra, "providers."+providerID, map[string]bool{"headers": true, "model_overrides": true}); err != nil {
			return err
		}
	}
	seenModels := make(map[string]struct{}, len(cfg.Models))
	for _, mdl := range cfg.Models {
		id := strings.TrimSpace(mdl.ID)
		if id == "" {
			return fmt.Errorf("%w: provider %q contains model with empty id", contracts.ErrConfigInvalid, providerID)
		}
		if _, dup := seenModels[id]; dup {
			return fmt.Errorf("%w: provider %q has duplicate model id %q", contracts.ErrConfigInvalid, providerID, id)
		}
		seenModels[id] = struct{}{}
	}
	return nil
}

// --- Auth I/O ---

func (m *Manager) readAuthUnlocked() (*contracts.AuthConfig, map[string]json.RawMessage, error) {
	if err := ValidateSensitiveFile(m.paths.AuthFile); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &contracts.AuthConfig{
				ModelsProvider: make(map[string]contracts.ModelProviderAuthConfig),
			}, make(map[string]json.RawMessage), nil
		}
		return nil, nil, err
	}

	data, err := os.ReadFile(m.paths.AuthFile)
	if err != nil {
		return nil, nil, fmt.Errorf("read auth.json: %w", err)
	}

	var rawAny map[string]any
	if err := json.Unmarshal(data, &rawAny); err != nil {
		return nil, nil, fmt.Errorf("%w: parse auth.json: %v", contracts.ErrConfigInvalid, err)
	}
	if err := validateAuthRawJSON(rawAny); err != nil {
		return nil, nil, err
	}

	var rawTop map[string]json.RawMessage
	if err := json.Unmarshal(data, &rawTop); err != nil {
		return nil, nil, fmt.Errorf("%w: parse auth.json envelope: %v", contracts.ErrConfigInvalid, err)
	}

	var cfg contracts.AuthConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, nil, fmt.Errorf("%w: decode auth.json: %v", contracts.ErrConfigInvalid, err)
	}
	if cfg.ModelsProvider == nil {
		cfg.ModelsProvider = make(map[string]contracts.ModelProviderAuthConfig)
	}
	for pid, rec := range cfg.ModelsProvider {
		if err := validateProviderAuthRecord(pid, rec); err != nil {
			return nil, nil, err
		}
	}
	return &cfg, rawTop, nil
}

func (m *Manager) writeAuthUnlocked(cfg *contracts.AuthConfig, rawTop map[string]json.RawMessage) error {
	envelope := make(map[string]any, len(rawTop)+3)
	for k, v := range rawTop {
		if k == "relay" || k == "direct" || k == "models_provider" {
			continue
		}
		var decoded any
		if err := json.Unmarshal(v, &decoded); err == nil {
			envelope[k] = decoded
		}
	}
	if cfg.Relay != nil {
		envelope["relay"] = cfg.Relay
	}
	if cfg.Direct != nil {
		envelope["direct"] = cfg.Direct
	}
	if len(cfg.ModelsProvider) > 0 {
		envelope["models_provider"] = cfg.ModelsProvider
	}

	raw, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal auth.json: %w", err)
	}
	raw = append(raw, '\n')
	return WriteFileAtomically(m.paths.AuthFile, raw, sensitiveFilePerm)
}

func validateProviderAuthRecord(providerID string, rec contracts.ModelProviderAuthConfig) error {
	switch rec.Type {
	case "api_key":
		if strings.TrimSpace(rec.Key) == "" {
			return fmt.Errorf("%w: provider %q api_key auth requires non-empty key", contracts.ErrConfigInvalid, providerID)
		}
		if strings.HasPrefix(strings.TrimSpace(rec.Key), "!") {
			return fmt.Errorf("%w: provider %q shell command credentials (!command) are forbidden", contracts.ErrConfigInvalid, providerID)
		}
	case "oauth":
		if strings.TrimSpace(rec.Access) == "" {
			return fmt.Errorf("%w: provider %q oauth auth requires non-empty access token", contracts.ErrConfigInvalid, providerID)
		}
		if strings.HasPrefix(strings.TrimSpace(rec.Access), "!") || strings.HasPrefix(strings.TrimSpace(rec.Refresh), "!") {
			return fmt.Errorf("%w: provider %q shell command credentials (!command) are forbidden", contracts.ErrConfigInvalid, providerID)
		}
		if rec.Expires < 0 {
			return fmt.Errorf("%w: provider %q oauth expires must be non-negative unix ms", contracts.ErrConfigInvalid, providerID)
		}
	default:
		return fmt.Errorf("%w: provider %q unsupported auth type %q (expected api_key or oauth)", contracts.ErrConfigInvalid, providerID, rec.Type)
	}
	return nil
}

var envVarExprRegex = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func resolveCredentialValue(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("credential value is empty")
	}
	if strings.HasPrefix(trimmed, "!") {
		return "", fmt.Errorf("shell command credentials (!command) are forbidden")
	}

	var resolveErr error
	expanded := envVarExprRegex.ReplaceAllStringFunc(raw, func(match string) string {
		if resolveErr != nil {
			return match
		}
		sub := envVarExprRegex.FindStringSubmatch(match)
		if len(sub) != 2 {
			return match
		}
		envName := sub[1]
		val, ok := os.LookupEnv(envName)
		if !ok || strings.TrimSpace(val) == "" {
			resolveErr = fmt.Errorf("referenced environment variable %q is not set or empty", envName)
			return match
		}
		return val
	})
	if resolveErr != nil {
		return "", resolveErr
	}
	if strings.HasPrefix(strings.TrimSpace(expanded), "!") {
		return "", fmt.Errorf("resolved credential must not start with !command")
	}
	return expanded, nil
}

func (m *Manager) resolveProviderAuthRecord(providerID string, rec contracts.ModelProviderAuthConfig) (*contracts.ModelProviderAuthConfig, error) {
	if err := validateProviderAuthRecord(providerID, rec); err != nil {
		return nil, err
	}
	out := rec
	switch rec.Type {
	case "api_key":
		k, err := resolveCredentialValue(rec.Key)
		if err != nil {
			return nil, fmt.Errorf("%w: provider %q api_key: %v", contracts.ErrConfigInvalid, providerID, err)
		}
		out.Key = k
	case "oauth":
		if rec.Expires > 0 && m.now().UnixMilli() >= rec.Expires {
			return nil, fmt.Errorf("%w: provider %q oauth token expired at %d", contracts.ErrPreconditionFailed, providerID, rec.Expires)
		}
		a, err := resolveCredentialValue(rec.Access)
		if err != nil {
			return nil, fmt.Errorf("%w: provider %q oauth access: %v", contracts.ErrConfigInvalid, providerID, err)
		}
		out.Access = a
		if strings.TrimSpace(rec.Refresh) != "" {
			r, err := resolveCredentialValue(rec.Refresh)
			if err != nil {
				return nil, fmt.Errorf("%w: provider %q oauth refresh: %v", contracts.ErrConfigInvalid, providerID, err)
			}
			out.Refresh = r
		}
	}
	return &out, nil
}

// --- Strict snake_case / camelCase Rejection Validators ---

var forbiddenCamelCaseKeys = map[string]struct{}{
	"baseUrl":                       {},
	"apiKey":                        {},
	"authHeader":                    {},
	"contextWindow":                 {},
	"maxTokens":                     {},
	"thinkingLevelMap":              {},
	"modelOverrides":                {},
	"inputLimits":                   {},
	"promptCache":                   {},
	"samplingParams":                {},
	"samplingParamsByThinkingLevel": {},
	"cacheRead":                     {},
	"cacheWrite":                    {},
	"defaultProvider":               {},
	"defaultModel":                  {},
	"defaultThinkingLevel":          {},
	"credentialRef":                 {},
	"listenAddr":                    {},
	"socketPath":                    {},
	"mcpServers":                    {},
	"binaryPath":                    {},
	"defaultPermissionMode":         {},
	"injectZephyrApi":               {},
	"injectZephyrAPI":               {},
	"modelsProvider":                {},
	"nodeCredential":                {},
	"bearerToken":                   {},
	"maxWidth":                      {},
	"maxHeight":                     {},
	"authType":                      {},
	"accessToken":                   {},
	"refreshToken":                  {},
}

func isForbiddenCamelKey(key string) bool {
	if _, bad := forbiddenCamelCaseKeys[key]; bad {
		return true
	}
	// Reject any other camelCase key in Zephyr-owned config objects (lowercase start with uppercase later).
	hasLower := false
	hasUpper := false
	for i, r := range key {
		if i == 0 && r >= 'A' && r <= 'Z' {
			return true
		}
		if r >= 'a' && r <= 'z' {
			hasLower = true
		}
		if r >= 'A' && r <= 'Z' {
			hasUpper = true
		}
	}
	return hasLower && hasUpper
}

func validateSettingsRawJSON(raw map[string]any) error {
	for k, v := range raw {
		if isForbiddenCamelKey(k) {
			return fmt.Errorf("%w: settings.json key %q must be snake_case", contracts.ErrConfigInvalid, k)
		}
		switch k {
		case "direct", "hub":
			if obj, ok := v.(map[string]any); ok {
				if err := validateNoForbiddenCamelCase(obj, k, nil); err != nil {
					return err
				}
			}
		case "harnesses":
			if hmap, ok := v.(map[string]any); ok {
				for hname, hval := range hmap {
					if hobj, ok := hval.(map[string]any); ok {
						if err := validateNoForbiddenCamelCase(hobj, "harnesses."+hname, map[string]bool{"options": true}); err != nil {
							return err
						}
					}
				}
			}
		case "mcp_servers":
			if arr, ok := v.([]any); ok {
				for idx, elem := range arr {
					if obj, ok := elem.(map[string]any); ok {
						if err := validateNoForbiddenCamelCase(obj, fmt.Sprintf("mcp_servers[%d]", idx), map[string]bool{"env": true}); err != nil {
							return err
						}
					}
				}
			}
		}
	}
	return nil
}

func validateModelsRawJSON(raw map[string]any) error {
	for k, v := range raw {
		if isForbiddenCamelKey(k) {
			return fmt.Errorf("%w: models.json key %q must be snake_case", contracts.ErrConfigInvalid, k)
		}
		if k == "providers" {
			pmap, ok := v.(map[string]any)
			if !ok {
				if v == nil {
					continue
				}
				return fmt.Errorf("%w: models.json providers must be a JSON object", contracts.ErrConfigInvalid)
			}
			for pid, pval := range pmap {
				pobj, ok := pval.(map[string]any)
				if !ok {
					return fmt.Errorf("%w: models.json provider %q must be a JSON object", contracts.ErrConfigInvalid, pid)
				}
				// Skip passthrough maps (headers) and arbitrary model_id keys under model_overrides.
				for pk, pv := range pobj {
					if isForbiddenCamelKey(pk) {
						return fmt.Errorf("%w: models.json provider %q key %q must be snake_case", contracts.ErrConfigInvalid, pid, pk)
					}
					switch pk {
					case "headers":
						// External HTTP headers are preserved verbatim.
					case "model_overrides":
						if moMap, ok := pv.(map[string]any); ok {
							for mid, mval := range moMap {
								if mobj, ok := mval.(map[string]any); ok {
									if err := validateNoForbiddenCamelCase(mobj, "providers."+pid+".model_overrides."+mid, map[string]bool{"headers": true}); err != nil {
										return err
									}
								}
							}
						}
					case "models":
						if arr, ok := pv.([]any); ok {
							for idx, elem := range arr {
								if mobj, ok := elem.(map[string]any); ok {
									if err := validateNoForbiddenCamelCase(mobj, fmt.Sprintf("providers.%s.models[%d]", pid, idx), map[string]bool{"headers": true}); err != nil {
										return err
									}
								}
							}
						}
					default:
						if sub, ok := pv.(map[string]any); ok {
							if err := validateNoForbiddenCamelCase(sub, "providers."+pid+"."+pk, map[string]bool{"headers": true}); err != nil {
								return err
							}
						}
					}
				}
			}
		}
	}
	return nil
}

func validateAuthRawJSON(raw map[string]any) error {
	for k, v := range raw {
		if isForbiddenCamelKey(k) {
			return fmt.Errorf("%w: auth.json key %q must be snake_case", contracts.ErrConfigInvalid, k)
		}
		switch k {
		case "relay", "direct":
			if obj, ok := v.(map[string]any); ok {
				if err := validateNoForbiddenCamelCase(obj, k, nil); err != nil {
					return err
				}
			}
		case "models_provider":
			if pmap, ok := v.(map[string]any); ok {
				for pid, pval := range pmap {
					if pobj, ok := pval.(map[string]any); ok {
						if err := validateNoForbiddenCamelCase(pobj, "models_provider."+pid, map[string]bool{"extra": true}); err != nil {
							return err
						}
					}
				}
			}
		}
	}
	return nil
}

func validateNoForbiddenCamelCase(obj map[string]any, prefix string, skipSubtree map[string]bool) error {
	for k, v := range obj {
		if isForbiddenCamelKey(k) {
			return fmt.Errorf("%w: key %q under %s must be snake_case", contracts.ErrConfigInvalid, k, prefix)
		}
		if skipSubtree != nil && skipSubtree[k] {
			continue
		}
		switch typed := v.(type) {
		case map[string]any:
			if err := validateNoForbiddenCamelCase(typed, prefix+"."+k, skipSubtree); err != nil {
				return err
			}
		case []any:
			for idx, elem := range typed {
				if sub, ok := elem.(map[string]any); ok {
					if err := validateNoForbiddenCamelCase(sub, fmt.Sprintf("%s.%s[%d]", prefix, k, idx), skipSubtree); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func validateDefaultModelReference(settingsCfg *contracts.SettingsConfig, modelsCfg *contracts.ModelsConfig) error {
	if settingsCfg.DefaultModel != "" && settingsCfg.DefaultProvider == "" {
		return fmt.Errorf("default_model %q set without default_provider", settingsCfg.DefaultModel)
	}
	if settingsCfg.DefaultProvider == "" {
		return nil
	}
	prov, ok := modelsCfg.Providers[settingsCfg.DefaultProvider]
	if !ok {
		return fmt.Errorf("default_provider %q not found in models.json", settingsCfg.DefaultProvider)
	}
	if settingsCfg.DefaultModel == "" {
		return nil
	}
	for _, mdl := range prov.Models {
		if mdl.ID == settingsCfg.DefaultModel {
			return nil
		}
	}
	return fmt.Errorf("default_model %q not found under provider %q", settingsCfg.DefaultModel, settingsCfg.DefaultProvider)
}

// --- Conversion Helpers ---

// HarnessKindKey returns the canonical snake_case key used in settings.json.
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

// ParseHarnessKind maps a canonical settings.json key back to corev1.HarnessKind.
func ParseHarnessKind(key string) (corev1.HarnessKind, bool) {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "bamboo":
		return corev1.HarnessKind_HARNESS_KIND_BAMBOO, true
	case "acp":
		return corev1.HarnessKind_HARNESS_KIND_ACP, true
	case "antigravity":
		return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, true
	case "pi":
		return corev1.HarnessKind_HARNESS_KIND_PI, true
	case "claude_code":
		return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, true
	case "codex":
		return corev1.HarnessKind_HARNESS_KIND_CODEX, true
	default:
		return corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED, false
	}
}

func buildProviderSummary(providerID string, prov contracts.ModelProviderConfig, authCfg *contracts.AuthConfig) *corev1.ModelProviderSummary {
	summary := &corev1.ModelProviderSummary{
		ProviderId: providerID,
		BaseUrl:    prov.BaseURL,
		Api:        prov.API,
		Models:     make([]*corev1.ModelDefinition, 0, len(prov.Models)),
	}

	if authCfg != nil {
		if rec, ok := authCfg.ModelsProvider[providerID]; ok {
			summary.AuthConfigured = true
			summary.AuthType = rec.Type
			summary.AuthExpiresUnixMs = rec.Expires
		}
	}
	if !summary.AuthConfigured && strings.TrimSpace(prov.APIKey) != "" {
		summary.AuthConfigured = true
		summary.AuthType = "api_key"
	}

	for _, mdl := range prov.Models {
		def := &corev1.ModelDefinition{
			Id:            mdl.ID,
			Name:          mdl.Name,
			Reasoning:     mdl.Reasoning,
			Input:         append([]string(nil), mdl.Input...),
			ContextWindow: mdl.ContextWindow,
			MaxTokens:     mdl.MaxTokens,
			Api:           mdl.API,
			BaseUrl:       mdl.BaseURL,
		}
		if mdl.Cost != nil {
			def.Cost = &corev1.ModelCostConfig{
				Input:      mdl.Cost.Input,
				Output:     mdl.Cost.Output,
				CacheRead:  mdl.Cost.CacheRead,
				CacheWrite: mdl.Cost.CacheWrite,
			}
		}
		summary.Models = append(summary.Models, def)
	}
	return summary
}

func harnessEntryToProto(kind corev1.HarnessKind, entry contracts.HarnessConfigEntry) *corev1.HarnessConfigSummary {
	var opts map[string]string
	if len(entry.Options) > 0 {
		opts = make(map[string]string, len(entry.Options))
		for k, v := range entry.Options {
			opts[k] = v
		}
	}
	return &corev1.HarnessConfigSummary{
		Kind:                  kind,
		Enabled:               entry.Enabled,
		BinaryPath:            entry.BinaryPath,
		DefaultPermissionMode: entry.DefaultPermissionMode,
		InjectZephyrApi:       entry.InjectZephyrAPI,
		Options:               opts,
	}
}
